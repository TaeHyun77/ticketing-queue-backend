-- 통합 Lua 스크립트: 중복 체크 + score 생성 + 참가열/대기열 삽입을 원자적으로 수행

-- KEYS[1] : 참가열 키 (ZSet)
-- KEYS[2] : 대기열 키 (ZSet)
-- KEYS[3] : 시퀀스 카운터 키 (queue:seq:{queueType}, 영구 보존)
-- KEYS[4] : 활성 큐 레지스트리 키 (active-allow-queue, Set)
-- KEYS[5] : 더 입장시킬 수 있는 인원 키 (queue:admission-quota) — 스케줄러가 주기마다 다시 정한다
-- KEYS[6] : 확인을 기다리는 입장자 키 (ZSet, 점수는 확인 마감 시각)

-- ARGV[1] : userId
-- ARGV[2] : 참가열 토큰 TTL 밀리초 (tokenTtlMs) — 만료 시각은 마스터 시계로 계산한다
-- ARGV[3] : queueType (레지스트리 멤버)
-- ARGV[4] : 입장한 뒤 토큰을 받아야 하는 시간 밀리초 (confirmTtlMs)

-- 반환 값: 단일 정수
-- -1 : 대기열 중복
-- -2 : 참가열 중복
-- 0 : 대기열 신규 삽입 (남은 입장 인원 없음 또는 대기자 존재)
-- 1 : 참가열 직접 삽입 (남은 입장 인원 O + 대기자 X)

local allowKey = KEYS[1]
local waitKey = KEYS[2]
local seqKey = KEYS[3]
local activeKey = KEYS[4]
local quotaKey = KEYS[5]
local unconfirmedKey = KEYS[6]

local userId = ARGV[1]
local tokenTtlMs = tonumber(ARGV[2])
local queueType = ARGV[3]
local confirmTtlMs = tonumber(ARGV[4])

-- 시각은 앱 서버 시계가 아닌 마스터 시계 하나로 단일화한다 (다중 앱 서버 clock skew 제거).
-- effect-replication 하에서 TIME은 복제 안전하다 — 결과 쓰기 명령만 복제되기 때문.
local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local expireAt = nowMs + tokenTtlMs

-- 1. 참가열에서 만료된 항목 제거
--    중복 확인보다 먼저 지워야, 입장 시간이 끝난 사용자가 다시 등록할 때 중복으로 거절되지 않는다
redis.call('ZREMRANGEBYSCORE', allowKey, '-inf', nowMs)

--    확인 시간을 넘긴 자리는 스케줄러가 주기마다 회수하지만, 본인이 먼저 다시 등록하면 여기서 비운다
local confirmBy = redis.call('ZSCORE', unconfirmedKey, userId)
if confirmBy and tonumber(confirmBy) <= nowMs then
    redis.call('ZREM', allowKey, userId)
    redis.call('ZREM', unconfirmedKey, userId)
end

-- 2. 대기열에 이미 존재하는지 확인
if redis.call('ZSCORE', waitKey, userId) then
    return -1
end

-- 3. 참가열에 이미 존재하는지 확인
if redis.call('ZSCORE', allowKey, userId) then
    return -2
end

local remaining = tonumber(redis.call('GET', quotaKey) or '0')
local waitCount = redis.call('ZCARD', waitKey)

-- 4. 남은 입장 인원이 있고 '대기자가 없을 때만' 참가열에 직접 삽입
--    대기자가 있으면 빈자리는 반드시 대기열 선두에게 양보해야 FIFO가 유지됨 (여기서 신규 유저를 직행시키면 먼저 온 대기자를 추월 → 선착순 위반)
if remaining > 0 and waitCount == 0 then
    redis.call('DECR', quotaKey)
    redis.call('ZADD', allowKey, expireAt, userId)
    redis.call('ZADD', unconfirmedKey, nowMs + confirmTtlMs, userId)
    -- 이 큐에 상태(allow)가 생겼으므로 스케줄링 대상으로 등록
    redis.call('SADD', activeKey, queueType)
    return 1
end

-- 5. 남은 입장 인원 없음 또는 대기자 존재 → 대기열에 삽입 (INCR 결과를 score로 그대로 사용)
--    빈자리는 다음 스케줄러 틱의 ZPOPMIN(선두)이 FIFO 순서대로 채움
local seq = redis.call('INCR', seqKey)
redis.call('ZADD', waitKey, seq, userId)
-- 이 큐에 대기자가 생겼으므로 스케줄링 대상으로 등록
redis.call('SADD', activeKey, queueType)

return 0
