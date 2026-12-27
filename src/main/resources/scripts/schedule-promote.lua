-- 스케줄러 전용 Lua 스크립트: 만료 정리 + 승격 + 남은 입장 인원 차감을 원자적으로 수행
--
-- KEYS[1] : 참가열 키 (ZSet)
-- KEYS[2] : 대기열 키 (ZSet)
-- KEYS[3] : 활성 큐 레지스트리 키 (active-allow-queue, Set)
-- KEYS[4] : 누적 승격 카운터 키 (queue:admitted:{queueType}, 영구 보존)
-- KEYS[5] : 더 입장시킬 수 있는 인원 키 (queue:admission-quota)
-- KEYS[6] : 확인을 기다리는 입장자 키 (ZSet, 점수는 확인 마감 시각)
-- KEYS[7] : 마지막으로 입장한 번호 키 (queue:admitted-seq:{queueType}, 영구 보존)
--
-- ARGV[1] : 이번에 이 공연에서 승격할 수 있는 최대 인원 (limit)
-- ARGV[2] : 참가열 토큰 TTL 밀리초 (tokenTtlMs) — 만료 시각은 마스터 시계로 계산한다
-- ARGV[3] : queueType (레지스트리 멤버)
-- ARGV[4] : 입장한 뒤 토큰을 받아야 하는 시간 밀리초 (confirmTtlMs)
--
-- 반환 값: 이번 tick에 승격된 사용자 수

local allowKey = KEYS[1]
local waitKey = KEYS[2]
local activeKey = KEYS[3]
local admittedKey = KEYS[4]
local quotaKey = KEYS[5]
local unconfirmedKey = KEYS[6]
local admittedSeqKey = KEYS[7]

local limit = tonumber(ARGV[1])
local tokenTtlMs = tonumber(ARGV[2])
local queueType = ARGV[3]
local confirmTtlMs = tonumber(ARGV[4])

-- 시각은 앱 서버 시계가 아닌 마스터 시계 하나로 단일화한다 (다중 앱 서버 clock skew 제거).
-- effect-replication 하에서 TIME은 복제 안전하다 — 결과 쓰기 명령만 복제되기 때문.
local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local expireAt = nowMs + tokenTtlMs

-- 1. 참가열에서 만료된 사용자 정리
redis.call('ZREMRANGEBYSCORE', allowKey, '-inf', nowMs)

-- 2. 대기자가 없으면 종료
if redis.call('ZCARD', waitKey) == 0 then
    -- 참가열까지 비었으면(모두 만료) 이 큐는 완전히 소진 → 레지스트리에서 제거
    if redis.call('ZCARD', allowKey) == 0 then
        redis.call('SREM', activeKey, queueType)
    end
    return 0
end

-- 3. 배정받은 인원만큼 대기열에서 꺼내서 참가열에 삽입
--    인원이 배정된 뒤에 바로 입장한 사용자가 있을 수 있으므로 남은 인원을 다시 확인한다
local count = math.min(limit, tonumber(redis.call('GET', quotaKey) or '0'))
if count <= 0 then return 0 end

local waitUsers = redis.call('ZPOPMIN', waitKey, count)
local promotedCount = #waitUsers / 2
for i = 1, #waitUsers, 2 do
    redis.call('ZADD', allowKey, expireAt, waitUsers[i])
    redis.call('ZADD', unconfirmedKey, nowMs + confirmTtlMs, waitUsers[i])
end
redis.call('DECRBY', quotaKey, promotedCount)

-- 4. 어디까지 입장했는지 기록. 앱 서버가 주기적으로 읽어 입장과 순번을 알리므로, 놓친 값이 있어도 되도록 누적값으로 남긴다
--    누적 인원으로 화면이 순번을 계산하고, 마지막 번호로 서버가 누구까지 입장했는지 안다
redis.call('INCRBY', admittedKey, promotedCount)
redis.call('SET', admittedSeqKey, waitUsers[#waitUsers])

return promotedCount
