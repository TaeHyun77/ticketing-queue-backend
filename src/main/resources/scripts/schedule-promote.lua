-- 스케줄러 전용 Lua 스크립트: 만료 정리 + 승격 + 남은 입장 인원 차감을 원자적으로 수행
--
-- KEYS[1] : 참가열 키 (ZSet)
-- KEYS[2] : 대기열 키 (ZSet)
-- KEYS[3] : 활성 큐 레지스트리 키 (active-allow-queue, Set)
-- KEYS[4] : 누적 승격 카운터 키 (queue:admitted:{queueType}, 영구 보존)
-- KEYS[5] : 더 입장시킬 수 있는 인원 키 (queue:admission-quota)
-- KEYS[6] : 확인을 기다리는 입장자 키 (ZSet, 점수는 확인 마감 시각)
--
-- ARGV[1] : 이번에 이 공연에서 승격할 수 있는 최대 인원 (limit)
-- ARGV[2] : 참가열 토큰 TTL 밀리초 (tokenTtlMs) — 만료 시각은 마스터 시계로 계산한다
-- ARGV[3] : queueType (레지스트리 멤버)
-- ARGV[4] : 입장한 뒤 토큰을 받아야 하는 시간 밀리초 (confirmTtlMs)
--
-- 반환 값: { count, ids, admittedThrough } 구조의 JSON 문자열
--   count           : 이번 tick에 승격된 사용자 수
--   ids             : 승격된 사용자 ID 배열
--   admittedThrough : 이 큐에서 지금까지 승격된 누적 인원(절대 커서). 클라이언트가 이 값으로 자기 순번을 갱신한다.

local allowKey = KEYS[1]
local waitKey = KEYS[2]
local activeKey = KEYS[3]
local admittedKey = KEYS[4]
local quotaKey = KEYS[5]
local unconfirmedKey = KEYS[6]

local limit = tonumber(ARGV[1])
local tokenTtlMs = tonumber(ARGV[2])
local queueType = ARGV[3]
local confirmTtlMs = tonumber(ARGV[4])

-- 시각은 앱 서버 시계가 아닌 마스터 시계 하나로 단일화한다 (다중 앱 서버 clock skew 제거).
-- effect-replication 하에서 TIME은 복제 안전하다 — 결과 쓰기 명령만 복제되기 때문.
local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local expireAt = nowMs + tokenTtlMs

local function emptyResult()
    -- cjson은 빈 테이블을 배열([])이 아닌 객체({})로 인코딩해 역직렬화가 실패하므로 리터럴로 반환
    return '{"count":0,"ids":[]}'
end

-- 1. 참가열에서 만료된 사용자 정리
redis.call('ZREMRANGEBYSCORE', allowKey, '-inf', nowMs)

-- 2. 대기자가 없으면 종료
if redis.call('ZCARD', waitKey) == 0 then
    -- 참가열까지 비었으면(모두 만료) 이 큐는 완전히 소진 → 레지스트리에서 제거
    if redis.call('ZCARD', allowKey) == 0 then
        redis.call('SREM', activeKey, queueType)
    end
    return emptyResult()
end

-- 3. 배정받은 인원만큼 대기열에서 꺼내서 참가열에 삽입
--    인원이 배정된 뒤에 바로 입장한 사용자가 있을 수 있으므로 남은 인원을 다시 확인한다
local count = math.min(limit, tonumber(redis.call('GET', quotaKey) or '0'))
if count <= 0 then return emptyResult() end

local waitUsers = redis.call('ZPOPMIN', waitKey, count)
local promotedIds = {}
for i = 1, #waitUsers, 2 do
    redis.call('ZADD', allowKey, expireAt, waitUsers[i])
    redis.call('ZADD', unconfirmedKey, nowMs + confirmTtlMs, waitUsers[i])
    table.insert(promotedIds, waitUsers[i])
end
redis.call('DECRBY', quotaKey, #promotedIds)

-- 누적 승격 카운터를 원자적으로 올려 절대 커서를 얻는다. 승격이 실제 일어난 경우에만 증가하므로
-- StateFlow conflation으로 중간 값이 유실돼도 최신 admittedThrough 하나면 클라이언트가 정확한 순번을 복원한다.
local admittedThrough = redis.call('INCRBY', admittedKey, #promotedIds)

return cjson.encode({ count = #promotedIds, ids = promotedIds, admittedThrough = admittedThrough })
