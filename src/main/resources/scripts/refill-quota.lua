-- 다음 주기까지 입장시킬 수 있는 인원을 정한다 : min(주기당 상한, 전체 정원의 빈자리)
-- 대기열 승격과 바로 입장이 이 값을 함께 차감하므로, 공연과 입장 경로에 관계없이 합계가 제한된다.
--
-- KEYS[1] : 활성 큐 레지스트리 키 (active-allow-queue, Set)
-- KEYS[2] : 입장 인원 키 (queue:admission-quota, Hash)
--           remaining = 다음 주기까지 더 입장시킬 수 있는 인원, direct = 이번 주기에 바로 입장한 인원
--
-- ARGV[1] : 모든 공연을 합한 참가열 정원 (maxCapacity)
-- ARGV[2] : 주기당 입장 상한 (maxPerInterval)
-- ARGV[3] : 참가열 키 접미사
--
-- 반환 값: 다음 주기까지 입장시킬 수 있는 인원
--
-- 참가열 키를 앱에서 읽어 KEYS로 넘기면 그사이 새로 등록된 공연이 합계에서 빠지므로 여기서 직접 읽는다.
-- Sentinel 구성이라 가능한 방식이며, Redis Cluster로 바꾸면 고쳐야 한다.

local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local admitted = 0
for _, queueType in ipairs(redis.call('SMEMBERS', KEYS[1])) do
    local allowKey = queueType .. ARGV[3]
    redis.call('ZREMRANGEBYSCORE', allowKey, '-inf', nowMs)
    admitted = admitted + redis.call('ZCARD', allowKey)
end

-- 바로 입장한 인원은 다음 주기의 몫을 미리 쓴 것으로 보고 뺀다.
-- 빼지 않으면 바로 입장과 다음 승격이 잇따를 때 짧은 시간에 상한의 두 배가 입장한다.
local direct = tonumber(redis.call('HGET', KEYS[2], 'direct') or '0')
local quota = math.max(0, math.min(tonumber(ARGV[2]) - direct, tonumber(ARGV[1]) - admitted))
redis.call('HSET', KEYS[2], 'remaining', quota, 'direct', 0)

return quota
