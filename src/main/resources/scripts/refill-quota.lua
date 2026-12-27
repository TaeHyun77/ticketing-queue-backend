-- 다음 주기까지 입장시킬 수 있는 인원을 정한다 : min(주기당 상한 - 최근 한 주기 안에 입장한 인원, 전체 정원의 빈자리)
-- 대기열 승격과 바로 입장이 이 값을 함께 차감하므로, 공연과 입장 경로에 관계없이 합계가 제한된다.
-- 빈자리를 세기 전에, 입장하고 확인 시간 안에 토큰을 받지 않은 사용자의 자리를 회수한다.
--
-- KEYS[1] : 활성 큐 레지스트리 키 (active-allow-queue, Set)
-- KEYS[2] : 다음 주기까지 더 입장시킬 수 있는 인원 키 (queue:admission-quota)
--
-- ARGV[1] : 모든 공연을 합한 참가열 정원 (maxCapacity)
-- ARGV[2] : 주기당 입장 상한 (maxPerInterval)
-- ARGV[3] : 참가열 키 접미사
-- ARGV[4] : 최근 입장 인원을 세는 시간 밀리초 (intervalMs)
-- ARGV[5] : 참가열 토큰 TTL 밀리초 (tokenTtlMs)
-- ARGV[6] : 확인을 기다리는 입장자 키 접미사
--
-- 반환 값: 다음 주기까지 입장시킬 수 있는 인원
--
-- 참가열 키를 앱에서 읽어 KEYS로 넘기면 그사이 새로 등록된 공연이 합계에서 빠지므로 여기서 직접 읽는다.
-- Sentinel 구성이라 가능한 방식이며, Redis Cluster로 바꾸면 고쳐야 한다.

local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
-- 참가열의 점수는 만료 시각(입장 시각 + TTL)이므로, 지금 입장하면 받을 점수와 비교하면 언제 입장했는지 알 수 있다
local scoreNow = nowMs + tonumber(ARGV[5])

local admitted = 0
local recentlyAdmitted = 0
for _, queueType in ipairs(redis.call('SMEMBERS', KEYS[1])) do
    local allowKey = queueType .. ARGV[3]
    local unconfirmedKey = queueType .. ARGV[6]

    for _, userId in ipairs(redis.call('ZRANGEBYSCORE', unconfirmedKey, '-inf', nowMs)) do
        redis.call('ZREM', allowKey, userId)
    end
    redis.call('ZREMRANGEBYSCORE', unconfirmedKey, '-inf', nowMs)

    redis.call('ZREMRANGEBYSCORE', allowKey, '-inf', nowMs)
    admitted = admitted + redis.call('ZCARD', allowKey)
    recentlyAdmitted = recentlyAdmitted + redis.call('ZCOUNT', allowKey, '(' .. (scoreNow - tonumber(ARGV[4])), scoreNow)
end

-- 주기 직전에 바로 입장한 인원이나, 서버가 밀려 늦게 실행된 앞 주기의 승격은 이번 주기와 붙는다.
-- 실제로 입장한 시각으로 세어 빼지 않으면 짧은 시간에 상한의 두 배가 입장한다.
local quota = math.max(0, math.min(tonumber(ARGV[2]) - recentlyAdmitted, tonumber(ARGV[1]) - admitted))
redis.call('SET', KEYS[2], quota)

return quota
