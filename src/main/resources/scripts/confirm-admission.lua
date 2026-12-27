-- 입장 토큰을 받으러 온 사용자를 확인된 것으로 처리한다. 확인된 사용자의 자리는 만료 시각까지 회수하지 않는다
-- 유효 여부를 먼저 조회하고 따로 처리하면, 그사이 자리가 회수된 사용자에게 토큰을 발급할 수 있어 한 번에 처리한다
--
-- KEYS[1] : 참가열 키 (ZSet)
-- KEYS[2] : 확인을 기다리는 입장자 키 (ZSet)
-- ARGV[1] : userId
--
-- 반환: { 만료 시각(ms), 첫 확인이면 1 아니면 0 }. 참가열에 없거나 만료됐으면 { 0, 0 }

local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not score then
    return { 0, 0 }
end

local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

if tonumber(score) < nowMs then
    return { 0, 0 }
end

return { tonumber(score), redis.call('ZREM', KEYS[2], ARGV[1]) }
