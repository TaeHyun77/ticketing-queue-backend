-- 참가열 토큰의 만료 여부를 마스터 시계(redis TIME) 기준으로 판정한다.
-- 기존에는 앱의 System.currentTimeMillis()로 score와 비교해, 마스터 시계로 기록된 만료 시각과 어긋날 수 있었다.
-- 판정 자체를 Lua로 옮겨 기록·판정 시각을 동일한 마스터 시계로 단일화한다 (앱 서버 clock skew 제거).
--
-- KEYS[1] : 참가열 키 (ZSet)
-- ARGV[1] : userId
--
-- 반환: 만료 시각(ms) = 유효(미만료 상태로 참가열에 존재), 0 = 만료 또는 미존재

local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not score then
    return 0
end

local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

if tonumber(score) < nowMs then
    return 0
end

return tonumber(score)
