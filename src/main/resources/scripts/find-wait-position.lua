-- 대기 중인 사용자의 순번과 번호, 누적 입장 인원을 같은 시점의 값으로 읽는 스크립트
--
-- KEYS[1] : 대기열 키 (ZSet)
-- KEYS[2] : 누적 승격 카운터 키 (queue:admitted:{queueType})
--
-- ARGV[1] : userId
--
-- 반환 값: { 순번(1부터), 등록할 때 받은 번호, 누적 입장 인원 }. 대기열에 없으면 순번이 0

local found = redis.call('ZRANK', KEYS[1], ARGV[1], 'WITHSCORE')
if not found then
    return { 0, 0, 0 }
end

return { found[1] + 1, tonumber(found[2]), tonumber(redis.call('GET', KEYS[2]) or '0') }
