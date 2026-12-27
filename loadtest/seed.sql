-- 부하 테스트용 데이터. 여러 번 실행해도 한 번만 들어간다
SET SESSION cte_max_recursion_depth = 100000;

INSERT IGNORE INTO venue (venue_id, name, location) VALUES (1, '부하 테스트 공연장', '서울');
INSERT IGNORE INTO performance (performance_id, type, title, duration, price, open_at)
    VALUES (1, '콘서트', '부하 테스트 공연', 120, 10000, '2000-01-01');
INSERT IGNORE INTO performance_schedule (performance_schedule_id, performance_id, venue_id, start_time, end_time)
    VALUES (1, 1, 1, NOW() + INTERVAL 1 YEAR, NOW() + INTERVAL 1 YEAR + INTERVAL 2 HOUR);

-- 예전 측정과 같은 30,000석 ( A1~J15 150구역, 구역마다 200석 )
INSERT INTO seat (performance_schedule_id, zone, seat_number, status)
WITH RECURSIVE number (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM number WHERE n < 200)
SELECT 1, CONCAT(CHAR(64 + line.n USING utf8mb4), area.n), CONCAT(CHAR(64 + line.n USING utf8mb4), area.n, '-', seat.n), 'FREE'
FROM number line
JOIN number area ON area.n <= 15
CROSS JOIN number seat
WHERE line.n <= 10 AND NOT EXISTS (SELECT 1 FROM seat existing)
ORDER BY line.n, area.n, seat.n;

-- 로그인 토큰은 부하 생성기가 직접 서명하므로 비밀번호는 쓰지 않는다. 30,000번부터는 예열에 쓴다
INSERT INTO member (username, name, email, password, role, credit, reward)
WITH RECURSIVE number (n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM number WHERE n < 39999)
SELECT CONCAT('load', n), CONCAT('load', n), 'load@test.invalid', '', 'MEMBER', 1000000, 0
FROM number WHERE NOT EXISTS (SELECT 1 FROM member existing);
