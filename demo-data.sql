-- 실행하자마자 화면에서 예매해 볼 수 있는 예시 데이터. 여러 번 실행해도 한 번만 들어간다
INSERT IGNORE INTO venue (venue_id, name, location) VALUES (1, '올림픽홀', '서울'), (2, '해운대아트홀', '부산');

-- 1번 공연은 바로 예매할 수 있고, 2번 공연은 1분 뒤에 예매가 열린다
INSERT IGNORE INTO performance (performance_id, type, title, duration, price, open_at) VALUES
    (1, '콘서트', '겨울 콘서트', 120, 10000, NOW()),
    (2, '뮤지컬', '새해 뮤지컬', 150, 20000, NOW() + INTERVAL 1 MINUTE);

INSERT IGNORE INTO performance_schedule (performance_schedule_id, performance_id, venue_id, start_time, end_time) VALUES
    (1, 1, 1, NOW() + INTERVAL 7 DAY, NOW() + INTERVAL 7 DAY + INTERVAL 2 HOUR),
    (2, 1, 2, NOW() + INTERVAL 14 DAY, NOW() + INTERVAL 14 DAY + INTERVAL 2 HOUR),
    (3, 2, 1, NOW() + INTERVAL 21 DAY, NOW() + INTERVAL 21 DAY + INTERVAL 3 HOUR);

-- 좌석 화면이 5행 5열을 그리므로 회차마다 A1~E5의 25석을 넣는다
INSERT INTO seat (performance_schedule_id, zone, seat_number, status)
WITH RECURSIVE number (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM number WHERE n < 5)
SELECT s.performance_schedule_id, z.zone, CONCAT(z.zone, number.n), 'FREE'
FROM performance_schedule s
CROSS JOIN (SELECT 'A' AS zone UNION SELECT 'B' UNION SELECT 'C' UNION SELECT 'D' UNION SELECT 'E') z
CROSS JOIN number
WHERE NOT EXISTS (SELECT 1 FROM seat WHERE seat.performance_schedule_id = s.performance_schedule_id);
