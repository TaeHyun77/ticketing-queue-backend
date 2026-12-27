-- 한 좌석이 두 번 팔리면 결제된 좌석이 판매된 좌석보다 많아진다
SELECT CONCAT('정합성: 판매된 좌석 ', sold, '석, 결제된 좌석 ', paid, '석, 크레딧 차감액과 결제 금액의 차이 ', gap,
              '원, 두 번 예약한 사람 ', twice, '명 → ', IF(sold = paid AND gap = 0 AND twice = 0, '통과', '실패')) AS result
FROM (SELECT
    (SELECT COUNT(*) FROM seat WHERE status = 'RESERVED') AS sold,
    (SELECT CAST(COALESCE(SUM(total_amount), 0) / 10000 AS SIGNED) FROM reserve) AS paid,
    (SELECT SUM(1000000 - credit) FROM member) - (SELECT COALESCE(SUM(final_amount), 0) FROM reserve) AS gap,
    (SELECT COUNT(*) FROM (SELECT member_id FROM reserve GROUP BY member_id HAVING COUNT(*) > 1) repeated) AS twice
) measured;
