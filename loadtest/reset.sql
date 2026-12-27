-- 앞선 측정의 선점과 예약을 지우고 크레딧을 되돌린다
UPDATE seat SET status = 'FREE', held_by = NULL, held_until = NULL, reserve_id = NULL WHERE status <> 'FREE';
DELETE FROM reserve;
TRUNCATE TABLE idempotency;
TRUNCATE TABLE email_outbox;
UPDATE member SET credit = 1000000 WHERE credit <> 1000000;
