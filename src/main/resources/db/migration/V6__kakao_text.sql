-- 바로바로 notification_db V6 (2026-12-28) · 카카오톡으로 보낼 글을 알림함 글과 따로 둔다 (F-NTF-08-2 · 08-4)
-- 알림함의 상환 예정 알림에는 회차 · 날짜 · 금액을 적지만 카카오톡에는 적지 않는다. 다시 보낼 때도 같은 글을 쓰게 저장해 둔다.
-- 이 표에 쓰는 코드는 이 변경과 함께 처음 들어가므로 채워 줄 기존 행은 없다.
ALTER TABLE tb_noti_sndng_t
  ADD COLUMN ttl_nm VARCHAR(100) NOT NULL COMMENT '제목명' AFTER noti_sn,
  ADD COLUMN mtxt_cn VARCHAR(500) NOT NULL COMMENT '본문내용' AFTER ttl_nm;
