-- 바로바로 notification_db V3 (2026-12-18) · 알림함 탭 · 분류 칸 (API-NTF-01 · 02, Notification.tab · category)
-- 탭 LEND (받을 약속) · BORROW (갚을 약속), 분류 TODO · REPAYMENT · CHANGE. 계약과 상관없는 알림은 둘 다 NULL이라 기존 행은 그대로 둔다.
-- 알림 종류(noti_type_cd) 값은 API 실시간 알림 type(RT-01~19)을 쓴다. CHANGE_* · ASSISTANT_*가 API에서 가안이라 값 제약은 걸지 않는다.
ALTER TABLE tb_noti_l
  ADD COLUMN tab_cd VARCHAR(10) NULL COMMENT '탭코드' AFTER noti_type_cd,
  ADD COLUMN ctgry_cd VARCHAR(20) NULL COMMENT '범주코드' AFTER tab_cd,
  ADD KEY ix_noti_mbr_sn_tab_cd_crt_dt (mbr_sn, tab_cd, crt_dt),
  ADD CONSTRAINT ck_noti_tab_cd CHECK (tab_cd IS NULL OR tab_cd IN ('LEND', 'BORROW')),
  ADD CONSTRAINT ck_noti_ctgry_cd CHECK (ctgry_cd IS NULL OR ctgry_cd IN ('TODO', 'REPAYMENT', 'CHANGE'));
