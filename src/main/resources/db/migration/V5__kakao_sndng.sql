-- 바로바로 notification_db V5 (2026-12-25) · 푸시를 빼고 카카오톡 발송 기록을 둔다 (F-NTF-02 · 08-1 · 08-2 · 08-4)
-- 알림함(tb_noti_l)에 먼저 저장하고, 카카오톡으로도 보낼 알림만 발송 줄을 하나 만든다. 휴대폰 번호는 저장하지 않는다.

-- 1. 알림함: 이벤트 번호가 비면 같은 알림이 두 번 저장될 수 있어 꼭 적게 한다
--    빈 값이 있으면 여기서 멈춘다. 아직 지운 것이 없도록 맨 앞에 둔다
ALTER TABLE tb_noti_l
  MODIFY COLUMN bss_evt_id CHAR(36) NOT NULL COMMENT '근거이벤트아이디';

-- 2. 카카오톡 발송 기록. 알림 하나에 한 줄
--    PENDING 보낼 차례 · SENDING 보내는 중 · ACCEPTED SENS가 접수함 · SUCCEEDED 도착함 · FAILED 실패
--    UNKNOWN 접수됐는지 모름(다시 보내지 않음) · SKIPPED 보내지 않기로 함(하루 90건 넘음, 번호 없음)
CREATE TABLE tb_noti_sndng_t (
  sn            BIGINT        NOT NULL  AUTO_INCREMENT                 COMMENT '일련번호',
  noti_sn       BIGINT        NOT NULL                                 COMMENT '알림일련번호',
  stts_cd       VARCHAR(20)   NOT NULL  DEFAULT 'PENDING'              COMMENT '상태코드',
  rtry_cnt      INT           NOT NULL  DEFAULT 0                      COMMENT '재시도수',
  otsd_msg_id   VARCHAR(100)  NULL                                     COMMENT '외부메시지아이디',
  fail_rsn_cd   VARCHAR(50)   NULL                                     COMMENT '실패사유코드',
  sndng_dt      DATETIME(3)   NULL                                     COMMENT '발송일시',
  frst_rgtr_id  VARCHAR(50)   NOT NULL  DEFAULT 'SVC:notification-service'
      COMMENT '최초등록자아이디',
  crt_dt        DATETIME(3)   NOT NULL  DEFAULT CURRENT_TIMESTAMP(3)   COMMENT '생성일시',
  last_mdfr_id  VARCHAR(50)   NOT NULL  DEFAULT 'SVC:notification-service'
      COMMENT '최종수정자아이디',
  mdfcn_dt      DATETIME(3)   NOT NULL  DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
      COMMENT '수정일시',

  PRIMARY KEY (sn),
  UNIQUE KEY uk_noti_sndng_noti_sn (noti_sn),
  CONSTRAINT fk_noti_sndng_noti_sn FOREIGN KEY (noti_sn) REFERENCES tb_noti_l (sn),
  CONSTRAINT ck_noti_sndng_stts_cd CHECK (stts_cd IN ('PENDING', 'SENDING', 'ACCEPTED', 'SUCCEEDED', 'FAILED', 'UNKNOWN', 'SKIPPED')),
  CONSTRAINT ck_noti_sndng_rtry_cnt CHECK (rtry_cnt IN (0, 1)),
  CONSTRAINT ck_noti_sndng_sndng_dt CHECK (stts_cd IN ('PENDING', 'SKIPPED') OR sndng_dt IS NOT NULL),
  CONSTRAINT ck_noti_sndng_otsd_msg_id CHECK (stts_cd NOT IN ('ACCEPTED', 'SUCCEEDED') OR otsd_msg_id IS NOT NULL),
  CONSTRAINT ck_noti_sndng_fail_rsn_cd CHECK (stts_cd NOT IN ('FAILED', 'SKIPPED') OR fail_rsn_cd IS NOT NULL),
  CONSTRAINT ck_noti_sndng_rgtr CHECK (frst_rgtr_id REGEXP '(?-i)^(MBR:[1-9][0-9]*|OPTR:[1-9][0-9]*|SVC:[a-z]+(-[a-z]+)*-service)\\z' AND last_mdfr_id REGEXP '(?-i)^(MBR:[1-9][0-9]*|OPTR:[1-9][0-9]*|SVC:[a-z]+(-[a-z]+)*-service)\\z'),
  KEY ix_noti_sndng_stts_cd_sn (stts_cd, sn),
  KEY ix_noti_sndng_sndng_dt (sndng_dt)
) ENGINE=InnoDB COMMENT='알림발송거래';

-- 3. 푸시 주소: 1차에서 휴대폰 푸시(FCM)를 만들지 않는다 (12-22 결정)
DROP TABLE tb_istr_tkn_m;

-- 4. 알림 설정: 끌 수 있는 것은 상환 예정 알림 하나다 (F-NTF-01, API-NTF-05 · 06)
ALTER TABLE tb_noti_stng_m
  DROP CONSTRAINT ck_noti_stng_arg_noti_yn,
  DROP CONSTRAINT ck_noti_stng_rpmt_cmptn_noti_yn,
  DROP COLUMN arg_noti_yn,
  DROP COLUMN rpmt_cmptn_noti_yn,
  DROP COLUMN dnd_bgng_tm,
  DROP COLUMN dnd_end_tm;
