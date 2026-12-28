package com.br.notification.entity;

import com.br.common.persistence.BaseTimeEntity;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

/** 카카오톡 발송 기록. 알림 하나에 한 줄이고 휴대폰 번호는 저장하지 않는다. 상태는 KakaoSendRepository의 조건부 업데이트로만 바꾼다. */
@Entity
@Table(name = "tb_noti_sndng_t")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class KakaoSend extends BaseTimeEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "sn")
    private Long id;

    @Column(name = "noti_sn", nullable = false, updatable = false)
    private long notificationId;

    @Column(name = "ttl_nm", nullable = false, updatable = false, length = 100)
    private String title;

    @Column(name = "mtxt_cn", nullable = false, updatable = false, length = 500)
    private String body;

    @Enumerated(EnumType.STRING)
    @Column(name = "stts_cd", nullable = false, length = 20, columnDefinition = "varchar(20)")
    private KakaoSendStatus status;

    @Column(name = "rtry_cnt", nullable = false)
    private int retryCount;

    @Column(name = "otsd_msg_id", length = 100)
    private String messageId;

    @Column(name = "fail_rsn_cd", length = 50)
    private String failReason;

    @Column(name = "sndng_dt")
    private Instant sentAt;

    /** @param skipReason 보내지 않을 이유. 없으면 보낼 차례(PENDING)로 둔다 */
    public KakaoSend(long notificationId, String title, String body, String skipReason) {
        this.notificationId = notificationId;
        this.title = title;
        this.body = body;
        this.status = skipReason == null ? KakaoSendStatus.PENDING : KakaoSendStatus.SKIPPED;
        this.failReason = skipReason;
    }
}
