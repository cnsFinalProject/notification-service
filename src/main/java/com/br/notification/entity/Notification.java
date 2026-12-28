package com.br.notification.entity;

import com.br.common.persistence.BaseTimeEntity;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;

/** 알림함 한 건. 카카오톡으로 보내는 글은 KakaoSend에 따로 둔다. */
@Entity
@Table(name = "tb_noti_l")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class Notification extends BaseTimeEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "sn")
    private Long id;

    @Column(name = "mbr_sn", nullable = false)
    private long memberId;

    @Column(name = "ctrt_sn")
    private Long contractId;

    @Column(name = "noti_type_cd", nullable = false, length = 40)
    private String type;

    @Column(name = "tab_cd", length = 10)
    private String tab;

    @Column(name = "ctgry_cd", length = 20)
    private String category;

    @Column(name = "ttl_nm", nullable = false, length = 100)
    private String title;

    @Column(name = "mtxt_cn", nullable = false, length = 500)
    private String body;

    @Column(name = "bss_evt_id", nullable = false, length = 36, columnDefinition = "char(36)")
    private String eventId;

    @Column(name = "rmt_sn")
    private Long transferId;

    @Column(name = "prsl_dt")
    private Instant readAt;

    @Builder
    private Notification(long memberId, Long contractId, String type, String tab, String category,
            String title, String body, String eventId, Long transferId) {
        this.memberId = memberId;
        this.contractId = contractId;
        this.type = type;
        this.tab = tab;
        this.category = category;
        this.title = title;
        this.body = body;
        this.eventId = eventId;
        this.transferId = transferId;
    }
}
