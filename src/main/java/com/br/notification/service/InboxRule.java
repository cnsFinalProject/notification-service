package com.br.notification.service;

import com.br.notification.dto.SignalEvent;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * signal(EVT-01) 종류마다 알림함에 무엇을 적고 카카오톡도 보낼지(F-NTF-04 · 08-6 · 08-7). 여기 없는 종류는 저장하지 않는다.
 * 알림함 글을 따로 적지 않은 소식은 카카오톡과 같은 글을 쓴다.
 * 상환 예정(DUE_ALERT)과 연체(OVERDUE)는 보내기 전에 갚았는지 확인해야 해서 3.7.7에서 더한다.
 */
public enum InboxRule {
    CONNECT_INVITED(Category.TODO, KakaoTemplate.INVITED),
    OFFER_SENT(Category.TODO, "새 조건이 왔어요", "%s님이 조건을 보냈어요."),
    PEER_SIGNED(Category.TODO, KakaoTemplate.PEER_SIGNED),
    CONCLUDED(Category.TODO, KakaoTemplate.CONCLUDED),
    CANCEL_REQUESTED(Category.TODO, KakaoTemplate.CANCEL_REQUESTED),
    /** 거절인지 거둠인지는 소식에 없다. */
    CANCEL_ANSWERED(Category.CHANGE, "취소 요청이 끝났어요", "약속은 그대로예요."),
    CONTRACT_CANCELLED(Category.CHANGE, "약속이 취소됐어요", "%s님이 취소에 동의했어요."),
    UNSENT_24H(Category.CHANGE, KakaoTemplate.UNSENT_24H, "송금 기한이 지나 약속이 취소됐어요", "앱에서 약속을 확인해 주세요."),

    CHANGE_PROPOSED(Category.CHANGE, KakaoTemplate.CHANGE_PROPOSED),
    CHANGE_WITHDRAWN(Category.CHANGE, "날짜 변경 요청이 취소됐어요", "%s님이 요청을 거뒀어요."),
    CHANGE_REJECTED(Category.CHANGE, "날짜 변경이 거절됐어요", "%s님이 거절했어요. 일정은 그대로예요."),
    CHANGE_ACCEPTED(Category.CHANGE, "날짜 변경이 수락됐어요", "%s님이 수락했어요. 새 차용증에 서명하면 바뀌어요."),
    CHANGE_EXPIRED(Category.CHANGE, "날짜 변경 요청이 끝났어요", "답할 시간이 지났어요. 일정은 그대로예요."),
    CHANGE_APPLIED(Category.CHANGE, "새 일정이 적용됐어요", "앱에서 바뀐 날짜를 확인해 주세요."),
    CHANGE_SIGN_EXPIRED(Category.CHANGE, "날짜 변경이 취소됐어요", "서명할 시간이 지났어요. 일정은 그대로예요."),
    CHANGE_VOIDED(Category.CHANGE, "날짜 변경이 취소됐어요", "남은 돈이 달라졌어요. 일정은 그대로예요."),
    CHANGE_ACCEPT_CANCELLED(Category.CHANGE, "날짜 변경 수락이 취소됐어요", "%s님이 수락을 취소했어요. 일정은 그대로예요."),
    CHANGE_BATCH_ENDED(Category.CHANGE, "날짜 변경 요청이 끝났어요", "함께 바꾸려던 요청이 끝났어요. 일정은 그대로예요."),

    DISBURSED(Category.REPAYMENT, KakaoTemplate.DISBURSED),
    DISBURSE_FAILED(Category.REPAYMENT, KakaoTemplate.DISBURSE_FAILED),
    REPAID(Category.REPAYMENT, KakaoTemplate.REPAID),
    REPAY_FAILED(Category.REPAYMENT, KakaoTemplate.REPAY_FAILED),
    REPAY_RETURNED(Category.REPAYMENT, KakaoTemplate.REPAY_RETURNED),
    FULLY_PAID(Category.REPAYMENT, KakaoTemplate.FULLY_PAID_BORROWER),

    ASSISTANT_SHORTFALL(Category.REPAYMENT, KakaoTemplate.ASSISTANT_SHORTFALL),
    ASSISTANT_DRAFT_READY(Category.REPAYMENT, KakaoTemplate.ASSISTANT_DRAFT_READY),
    ASSISTANT_DRAFT_FAILED(Category.REPAYMENT, KakaoTemplate.ASSISTANT_DRAFT_FAILED),
    ASSISTANT_QUESTION(Category.REPAYMENT, KakaoTemplate.ASSISTANT_QUESTION);

    enum Category { TODO, REPAYMENT, CHANGE }

    /** 열린 화면만 바꾸는 소식. 알림함에 남기지 않는다. */
    private static final Set<String> SCREEN_ONLY = Set.of("CONNECT_JOINED", "CONNECT_PEER_CONFIRMED",
            "CONNECT_CONFIRMED", "CONNECT_REJECTED", "CONNECT_CANCELLED", "OFFER_WITHDRAWN", "AGREED", "REOPENED",
            "ENDED", "DOCUMENT_READY");

    final Category category;
    private final KakaoTemplate kakao;
    private final String title;
    private final String body;

    InboxRule(Category category, KakaoTemplate kakao) {
        this(category, kakao, null, null);
    }

    InboxRule(Category category, String title, String body) {
        this(category, null, title, body);
    }

    InboxRule(Category category, KakaoTemplate kakao, String title, String body) {
        this.category = category;
        this.kakao = kakao;
        this.title = title;
        this.body = body;
    }

    static Optional<InboxRule> of(String type) {
        return Arrays.stream(values()).filter(rule -> rule.name().equals(type)).findFirst();
    }

    static boolean isScreenOnly(String type) {
        return SCREEN_ONLY.contains(type);
    }

    /** 열린 화면을 바꾸는 소식인지. 도우미 소식은 바꾸지 않는다(F-NTF-08-5). */
    static boolean changesScreen(String type) {
        // 상환일과 연체는 알림함 규칙이 아직 없지만(3.7.7) 화면은 바꾼다(RT-13)
        return isScreenOnly(type) || "DUE_ALERT".equals(type) || "OVERDUE".equals(type)
                || of(type).isPresent() && !type.startsWith("ASSISTANT_");
    }

    /** 받는 사람이 빌려준 사람인지. 어느 쪽인지 알 수 없으면 비어 있다(EVT-01). */
    Optional<Boolean> isLender(long memberId, SignalEvent signal) {
        return switch (this) {
            case ASSISTANT_SHORTFALL, ASSISTANT_DRAFT_READY, ASSISTANT_DRAFT_FAILED, ASSISTANT_QUESTION ->
                    Optional.of(false);
            // 상환 결과에는 돈을 보낸 사람(빌린 사람)만 실려 온다
            case REPAID, REPAY_FAILED, REPAY_RETURNED ->
                    Optional.ofNullable(signal.senderUserId()).map(sender -> sender != memberId);
            default -> Objects.equals(signal.lenderUserId(), memberId) ? Optional.of(true)
                    : Objects.equals(signal.borrowerUserId(), memberId) ? Optional.of(false) : Optional.empty();
        };
    }

    /** QR로 만나서 하는 조건 제안은 화면만 바꾼다. */
    boolean isSaved(SignalEvent signal) {
        return this != OFFER_SENT || !Boolean.TRUE.equals(signal.inPerson());
    }

    /** 카카오톡 문구. 보내지 않는 소식이면 비어 있다. */
    Optional<KakaoTemplate> kakaoFor(boolean lender, SignalEvent signal) {
        if (this == PEER_SIGNED && Boolean.TRUE.equals(signal.inPerson())) {
            return Optional.empty();
        }
        return Optional.ofNullable(template(lender));
    }

    private KakaoTemplate template(boolean lender) {
        return this == FULLY_PAID && lender ? KakaoTemplate.FULLY_PAID_LENDER : kakao;
    }

    /** @param name 가린 이름. 없으면 「상대」로 쓴다 */
    String title(boolean lender, String name, SignalEvent signal) {
        if (this == ASSISTANT_SHORTFALL && signal.dueDate() != null) {
            return "%d/%d 갚을 돈이 모자라요".formatted(signal.dueDate().getMonthValue(), signal.dueDate().getDayOfMonth());
        }
        return title == null ? template(lender).title(name) : title;
    }

    String body(boolean lender, String name) {
        return body == null ? template(lender).body(name).replace('\n', ' ')
                : body.formatted(KakaoTemplate.orUnnamed(name));
    }
}
