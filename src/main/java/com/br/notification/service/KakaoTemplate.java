package com.br.notification.service;

import java.util.Arrays;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * 카카오톡으로도 보내는 소식의 문구(F-NTF-08-2). 여기 있는 문구만 카카오톡으로 나간다.
 * 전체 이름 · 금액 · 계좌번호 · 날짜는 넣지 않는다. {@code %s}에는 가린 이름(actorNameMasked)이나 남은 날 수가 들어간다.
 */
public enum KakaoTemplate {
    INVITED("CONNECT_INVITED", Button.INVITE, "약속 초대가 왔어요", "%s님이 초대했어요.\n3분 안에 열어 주세요."),
    PEER_SIGNED("PEER_SIGNED", Button.CONTRACT, "서명할 차례예요", "%s님이 서명했어요."),
    CANCEL_REQUESTED("CANCEL_REQUESTED", Button.CONTRACT, "취소 요청이 왔어요", "%s님이 보냈어요.\n앱에서 답해 주세요."),
    CHANGE_PROPOSED("CHANGE_PROPOSED", Button.CONTRACT, "날짜 변경 요청이 왔어요", "%s님이 보냈어요.\n앱에서 답해 주세요."),
    CONCLUDED("CONCLUDED", Button.CONTRACT, "약속이 체결됐어요", "앱에서 차용증을 보세요."),
    UNSENT_24H("UNSENT_24H", Button.CONTRACT, "약속이 취소됐어요", "송금 기한이 지났어요."),
    DISBURSED("DISBURSED", Button.CONTRACT, "대여금 송금이 완료됐어요", "앱에서 내역을 확인해 주세요."),
    DISBURSE_FAILED("DISBURSE_FAILED", Button.CONTRACT, "대여금을 보내지 못했어요", "앱에서 이유를 확인해 주세요."),
    REPAID("REPAID", Button.CONTRACT, "상환이 완료됐어요", "앱에서 내역을 확인해 주세요."),
    REPAY_FAILED("REPAY_FAILED", Button.CONTRACT, "상환하지 못했어요", "앱에서 이유를 확인해 주세요."),
    REPAY_RETURNED("REPAY_RETURNED", Button.CONTRACT, "상환하지 못했어요", "돈이 계좌로 돌아왔어요."),
    FULLY_PAID_LENDER("FULLY_PAID", Button.CONTRACT, "상환이 모두 끝났어요", "%s님이 모두 상환했어요."),
    FULLY_PAID_BORROWER("FULLY_PAID", Button.CONTRACT, "상환이 모두 끝났어요", "앱에서 확인서를 볼 수 있어요."),
    DUE_IN_DAYS("DUE_ALERT", Button.CONTRACT, "상환일이 %s일 남았어요", "앱에서 금액을 확인해 주세요."),
    DUE_TOMORROW("DUE_ALERT", Button.CONTRACT, "내일은 상환일이에요", "앱에서 금액을 확인해 주세요."),
    OVERDUE_BORROWER("OVERDUE", Button.CONTRACT, "상환일이 지났어요", "앱에서 약속을 확인해 주세요."),
    OVERDUE_LENDER("OVERDUE", Button.CONTRACT, "받을 돈의 상환일이 지났어요", "앱에서 약속을 확인해 주세요."),
    ASSISTANT_SHORTFALL("ASSISTANT_SHORTFALL", Button.HELPER, "상환금액이 모자라요", "도우미가 미리 계산했어요."),
    ASSISTANT_DRAFT_READY("ASSISTANT_DRAFT_READY", Button.HELPER, "요청안이 다 됐어요", "확인하고 직접 보내 주세요."),
    ASSISTANT_DRAFT_FAILED("ASSISTANT_DRAFT_FAILED", Button.HELPER, "요청안을 못 만들었어요", "도우미에서 다시 해 주세요."),
    ASSISTANT_QUESTION("ASSISTANT_QUESTION", Button.HELPER, "물어볼 게 생겼어요", "도우미에서 답해 주세요."),
    SESSION_REPLACED("SESSION_REPLACED", Button.APP, "다른 휴대폰에서 로그인됨", "내가 아니라면 앱에서\n비밀번호를 바꿔 주세요."),
    PIN_LOCKED("PIN_LOCKED", Button.APP, "5회 오류로 PIN이 잠겼어요", "앱에서 확인해 주세요.");

    /** 여는 화면은 API 명세 Notification.link를, 주소는 앱의 지금 화면 경로를 따랐다. TODO(결정필요): 앱 첫 화면은 명세에 없다. */
    enum Button {
        CONTRACT("약속 보기", "baroborrow://contract/%d"),
        INVITE("초대 열기", "baroborrow://connect/open/%d"),
        HELPER("도우미 열기", "baroborrow://helper"),
        APP("앱 열기", "baroborrow://");

        final String label;
        private final String link;

        Button(String label, String link) {
            this.label = label;
            this.link = link;
        }

        boolean needsContract() {
            return link.contains("%d");
        }

        String link(Long contractId) {
            return link.formatted(contractId);
        }
    }

    private static final int MAX_TITLE = 16;
    private static final int MAX_LINE = 18;
    private static final int MAX_LINES = 2;
    private static final String UNNAMED = "상대";
    /** 첫 글자와 마지막 글자만 남긴 이름(INT-USR-02 nameMasked). 50자는 user가 저장하는 이름 길이다. */
    private static final Pattern MASKED_NAME = Pattern.compile("(?=.{1,50}$)[^\\p{N}\\s*]?\\*+[^\\p{N}\\s*]?");
    private static final Pattern DAYS_LEFT = Pattern.compile("[1-9]");

    final String type;
    final Button button;
    private final String title;
    private final String body;

    KakaoTemplate(String type, Button button, String title, String body) {
        this.type = type;
        this.button = button;
        this.title = title;
        this.body = body;
    }

    public String type() {
        return type;
    }

    public String title(String value) {
        return title.formatted(orUnnamed(value));
    }

    public String body(String value) {
        return body.formatted(orUnnamed(value));
    }

    static String orUnnamed(String value) {
        return value == null || value.isBlank() ? UNNAMED : value;
    }

    static Optional<Button> buttonOf(String type) {
        return Arrays.stream(values()).filter(t -> t.type.equals(type)).map(t -> t.button).findFirst();
    }

    /** 문구에 넣어도 되는 값인가. 전체 이름 · 금액 · 날짜가 카카오톡으로 나가는 것을 막는다. */
    boolean isSafe(String value) {
        if (this == DUE_IN_DAYS) {
            return value != null && DAYS_LEFT.matcher(value).matches();
        }
        return value == null || value.isBlank() || isMaskedName(value);
    }

    static boolean isMaskedName(String value) {
        return value != null && MASKED_NAME.matcher(value).matches();
    }

    static boolean fits(String title, String body) {
        String[] lines = body.split("\n", -1);
        return title.length() <= MAX_TITLE && lines.length <= MAX_LINES
                && Arrays.stream(lines).allMatch(line -> line.length() <= MAX_LINE);
    }
}
