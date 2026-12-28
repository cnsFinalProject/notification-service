package com.br.notification.client;

import com.br.notification.entity.KakaoSendStatus;

/** SENS 답을 발송 상태로 바꾼 것. */
public record SendResult(KakaoSendStatus status, String messageId, String failReason) {

    static SendResult accepted(String messageId) {
        return new SendResult(KakaoSendStatus.ACCEPTED, messageId, null);
    }

    public static SendResult failed(String reason) {
        return new SendResult(KakaoSendStatus.FAILED, null, reason);
    }

    static SendResult unknown(String reason) {
        return new SendResult(KakaoSendStatus.UNKNOWN, null, reason);
    }

    public static SendResult skipped(String reason) {
        return new SendResult(KakaoSendStatus.SKIPPED, null, reason);
    }
}
