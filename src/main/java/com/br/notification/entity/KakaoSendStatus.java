package com.br.notification.entity;

/** 카카오톡 발송 상태. ACCEPTED는 SENS가 접수한 것이고 실제 도착은 SUCCEEDED다. UNKNOWN은 다시 보내지 않는다. */
public enum KakaoSendStatus {
    PENDING, SENDING, ACCEPTED, SUCCEEDED, FAILED, UNKNOWN, SKIPPED
}
