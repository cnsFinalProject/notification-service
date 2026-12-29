package com.br.notification.dto;

/** user가 보내는 PIN 잠금 이벤트 본문(EVT-14). */
public record PinLockedEvent(Long userId) {
}
