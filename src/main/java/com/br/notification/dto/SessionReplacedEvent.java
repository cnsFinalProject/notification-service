package com.br.notification.dto;

/** user가 보내는 다른 기기 로그인 이벤트 본문(EVT-12). 기기 번호도 오지만 쓰지 않는다. */
public record SessionReplacedEvent(Long userId, String oldSessionId) {
}
