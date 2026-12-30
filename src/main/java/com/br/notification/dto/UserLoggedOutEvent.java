package com.br.notification.dto;

/** user가 보내는 로그아웃 이벤트 본문(EVT-11). 기기 번호도 오지만 쓰지 않는다. */
public record UserLoggedOutEvent(Long userId, String sessionId) {
}
