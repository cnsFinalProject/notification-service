package com.br.notification.dto;

/** 웹소켓으로 앱에 보내는 본문. 이름, 금액 같은 업무 값은 넣지 않는다. trade가 보낸 소식은 version이 null이다. */
public record ScreenSignal(String type, Long contractId, Long version) {
}
