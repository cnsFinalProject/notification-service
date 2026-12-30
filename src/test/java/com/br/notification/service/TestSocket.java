package com.br.notification.service;

import java.net.URI;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;

/** 회원 2번의 로그인 세션으로 웹소켓을 여는 시험 도구. 끊기면 closed에 닫힌 까닭이 들어간다. */
final class TestSocket {

    private TestSocket() {
    }

    static WebSocketSession connect(int port, String sessionId, CompletableFuture<CloseStatus> closed)
            throws Exception {
        WebSocketHttpHeaders headers = new WebSocketHttpHeaders();
        headers.set("X-User-Id", "2");
        headers.set("X-User-Role", "USER");
        if (sessionId != null) {
            headers.set("X-Session-Id", sessionId);
        }
        headers.setSecWebSocketProtocol("v12.stomp");
        return new StandardWebSocketClient().execute(new TextWebSocketHandler() {
            @Override
            public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
                closed.complete(status);
            }
        }, headers, URI.create("ws://localhost:" + port + "/ws")).get(10, TimeUnit.SECONDS);
    }
}
