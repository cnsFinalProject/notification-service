package com.br.notification.service;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.WebSocketHandlerDecorator;
import org.springframework.web.socket.handler.WebSocketHandlerDecoratorFactory;

/**
 * 로그인 세션이 끝나면 그 세션으로 연 웹소켓을 끊는다. 어느 서버에 연결돼 있는지 모르므로 끝난 세션을 Valkey에 적고,
 * 서버마다 자기 연결을 확인한다. 한 번 띄우는 신호(Pub/Sub)로 하면 구독이 잠깐 끊긴 서버의 연결이 남는다.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LoginSessionSockets implements WebSocketHandlerDecoratorFactory {

    /** 웹소켓 연결에 적어 두는 로그인 세션 번호의 이름. */
    public static final String SESSION_ID = "loginSessionId";

    /** 중괄호는 여러 키를 한 번에 읽기 위한 것이다. 클러스터에서는 같은 칸에 있는 키만 함께 읽을 수 있다. */
    private static final String ENDED_KEY = "{noti:session-ended}:";
    /** Valkey와 잠시 끊긴 서버도 다시 이어진 뒤 볼 수 있게 넉넉히 둔다. 끝난 세션 번호는 다시 쓰이지 않는다. */
    private static final Duration KEEP = Duration.ofDays(1);
    /** user-service가 회원마다 지금 로그인을 적는 해시. 로그아웃, 비밀번호 변경, 탈퇴 때 지운다. */
    private static final String LOGIN_KEY = "session:";

    private final StringRedisTemplate redis;
    private final Map<String, WebSocketSession> open = new ConcurrentHashMap<>();

    void end(String sessionId) {
        redis.opsForValue().set(ENDED_KEY + sessionId, "1", KEEP);
    }

    @Scheduled(fixedDelayString = "PT2S")
    void closeEnded() {
        List<WebSocketSession> sockets = List.copyOf(open.values());
        if (sockets.isEmpty()) {
            return;
        }
        List<String> ended;
        try {
            ended = redis.opsForValue().multiGet(
                    sockets.stream().map(socket -> ENDED_KEY + socket.getAttributes().get(SESSION_ID)).toList());
        } catch (RuntimeException e) {
            log.warn("끝난 세션을 확인하지 못했다. 2초 뒤 다시 한다: {}", e.toString());
            return;
        }
        for (int i = 0; i < sockets.size(); i++) {
            if (ended.get(i) != null) {
                close(sockets.get(i));
            }
        }
    }

    /**
     * 로그아웃 이벤트가 사라져도 연결이 남지 않게, user-service가 적는 지금 로그인과 직접 비교한다(gateway SessionCheck와 같은 값).
     * shortcut: 연결마다 한 번씩 읽는다, 서버 한 대의 연결이 수천 개가 되면 묶어서 읽는다
     */
    @Scheduled(fixedDelayString = "PT30S")
    void closeNotLoggedIn() {
        for (WebSocketSession socket : open.values()) {
            Object current;
            try {
                current = redis.opsForHash().get(LOGIN_KEY + socket.getPrincipal().getName(), "sid");
            } catch (RuntimeException e) {
                log.warn("지금 로그인을 확인하지 못했다. 30초 뒤 다시 한다: {}", e.toString());
                return;
            }
            if (!socket.getAttributes().get(SESSION_ID).equals(current)) {
                close(socket);
            }
        }
    }

    private static void close(WebSocketSession socket) {
        try {
            socket.close(CloseStatus.POLICY_VIOLATION);
        } catch (IOException | RuntimeException e) {
            log.warn("끝난 세션의 웹소켓을 끊지 못했다. 다음 확인 때 다시 한다", e);
        }
    }

    @Override
    public WebSocketHandler decorate(WebSocketHandler handler) {
        return new WebSocketHandlerDecorator(handler) {
            @Override
            public void afterConnectionEstablished(WebSocketSession session) throws Exception {
                open.put(session.getId(), session);
                super.afterConnectionEstablished(session);
            }

            @Override
            public void afterConnectionClosed(WebSocketSession session, CloseStatus status) throws Exception {
                open.remove(session.getId());
                super.afterConnectionClosed(session, status);
            }
        };
    }
}
