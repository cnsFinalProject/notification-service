package com.br.notification.service;

import com.br.common.event.ProcessedEvents;
import com.br.notification.dto.UserLoggedOutEvent;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/** 로그아웃 이벤트(EVT-11 user-logged-out)를 받아 그 세션의 웹소켓을 끊게 한다. 알림은 만들지 않는다. */
@Component
@RequiredArgsConstructor
public class UserLoggedOutListener {

    private final ProcessedEvents processedEvents;
    private final LoginSessionSockets sockets;
    private final JsonMapper jsonMapper;

    @KafkaListener(topics = "user-logged-out")
    @Transactional
    public void on(ConsumerRecord<String, String> record) {
        String sessionId = parse(record.value());
        if (processedEvents.firstTime(record)) {
            // TODO(결정필요): Valkey가 답하지 않으면 재시도 뒤 DLT로 보내고, 그 연결은 앱이 끊을 때까지 남는다. 명세에 없다
            sockets.end(sessionId);
        }
    }

    private String parse(String body) {
        try {
            UserLoggedOutEvent event = jsonMapper.readValue(body, UserLoggedOutEvent.class);
            if (event != null && StringUtils.hasText(event.sessionId())) {
                return event.sessionId();
            }
        } catch (JacksonException e) {
            // 아래에서 다시 시도하지 않는 예외로 알린다
        }
        throw new IllegalArgumentException("user-logged-out 본문을 읽을 수 없다");
    }
}
