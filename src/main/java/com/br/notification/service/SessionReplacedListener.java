package com.br.notification.service;

import com.br.common.event.ProcessedEvents;
import com.br.notification.dto.SessionReplacedEvent;
import com.br.notification.entity.Notification;
import com.br.notification.repository.NotificationRepository;
import java.time.Instant;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * 다른 기기에서 로그인했다는 이벤트(EVT-12 session-replaced)를 받아 이전 기기의 웹소켓을 끊게 하고,
 * 본인의 알림함과 카카오톡으로 알린다(F-NTF-05). 이전 세션만 끊으므로 이벤트가 늦게 와도 새 기기의 연결은 남는다.
 */
@Component
@RequiredArgsConstructor
public class SessionReplacedListener {

    private static final KakaoTemplate TEMPLATE = KakaoTemplate.SESSION_REPLACED;

    private final ProcessedEvents processedEvents;
    private final LoginSessionSockets sockets;
    private final NotificationRepository notifications;
    private final KakaoSendService kakaoSendService;
    private final StringRedisTemplate redis;
    private final JsonMapper jsonMapper;

    @KafkaListener(topics = "session-replaced")
    @Transactional
    public void on(ConsumerRecord<String, String> record) {
        String eventId = SignalListener.eventIdOf(record);
        if (!processedEvents.firstTime(record)) {
            return;
        }
        SessionReplacedEvent event = parse(record.value());
        sockets.end(event.oldSessionId());
        if (Boolean.TRUE.equals(redis.hasKey(SignalListener.WITHDRAWN_KEY + event.userId()))) {
            return;
        }
        Notification saved = notifications.save(Notification.builder().memberId(event.userId()).type(TEMPLATE.type())
                .title(TEMPLATE.title(null)).body(TEMPLATE.body(null)).eventId(eventId).build());
        kakaoSendService.request(saved, TEMPLATE, null, Instant.ofEpochMilli(record.timestamp()));
    }

    private SessionReplacedEvent parse(String body) {
        try {
            SessionReplacedEvent event = jsonMapper.readValue(body, SessionReplacedEvent.class);
            if (event != null && event.userId() != null && StringUtils.hasText(event.oldSessionId())) {
                return event;
            }
        } catch (JacksonException e) {
            // 아래에서 다시 시도하지 않는 예외로 알린다
        }
        throw new IllegalArgumentException("session-replaced 본문을 읽을 수 없다");
    }
}
