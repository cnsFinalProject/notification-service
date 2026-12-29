package com.br.notification.service;

import com.br.common.event.ProcessedEvents;
import com.br.notification.dto.PinLockedEvent;
import com.br.notification.entity.Notification;
import com.br.notification.repository.NotificationRepository;
import java.time.Instant;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * PIN이 잠겼다는 이벤트(EVT-14 pin-locked)를 받아 본인의 알림함에 저장하고 카카오톡 발송에 맡긴다(F-NTF-09).
 * 약속과 상관없는 알림이라 탭과 분류를 비운다. 저장 방식과 잘못된 본문 처리는 SignalListener와 같다.
 */
@Component
@RequiredArgsConstructor
public class PinLockedListener {

    private static final KakaoTemplate TEMPLATE = KakaoTemplate.PIN_LOCKED;

    private final ProcessedEvents processedEvents;
    private final NotificationRepository notifications;
    private final KakaoSendService kakaoSendService;
    private final StringRedisTemplate redis;
    private final JsonMapper jsonMapper;

    @KafkaListener(topics = "pin-locked")
    @Transactional
    public void on(ConsumerRecord<String, String> record) {
        String eventId = SignalListener.eventIdOf(record);
        long memberId = parse(record.value());
        if (!processedEvents.firstTime(record)
                || Boolean.TRUE.equals(redis.hasKey(SignalListener.WITHDRAWN_KEY + memberId))) {
            return;
        }
        Notification saved = notifications.save(Notification.builder().memberId(memberId).type(TEMPLATE.type())
                .title(TEMPLATE.title(null)).body(TEMPLATE.body(null)).eventId(eventId).build());
        kakaoSendService.request(saved, TEMPLATE, null, Instant.ofEpochMilli(record.timestamp()));
    }

    private long parse(String body) {
        try {
            PinLockedEvent event = jsonMapper.readValue(body, PinLockedEvent.class);
            if (event != null && event.userId() != null) {
                return event.userId();
            }
        } catch (JacksonException e) {
            // 아래에서 다시 시도하지 않는 예외로 알린다
        }
        throw new IllegalArgumentException("pin-locked 본문을 읽을 수 없다");
    }
}
