package com.br.notification.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;

import com.br.common.event.EventHeaders;
import com.br.common.event.ProcessedEventRepository;
import com.br.notification.TestcontainersConfiguration;
import com.br.notification.entity.Notification;
import com.br.notification.repository.KakaoSendRepository;
import com.br.notification.repository.NotificationRepository;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/** PIN 잠금 이벤트를 받아 본인에게만 한 건 남는지 실제 MariaDB · Valkey · Kafka로 본다. */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class PinLockedListenerTest {

    private static final Instant SENT_AT = Instant.parse("2026-12-28T03:00:00Z");

    @Autowired
    private PinLockedListener listener;
    @Autowired
    private NotificationRepository notifications;
    @Autowired
    private KakaoSendRepository sends;
    @Autowired
    private ProcessedEventRepository processed;
    @Autowired
    private StringRedisTemplate redis;
    @Autowired
    private KafkaTemplate<String, String> kafka;
    @MockitoSpyBean
    private KakaoSendService kakao;

    @BeforeEach
    void clear() {
        sends.deleteAll();
        notifications.deleteAll();
        processed.deleteAll();
        redis.delete(SignalListener.WITHDRAWN_KEY + 2);
    }

    @Test
    void 본인의_알림함에_탭과_분류_없이_한_건만_남기고_같은_이벤트가_또_와도_늘지_않는다() {
        String eventId = UUID.randomUUID().toString();

        listener.on(record(eventId, "{\"userId\":2,\"새필드\":1}"));
        listener.on(record(eventId, "{\"userId\":2,\"새필드\":1}"));

        assertThat(notifications.findAll())
                .extracting(Notification::getMemberId, Notification::getType, Notification::getTab,
                        Notification::getCategory, Notification::getContractId, Notification::getTitle,
                        Notification::getBody, Notification::getEventId)
                .containsExactly(tuple(2L, "PIN_LOCKED", null, null, null, "5회 오류로 PIN이 잠겼어요",
                        "앱에서 확인해 주세요.", eventId));
        assertThat(sends.count()).isEqualTo(1);
        // 받은 시각이 아니라 메시지가 만들어진 시각으로 맡긴다
        verify(kakao).request(any(), eq(KakaoTemplate.PIN_LOCKED), eq(null), eq(SENT_AT));
    }

    @Test
    void 탈퇴한_회원에게는_저장하지_않는다() {
        redis.opsForValue().set(SignalListener.WITHDRAWN_KEY + 2, "1", Duration.ofMinutes(1));

        listener.on(record(UUID.randomUUID().toString(), "{\"userId\":2}"));

        assertThat(notifications.count()).isZero();
        assertThat(sends.count()).isZero();
    }

    @Test
    void 잘못된_본문은_다시_시도하지_않는_예외로_알리고_아무것도_남기지_않는다() {
        for (String body : new String[] {"깨진 본문", "{}", "null", "{\"userId\":null}"}) {
            assertThatThrownBy(() -> listener.on(record(UUID.randomUUID().toString(), body))).as(body)
                    .isInstanceOf(IllegalArgumentException.class);
        }

        assertThat(notifications.count()).isZero();
        assertThat(processed.count()).isZero();
    }

    @Test
    void 카프카_pin_locked_토픽으로_온_이벤트를_저장한다() {
        String eventId = UUID.randomUUID().toString();
        ProducerRecord<String, String> message = new ProducerRecord<>("pin-locked", "2", "{\"userId\":2}");
        message.headers().add(EventHeaders.EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8));
        kafka.send(message);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(notifications.findAll())
                .extracting(Notification::getEventId, Notification::getType)
                .containsExactly(tuple(eventId, "PIN_LOCKED")));
    }

    private static ConsumerRecord<String, String> record(String eventId, String body) {
        RecordHeaders headers = new RecordHeaders();
        headers.add(EventHeaders.EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8));
        return new ConsumerRecord<>("pin-locked", 0, 0, SENT_AT.toEpochMilli(), TimestampType.CREATE_TIME, 0, 0, "2",
                body, headers, Optional.empty());
    }
}
