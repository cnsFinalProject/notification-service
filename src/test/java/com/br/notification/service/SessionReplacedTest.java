package com.br.notification.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;

/** 다른 기기에서 로그인하면 이전 기기의 웹소켓만 끊기고 본인에게 한 번 알리는지 본다(F-NTF-05). */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = "br.screen-signal.enabled=true")
@Import(TestcontainersConfiguration.class)
class SessionReplacedTest {

    private static final Instant SENT_AT = Instant.parse("2026-12-30T03:00:00Z");

    @LocalServerPort
    private int port;
    @Autowired
    private SessionReplacedListener listener;
    @Autowired
    private NotificationRepository notifications;
    @Autowired
    private KakaoSendRepository sends;
    @Autowired
    private ProcessedEventRepository processed;
    @MockitoSpyBean
    private StringRedisTemplate redis;
    @Autowired
    private KafkaTemplate<String, String> kafka;
    @MockitoSpyBean
    private KakaoSendService kakao;

    private final String oldSession = UUID.randomUUID().toString();

    @BeforeEach
    @AfterEach
    void clear() {
        sends.deleteAll();
        notifications.deleteAll();
        processed.deleteAll();
        redis.delete(SignalListener.WITHDRAWN_KEY + 2);
        doThrow(new IllegalStateException("Valkey 멈춤")).when(redis).opsForHash(); // 30초 확인이 대신 끊지 않게 한다
    }

    @Test
    void 카프카로_온_이벤트는_이전_기기만_끊고_알림을_남긴다() throws Exception {
        CompletableFuture<CloseStatus> closed = new CompletableFuture<>();
        TestSocket.connect(port, oldSession, closed);
        try (WebSocketSession newDevice = TestSocket.connect(port, UUID.randomUUID().toString(), new CompletableFuture<>())) {
            ProducerRecord<String, String> message = new ProducerRecord<>("session-replaced", "2", body(oldSession));
            message.headers().add(EventHeaders.EVENT_ID, UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
            kafka.send(message);

            assertThat(closed.get(30, TimeUnit.SECONDS)).isEqualTo(CloseStatus.POLICY_VIOLATION);
            Thread.sleep(Duration.ofSeconds(3)); // 다음 확인까지 지나도 남아 있어야 한다
            assertThat(newDevice.isOpen()).isTrue();
        }
        assertThat(notifications.count()).isEqualTo(1);
    }

    @Test
    void 알림함에_탭과_분류_없이_한_건만_남기고_같은_이벤트가_또_와도_늘지_않는다() {
        String eventId = UUID.randomUUID().toString();

        listener.on(record(eventId, body(oldSession)));
        listener.on(record(eventId, body(oldSession)));
        listener.on(record(eventId, "깨진 본문")); // 이미 처리했으면 본문을 읽지 않는다

        assertThat(notifications.findAll())
                .extracting(Notification::getMemberId, Notification::getType, Notification::getTab,
                        Notification::getCategory, Notification::getContractId, Notification::getTitle,
                        Notification::getBody, Notification::getEventId)
                .containsExactly(tuple(2L, "SESSION_REPLACED", null, null, null, "다른 휴대폰에서 로그인됨",
                        "내가 아니라면 앱에서\n비밀번호를 바꿔 주세요.", eventId));
        assertThat(sends.count()).isEqualTo(1);
        // 받은 시각이 아니라 메시지가 만들어진 시각으로 맡긴다
        verify(kakao).request(any(), eq(KakaoTemplate.SESSION_REPLACED), eq(null), eq(SENT_AT));
    }

    @Test
    void 탈퇴한_회원은_연결만_끊고_알림은_남기지_않는다() throws Exception {
        redis.opsForValue().set(SignalListener.WITHDRAWN_KEY + 2, "1", Duration.ofMinutes(1));
        CompletableFuture<CloseStatus> closed = new CompletableFuture<>();
        TestSocket.connect(port, oldSession, closed);

        listener.on(record(UUID.randomUUID().toString(), body(oldSession)));

        assertThat(closed.get(10, TimeUnit.SECONDS)).isEqualTo(CloseStatus.POLICY_VIOLATION);
        assertThat(notifications.count()).isZero();
        assertThat(sends.count()).isZero();
    }

    @Test
    void 잘못된_본문은_다시_시도하지_않는_예외로_알리고_아무것도_남기지_않는다() {
        for (String body : new String[] {"깨진 본문", "{}", "null", "{\"userId\":2}", "{\"oldSessionId\":\"a\"}"}) {
            assertThatThrownBy(() -> listener.on(record(UUID.randomUUID().toString(), body))).as(body)
                    .isInstanceOf(IllegalArgumentException.class);
        }

        assertThat(notifications.count()).isZero();
        assertThat(processed.count()).isZero();
    }

    private static String body(String oldSession) {
        return "{\"userId\":2,\"oldDeviceId\":\"old\",\"oldSessionId\":\"%s\",\"newDeviceId\":\"new\"}"
                .formatted(oldSession);
    }

    private static ConsumerRecord<String, String> record(String eventId, String body) {
        RecordHeaders headers = new RecordHeaders();
        headers.add(EventHeaders.EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8));
        return new ConsumerRecord<>("session-replaced", 0, 0, SENT_AT.toEpochMilli(), TimestampType.CREATE_TIME, 0, 0,
                "2", body, headers, Optional.empty());
    }
}
