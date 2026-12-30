package com.br.notification.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;

import com.br.common.event.EventHeaders;
import com.br.common.event.ProcessedEventRepository;
import com.br.notification.TestcontainersConfiguration;
import com.br.notification.repository.NotificationRepository;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;

/** 로그아웃 이벤트를 받으면 그 세션의 웹소켓만 끊기는지 실제 연결로 본다. */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = "br.screen-signal.enabled=true")
@Import(TestcontainersConfiguration.class)
class UserLoggedOutTest {

    @LocalServerPort
    private int port;
    @Autowired
    private UserLoggedOutListener listener;
    @Autowired
    private LoginSessionSockets sockets;
    @Autowired
    private ProcessedEventRepository processed;
    @Autowired
    private NotificationRepository notifications;
    @Autowired
    private KafkaTemplate<String, String> kafka;
    @Autowired
    private ConsumerFactory<?, ?> consumers;
    @MockitoSpyBean
    private StringRedisTemplate redis;

    private final String loggedOut = UUID.randomUUID().toString();
    private final String other = UUID.randomUUID().toString();

    @BeforeEach
    void clear() {
        notifications.deleteAll();
        processed.deleteAll();
        loginIs(other);
    }

    @Test
    void 로그아웃_소식이_사라져도_지금_로그인이_아닌_연결은_끊는다() throws Exception {
        CompletableFuture<CloseStatus> old = new CompletableFuture<>();
        CompletableFuture<CloseStatus> now = new CompletableFuture<>();
        connect(loggedOut, old);
        WebSocketSession stays = connect(other, now);

        sockets.closeNotLoggedIn(); // 다른 휴대폰에서 로그인해 번호가 바뀐 경우
        assertThat(old.get(10, TimeUnit.SECONDS)).isEqualTo(CloseStatus.POLICY_VIOLATION);
        Thread.sleep(Duration.ofSeconds(1));
        assertThat(stays.isOpen()).isTrue();

        redis.delete("session:2"); // 로그아웃, 탈퇴, 로그인 만료
        sockets.closeNotLoggedIn();
        assertThat(now.get(10, TimeUnit.SECONDS)).isEqualTo(CloseStatus.POLICY_VIOLATION);
    }

    @Test
    void 로그인을_확인하지_못하면_연결을_둔다() throws Exception {
        CompletableFuture<CloseStatus> closed = new CompletableFuture<>();
        loginCannotBeRead();
        try (WebSocketSession socket = connect(loggedOut, closed)) {
            assertThatCode(sockets::closeNotLoggedIn).doesNotThrowAnyException();
            Thread.sleep(Duration.ofSeconds(1));
            assertThat(socket.isOpen()).isTrue();

            reset(redis);
            sockets.closeNotLoggedIn();
            assertThat(closed.get(10, TimeUnit.SECONDS)).isEqualTo(CloseStatus.POLICY_VIOLATION);
        }
    }

    /** Valkey가 멈춰 로그아웃을 적지 못한 경우. DLT의 이벤트를 다시 처리하지 않아도 복구 뒤에 끊겨야 한다. */
    @Test
    void 로그아웃이_DLT로_가도_Valkey가_복구되면_옛_연결만_끊는다() throws Exception {
        CompletableFuture<CloseStatus> old = new CompletableFuture<>();
        loginIs(loggedOut);
        WebSocketSession oldSocket = connect(loggedOut, old);
        doThrow(new IllegalStateException("Valkey 멈춤")).when(redis).opsForValue();
        loginCannotBeRead();

        String eventId = UUID.randomUUID().toString();
        ProducerRecord<String, String> message = new ProducerRecord<>("user-logged-out", "2", body(loggedOut));
        message.headers().add(EventHeaders.EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8));
        kafka.send(message);
        assertThat(arrivedAtDlt(eventId)).isTrue();
        assertThat(oldSocket.isOpen()).isTrue();

        reset(redis);
        assertThat(redis.hasKey("{noti:session-ended}:" + loggedOut)).isFalse();
        loginIs(other);
        try (WebSocketSession stays = connect(other, new CompletableFuture<>())) {
            sockets.closeNotLoggedIn();
            assertThat(old.get(10, TimeUnit.SECONDS)).isEqualTo(CloseStatus.POLICY_VIOLATION);
            Thread.sleep(Duration.ofSeconds(3));
            assertThat(stays.isOpen()).isTrue();
        }
    }

    @Test
    void 카프카로_온_로그아웃은_그_세션의_연결만_모두_끊고_알림은_남기지_않는다() throws Exception {
        CompletableFuture<CloseStatus> closed = new CompletableFuture<>();
        CompletableFuture<CloseStatus> closedToo = new CompletableFuture<>();
        loginCannotBeRead(); // 30초 확인이 대신 끊지 않게 한다
        connect(loggedOut, closed);
        connect(loggedOut, closedToo);
        try (WebSocketSession stays = connect(other, new CompletableFuture<>())) {
            ProducerRecord<String, String> message = new ProducerRecord<>("user-logged-out", "2", body(loggedOut));
            message.headers().add(EventHeaders.EVENT_ID, UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
            kafka.send(message);

            assertThat(closed.get(30, TimeUnit.SECONDS)).isEqualTo(CloseStatus.POLICY_VIOLATION);
            assertThat(closedToo.get(10, TimeUnit.SECONDS)).isEqualTo(CloseStatus.POLICY_VIOLATION);
            Thread.sleep(Duration.ofSeconds(3)); // 다음 확인까지 지나도 남아 있어야 한다
            assertThat(stays.isOpen()).isTrue();
        }
        assertThat(notifications.count()).isZero();
    }

    /** gateway 확인을 지난 직후 로그아웃하면 이벤트가 연결보다 먼저 처리될 수 있다. */
    @Test
    void 로그아웃이_먼저_처리된_뒤_열린_연결도_끊는다() throws Exception {
        loginCannotBeRead(); // 30초 확인이 대신 끊지 않게 한다
        listener.on(record(body(loggedOut)));

        CompletableFuture<CloseStatus> closed = new CompletableFuture<>();
        connect(loggedOut, closed);

        assertThat(closed.get(10, TimeUnit.SECONDS)).isEqualTo(CloseStatus.POLICY_VIOLATION);
    }

    @Test
    void 세션_번호가_없는_연결은_거절한다() {
        assertThatThrownBy(() -> connect(null, new CompletableFuture<>())).hasMessageContaining("401");
    }

    @Test
    void 잘못된_본문은_다시_시도하지_않는_예외로_알린다() {
        for (String body : new String[] {"깨진 본문", "{}", "null", "{\"userId\":2,\"sessionId\":\" \"}"}) {
            assertThatThrownBy(() -> listener.on(record(body))).as(body).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(processed.count()).isZero();
    }

    @Test
    void 이미_처리한_이벤트가_또_오면_본문이_깨져도_예외_없이_넘긴다() {
        String eventId = UUID.randomUUID().toString();
        String endedKey = "{noti:session-ended}:" + loggedOut;
        listener.on(record(eventId, body(loggedOut)));
        assertThat(redis.delete(endedKey)).isTrue(); // 또 적는지 보려고 지운다

        for (String body : new String[] {body(loggedOut), "깨진 본문"}) {
            assertThatCode(() -> listener.on(record(eventId, body))).as(body).doesNotThrowAnyException();
        }

        assertThat(redis.hasKey(endedKey)).isFalse();
        assertThat(processed.count()).isEqualTo(1);
    }

    @Test
    void Valkey에_적지_못하면_처리했다고_남기지_않아_다시_시도한다() {
        ValueOperations<String, String> broken = mock();
        doThrow(new IllegalStateException("Valkey 멈춤")).when(broken).set(anyString(), anyString(), any(Duration.class));
        doReturn(broken).when(redis).opsForValue();

        assertThatThrownBy(() -> listener.on(record(body(loggedOut)))).isInstanceOf(IllegalStateException.class);

        assertThat(processed.count()).isZero();
    }

    @Test
    void Valkey를_읽지_못해도_연결을_두고_다시_읽히면_끊는다() throws Exception {
        CompletableFuture<CloseStatus> closed = new CompletableFuture<>();
        loginIs(loggedOut);
        WebSocketSession socket = connect(loggedOut, closed);
        ValueOperations<String, String> broken = mock();
        doThrow(new IllegalStateException("Valkey 멈춤")).when(broken).multiGet(any());
        doReturn(broken).when(redis).opsForValue();

        assertThatCode(sockets::closeEnded).doesNotThrowAnyException();
        assertThat(socket.isOpen()).isTrue();

        reset(redis);
        listener.on(record(body(loggedOut)));
        assertThat(closed.get(10, TimeUnit.SECONDS)).isEqualTo(CloseStatus.POLICY_VIOLATION);
    }

    private boolean arrivedAtDlt(String eventId) {
        Properties fromStart = new Properties();
        fromStart.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        fromStart.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, "1000"); // 토픽이 나중에 생겨도 바로 찾는다
        try (Consumer<?, ?> dlt = consumers.createConsumer("dlt-" + eventId, null, null, fromStart)) {
            dlt.subscribe(List.of("user-logged-out.DLT"));
            long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (System.nanoTime() < until) {
                for (ConsumerRecord<?, ?> record : dlt.poll(Duration.ofSeconds(1))) {
                    if (eventId.equals(new String(record.headers().lastHeader(EventHeaders.EVENT_ID).value(),
                            StandardCharsets.UTF_8))) {
                        return true;
                    }
                }
            }
            return false;
        }
    }

    /** user-service가 로그인할 때 적는 값. */
    private void loginIs(String sessionId) {
        redis.opsForHash().put("session:2", "sid", sessionId);
    }

    private void loginCannotBeRead() {
        doThrow(new IllegalStateException("Valkey 멈춤")).when(redis).opsForHash();
    }

    private static String body(String sessionId) {
        return "{\"userId\":2,\"deviceId\":\"device\",\"sessionId\":\"%s\"}".formatted(sessionId);
    }

    private static ConsumerRecord<String, String> record(String body) {
        return record(UUID.randomUUID().toString(), body);
    }

    private static ConsumerRecord<String, String> record(String eventId, String body) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("user-logged-out", 0, 0, "2", body);
        record.headers().add(EventHeaders.EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8));
        return record;
    }

    private WebSocketSession connect(String sessionId, CompletableFuture<CloseStatus> closed) throws Exception {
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
