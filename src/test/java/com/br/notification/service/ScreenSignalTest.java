package com.br.notification.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;

import com.br.common.event.EventHeaders;
import com.br.notification.TestcontainersConfiguration;
import com.br.notification.repository.KakaoSendRepository;
import com.br.notification.repository.NotificationRepository;
import java.lang.reflect.Type;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.connection.RedisServerCommands;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.types.RedisClientInfo;
import org.springframework.messaging.converter.StringMessageConverter;
import org.springframework.messaging.simp.stomp.StompFrameHandler;
import org.springframework.messaging.simp.stomp.StompHeaders;
import org.springframework.messaging.simp.stomp.StompSession;
import org.springframework.messaging.simp.stomp.StompSessionHandlerAdapter;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.annotation.DirtiesContext.ClassMode;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import org.springframework.web.socket.messaging.WebSocketStompClient;

/** 실제로 웹소켓을 연결해, 소식을 받은 뒤 누구 화면에 무엇이 가는지 본다(F-NTF-08-5). */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = "br.screen-signal.enabled=true")
@Import(TestcontainersConfiguration.class)
@DirtiesContext(classMode = ClassMode.BEFORE_CLASS) // 다른 시험이 쓰던 서버는 멈췄다 켜지며 신호 구독이 끊겨 있을 수 있다
class ScreenSignalTest {

    private static final String SIGNALS = "/user/queue/signals";

    @LocalServerPort
    private int port;
    @Autowired
    private SignalListener listener;
    @Autowired
    private NotificationRepository notifications;
    @Autowired
    private KakaoSendRepository sends;
    @MockitoSpyBean
    private StringRedisTemplate redis;
    @MockitoSpyBean
    private KakaoSendService kakao;

    private final ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
    private final List<StompSession> sessions = new ArrayList<>();

    @BeforeEach
    void clear() {
        scheduler.initialize();
        sends.deleteAll();
        notifications.deleteAll();
    }

    @AfterEach
    void disconnect() {
        sessions.stream().filter(StompSession::isConnected).forEach(StompSession::disconnect);
        scheduler.shutdown();
    }

    @Test
    void 받을_사람의_화면에만_세_값만_보낸다() throws Exception {
        BlockingQueue<String> lender = screenOf("1");
        BlockingQueue<String> borrower = screenOf("2");
        BlockingQueue<String> borrowerOtherScreen = screenOf("2");
        BlockingQueue<String> stranger = screenOf("3");

        receive("{\"type\":\"PEER_SIGNED\",\"contractId\":7,\"version\":4,\"actorNameMasked\":\"김*수\",\"targetUserIds\":[2],"
                + "\"lenderUserId\":1,\"borrowerUserId\":2,\"inPerson\":false}");

        String expected = "{\"type\":\"PEER_SIGNED\",\"contractId\":7,\"version\":4}";
        assertThat(next(borrower)).isEqualTo(expected);
        assertThat(next(borrowerOtherScreen)).isEqualTo(expected);
        assertNothing(borrower, borrowerOtherScreen, lender, stranger);
    }

    @Test
    void trade가_보낸_소식의_빈_version은_null_그대로_보낸다() throws Exception {
        BlockingQueue<String> screen = screenOf("2");

        receive("{\"type\":\"REPAID\",\"contractId\":7,\"version\":null,\"senderUserId\":2,\"targetUserIds\":[1,2]}");

        assertThat(next(screen)).isEqualTo("{\"type\":\"REPAID\",\"contractId\":7,\"version\":null}");
    }

    @ParameterizedTest
    @CsvSource({"CONNECT_JOINED, null", "AGREED, null", "DOCUMENT_READY, null", "OFFER_SENT, true", "DUE_ALERT, null",
            "OVERDUE, null"})
    void 알림함에_남기지_않는_소식도_화면은_바꾼다(String type, String inPerson) throws Exception {
        BlockingQueue<String> screen = screenOf("2");

        receive("{\"type\":\"%s\",\"contractId\":7,\"version\":1,\"targetUserIds\":[2],\"inPerson\":%s}".formatted(type, inPerson));

        assertThat(next(screen)).contains(type);
        assertThat(notifications.count()).isZero();
    }

    @Test
    void 도우미_소식과_모르는_소식은_화면을_바꾸지_않는다() throws Exception {
        BlockingQueue<String> screen = screenOf("2");

        for (String type : List.of("ASSISTANT_SHORTFALL", "ASSISTANT_DRAFT_READY", "ASSISTANT_DRAFT_FAILED",
                "ASSISTANT_QUESTION", "NEW_TYPE")) {
            receive("{\"type\":\"%s\",\"targetUserIds\":[2]}".formatted(type));
        }

        assertNothing(screen);
    }

    @Test
    void 화면_신호를_못_보내도_알림함과_카카오톡은_남는다() {
        doThrow(new IllegalStateException("Valkey 멈춤")).when(redis).convertAndSend(anyString(), any());

        receive(concluded());

        assertThat(notifications.count()).isEqualTo(1);
        assertThat(sends.count()).isEqualTo(1);
    }

    @Test
    void 알림함_저장에_실패해도_화면은_바꾼다() throws Exception {
        BlockingQueue<String> screen = screenOf("2");
        doThrow(new IllegalStateException("저장 실패")).when(kakao).request(any(), any(), any(), any());

        assertThatThrownBy(() -> receive(concluded())).isInstanceOf(IllegalStateException.class);

        assertThat(next(screen)).contains("CONCLUDED");
        assertThat(notifications.count()).isZero();
    }

    /** 다른 서버가 Valkey에 띄운 것과 같은 모양의 글을 직접 넣어, 소식을 받지 않은 서버도 자기 연결로 전달하는지 본다. */
    @Test
    void 다른_서버가_받은_소식도_이_서버에_연결된_화면으로_보낸다() throws Exception {
        BlockingQueue<String> screen = screenOf("2");

        redis.convertAndSend(ScreenSignalService.CHANNEL,
                "{\"memberIds\":[1,2],\"signal\":{\"type\":\"CONCLUDED\",\"contractId\":7,\"version\":1}}");

        assertThat(next(screen)).isEqualTo("{\"type\":\"CONCLUDED\",\"contractId\":7,\"version\":1}");
    }

    @Test
    void Valkey_구독이_끊겨도_다시_이어진다() throws Exception {
        BlockingQueue<String> screen = screenOf("2");

        // 구독 중인 연결만 끊는다(flags의 P)
        redis.execute((RedisCallback<Void>) connection -> {
            RedisServerCommands server = connection.serverCommands();
            List<RedisClientInfo> subscribers = server.getClientList().stream()
                    .filter(client -> client.getFlags().contains("P")).toList();
            assertThat(subscribers).isNotEmpty();
            subscribers.forEach(client -> server.killClient(client.getAddressPort().split(":")[0],
                    Integer.parseInt(client.getAddressPort().split(":")[1])));
            return null;
        });

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            receive(concluded());
            assertThat(screen.poll(500, TimeUnit.MILLISECONDS)).contains("CONCLUDED");
        });
    }

    @Test
    void 회원으로_확인되지_않은_연결은_거절한다() {
        assertThatThrownBy(() -> connect(null, "USER", new CompletableFuture<>())).hasMessageContaining("401");
        assertThatThrownBy(() -> connect("2", "ADMIN", new CompletableFuture<>())).hasMessageContaining("401");
        assertThatThrownBy(() -> connect("2", null, new CompletableFuture<>())).hasMessageContaining("401");
    }

    @ParameterizedTest
    @ValueSource(strings = {"/queue/signals", "/user/1/queue/signals", "/queue/**", "/user/queue/other"})
    void 내_신호가_아닌_주소를_구독하면_끊는다(String destination) throws Exception {
        CompletableFuture<Throwable> closed = new CompletableFuture<>();
        connect("2", "USER", closed).subscribe(destination, new Collector(new LinkedBlockingQueue<>()));

        assertThat(closed.get(10, TimeUnit.SECONDS)).isNotNull();
    }

    @Test
    void 앱은_신호를_보낼_수_없다() throws Exception {
        BlockingQueue<String> victim = screenOf("1");
        CompletableFuture<Throwable> closed = new CompletableFuture<>();
        connect("2", "USER", closed).send("/user/1/queue/signals", "{\"type\":\"CONCLUDED\"}");

        assertThat(closed.get(10, TimeUnit.SECONDS)).isNotNull();
        assertNothing(victim);
    }

    /** 시험 도구(StompSession)는 정해진 명령만 보내므로 글자를 직접 보낸다. */
    @ParameterizedTest
    @ValueSource(strings = {"MESSAGE", "SEND"})
    void 앱이_만든_신호는_다른_화면에_가지_않는다(String command) throws Exception {
        BlockingQueue<String> victim = screenOf("1");
        WebSocketHttpHeaders headers = new WebSocketHttpHeaders();
        headers.set("X-User-Id", "2");
        headers.set("X-User-Role", "USER");
        headers.set("X-Session-Id", "attacker");
        redis.opsForHash().put("session:2", "sid", "attacker");
        headers.setSecWebSocketProtocol("v12.stomp");
        try (WebSocketSession attacker = new StandardWebSocketClient().execute(new TextWebSocketHandler(), headers,
                URI.create("ws://localhost:" + port + "/ws")).get(10, TimeUnit.SECONDS)) {
            attacker.sendMessage(new TextMessage("CONNECT\naccept-version:1.2\nhost:localhost\n\n\0"));
            Thread.sleep(500);
            for (String to : List.of("/user/1/queue/signals", "/queue/signals")) {
                if (attacker.isOpen()) {
                    attacker.sendMessage(new TextMessage(command + "\ndestination:" + to
                            + "\nsubscription:0\nmessage-id:1\ncontent-type:application/json\n\n{\"type\":\"FAKE\"}\0"));
                }
            }
            assertNothing(victim);
        }
    }

    @Test
    void 받을_사람이_잘못된_소식은_화면으로도_보내지_않는다() throws Exception {
        BlockingQueue<String> stranger = screenOf("3");

        assertThatThrownBy(() -> receive(concluded().replace("\"targetUserIds\":[2]", "\"targetUserIds\":[2,3]")))
                .isInstanceOf(IllegalArgumentException.class);

        assertNothing(stranger);
    }

    private static String concluded() {
        return "{\"type\":\"CONCLUDED\",\"contractId\":7,\"version\":1,\"targetUserIds\":[2],\"lenderUserId\":1,\"borrowerUserId\":2}";
    }

    private void receive(String body) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("signal", 0, 0, "7", body);
        record.headers().add(EventHeaders.EVENT_ID, UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        listener.on(record);
    }

    /** 구독이 서버에 닿았는지 알려 주지 않으므로, 시험 신호가 돌아올 때까지 보내 본다. */
    private BlockingQueue<String> screenOf(String memberId) throws Exception {
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        connect(memberId, "USER", new CompletableFuture<>()).subscribe(SIGNALS, new Collector(received));
        String ready = null;
        for (int i = 0; i < 50 && ready == null; i++) {
            redis.convertAndSend(ScreenSignalService.CHANNEL,
                    "{\"memberIds\":[%s],\"signal\":{\"type\":\"PING\"}}".formatted(memberId));
            ready = received.poll(200, TimeUnit.MILLISECONDS);
        }
        assertThat(ready).contains("PING");
        return received;
    }

    private StompSession connect(String memberId, String role, CompletableFuture<Throwable> closed) throws Exception {
        WebSocketStompClient client = new WebSocketStompClient(new StandardWebSocketClient());
        client.setMessageConverter(new AnyTextConverter());
        client.setTaskScheduler(scheduler);
        WebSocketHttpHeaders headers = new WebSocketHttpHeaders();
        // 앱은 gateway 주소를 Origin으로 붙인다
        headers.setOrigin("https://gateway.example.com");
        headers.set("X-Session-Id", "session-" + memberId);
        if (memberId != null) {
            headers.set("X-User-Id", memberId);
            redis.opsForHash().put("session:" + memberId, "sid", "session-" + memberId);
        }
        if (role != null) {
            headers.set("X-User-Role", role);
        }
        StompSession session = client.connectAsync("ws://localhost:" + port + "/ws", headers, new StompSessionHandlerAdapter() {
            @Override
            public void handleTransportError(StompSession session, Throwable exception) {
                closed.complete(exception);
            }
        }).get(10, TimeUnit.SECONDS);
        sessions.add(session);
        return session;
    }

    /** 다른 시험의 준비 신호(PING)는 건너뛴다. */
    private static String next(BlockingQueue<String> screen) throws InterruptedException {
        String body = screen.poll(10, TimeUnit.SECONDS);
        while (body != null && body.contains("PING")) {
            body = screen.poll(10, TimeUnit.SECONDS);
        }
        return body;
    }

    @SafeVarargs
    private static void assertNothing(BlockingQueue<String>... screens) throws InterruptedException {
        Thread.sleep(1000);
        for (BlockingQueue<String> screen : screens) {
            assertThat(screen).allMatch(body -> body.contains("PING"));
        }
    }

    private record Collector(BlockingQueue<String> received) implements StompFrameHandler {

        @Override
        public Type getPayloadType(StompHeaders headers) {
            return String.class;
        }

        @Override
        public void handleFrame(StompHeaders headers, Object payload) {
            received.add((String) payload);
        }
    }

    /** 본문을 JSON 글자 그대로 본다. */
    private static class AnyTextConverter extends StringMessageConverter {

        @Override
        protected boolean supportsMimeType(org.springframework.messaging.MessageHeaders headers) {
            return true;
        }
    }
}
