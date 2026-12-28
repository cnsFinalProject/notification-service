package com.br.notification.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.jsonPath;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withException;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;

import com.br.common.client.InternalApiException;
import com.br.common.client.RemoteErrorCode;
import com.br.notification.TestcontainersConfiguration;
import com.br.notification.client.SensClient;
import com.br.notification.client.UserClient;
import com.br.notification.client.UserPhoneResponse;
import com.br.notification.config.KakaoProperties;
import com.br.notification.entity.KakaoSend;
import com.br.notification.entity.KakaoSendStatus;
import com.br.notification.entity.Notification;
import com.br.notification.repository.KakaoSendRepository;
import com.br.notification.repository.NotificationRepository;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.test.web.client.ResponseCreator;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.RestClient;

/** 가짜 SENS와 실제 MariaDB로 발송 상태가 어떻게 바뀌는지 본다. 실제 카카오톡은 보내지 않는다. */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class KakaoSendServiceTest {

    private static final String PHONE = "01000000001";
    private static final String MESSAGES = "https://sens.test/brandmessage/v2/services/ncp:test:1/messages";
    /** 서울 낮 12시. */
    private static final Instant NOON = Instant.parse("2026-12-28T03:00:00Z");

    @Autowired
    private KakaoSendRepository sends;
    @Autowired
    private NotificationRepository notifications;
    @Autowired
    private TransactionTemplate tx;

    private final UserClient userClient = mock(UserClient.class);
    private final Clock clock = mock(Clock.class);
    private MockRestServiceServer sens;
    private KakaoSendService service;

    @BeforeEach
    void setUp() {
        sends.deleteAll();
        notifications.deleteAll();
        now(NOON);
        given(userClient.getPhone(anyLong())).willReturn(new UserPhoneResponse(PHONE));
        service = service(NOON.minus(Duration.ofDays(1)));
    }

    @Test
    void 접수되고_도착까지_확인하면_성공으로_남는다() {
        sens.expect(requestTo(MESSAGES)).andExpect(method(HttpMethod.POST))
                .andExpect(header("x-ncp-apigw-timestamp", String.valueOf(NOON.toEpochMilli())))
                .andExpect(header("x-ncp-apigw-signature-v2", "+DMXdxkvWrqWLhUuaKuRQqpzHqr2isZ9jlBVIbC5RSs="))
                .andExpect(jsonPath("$.targeting").value("I"))
                .andExpect(jsonPath("$.messages[0].to").value(PHONE))
                .andExpect(jsonPath("$.messages[0].content").value("서명할 차례예요\n이*훈님이 서명했어요."))
                .andExpect(jsonPath("$.messages[0].useSmsFailover").value(false))
                .andExpect(jsonPath("$.messages[0].buttons[0].schemeIos").value("baroborrow://contract/7"))
                .andRespond(accepted());
        sens.expect(requestTo(MESSAGES + "/m-1")).andRespond(json(HttpStatus.OK, "{\"messageStatusName\":\"processing\"}"));
        sens.expect(requestTo(MESSAGES + "/m-1")).andRespond(json(HttpStatus.OK, "{\"messageStatusCode\":\"0000\"}"));
        request(NOON);

        service.sendWaiting();
        service.sendWaiting();
        expect(KakaoSendStatus.ACCEPTED, null, 0);
        service.checkResults();
        expect(KakaoSendStatus.ACCEPTED, null, 0);
        service.checkResults();

        expect(KakaoSendStatus.SUCCEEDED, null, 0);
        assertThat(only().getMessageId()).isEqualTo("m-1");
        assertThat(only().getUpdatedBy()).isEqualTo("SVC:notification-service");
        sens.verify();
    }

    @Test
    void 확실한_실패는_한_번만_다시_보낸다() {
        sens.expect(requestTo(MESSAGES)).andRespond(json(HttpStatus.TOO_MANY_REQUESTS, "{}"));
        sens.expect(requestTo(MESSAGES)).andRespond(json(HttpStatus.ACCEPTED,
                "{\"messages\":[{\"requestStatusCode\":\"E100\"}]}"));
        request(NOON);

        service.sendWaiting();
        service.sendWaiting();
        expect(KakaoSendStatus.FAILED, "HTTP_429", 0);
        now(NOON.plusSeconds(61));
        service.sendWaiting();
        now(NOON.plusSeconds(200));
        service.sendWaiting();

        expect(KakaoSendStatus.FAILED, "SENS_E100", 1);
        sens.verify();
    }

    @Test
    void 연결도_못_했으면_실패로_두고_다시_보낸다() {
        sens.expect(requestTo(MESSAGES)).andRespond(withException(new ConnectException()));
        sens.expect(requestTo(MESSAGES)).andRespond(accepted());
        request(NOON);

        service.sendWaiting();
        expect(KakaoSendStatus.FAILED, "NOT_CONNECTED", 0);
        now(NOON.plusSeconds(61));
        service.sendWaiting();

        expect(KakaoSendStatus.ACCEPTED, null, 1);
    }

    @Test
    void 갔는지_모르면_다시_보내지_않는다() {
        for (ResponseCreator answer : new ResponseCreator[] {
                withException(new SocketTimeoutException()), withException(new IOException()),
                json(HttpStatus.INTERNAL_SERVER_ERROR, "{}"), json(HttpStatus.ACCEPTED, "{}"),
                json(HttpStatus.ACCEPTED, "깨진 답"), json(HttpStatus.ACCEPTED, "{\"messages\":[null]}"),
                json(HttpStatus.ACCEPTED, "{\"messages\":[{\"requestStatusCode\":\"A000\"}]}")}) {
            setUp();
            sens.expect(requestTo(MESSAGES)).andRespond(answer);
            request(NOON);

            service.sendWaiting();
            now(NOON.plusSeconds(61));
            service.sendWaiting();

            assertThat(only().getStatus()).isEqualTo(KakaoSendStatus.UNKNOWN);
            sens.verify();
        }
    }

    @Test
    void 보내는_중에_서버가_꺼진_건은_모름으로_둔다() {
        request(NOON);
        assertThat(claim(only().getId())).isOne();
        assertThat(claim(only().getId())).isZero();

        now(NOON.plus(Duration.ofMinutes(6)));
        service.sendWaiting();

        expect(KakaoSendStatus.UNKNOWN, "NO_RESULT", 0);
    }

    @Test
    void 접수_뒤_도착에_실패해도_한_번만_다시_보내고_수신_확인이_안_되면_보내지_않는다() {
        sens.expect(requestTo(MESSAGES)).andRespond(accepted());
        sens.expect(requestTo(MESSAGES + "/m-1")).andRespond(json(HttpStatus.OK, "{\"messageStatusCode\":\"3006\"}"));
        sens.expect(requestTo(MESSAGES)).andRespond(accepted());
        sens.expect(requestTo(MESSAGES + "/m-1")).andRespond(json(HttpStatus.OK, "{\"messageStatusCode\":\"3005\"}"));
        request(NOON);

        service.sendWaiting();
        service.checkResults();
        expect(KakaoSendStatus.FAILED, "KAKAO_3006", 0);
        now(NOON.plusSeconds(61));
        service.sendWaiting();
        service.checkResults();

        expect(KakaoSendStatus.UNKNOWN, "KAKAO_3005", 1);
        sens.verify();
    }

    @Test
    void 도착_실패를_늦게_알면_그때부터_1분을_기다리고_30분이_넘은_소식은_다시_보내지_않는다() {
        for (int minutes : new int[] {2, 40}) {
            setUp();
            sens.expect(requestTo(MESSAGES)).andRespond(accepted());
            sens.expect(requestTo(MESSAGES + "/m-1")).andRespond(json(HttpStatus.OK, "{\"messageStatusCode\":\"3006\"}"));
            if (minutes == 2) {
                sens.expect(requestTo(MESSAGES)).andRespond(accepted());
            }
            request(NOON);
            service.sendWaiting();
            Instant failedAt = NOON.plus(Duration.ofMinutes(minutes));
            now(failedAt);
            service.checkResults();

            now(failedAt.plusSeconds(59));
            service.sendWaiting();
            expect(KakaoSendStatus.FAILED, "KAKAO_3006", 0);
            now(failedAt.plusSeconds(61));
            service.sendWaiting();

            assertThat(only().getRetryCount()).isEqualTo(minutes == 2 ? 1 : 0);
            sens.verify();
        }
    }

    @Test
    void 실패한_뒤_발송_시작_시각을_바꾸면_그_전_소식은_다시_보내지_않는다() {
        sens.expect(requestTo(MESSAGES)).andRespond(json(HttpStatus.TOO_MANY_REQUESTS, "{}"));
        request(NOON);
        service.sendWaiting();

        service = service(Instant.now().plusSeconds(3600));
        now(NOON.plusSeconds(61));
        service.sendWaiting();

        expect(KakaoSendStatus.FAILED, "HTTP_429", 0);
    }

    @Test
    void 번호를_묻는_사이_저녁_8시가_되면_보내지_않는다() {
        now(Instant.parse("2026-12-28T10:59:59Z"));
        given(userClient.getPhone(anyLong())).willAnswer(call -> {
            now(Instant.parse("2026-12-28T11:00:01Z"));
            return new UserPhoneResponse(PHONE);
        });
        request(NOON);

        service.sendWaiting();

        expect(KakaoSendStatus.SKIPPED, "NIGHT", 0);
        sens.verify();
    }

    @Test
    void 결과는_20건이_넘어도_한_번에_모두_묻는다() {
        for (int i = 1; i <= 21; i++) {
            request(NOON);
        }
        List<Long> ids = sends.findAll().stream().map(KakaoSend::getId).sorted().toList();
        for (int i = 1; i <= 21; i++) {
            long id = ids.get(i - 1);
            String messageId = "m-" + i;
            claim(id);
            tx.executeWithoutResult(status -> sends.finish(id, KakaoSendStatus.SENDING, KakaoSendStatus.ACCEPTED,
                    messageId, null, NOON, "SVC:notification-service"));
            sens.expect(requestTo(MESSAGES + "/m-" + i)).andRespond(json(HttpStatus.OK,
                    i == 21 ? "{\"messageStatusCode\":\"0000\"}" : "{\"messageStatusName\":\"processing\"}"));
        }

        service.checkResults();

        assertThat(sends.findById(ids.get(20)).orElseThrow().getStatus()).isEqualTo(KakaoSendStatus.SUCCEEDED);
        sens.verify();
    }

    @Test
    void 발송을_끄고_한_시간이_지나도_이미_나온_결과는_남긴다() {
        sens.expect(requestTo(MESSAGES)).andRespond(accepted());
        request(NOON);
        service.sendWaiting();

        service = service(null);
        sens.expect(requestTo(MESSAGES + "/m-1")).andRespond(json(HttpStatus.OK, "{\"messageStatusCode\":\"0000\"}"));
        now(NOON.plus(Duration.ofMinutes(61)));
        service.checkResults();

        expect(KakaoSendStatus.SUCCEEDED, null, 0);
    }

    @Test
    void SENS_주소가_https가_아니면_발송을_끈다() {
        assertThat(new KakaoProperties("http://sens.test", "id", "access", "secret", "@test", NOON).isOn()).isFalse();
        assertThat(new KakaoProperties("https://sens.test", "id", "access", "secret", "@test", NOON).isOn()).isTrue();
    }

    @Test
    void 결과를_한_시간_넘게_모르면_그만_묻는다() {
        sens.expect(requestTo(MESSAGES)).andRespond(accepted());
        sens.expect(requestTo(MESSAGES + "/m-1")).andRespond(json(HttpStatus.INTERNAL_SERVER_ERROR, "{}"));
        sens.expect(requestTo(MESSAGES + "/m-1")).andRespond(json(HttpStatus.INTERNAL_SERVER_ERROR, "{}"));
        request(NOON);
        service.sendWaiting();
        service.checkResults();
        expect(KakaoSendStatus.ACCEPTED, null, 0);

        now(NOON.plus(Duration.ofMinutes(61)));
        service.checkResults();

        expect(KakaoSendStatus.UNKNOWN, "NO_RESULT", 0);
    }

    @Test
    void 없는_회원에게는_보내지_않고_번호_조회가_실패하면_다시_한다() {
        given(userClient.getPhone(anyLong()))
                .willThrow(new IllegalStateException("시간 초과"))
                .willThrow(new InternalApiException(
                        new RemoteErrorCode("MEMBER_NOT_FOUND", HttpStatus.NOT_FOUND, "없음"), Map.of()));
        request(NOON);

        service.sendWaiting();
        expect(KakaoSendStatus.FAILED, "PHONE_LOOKUP", 0);
        now(NOON.plusSeconds(61));
        service.sendWaiting();

        expect(KakaoSendStatus.SKIPPED, "MEMBER_NOT_FOUND", 1);
        sens.verify();
    }

    @Test
    void 저녁_8시부터_아침_8시_전까지는_보내지_않는다() {
        assertThat(skipReasonAt("2026-12-28T10:59:59Z")).isNull();
        assertThat(skipReasonAt("2026-12-28T11:00:00Z")).isEqualTo("NIGHT");
        assertThat(skipReasonAt("2026-12-28T22:59:59Z")).isEqualTo("NIGHT");
        assertThat(skipReasonAt("2026-12-28T23:00:00Z")).isNull();

        request(NOON);
        now(Instant.parse("2026-12-28T11:00:00Z"));
        service.sendWaiting();
        expect(KakaoSendStatus.SKIPPED, "NIGHT", 0);
    }

    @Test
    void 발송이_꺼졌거나_켜기_전_소식이거나_글이_길면_알림함에만_남긴다() {
        assertThat(skipReasonAt("2026-12-27T02:59:59Z")).isEqualTo("BEFORE_START");

        clear();
        service.request(save("PEER_SIGNED"), KakaoTemplate.PEER_SIGNED, "아*********름", NOON);
        expect(KakaoSendStatus.SKIPPED, "TOO_LONG", 0);

        clear();
        service.request(save("PEER_SIGNED"), KakaoTemplate.PEER_SIGNED, "이지훈", NOON);
        expect(KakaoSendStatus.SKIPPED, "UNSAFE_VALUE", 0);
        assertThat(only().getBody()).isEqualTo("상대님이 서명했어요.");

        clear();
        request(NOON);
        service = service(Instant.now().plusSeconds(3600));
        service.sendWaiting();
        expect(KakaoSendStatus.SKIPPED, "BEFORE_START", 0);
        service = service(NOON.minus(Duration.ofDays(1)));

        clear();
        service.request(save("OFFER_SENT"), KakaoTemplate.PEER_SIGNED, "이*훈", NOON);
        expect(KakaoSendStatus.SKIPPED, "TYPE_MISMATCH", 0);

        service = service(null);
        assertThat(skipReasonAt("2026-12-28T03:00:00Z")).isEqualTo("TURNED_OFF");
    }

    private KakaoSendService service(Instant sendFrom) {
        KakaoProperties properties = new KakaoProperties("https://sens.test", "ncp:test:1", "access", "secret", "@test", sendFrom);
        RestClient.Builder builder = RestClient.builder();
        sens = MockRestServiceServer.bindTo(builder).build();
        return new KakaoSendService(sends, notifications, userClient,
                new SensClient(builder.build(), properties, clock), properties, clock, tx);
    }

    private Integer claim(long id) {
        return tx.execute(status -> sends.claim(id, KakaoSendStatus.PENDING, 0, NOON, "SVC:notification-service"));
    }

    private void now(Instant now) {
        given(clock.instant()).willReturn(now);
        given(clock.millis()).willReturn(now.toEpochMilli());
    }

    private void request(Instant occurredAt) {
        service.request(save("PEER_SIGNED"), KakaoTemplate.PEER_SIGNED, "이*훈", occurredAt);
    }

    private String skipReasonAt(String occurredAt) {
        clear();
        request(Instant.parse(occurredAt));
        String reason = only().getFailReason();
        clear();
        return reason;
    }

    private void clear() {
        sends.deleteAll();
        notifications.deleteAll();
    }

    private Notification save(String type) {
        return notifications.save(Notification.builder().memberId(1).contractId(7L).type(type).title("알림함 제목")
                .body("2회차 50,000원").eventId(UUID.randomUUID().toString()).build());
    }

    private KakaoSend only() {
        assertThat(sends.findAll()).hasSize(1);
        return sends.findAll().getFirst();
    }

    private void expect(KakaoSendStatus status, String reason, int retryCount) {
        KakaoSend send = only();
        assertThat(send.getStatus()).isEqualTo(status);
        assertThat(send.getFailReason()).isEqualTo(reason);
        assertThat(send.getRetryCount()).isEqualTo(retryCount);
    }

    private static ResponseCreator accepted() {
        return json(HttpStatus.ACCEPTED, "{\"messages\":[{\"messageId\":\"m-1\",\"requestStatusCode\":\"A000\"}]}");
    }

    private static ResponseCreator json(HttpStatus status, String body) {
        return withStatus(status).contentType(MediaType.APPLICATION_JSON).body(body);
    }
}
