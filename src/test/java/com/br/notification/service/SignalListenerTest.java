package com.br.notification.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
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
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/** 소식을 받아 알림함과 카카오톡 보낼 줄이 어떻게 남는지 실제 MariaDB · Valkey · Kafka로 본다. */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class SignalListenerTest {

    private static final Instant SENT_AT = Instant.parse("2026-12-28T03:00:00Z");
    private static final String BOTH = "\"targetUserIds\":[1,2],\"lenderUserId\":1,\"borrowerUserId\":2";
    private static final String BORROWER = "\"targetUserIds\":[2],\"lenderUserId\":1,\"borrowerUserId\":2";

    @Autowired
    private SignalListener listener;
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
    void 두_사람에게_한_건씩_저장하고_같은_소식이_또_와도_늘지_않는다() {
        String eventId = UUID.randomUUID().toString();
        String body = "{\"type\":\"FULLY_PAID\",\"contractId\":7,\"version\":3,\"actorNameMasked\":\"김*수\",\"새필드\":1," + BOTH + "}";

        listener.on(record(eventId, body));
        listener.on(record(eventId, body));

        assertThat(notifications.findAll())
                .extracting(Notification::getMemberId, Notification::getTab, Notification::getCategory,
                        Notification::getContractId, Notification::getTitle, Notification::getBody, Notification::getEventId)
                .containsExactlyInAnyOrder(
                        tuple(1L, "LEND", "REPAYMENT", 7L, "상환이 모두 끝났어요", "김*수님이 모두 상환했어요.", eventId),
                        tuple(2L, "BORROW", "REPAYMENT", 7L, "상환이 모두 끝났어요", "앱에서 확인서를 볼 수 있어요.", eventId));
        assertThat(sends.count()).isEqualTo(2);
        // 받은 시각이 아니라 메시지가 만들어진 시각으로 맡긴다
        verify(kakao).request(any(), eq(KakaoTemplate.FULLY_PAID_LENDER), eq("김*수"), eq(SENT_AT));
        verify(kakao).request(any(), eq(KakaoTemplate.FULLY_PAID_BORROWER), eq("김*수"), eq(SENT_AT));
    }

    @Test
    void 만나서_한_서명은_알림함에만_남기고_만나서_한_제안은_남기지_않는다() {
        receive("{\"type\":\"PEER_SIGNED\",\"contractId\":7,\"inPerson\":true," + BORROWER + "}");
        assertThat(notifications.count()).isEqualTo(1);
        assertThat(sends.count()).isZero();

        receive("{\"type\":\"PEER_SIGNED\",\"contractId\":7," + BORROWER + "}");
        assertThat(notifications.count()).isEqualTo(2);
        assertThat(sends.count()).isEqualTo(1);

        receive("{\"type\":\"OFFER_SENT\",\"contractId\":7,\"inPerson\":true," + BORROWER + "}");
        assertThat(notifications.count()).isEqualTo(2);

        receive("{\"type\":\"OFFER_SENT\",\"contractId\":7,\"inPerson\":null," + BORROWER + "}");
        assertThat(notifications.count()).isEqualTo(3);
        assertThat(sends.count()).isEqualTo(1);
    }

    /** 계약 소식마다 알림함 분류와 카카오톡을 보내는지(F-NTF-04-1 ~ F-NTF-04-4) */
    @ParameterizedTest
    @CsvSource({
            "CONNECT_INVITED, null, TODO, true",
            "OFFER_SENT, false, TODO, false",
            "PEER_SIGNED, false, TODO, true",
            "PEER_SIGNED, true, TODO, false",
            "CONCLUDED, null, TODO, true",
            "CANCEL_REQUESTED, null, TODO, true",
            "CANCEL_ANSWERED, null, CHANGE, false",
            "CONTRACT_CANCELLED, null, CHANGE, false",
            "UNSENT_24H, null, CHANGE, true",
            "CHANGE_PROPOSED, null, CHANGE, true",
            "CHANGE_WITHDRAWN, null, CHANGE, false",
            "CHANGE_REJECTED, null, CHANGE, false",
            "CHANGE_ACCEPTED, null, CHANGE, false",
            "CHANGE_EXPIRED, null, CHANGE, false",
            "CHANGE_APPLIED, null, CHANGE, false",
            "CHANGE_SIGN_EXPIRED, null, CHANGE, false",
            "CHANGE_VOIDED, null, CHANGE, false",
            "CHANGE_ACCEPT_CANCELLED, null, CHANGE, false",
            "CHANGE_BATCH_ENDED, null, CHANGE, false"})
    void 계약_소식은_받을_사람의_알림함에_남기고_정해진_것만_카카오톡을_보낸다(String type, String inPerson, String category,
            boolean kakaoSent) {
        receiveFromContract(type, inPerson);

        assertThat(notifications.findAll())
                .extracting(Notification::getMemberId, Notification::getType, Notification::getTab,
                        Notification::getCategory, Notification::getContractId)
                .containsExactly(tuple(2L, type, "BORROW", category, 7L));
        assertThat(notifications.findAll().getFirst().getBody()).doesNotContain("%", "상대님");
        assertThat(sends.count()).isEqualTo(kakaoSent ? 1 : 0);
        // 시험에서는 발송이 꺼져 있어 다른 소식의 문구를 넘겨도 줄은 남는다. 넘긴 문구를 직접 본다
        verify(kakao, times(kakaoSent ? 1 : 0))
                .request(any(), argThat(template -> template.type().equals(type)), any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"CONNECT_JOINED", "CONNECT_PEER_CONFIRMED", "CONNECT_CONFIRMED", "CONNECT_REJECTED",
            "CONNECT_CANCELLED", "OFFER_WITHDRAWN", "AGREED", "REOPENED", "ENDED"})
    void 화면만_바꾸는_계약_소식은_알림함과_카카오톡에_남기지_않는다(String type) {
        receiveFromContract(type, null);

        assertThat(notifications.count()).isZero();
        assertThat(sends.count()).isZero();
        assertThat(InboxRule.isScreenOnly(type)).isTrue();
    }

    /** 송금 · 상환 결과를 누구에게 어떤 글로 보내는지(F-NTF-08-6). 대여 송금은 contract가, 상환은 trade가 보낸다. 모두 갚음은 맨 위 시험에서 본다 */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "DISBURSED       | 1,2 | 1 | true  | 대여금 송금이 완료됐어요 | 앱에서 내역을 확인해 주세요.",
            "DISBURSE_FAILED | 1   | 1 | true  | 대여금을 보내지 못했어요 | 앱에서 이유를 확인해 주세요.",
            "REPAID          | 1,2 | 2 | false | 상환이 완료됐어요 | 앱에서 내역을 확인해 주세요.",
            "REPAY_FAILED    | 2   | 2 | false | 상환하지 못했어요 | 앱에서 이유를 확인해 주세요.",
            "REPAY_RETURNED  | 2   | 2 | false | 상환하지 못했어요 | 돈이 계좌로 돌아왔어요."})
    void 송금과_상환_결과는_받을_사람의_알림함과_카카오톡에_같은_글로_남긴다(String type, String targets, long sender,
            boolean fromContract, String title, String body) {
        receive("{\"type\":\"%s\",\"contractId\":7,\"version\":3,\"targetUserIds\":[%s],%s\"transferId\":55,\"senderUserId\":%d}"
                .formatted(type, targets, fromContract ? "\"lenderUserId\":1,\"borrowerUserId\":2," : "", sender));

        Tuple[] expected = Arrays.stream(targets.split(",")).map(Long::valueOf)
                .map(member -> tuple(member, type, member == 1 ? "LEND" : "BORROW", "REPAYMENT", 7L,
                        member == sender ? 55L : null, title, body))
                .toArray(Tuple[]::new);
        assertThat(notifications.findAll())
                .extracting(Notification::getMemberId, Notification::getType, Notification::getTab,
                        Notification::getCategory, Notification::getContractId, Notification::getTransferId,
                        Notification::getTitle, Notification::getBody)
                .containsExactlyInAnyOrder(expected);
        assertThat(sends.findAll()).hasSize(expected.length).allSatisfy(send -> {
            assertThat(send.getTitle()).isEqualTo(title);
            assertThat(send.getBody()).isEqualTo(body);
        });
        verify(kakao, times(expected.length))
                .request(any(), argThat(template -> template.type().equals(type)), any(), eq(SENT_AT));
    }

    @Test
    void 송금_번호는_돈을_보낸_사람의_알림에만_남긴다() {
        receive("{\"type\":\"REPAID\",\"contractId\":7,\"transferId\":55,\"senderUserId\":2,\"targetUserIds\":[1,2]}");

        // 상환 결과에는 lenderUserId가 없어 돈을 보낸 사람으로 탭도 나눈다
        assertThat(notifications.findAll())
                .extracting(Notification::getMemberId, Notification::getTransferId, Notification::getTab)
                .containsExactlyInAnyOrder(tuple(1L, null, "LEND"), tuple(2L, 55L, "BORROW"));
    }

    @Test
    void 도우미_소식은_역할이_없어도_빌린_사람의_알림으로_남긴다() {
        receive("{\"type\":\"ASSISTANT_SHORTFALL\",\"contractId\":null,\"targetUserIds\":[2],\"dueDate\":\"2027-02-28\"}");

        Notification saved = notifications.findAll().getFirst();
        assertThat(saved.getTab()).isEqualTo("BORROW");
        assertThat(saved.getTitle()).isEqualTo("2/28 갚을 돈이 모자라요");
        assertThat(sends.findAll().getFirst().getTitle()).isEqualTo("상환금액이 모자라요");
    }

    @Test
    void 도우미_질문은_빌린_사람의_알림함과_카카오톡에_남긴다() {
        receive("{\"type\":\"ASSISTANT_QUESTION\",\"contractId\":null,\"version\":null,\"targetUserIds\":[2],\"dueDate\":null}");

        assertThat(notifications.findAll())
                .extracting(Notification::getTab, Notification::getCategory, Notification::getTitle, Notification::getBody)
                .containsExactly(tuple("BORROW", "REPAYMENT", "물어볼 게 생겼어요", "도우미에서 답해 주세요."));
        verify(kakao).request(any(), eq(KakaoTemplate.ASSISTANT_QUESTION), eq(null), eq(SENT_AT));
    }

    @ParameterizedTest
    @CsvSource({
            "ASSISTANT_DRAFT_READY, 요청안이 다 됐어요, 확인하고 직접 보내 주세요.",
            "ASSISTANT_DRAFT_FAILED, 요청안을 못 만들었어요, 도우미에서 다시 해 주세요."})
    void 도우미_요청안_소식은_빌린_사람의_알림함과_카카오톡에_남긴다(String type, String title, String body) {
        receive("{\"type\":\"%s\",\"contractId\":null,\"version\":null,\"targetUserIds\":[2]}".formatted(type));

        assertThat(notifications.findAll())
                .extracting(Notification::getMemberId, Notification::getTab, Notification::getCategory,
                        Notification::getTitle, Notification::getBody)
                .containsExactly(tuple(2L, "BORROW", "REPAYMENT", title, body));
        verify(kakao).request(any(), argThat(template -> template.type().equals(type)), eq(null), eq(SENT_AT));
    }

    @Test
    void 자동_취소는_알림함과_카카오톡의_글이_다르다() {
        receive("{\"type\":\"UNSENT_24H\",\"contractId\":7," + BORROWER + "}");

        assertThat(notifications.findAll().getFirst().getTitle()).isEqualTo("송금 기한이 지나 약속이 취소됐어요");
        assertThat(sends.findAll().getFirst().getTitle()).isEqualTo("약속이 취소됐어요");
    }

    @Test
    void 받는_사람이_겹쳐_와도_한_건씩만_남긴다() {
        receive("{\"type\":\"CONCLUDED\",\"contractId\":7,\"targetUserIds\":[1,1,2],\"lenderUserId\":1,\"borrowerUserId\":2}");

        assertThat(notifications.findAll()).extracting(Notification::getMemberId).containsExactlyInAnyOrder(1L, 2L);
        assertThat(sends.count()).isEqualTo(2);
    }

    @Test
    void 탈퇴한_회원에게는_저장하지_않는다() {
        redis.opsForValue().set(SignalListener.WITHDRAWN_KEY + 2, "1", Duration.ofMinutes(1));

        receive("{\"type\":\"CONCLUDED\",\"contractId\":7," + BOTH + "}");

        assertThat(notifications.findAll()).extracting(Notification::getMemberId).containsExactly(1L);
    }

    @Test
    void 화면만_바꾸는_소식과_모르는_소식은_저장하지_않는다() {
        for (String type : new String[] {"AGREED", "DUE_ALERT", "NEW_TYPE"}) {
            receive("{\"type\":\"" + type + "\",\"contractId\":7," + BOTH + "}");
        }

        assertThat(notifications.count()).isZero();
        // 처리했다고 적으면 나중에 규칙이 생겨도 같은 소식을 다시 받을 수 없다
        assertThat(processed.count()).isZero();
    }

    @Test
    void 잘못된_본문은_다시_시도하지_않는_예외로_알리고_아무것도_남기지_않는다() {
        for (String body : new String[] {"깨진 본문", "{}", "null",
                "{\"type\":\"CONCLUDED\",\"contractId\":7,\"targetUserIds\":[]}",
                "{\"type\":\"CONCLUDED\",\"contractId\":7,\"targetUserIds\":[1,2]}",
                "{\"type\":\"REPAID\",\"contractId\":7,\"targetUserIds\":[1,2]}",
                "{\"type\":\"CONCLUDED\",\"contractId\":7,\"targetUserIds\":[3],\"lenderUserId\":1,\"borrowerUserId\":2}"}) {
            assertThatThrownBy(() -> receive(body)).as(body).isInstanceOf(IllegalArgumentException.class);
        }
        String longId = "x".repeat(37);
        assertThatThrownBy(() -> listener.on(record(longId, "{\"type\":\"AGREED\"}"))).isInstanceOf(IllegalArgumentException.class);

        assertThat(notifications.count()).isZero();
        assertThat(processed.count()).isZero();
    }

    @Test
    void 저장하다_실패하면_모두_되돌리고_다시_받으면_저장한다() {
        String eventId = UUID.randomUUID().toString();
        String body = "{\"type\":\"CONCLUDED\",\"contractId\":7," + BOTH + "}";
        doThrow(new IllegalStateException("저장 실패")).doCallRealMethod().when(kakao).request(any(), any(), any(), any());

        assertThatThrownBy(() -> listener.on(record(eventId, body))).isInstanceOf(IllegalStateException.class);
        assertThat(notifications.count()).isZero();
        assertThat(processed.count()).isZero();

        listener.on(record(eventId, body));
        assertThat(notifications.count()).isEqualTo(2);
    }

    @Test
    void 가운데를_가린_이름은_알림함과_카카오톡에_그대로_쓴다() {
        receive("{\"type\":\"CONNECT_INVITED\",\"contractId\":7,\"actorNameMasked\":\"홍*동\"," + BORROWER + "}");

        assertThat(notifications.findAll().getFirst().getBody()).startsWith("홍*동님이 초대했어요.");
        assertThat(sends.findAll().getFirst().getFailReason()).isNotEqualTo("UNSAFE_VALUE");
        assertThat(sends.findAll().getFirst().getBody()).startsWith("홍*동님이 초대했어요.");
    }

    @Test
    void 이름이_가려지지_않았으면_상대로_쓰고_카카오톡은_보내지_않는다() {
        receive("{\"type\":\"PEER_SIGNED\",\"contractId\":7,\"actorNameMasked\":\"김민수\"," + BORROWER + "}");

        assertThat(notifications.findAll().getFirst().getBody()).isEqualTo("상대님이 서명했어요.");
        assertThat(sends.findAll().getFirst().getFailReason()).isEqualTo("UNSAFE_VALUE");
    }

    @Test
    void 카프카_signal_토픽으로_온_소식을_저장한다() {
        String eventId = UUID.randomUUID().toString();
        ProducerRecord<String, String> message = new ProducerRecord<>("signal", "7",
                "{\"type\":\"CHANGE_REJECTED\",\"contractId\":7,\"actorNameMasked\":\"이*훈\"," + BORROWER + "}");
        message.headers().add(EventHeaders.EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8));
        kafka.send(message);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(notifications.findAll())
                .extracting(Notification::getEventId, Notification::getBody)
                .containsExactly(tuple(eventId, "이*훈님이 거절했어요. 일정은 그대로예요.")));
        verify(kakao, never()).request(any(), any(), any(), any());
    }

    /** contract가 보내는 본문 모양(EVT-01) */
    private void receiveFromContract(String type, String inPerson) {
        receive("{\"type\":\"%s\",\"contractId\":7,\"version\":3,%s,\"inPerson\":%s,\"actorNameMasked\":\"홍*동\"}"
                .formatted(type, BORROWER, inPerson));
    }

    private void receive(String body) {
        listener.on(record(UUID.randomUUID().toString(), body));
    }

    private static ConsumerRecord<String, String> record(String eventId, String body) {
        RecordHeaders headers = new RecordHeaders();
        headers.add(EventHeaders.EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8));
        return new ConsumerRecord<>("signal", 0, 0, SENT_AT.toEpochMilli(), TimestampType.CREATE_TIME, 0, 0, "7", body,
                headers, Optional.empty());
    }
}
