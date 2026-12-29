package com.br.notification.service;

import com.br.common.event.ProcessedEvents;
import com.br.notification.dto.SignalEvent;
import com.br.notification.entity.Notification;
import com.br.notification.repository.NotificationRepository;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * 다른 서비스의 소식(EVT-01 signal)을 받아 알림함에 저장하고 카카오톡 발송과 화면 맞추기에 맡긴다(F-NTF-08-1).
 * 중복 기록 · 알림함 · 카카오톡 보낼 줄을 한 트랜잭션에 넣는다. 실제 발송은 KakaoSendService가 따로 하므로 실패해도 알림함은 남는다.
 * 잘못된 본문은 다시 해도 같으므로 IllegalArgumentException으로 바로 DLT에 보낸다.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SignalListener {

    /** 탈퇴한 회원 표시(회원 번호만, 30일). 탈퇴 이벤트를 받을 때 적는다(3.7.4.3). */
    static final String WITHDRAWN_KEY = "noti:withdrawn:";
    private static final int EVENT_ID_LENGTH = 36;

    private final ProcessedEvents processedEvents;
    private final NotificationRepository notifications;
    private final KakaoSendService kakaoSendService;
    private final ScreenSignalService screenSignalService;
    private final StringRedisTemplate redis;
    private final JsonMapper jsonMapper;

    @KafkaListener(topics = "signal")
    @Transactional
    public void on(ConsumerRecord<String, String> record) {
        String eventId = eventIdOf(record);
        SignalEvent signal = parse(record.value());
        InboxRule rule = InboxRule.of(signal.type()).orElse(null);
        if (rule != null && rule.isSaved(signal)) {
            requireKnownTargets(rule, signal); // 받을 사람이 잘못된 소식은 화면으로도 보내지 않는다
        }
        if (InboxRule.changesScreen(signal.type())) {
            publishAfterSave(signal);
        }
        if (rule == null) {
            if (!InboxRule.isScreenOnly(signal.type())) {
                log.warn("저장 규칙이 없는 소식 type={} eventId={}", signal.type(), eventId);
            }
            return;
        }
        // 규칙이 없는 소식은 처리했다고 적지 않는다. 규칙이 생긴 뒤 같은 소식을 다시 보내면 저장된다
        if (!processedEvents.firstTime(record)) {
            return;
        }
        if (!rule.isSaved(signal)) {
            return;
        }
        // 본문에는 시각이 없다. 받은 시각을 쓰면 밀린 옛 소식이 카카오톡으로 나간다
        Instant occurredAt = Instant.ofEpochMilli(record.timestamp());
        for (Long memberId : new LinkedHashSet<>(signal.targetUserIds())) {
            boolean lender = rule.isLender(memberId, signal).orElseThrow();
            // TODO(결정필요): Valkey가 답하지 않으면 저장하지 않고 재시도 뒤 DLT로 보낸다. 명세에 없다
            if (!Boolean.TRUE.equals(redis.hasKey(WITHDRAWN_KEY + memberId))) {
                save(signal, rule, memberId, lender, eventId, occurredAt);
            }
        }
    }

    private static void requireKnownTargets(InboxRule rule, SignalEvent signal) {
        List<Long> targets = signal.targetUserIds();
        if (targets == null || targets.isEmpty()) {
            throw new IllegalArgumentException("받을 사람이 없는 소식 type=" + signal.type());
        }
        if (targets.stream().anyMatch(memberId -> rule.isLender(memberId, signal).isEmpty())) {
            throw new IllegalArgumentException("받는 사람의 역할을 모르는 소식 type=" + signal.type());
        }
    }

    /** 앱이 신호를 받고 다시 읽을 때 새 알림도 보이게 저장이 끝난 뒤 보낸다. 저장이 실패해도 화면은 바꾼다. */
    private void publishAfterSave(SignalEvent signal) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                screenSignalService.publish(signal);
            }
        });
    }

    static String eventIdOf(ConsumerRecord<String, String> record) {
        String eventId = ProcessedEvents.eventIdOf(record);
        if (eventId.length() > EVENT_ID_LENGTH) {
            throw new IllegalArgumentException("eventId가 36자를 넘는다");
        }
        return eventId;
    }

    private SignalEvent parse(String body) {
        try {
            SignalEvent signal = jsonMapper.readValue(body, SignalEvent.class);
            if (signal != null && signal.type() != null) {
                return signal;
            }
        } catch (JacksonException e) {
            // 본문에는 가린 이름이 있어 원인 메시지를 옮기지 않는다
        }
        throw new IllegalArgumentException("signal 본문을 읽을 수 없다");
    }

    private void save(SignalEvent signal, InboxRule rule, long memberId, boolean lender, String eventId,
            Instant occurredAt) {
        String name = signal.actorNameMasked();
        String safeName = KakaoTemplate.isMaskedName(name) ? name : null;
        boolean sender = signal.senderUserId() != null && signal.senderUserId() == memberId;
        Notification saved = notifications.save(Notification.builder().memberId(memberId)
                .contractId(signal.contractId()).type(rule.name()).tab(lender ? "LEND" : "BORROW")
                .category(rule.category.name()).title(rule.title(lender, safeName, signal))
                .body(rule.body(lender, safeName)).eventId(eventId)
                // 돈을 보낸 사람의 알림만 송금 결과 화면을 연다
                .transferId(sender ? signal.transferId() : null).build());
        rule.kakaoFor(lender, signal)
                .ifPresent(template -> kakaoSendService.request(saved, template, name, occurredAt));
    }
}
