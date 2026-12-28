package com.br.notification.service;

import com.br.common.client.InternalApiException;
import com.br.common.persistence.Auditor;
import com.br.notification.client.SendResult;
import com.br.notification.client.SensClient;
import com.br.notification.client.UserClient;
import com.br.notification.client.UserPhoneResponse;
import com.br.notification.config.KakaoProperties;
import com.br.notification.entity.KakaoSend;
import com.br.notification.entity.KakaoSendStatus;
import com.br.notification.entity.Notification;
import com.br.notification.repository.KakaoSendRepository;
import com.br.notification.repository.NotificationRepository;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.springframework.data.domain.Limit;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 카카오톡 발송(F-NTF-08-2 ~ 08-4). 알림함 저장과 같은 트랜잭션에서 보낼 줄을 남기고, 보내기는 트랜잭션 밖에서 따로 한다.
 * 실패가 확실하면 한 번만 다시 보내고, 갔는지 모르면 다시 보내지 않는다.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class KakaoSendService {

    private static final ZoneId SEOUL = ZoneId.of("Asia/Seoul");
    private static final int OPEN_HOUR = 8;
    private static final int CLOSE_HOUR = 20;
    // shortcut: 한 번에 20건씩 앞에서부터 처리한다. 밀리기 시작하면 건수를 늘린다
    private static final Limit BATCH = Limit.of(20);
    private static final Duration RETRY_AFTER = Duration.ofMinutes(1);
    private static final Duration RETRY_UNTIL = Duration.ofMinutes(30);
    private static final Duration SENDING_LIMIT = Duration.ofMinutes(5);
    /** TODO(결정필요): 도착 결과를 언제까지 물어볼지 명세에 없다. */
    private static final Duration RESULT_LIMIT = Duration.ofHours(1);

    private final KakaoSendRepository sends;
    private final NotificationRepository notifications;
    private final UserClient userClient;
    private final SensClient sensClient;
    private final KakaoProperties properties;
    private final Clock clock;
    /** 결과를 어디까지 물었는지. 답이 안 나오는 앞 건들 때문에 뒤 건이 밀리지 않게 이어서 묻는다. */
    private volatile long resultCursor;

    /**
     * 알림함에 저장한 소식을 카카오톡으로도 보내게 맡긴다. 보내지 않을 소식도 이유와 함께 기록한다.
     *
     * 알림을 새로 저장했을 때만 부른다. 알림 하나에 발송은 한 줄이라 두 번 부르면 저장까지 되돌아간다.
     *
     * @param template 카카오톡 문구. 알림함 글과 달라도 된다
     * @param value 문구에 넣을 가린 이름(actorNameMasked)이나 남은 날 수. 없으면 null
     * @param occurredAt 소식이 생긴 시각(이벤트 시각). 저장한 시각이 아니다
     */
    @Transactional
    public void request(Notification notification, KakaoTemplate template, String value, Instant occurredAt) {
        // 넣으면 안 되는 값은 이유만 남기고 버린다. DB에도 적지 않는다
        String safeValue = template.isSafe(value) ? value : null;
        String title = template.title(safeValue);
        String body = template.body(safeValue);
        String skipReason = template.isSafe(value)
                ? skipReason(notification, template, title, body, occurredAt) : "UNSAFE_VALUE";
        sends.save(new KakaoSend(notification.getId(), title, body, skipReason));
    }

    private String skipReason(Notification notification, KakaoTemplate template, String title, String body,
            Instant occurredAt) {
        if (!properties.isOn()) {
            return "TURNED_OFF";
        }
        if (occurredAt.isBefore(properties.sendFrom())) {
            return "BEFORE_START";
        }
        if (!template.type().equals(notification.getType())) {
            return "TYPE_MISMATCH";
        }
        if (template.button.needsContract() && notification.getContractId() == null) {
            return "NO_CONTRACT";
        }
        if (!KakaoTemplate.fits(title, body)) {
            return "TOO_LONG";
        }
        return isNight(occurredAt) ? "NIGHT" : null;
    }

    @Scheduled(fixedDelayString = "PT5S")
    @SchedulerLock(name = "kakao-send")
    public void sendWaiting() {
        if (!properties.isOn()) {
            return;
        }
        Instant now = clock.instant();
        warnUnknown(sends.giveUp(KakaoSendStatus.SENDING, now.minus(SENDING_LIMIT), Auditor.current()));
        for (KakaoSend send : sends.findByStatusOrderById(KakaoSendStatus.PENDING, BATCH)) {
            // TODO(결정필요): 서버가 멈췄다 켜져 늦어진 소식(초대는 3분짜리)을 언제까지 보낼지 명세에 없다
            if (send.getCreatedAt().isBefore(properties.sendFrom())) {
                finish(send, KakaoSendStatus.PENDING, SendResult.skipped("BEFORE_START"));
            } else if (isNight(clock.instant())) {
                finish(send, KakaoSendStatus.PENDING, SendResult.skipped("NIGHT"));
            } else {
                send(send, 0);
            }
        }
        List<KakaoSend> failed = sends.findRetryable(now.minus(RETRY_AFTER), now.minus(RETRY_UNTIL),
                properties.sendFrom(), BATCH);
        for (KakaoSend send : failed) {
            if (!isNight(clock.instant())) {
                send(send, 1);
            }
        }
    }

    @Scheduled(fixedDelayString = "PT30S")
    @SchedulerLock(name = "kakao-result")
    public void checkResults() {
        if (!properties.isOn()) {
            return;
        }
        warnUnknown(sends.giveUp(KakaoSendStatus.ACCEPTED, clock.instant().minus(RESULT_LIMIT), Auditor.current()));
        List<KakaoSend> accepted =
                sends.findByStatusAndIdGreaterThanOrderById(KakaoSendStatus.ACCEPTED, resultCursor, BATCH);
        resultCursor = accepted.size() < BATCH.max() ? 0 : accepted.getLast().getId();
        for (KakaoSend send : accepted) {
            sensClient.findResult(send.getMessageId())
                    .ifPresent(result -> finish(send, KakaoSendStatus.ACCEPTED, result));
        }
    }

    private void send(KakaoSend send, int retryCount) {
        if (sends.claim(send.getId(), send.getStatus(), retryCount, clock.instant(), Auditor.current()) == 1) {
            finish(send, KakaoSendStatus.SENDING, deliver(send));
        }
    }

    private SendResult deliver(KakaoSend send) {
        Notification notification = notifications.findById(send.getNotificationId()).orElseThrow();
        String phone;
        try {
            UserPhoneResponse response = userClient.getPhone(notification.getMemberId());
            phone = response == null ? null : response.phone();
        } catch (InternalApiException e) {
            return e.is("MEMBER_NOT_FOUND") ? SendResult.skipped("MEMBER_NOT_FOUND") : SendResult.failed("PHONE_LOOKUP");
        } catch (RuntimeException e) {
            log.warn("받을 번호를 조회하지 못했다. sendId={} exception={}", send.getId(), e.getClass().getSimpleName());
            return SendResult.failed("PHONE_LOOKUP");
        }
        if (phone == null || !phone.matches("\\d{10,11}")) {
            return SendResult.failed("PHONE_LOOKUP");
        }
        // 번호를 묻는 사이 저녁 8시가 넘었을 수 있다
        if (isNight(clock.instant())) {
            return SendResult.skipped("NIGHT");
        }
        KakaoTemplate.Button button = KakaoTemplate.buttonOf(notification.getType()).orElseThrow();
        return sensClient.send(phone, send.getTitle() + "\n" + send.getBody(),
                button.label, button.link(notification.getContractId()));
    }

    private void finish(KakaoSend send, KakaoSendStatus from, SendResult result) {
        sends.finish(send.getId(), from, result.status(), result.messageId(), result.failReason(),
                clock.instant(), Auditor.current());
        if (result.failReason() != null) {
            log.warn("카카오톡 발송 sendId={} status={} reason={}", send.getId(), result.status(), result.failReason());
        }
    }

    private static void warnUnknown(int count) {
        if (count > 0) {
            log.warn("결과를 모르는 카카오톡 {}건. 두 번 갈 수 있어 다시 보내지 않는다", count);
        }
    }

    private static boolean isNight(Instant time) {
        int hour = time.atZone(SEOUL).getHour();
        return hour < OPEN_HOUR || hour >= CLOSE_HOUR;
    }
}
