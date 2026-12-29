package com.br.notification.service;

import com.br.notification.dto.ScreenSignal;
import com.br.notification.dto.SignalEvent;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

/**
 * 열린 화면을 새로 읽게 하는 신호(F-NTF-08-5). 받을 사람이 어느 서버에 연결돼 있는지 모르므로 Valkey에 한 번 띄우고,
 * 모든 서버가 받아 자기에게 연결된 사람에게만 보낸다. 놓친 신호는 다시 보내지 않는다(앱이 다시 연결할 때 새로 읽는다).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ScreenSignalService implements MessageListener {

    public static final String CHANNEL = "noti:screen-signal";
    public static final String DESTINATION = "/queue/signals";

    private final StringRedisTemplate redis;
    private final SimpMessagingTemplate messaging;
    private final JsonMapper jsonMapper;

    record Envelope(Set<Long> memberIds, ScreenSignal signal) {
    }

    /** 실패해도 알림함과 카카오톡은 그대로 둔다. */
    void publish(SignalEvent event) {
        List<Long> targets = event.targetUserIds();
        if (targets == null || targets.isEmpty()) {
            log.warn("받을 사람이 없어 화면 신호를 보내지 않는다 type={}", event.type());
            return;
        }
        try {
            redis.convertAndSend(CHANNEL, jsonMapper.writeValueAsString(new Envelope(Set.copyOf(targets),
                    new ScreenSignal(event.type(), event.contractId(), event.version()))));
        } catch (RuntimeException e) {
            log.warn("화면 신호를 보내지 못했다 type={} contractId={}", event.type(), event.contractId(), e);
        }
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        Envelope envelope = jsonMapper.readValue(new String(message.getBody(), StandardCharsets.UTF_8), Envelope.class);
        for (Long memberId : envelope.memberIds()) {
            messaging.convertAndSendToUser(memberId.toString(), DESTINATION, envelope.signal());
        }
    }
}
