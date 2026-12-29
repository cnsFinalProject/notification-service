package com.br.notification.service;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 화면 신호 채널을 구독한다. 빈으로 두고 저절로 시작하게 하면 Valkey가 꺼져 있을 때 서비스가 뜨지 않아 직접 시작한다.
 * 한 번 연결한 뒤 끊긴 것은 컨테이너가 스스로 다시 잇는다.
 */
@Slf4j
@Component
class ScreenSignalSubscriber {

    private final RedisMessageListenerContainer container = new RedisMessageListenerContainer();
    private boolean started;

    ScreenSignalSubscriber(RedisConnectionFactory connections, ScreenSignalService service) {
        container.setConnectionFactory(connections);
        container.addMessageListener(service, ChannelTopic.of(ScreenSignalService.CHANNEL));
        container.afterPropertiesSet();
    }

    @Scheduled(fixedDelayString = "PT5S")
    void start() {
        if (started) {
            return;
        }
        try {
            container.start();
            started = true;
        } catch (RuntimeException e) {
            container.stop();
            log.warn("화면 신호 채널을 구독하지 못했다. 5초 뒤 다시 한다", e);
        }
    }

    @PreDestroy
    void close() throws Exception {
        container.destroy();
    }
}
