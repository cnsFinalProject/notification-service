package com.br.notification.service;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;

class ScreenSignalSubscriberTest {

    @Test
    void Valkey가_꺼져_있어도_서비스는_뜨고_켜지면_구독한다() throws Exception {
        try (GenericContainer<?> valkey = new GenericContainer<>("valkey/valkey:8.1-alpine").withExposedPorts(6379)) {
            valkey.start();
            LettuceConnectionFactory connections = new LettuceConnectionFactory("localhost", 1);
            connections.afterPropertiesSet();
            connections.start();
            ScreenSignalService service = mock(ScreenSignalService.class);
            ScreenSignalSubscriber subscriber = new ScreenSignalSubscriber(connections, service);

            try {
                assertThatCode(subscriber::start).doesNotThrowAnyException();

                connections.stop();
                connections.getStandaloneConfiguration().setHostName(valkey.getHost());
                connections.getStandaloneConfiguration().setPort(valkey.getFirstMappedPort());
                connections.start();
                subscriber.start();
                new StringRedisTemplate(connections).convertAndSend(ScreenSignalService.CHANNEL, "신호");

                verify(service, timeout(5000).atLeastOnce()).onMessage(any(), any());
            } finally {
                subscriber.close();
                connections.destroy();
            }
        }
    }
}
