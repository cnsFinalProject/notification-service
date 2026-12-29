package com.br.notification.service;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.br.notification.TestcontainersConfiguration;
import java.net.URI;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
@Import(TestcontainersConfiguration.class)
class ScreenSignalOffTest {

    @LocalServerPort
    private int port;

    @Test
    void 설정을_켜지_않으면_회원이_연결해도_거절한다() {
        WebSocketHttpHeaders headers = new WebSocketHttpHeaders();
        headers.set("X-User-Id", "1");
        headers.set("X-User-Role", "USER");

        assertThatThrownBy(() -> new StandardWebSocketClient().execute(new TextWebSocketHandler(), headers,
                URI.create("ws://localhost:" + port + "/ws")).get(10, TimeUnit.SECONDS)).hasMessageContaining("404");
    }
}
