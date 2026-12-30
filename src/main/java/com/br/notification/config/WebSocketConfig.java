package com.br.notification.config;

import com.br.common.web.GatewayHeaders;
import com.br.notification.service.LoginSessionSockets;
import com.br.notification.service.ScreenSignalService;
import java.security.Principal;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.MessagingException;
import org.springframework.messaging.simp.config.ChannelRegistration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.messaging.simp.stomp.StompCommand;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.ChannelInterceptor;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.util.StringUtils;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.config.annotation.EnableWebSocketMessageBroker;
import org.springframework.web.socket.config.annotation.StompEndpointRegistry;
import org.springframework.web.socket.config.annotation.WebSocketMessageBrokerConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketTransportRegistration;
import org.springframework.web.socket.server.HandshakeInterceptor;
import org.springframework.web.socket.server.support.DefaultHandshakeHandler;

/** 열린 화면 맞추기 웹소켓(F-NTF-08-5). 앱은 /ws로 연결해 /user/queue/signals만 구독하고, 보내지는 못한다. */
@Configuration
@EnableWebSocketMessageBroker
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {

    private static final String SUBSCRIBE_TO = "/user" + ScreenSignalService.DESTINATION;
    private static final long[] HEARTBEAT = {10_000, 10_000};

    private final TaskScheduler scheduler;
    private final LoginSessionSockets sockets;
    private final boolean enabled;

    public WebSocketConfig(@Lazy TaskScheduler messageBrokerTaskScheduler, LoginSessionSockets sockets,
            @Value("${br.screen-signal.enabled}") boolean enabled) {
        this.scheduler = messageBrokerTaskScheduler;
        this.sockets = sockets;
        this.enabled = enabled;
    }

    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        registry.addEndpoint("/ws")
                .addInterceptors(new MemberOnly(enabled))
                .setHandshakeHandler(new MemberPrincipal())
                // 앱이 붙이는 Origin은 gateway 주소라 이 서비스 주소와 다르다. 쿠키가 아니라 토큰으로 확인하므로 다른 사이트가 남의 연결을 열 수 없다
                .setAllowedOriginPatterns("*");
    }

    @Override
    public void configureMessageBroker(MessageBrokerRegistry registry) {
        registry.enableSimpleBroker("/queue").setHeartbeatValue(HEARTBEAT).setTaskScheduler(scheduler);
    }

    @Override
    public void configureClientInboundChannel(ChannelRegistration registration) {
        registration.interceptors(new ReceiveOnly());
    }

    @Override
    public void configureWebSocketTransport(WebSocketTransportRegistration registration) {
        registration.addDecoratorFactory(sockets);
    }

    /** gateway가 토큰을 확인하고 붙인 회원 번호와 세션 번호가 있어야 한다. 관리자 번호는 회원 번호와 겹칠 수 있어 받지 않는다. */
    private record MemberOnly(boolean enabled) implements HandshakeInterceptor {

        @Override
        public boolean beforeHandshake(ServerHttpRequest request, ServerHttpResponse response, WebSocketHandler handler,
                Map<String, Object> attributes) {
            if (!enabled) {
                response.setStatusCode(HttpStatus.NOT_FOUND);
                return false;
            }
            String sessionId = request.getHeaders().getFirst(GatewayHeaders.SESSION_ID);
            if (StringUtils.hasText(request.getHeaders().getFirst(GatewayHeaders.USER_ID))
                    && StringUtils.hasText(sessionId)
                    && "USER".equals(request.getHeaders().getFirst(GatewayHeaders.USER_ROLE))) {
                attributes.put(LoginSessionSockets.SESSION_ID, sessionId);
                return true;
            }
            response.setStatusCode(HttpStatus.UNAUTHORIZED);
            return false;
        }

        @Override
        public void afterHandshake(ServerHttpRequest request, ServerHttpResponse response, WebSocketHandler handler,
                Exception exception) {
        }
    }

    private static class MemberPrincipal extends DefaultHandshakeHandler {

        @Override
        protected Principal determineUser(ServerHttpRequest request, WebSocketHandler handler,
                Map<String, Object> attributes) {
            String memberId = request.getHeaders().getFirst(GatewayHeaders.USER_ID);
            return () -> memberId;
        }
    }

    /** 막지 않으면 앱이 다른 회원에게 신호를 보내거나 다른 연결의 주소를 구독할 수 있다. SEND만 막으면 MESSAGE로도 보낼 수 있어 허용할 명령을 적는다. */
    private static class ReceiveOnly implements ChannelInterceptor {

        private static final Set<StompCommand> ALLOWED = EnumSet.of(StompCommand.CONNECT, StompCommand.STOMP,
                StompCommand.SUBSCRIBE, StompCommand.UNSUBSCRIBE, StompCommand.DISCONNECT);

        @Override
        public Message<?> preSend(Message<?> message, MessageChannel channel) {
            StompHeaderAccessor accessor = StompHeaderAccessor.wrap(message);
            StompCommand command = accessor.getCommand();
            // 심장박동은 명령이 없다
            if (command != null && !ALLOWED.contains(command)
                    || command == StompCommand.SUBSCRIBE && !SUBSCRIBE_TO.equals(accessor.getDestination())) {
                throw new MessagingException("허용하지 않는 요청");
            }
            return message;
        }
    }
}
