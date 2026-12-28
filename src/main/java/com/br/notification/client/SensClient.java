package com.br.notification.client;

import com.br.notification.config.KakaoProperties;
import com.br.notification.entity.KakaoSendStatus;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpConnectTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Clock;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestClientResponseException;

/**
 * SENS 브랜드 메시지. 안 간 것이 확실할 때만 FAILED, 갔는지 모르면 UNKNOWN으로 답한다.
 * SENS 응답에는 받는 번호와 본문이 그대로 돌아오므로 응답이나 예외 메시지를 로그에 남기지 않는다.
 */
@Slf4j
public class SensClient {

    private static final String ACCEPTED = "A000";
    private static final String DELIVERED = "0000";
    /** 보냈지만 수신 확인을 못 받음. 갔을 수도 있다. */
    private static final String ACK_TIMEOUT = "3005";

    private final RestClient restClient;
    private final KakaoProperties properties;
    private final Clock clock;

    public SensClient(RestClient restClient, KakaoProperties properties, Clock clock) {
        this.restClient = restClient;
        this.properties = properties;
        this.clock = clock;
    }

    public SendResult send(String phone, String content, String buttonName, String link) {
        URI uri = URI.create(properties.baseUrl() + messagesPath());
        SendRequest body = new SendRequest(properties.plusFriendId(), "TEXT", "I", List.of(
                new Message(phone, content, false, List.of(new Button("AL", buttonName, link, link)))));
        try {
            SendResponse response = restClient.post().uri(uri).headers(signed(HttpMethod.POST, uri))
                    .contentType(MediaType.APPLICATION_JSON).body(body).retrieve().body(SendResponse.class);
            if (response == null || response.messages() == null || response.messages().size() != 1) {
                return SendResult.unknown("BAD_RESPONSE");
            }
            SentMessage sent = response.messages().getFirst();
            if (sent == null || sent.requestStatusCode() == null) {
                return SendResult.unknown("BAD_RESPONSE");
            }
            if (!ACCEPTED.equals(sent.requestStatusCode())) {
                return SendResult.failed("SENS_" + sent.requestStatusCode());
            }
            return sent.messageId() == null ? SendResult.unknown("BAD_RESPONSE") : SendResult.accepted(sent.messageId());
        } catch (RestClientResponseException e) {
            String reason = "HTTP_" + e.getStatusCode().value();
            // TODO(결정필요): 5xx가 접수 전 오류인지 SENS 문서에 없다. 두 번 가지 않게 모름으로 둔다
            return e.getStatusCode().is4xxClientError() ? SendResult.failed(reason) : SendResult.unknown(reason);
        } catch (RestClientException e) {
            boolean notConnected = e.getCause() instanceof ConnectException
                    || e.getCause() instanceof HttpConnectTimeoutException;
            return notConnected ? SendResult.failed("NOT_CONNECTED") : SendResult.unknown("NO_RESPONSE");
        }
    }

    /** 도착 결과. 아직 처리 중이거나 조회하지 못했으면 비어 있다. */
    public Optional<SendResult> findResult(String messageId) {
        URI uri = URI.create(properties.baseUrl() + messagesPath() + "/" + messageId);
        try {
            ResultResponse result = restClient.get().uri(uri).headers(signed(HttpMethod.GET, uri))
                    .retrieve().body(ResultResponse.class);
            if (result == null || result.messageStatusCode() == null || result.messageStatusCode().isBlank()) {
                return Optional.empty();
            }
            return Optional.of(switch (result.messageStatusCode()) {
                case DELIVERED -> new SendResult(KakaoSendStatus.SUCCEEDED, null, null);
                case ACK_TIMEOUT -> SendResult.unknown("KAKAO_" + ACK_TIMEOUT);
                default -> SendResult.failed("KAKAO_" + result.messageStatusCode());
            });
        } catch (RestClientException e) {
            log.warn("카카오톡 도착 결과를 조회하지 못했다. 다음에 다시 조회한다. exception={}", e.getClass().getSimpleName());
            return Optional.empty();
        }
    }

    private String messagesPath() {
        return "/brandmessage/v2/services/" + properties.serviceId() + "/messages";
    }

    private Consumer<HttpHeaders> signed(HttpMethod method, URI uri) {
        String timestamp = String.valueOf(clock.millis());
        String signature = sign(method + " " + uri.getRawPath() + "\n" + timestamp + "\n" + properties.accessKey());
        return headers -> {
            headers.set("x-ncp-apigw-timestamp", timestamp);
            headers.set("x-ncp-iam-access-key", properties.accessKey());
            headers.set("x-ncp-apigw-signature-v2", signature);
        };
    }

    private String sign(String text) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(properties.secretKey().getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return Base64.getEncoder().encodeToString(mac.doFinal(text.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("SENS 서명을 만들지 못했다", e);
        }
    }

    record SendRequest(String plusFriendId, String messageType, String targeting, List<Message> messages) {
    }

    record Message(String to, String content, boolean useSmsFailover, List<Button> buttons) {

        /** RestClient가 DEBUG 로그에 본문을 찍을 때 번호가 남지 않게 한다. */
        @Override
        public String toString() {
            return "Message[***]";
        }
    }

    record Button(String type, String name, String schemeIos, String schemeAndroid) {
    }

    record SendResponse(List<SentMessage> messages) {
    }

    record SentMessage(String messageId, String requestStatusCode) {
    }

    record ResultResponse(String messageStatusCode) {
    }
}
