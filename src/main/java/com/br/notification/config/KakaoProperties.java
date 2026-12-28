package com.br.notification.config;

import java.time.Instant;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.StringUtils;

/**
 * 카카오톡(SENS 브랜드 메시지) 설정. 값은 환경 변수로만 넣는다.
 *
 * @param sendFrom 카카오톡 발송을 켠 시각. 비어 있으면 발송이 꺼진 것이고, 이보다 먼저 생긴 소식은 알림함에만 남긴다
 */
@Slf4j
@ConfigurationProperties(prefix = "br.kakao")
public record KakaoProperties(
        String baseUrl,
        String serviceId,
        String accessKey,
        String secretKey,
        String plusFriendId,
        Instant sendFrom
) {
    public KakaoProperties {
        if (sendFrom != null && !(canAsk(baseUrl, serviceId, accessKey, secretKey) && StringUtils.hasText(plusFriendId))) {
            log.warn("KAKAO_SEND_FROM은 있는데 SENS 설정이 비었거나 주소가 https가 아니다. 카카오톡은 보내지 않고 알림함에만 남긴다.");
            sendFrom = null;
        }
    }

    public boolean isOn() {
        return sendFrom != null;
    }

    /** 발송을 꺼도 이미 보낸 것의 도착 결과는 물을 수 있다. */
    public boolean canAskResult() {
        return canAsk(baseUrl, serviceId, accessKey, secretKey);
    }

    /** 번호와 인증 헤더가 그대로 나가므로 https만 쓴다. */
    private static boolean canAsk(String baseUrl, String... keys) {
        return baseUrl != null && baseUrl.startsWith("https://") && Stream.of(keys).allMatch(StringUtils::hasText);
    }

    @Override
    public String toString() {
        return "KakaoProperties[sendFrom=" + sendFrom + "]";
    }
}
