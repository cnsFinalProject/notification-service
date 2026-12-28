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
        if (sendFrom != null && !Stream.of(baseUrl, serviceId, accessKey, secretKey, plusFriendId)
                .allMatch(StringUtils::hasText)) {
            log.warn("KAKAO_SEND_FROM은 있는데 SENS 설정이 비어 있다. 카카오톡은 보내지 않고 알림함에만 남긴다.");
            sendFrom = null;
        }
    }

    public boolean isOn() {
        return sendFrom != null;
    }

    @Override
    public String toString() {
        return "KakaoProperties[sendFrom=" + sendFrom + "]";
    }
}
