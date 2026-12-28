package com.br.notification.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class KakaoTemplateTest {

    @ParameterizedTest
    @EnumSource(KakaoTemplate.class)
    void 모든_문구가_길이를_지키고_정한_글자만_쓴다(KakaoTemplate template) {
        String value = template == KakaoTemplate.DUE_IN_DAYS ? "7" : "남궁민*";

        assertThat(KakaoTemplate.fits(template.title(value), template.body(value))).isTrue();
        assertThat(template.button.label.length()).isLessThanOrEqualTo(8);
        assertThat(template.title(value) + template.body(value)).matches("[가-힣A-Z0-9 .,*\\n]+")
                .doesNotContainPattern("\\d원");
        assertThat(KakaoTemplate.isSafe(value)).isTrue();
        assertThat(KakaoTemplate.buttonOf(template.type())).contains(template.button);
    }

    @Test
    void 전체_이름이나_금액_날짜는_문구에_넣지_못한다() {
        for (String value : new String[] {"이지훈", "50,000원", "2026-12-31", "10", "이지훈 50000*"}) {
            assertThat(KakaoTemplate.isSafe(value)).as(value).isFalse();
        }
    }

    @Test
    void 이름이_없으면_상대라고_쓴다() {
        assertThat(KakaoTemplate.INVITED.body(null)).isEqualTo("상대님이 초대했어요.\n3분 안에 열어 주세요.");
    }
}
