package com.br.notification.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class KakaoTemplateTest {

    @ParameterizedTest
    @EnumSource(KakaoTemplate.class)
    void 모든_문구가_길이를_지키고_정한_글자만_쓴다(KakaoTemplate template) {
        String value = template == KakaoTemplate.DUE_IN_DAYS ? "7" : "남**수";

        assertThat(KakaoTemplate.fits(template.title(value), template.body(value))).isTrue();
        assertThat(template.button.label.length()).isLessThanOrEqualTo(8);
        assertThat(template.title(value) + template.body(value)).matches("[가-힣A-Z0-9 .,*\\n]+")
                .doesNotContainPattern("\\d원");
        assertThat(template.isSafe(value)).isTrue();
        assertThat(KakaoTemplate.buttonOf(template.type())).contains(template.button);
    }

    /** user와 contract가 이름을 가리는 모양(INT-USR-02 nameMasked) */
    @ParameterizedTest
    @ValueSource(strings = {"*", "김*", "홍*동", "남**수", "J****"})
    void 가린_이름은_문구에_넣는다(String name) {
        assertThat(KakaoTemplate.INVITED.isSafe(name)).isTrue();
    }

    @Test
    void 전체_이름이나_금액_날짜는_문구에_넣지_못한다() {
        for (String value : new String[] {"이지훈", "50,000원", "2026-12-31", "10", "이지훈 50000*", "50000*", "홍*동님이",
                "홍길동*", "５０００*원", "５*원", "*".repeat(51)}) {
            assertThat(KakaoTemplate.INVITED.isSafe(value)).as(value).isFalse();
            assertThat(KakaoTemplate.DUE_IN_DAYS.isSafe(value)).as(value).isFalse();
        }
    }

    @Test
    void 남은_날_문구에는_날_수만_이름_문구에는_이름만_넣는다() {
        assertThat(KakaoTemplate.DUE_IN_DAYS.isSafe("7")).isTrue();
        assertThat(KakaoTemplate.DUE_IN_DAYS.isSafe(null)).isFalse();
        assertThat(KakaoTemplate.DUE_IN_DAYS.isSafe("가*")).isFalse();
        assertThat(KakaoTemplate.INVITED.isSafe("7")).isFalse();
        assertThat(KakaoTemplate.INVITED.isSafe(null)).isTrue();
    }

    /** 초대받은 사람은 수락하기 전에 약속 상세를 읽지 못한다(API-CTR-02 NOT_PARTY). */
    @Test
    void 초대는_약속_상세가_아니라_초대_열기_화면을_연다() {
        assertThat(KakaoTemplate.INVITED.button.link(7L)).isEqualTo("baroborrow://connect/open/7");
        assertThat(KakaoTemplate.PEER_SIGNED.button.link(7L)).isEqualTo("baroborrow://contract/7");
    }

    @Test
    void 이름이_없으면_상대라고_쓴다() {
        assertThat(KakaoTemplate.INVITED.body(null)).isEqualTo("상대님이 초대했어요.\n3분 안에 열어 주세요.");
    }
}
