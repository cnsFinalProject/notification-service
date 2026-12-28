package com.br.notification.client;

/** 가리지 않은 휴대폰 번호(숫자만). 로그에 남지 않게 toString을 가린다. */
public record UserPhoneResponse(String phone) {

    @Override
    public String toString() {
        return "UserPhoneResponse[***]";
    }
}
