package com.br.notification.client;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;

/** user-service 내부 API. X-Service-Token과 오류 변환은 common의 FeignCommonConfig가, 시간 제한은 application.yaml이 건다. */
@FeignClient(name = "user", url = "${br.user.base-url}")
public interface UserClient {

    /** INT-USR-08 카카오톡 받을 번호. 없거나 탈퇴한 회원이면 404 MEMBER_NOT_FOUND. */
    @GetMapping("/internal/users/{userId}/phone")
    UserPhoneResponse getPhone(@PathVariable("userId") long userId);
}
