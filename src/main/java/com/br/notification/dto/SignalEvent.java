package com.br.notification.dto;

import java.time.LocalDate;
import java.util.List;

/** EVT-01 signal 본문 중 알림함, 카카오톡, 화면 맞추기에 쓰는 값. 시각은 본문에 없어 Kafka 메시지 시각을 쓴다. */
public record SignalEvent(String type, Long contractId, Long version, List<Long> targetUserIds, Long lenderUserId,
        Long borrowerUserId, Boolean inPerson, String actorNameMasked, Long transferId, Long senderUserId, LocalDate dueDate) {
}
