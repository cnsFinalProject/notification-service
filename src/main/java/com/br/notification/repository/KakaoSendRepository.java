package com.br.notification.repository;

import com.br.notification.entity.KakaoSend;
import com.br.notification.entity.KakaoSendStatus;
import java.time.Instant;
import java.util.List;
import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;

/** 상태 변경은 한 건씩 바로 커밋한다. SENS를 부르는 동안 DB 트랜잭션을 잡고 있지 않는다. */
public interface KakaoSendRepository extends JpaRepository<KakaoSend, Long> {

    List<KakaoSend> findByStatusOrderById(KakaoSendStatus status, Limit limit);

    List<KakaoSend> findByStatusAndIdGreaterThanOrderById(KakaoSendStatus status, long id, Limit limit);

    /** 한 번도 다시 보내지 않은 실패 중 실패한 지 기다릴 만큼 지난 것. 처음 보낸 지 오래됐거나 발송을 켜기 전 소식은 뺀다. */
    @Query("""
            select s from KakaoSend s
             where s.status = com.br.notification.entity.KakaoSendStatus.FAILED
               and s.retryCount = 0
               and s.updatedAt <= :failedBefore
               and s.sentAt >= :sentAfter
               and s.createdAt >= :sendFrom
             order by s.id
            """)
    List<KakaoSend> findRetryable(Instant failedBefore, Instant sentAfter, Instant sendFrom, Limit limit);

    /** 보내기 전에 SENDING으로 먼저 커밋한다. 0이면 다른 서버가 이미 집었다. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update KakaoSend s
               set s.status = com.br.notification.entity.KakaoSendStatus.SENDING, s.retryCount = :retryCount,
                   s.sentAt = :now, s.messageId = null, s.failReason = null, s.updatedBy = :actor
             where s.id = :id and s.status = :from and s.retryCount = 0
            """)
    int claim(long id, KakaoSendStatus from, int retryCount, Instant now, String actor);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update KakaoSend s
               set s.status = :to, s.messageId = coalesce(:messageId, s.messageId), s.failReason = :failReason,
                   s.updatedAt = :now, s.updatedBy = :actor
             where s.id = :id and s.status = :from
            """)
    int finish(long id, KakaoSendStatus from, KakaoSendStatus to, String messageId, String failReason, Instant now,
            String actor);

    /** 보내는 중에 서버가 꺼졌거나 결과를 끝내 못 받은 건. 갔을 수도 있어 다시 보내지 않는다. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update KakaoSend s
               set s.status = com.br.notification.entity.KakaoSendStatus.UNKNOWN, s.failReason = 'NO_RESULT',
                   s.updatedBy = :actor
             where s.status = :from and s.sentAt < :before
            """)
    int giveUp(KakaoSendStatus from, Instant before, String actor);
}
