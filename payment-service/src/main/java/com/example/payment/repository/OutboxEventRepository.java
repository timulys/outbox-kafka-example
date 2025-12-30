package com.example.payment.repository;

import com.example.payment.entity.OutboxEvent;
import com.example.payment.entity.OutboxStatus;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {
    List<OutboxEvent> findTop10ByStatusOrderByIdAsc(OutboxStatus status);

    // PENDING, FAILED 모두 조회 (재전송 포함)
    List<OutboxEvent> findTop10ByStatusInOrderByIdAsc(List<OutboxStatus> statuses);
}

