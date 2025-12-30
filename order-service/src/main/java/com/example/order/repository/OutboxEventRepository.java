package com.example.order.repository;

import com.example.order.entity.OutboxEvent;
import com.example.order.entity.OutboxStatus;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {
    List<OutboxEvent> findTop10ByStatusOrderByIdAsc(OutboxStatus status);

    // PENDING, FAILED 둘 다 재전송 대상으로 조회 (at-least-once 재시도)
    List<OutboxEvent> findTop10ByStatusInOrderByIdAsc(List<OutboxStatus> statuses);
}

