package com.example.inventory.repository;

import com.example.inventory.entity.OutboxEvent;
import com.example.inventory.entity.OutboxStatus;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {
    List<OutboxEvent> findTop10ByStatusOrderByIdAsc(OutboxStatus status);

    // PENDING, FAILED 모두 재전송 대상으로 조회
    List<OutboxEvent> findTop10ByStatusInOrderByIdAsc(List<OutboxStatus> statuses);
}

