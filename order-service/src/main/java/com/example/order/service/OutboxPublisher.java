package com.example.order.service;

import com.example.order.entity.OutboxEvent;
import com.example.order.entity.OutboxStatus;
import com.example.order.repository.OutboxEventRepository;
import jakarta.transaction.Transactional;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component // Outbox를 주기적으로 읽어 Kafka로 발행하는 컴포넌트
@RequiredArgsConstructor
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private final OutboxEventRepository outboxEventRepository; // outbox 테이블 접근
    private final KafkaTemplate<String, String> kafkaTemplate; // Kafka 전송

    @Scheduled(fixedDelay = 2000)
    public void publishPendingEvents() {
        // Outbox를 소량(batch)씩 읽어 순차 전송 (PENDING + FAILED 재시도 → at-least-once)
        List<OutboxEvent> events = outboxEventRepository.findTop10ByStatusInOrderByIdAsc(
                Stream.of(OutboxStatus.PENDING, OutboxStatus.FAILED).collect(Collectors.toList()));
        events.forEach(this::publishSingle);
    }

    @Transactional
    protected void publishSingle(OutboxEvent event) {
        try {
            // Kafka 트랜잭션으로 묶어 Outbox 상태 업데이트 전송 실패 시 롤백 가능
            kafkaTemplate.executeInTransaction(kt -> {
                // topic: order.created → payment-service가 소비
                //         payment.completed/payment.failed → order-service, inventory-service가 소비
                //         inventory.reserved/revert → order-service가 소비
                kt.send(event.getTopic(), event.getAggregateId(), event.getPayload()); // key=aggregateId로 파티셔닝 → 동일 주문 순서 보장
                return null;
            });
            event.setStatus(OutboxStatus.SENT);
        } catch (Exception ex) {
            log.error("Outbox publish failed id={} topic={}", event.getId(), event.getTopic(), ex);
            event.setStatus(OutboxStatus.FAILED);
        } finally {
            event.setUpdatedAt(OffsetDateTime.now()); // 갱신 시간 기록
            outboxEventRepository.save(event);        // 상태(SENT/FAILED) 반영
        }
    }
}

