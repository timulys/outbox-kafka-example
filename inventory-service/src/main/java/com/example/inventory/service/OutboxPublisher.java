package com.example.inventory.service;

import com.example.inventory.entity.OutboxEvent;
import com.example.inventory.entity.OutboxStatus;
import com.example.inventory.repository.OutboxEventRepository;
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

@Component // 재고 서비스 Outbox → Kafka 퍼블리셔
@RequiredArgsConstructor
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private final OutboxEventRepository outboxEventRepository; // outbox 테이블 접근
    private final KafkaTemplate<String, String> kafkaTemplate; // Kafka 전송

    @Scheduled(fixedDelay = 2000)
    public void publishPending() {
        // Outbox를 소량 배치로 읽어 순차 전송
        List<OutboxEvent> events = outboxEventRepository.findTop10ByStatusInOrderByIdAsc(
                Stream.of(OutboxStatus.PENDING, OutboxStatus.FAILED).collect(Collectors.toList()));
        events.forEach(this::publishSingle);
    }

    @Transactional
    protected void publishSingle(OutboxEvent event) {
        try {
            // Kafka 트랜잭션으로 메시지 전송과 상태 변경을 묶어 일관성 확보
            kafkaTemplate.executeInTransaction(kt -> {
                kt.send(event.getTopic(), event.getAggregateId(), event.getPayload()); // key=aggregateId로 순서 보존
                return null;
            });
            event.setStatus(OutboxStatus.SENT);
        } catch (Exception ex) {
            log.error("Outbox publish failed id={} topic={}", event.getId(), event.getTopic(), ex);
            event.setStatus(OutboxStatus.FAILED);
        } finally {
            event.setUpdatedAt(OffsetDateTime.now()); // 갱신 시간
            outboxEventRepository.save(event);        // 상태 저장
        }
    }
}

