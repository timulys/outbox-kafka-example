package com.example.inventory.service;

import com.example.inventory.entity.InventoryItem;
import com.example.inventory.entity.OutboxEvent;
import com.example.inventory.entity.OutboxStatus;
import com.example.inventory.entity.ProcessedEvent;
import com.example.inventory.event.InventoryReservedEvent;
import com.example.inventory.event.InventoryRevertEvent;
import com.example.inventory.event.PaymentCompletedEvent;
import com.example.inventory.repository.InventoryItemRepository;
import com.example.inventory.repository.OutboxEventRepository;
import com.example.inventory.repository.ProcessedEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.transaction.Transactional;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * 재고 서비스의 이벤트 컨슈머.
 * - payment.completed를 수신하여 재고 차감/실패 판단을 수행한다.
 * - 결과를 Outbox에 적재해 inventory.reserved / inventory.revert를 발행한다.
 * - processed_event 테이블로 멱등성을 보장한다.
 */
@Service
@RequiredArgsConstructor
public class InventoryEventHandler {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventHandler.class);
    private final InventoryItemRepository inventoryItemRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional // 재고 차감 + outbox 적재를 하나의 트랜잭션으로 처리
    @KafkaListener(topics = "payment.completed", groupId = "inventory-service") // 결제 성공 이벤트 수신
    public void handlePaymentCompleted(String message) throws Exception {
        PaymentCompletedEvent event = objectMapper.readValue(message, PaymentCompletedEvent.class); // JSON → 객체
        // Idempotency: 동일 eventId 재처리 방지
        if (processedEventRepository.findById(event.getEventId()).isPresent()) {
            return;
        }
        AtomicBoolean reserved = new AtomicBoolean(false);

        InventoryItem item = inventoryItemRepository.findByProductId(event.getProductId())
                .orElseGet(() -> {
                    InventoryItem created = new InventoryItem(); // 상품 없으면 신규 생성
                    created.setProductId(event.getProductId());
                    created.setAvailableQuantity(10); // 데모 기본 재고(없으면 10개 생성)
                    return inventoryItemRepository.save(created);
                });

        if (item.getAvailableQuantity() >= event.getQuantity()) { // 재고 충분
            item.setAvailableQuantity(item.getAvailableQuantity() - event.getQuantity()); // 차감
            inventoryItemRepository.save(item); // 재고 업데이트
            reserved.set(true); // 성공 플래그
        }

        if (reserved.get()) {
            InventoryReservedEvent reservedEvent = new InventoryReservedEvent();
            reservedEvent.setTraceId(event.getTraceId()); // 추적 ID 전파
            reservedEvent.setOrderId(event.getOrderId());
            reservedEvent.setProductId(event.getProductId());
            reservedEvent.setQuantity(event.getQuantity());
            enqueueOutbox("inventory.reserved", event.getOrderId(), reservedEvent); // 성공 이벤트 → order 소비
        } else {
            InventoryRevertEvent revertEvent = new InventoryRevertEvent();
            revertEvent.setTraceId(event.getTraceId()); // 추적 ID 전파
            revertEvent.setOrderId(event.getOrderId());
            revertEvent.setProductId(event.getProductId());
            revertEvent.setQuantity(event.getQuantity());
            revertEvent.setReason("insufficient stock"); // 부족 사유
            enqueueOutbox("inventory.revert", event.getOrderId(), revertEvent); // 실패 이벤트 → order 소비
        }

        processedEventRepository.save(new ProcessedEvent(event.getEventId())); // 멱등 기록
    }

    private void enqueueOutbox(String topic, String aggregateId, Object payload) {
        try {
            String body = objectMapper.writeValueAsString(payload);
            OutboxEvent outbox = new OutboxEvent();
            outbox.setAggregateType("inventory");
            outbox.setAggregateId(aggregateId);
            outbox.setTopic(topic);
            outbox.setPayload(body);
            outbox.setStatus(OutboxStatus.PENDING);
            // 재고 업데이트 트랜잭션과 함께 Outbox 적재
            outboxEventRepository.save(outbox);
        } catch (Exception e) {
            log.error("Failed to enqueue inventory outbox {}", topic, e);
            throw new IllegalStateException(e);
        }
    }
}

