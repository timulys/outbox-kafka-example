package com.example.payment.service;

import com.example.payment.entity.OutboxEvent;
import com.example.payment.entity.OutboxStatus;
import com.example.payment.entity.Payment;
import com.example.payment.entity.PaymentStatus;
import com.example.payment.entity.ProcessedEvent;
import com.example.payment.event.OrderCreatedEvent;
import com.example.payment.event.PaymentCompletedEvent;
import com.example.payment.event.PaymentFailedEvent;
import com.example.payment.repository.OutboxEventRepository;
import com.example.payment.repository.PaymentRepository;
import com.example.payment.repository.ProcessedEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.transaction.Transactional;
import java.math.BigDecimal;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * 결제 서비스의 이벤트 컨슈머 + 결제 비즈니스 처리기.
 * - order.created를 수신해 승인/거절을 결정하고 Payment를 저장한다.
 * - 성공/실패 이벤트를 Outbox에 적재해 order-service / inventory-service로 전파한다.
 * - processed_event 테이블로 멱등성을 보장한다.
 */
@Service
@RequiredArgsConstructor
public class PaymentProcessor {

    private static final Logger log = LoggerFactory.getLogger(PaymentProcessor.class);
    private final PaymentRepository paymentRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional // DB 트랜잭션(결제 저장 + outbox 적재)
    @KafkaListener(topics = "order.created", groupId = "payment-service") // 주문 생성 이벤트 수신
    public void handleOrderCreated(String message) throws Exception {
        OrderCreatedEvent event = objectMapper.readValue(message, OrderCreatedEvent.class); // JSON → 객체
        // Idempotency: 이미 처리한 이벤트면 중복 결제 생성 방지
        if (processedEventRepository.findById(event.getEventId()).isPresent()) {
            return;
        }

        boolean success = shouldApprove(event.getAmount()); // 데모 규칙: 800 이하만 승인
        Payment payment = new Payment();
        payment.setEventId(event.getEventId()); // 이벤트 ID(추적/멱등)
        payment.setOrderId(event.getOrderId()); // 주문 ID
        payment.setProductId(event.getProductId()); // 상품 ID
        payment.setQuantity(event.getQuantity()); // 수량
        payment.setAmount(event.getAmount()); // 금액
        payment.setStatus(success ? PaymentStatus.COMPLETED : PaymentStatus.FAILED); // 승인/거절
        paymentRepository.save(payment); // 결제 결과 저장

        if (success) {
            PaymentCompletedEvent completed = new PaymentCompletedEvent();
            completed.setTraceId(event.getTraceId()); // 추적 ID 전파
            completed.setOrderId(event.getOrderId());
            completed.setProductId(event.getProductId());
            completed.setQuantity(event.getQuantity());
            completed.setAmount(event.getAmount());
            enqueueOutbox("payment.completed", event.getOrderId(), completed); // 성공 이벤트 적재 (order-service, inventory-service가 소비)
        } else {
            PaymentFailedEvent failed = new PaymentFailedEvent();
            failed.setTraceId(event.getTraceId()); // 추적 ID 전파
            failed.setOrderId(event.getOrderId());
            failed.setProductId(event.getProductId());
            failed.setQuantity(event.getQuantity());
            failed.setAmount(event.getAmount());
            failed.setReason("payment declined (demo rule)"); // 실패 사유
            enqueueOutbox("payment.failed", event.getOrderId(), failed); // 실패 이벤트 적재 (order-service가 소비)
        }

        processedEventRepository.save(new ProcessedEvent(event.getEventId())); // 멱등 처리 기록
    }

    private boolean shouldApprove(BigDecimal amount) {
        // 데모용 룰: 800 초과 금액이면 실패
        return amount.compareTo(BigDecimal.valueOf(800)) <= 0;
    }

    private void enqueueOutbox(String topic, String aggregateId, Object eventPayload) {
        try {
            String payload = objectMapper.writeValueAsString(eventPayload);
            OutboxEvent outbox = new OutboxEvent();
            outbox.setAggregateType("payment");
            outbox.setAggregateId(aggregateId);
            outbox.setTopic(topic);
            outbox.setPayload(payload);
            outbox.setStatus(OutboxStatus.PENDING);
            // 트랜잭션 내에 Outbox를 적재하고 이후 퍼블리셔가 Kafka로 전송
            outboxEventRepository.save(outbox);
        } catch (Exception e) {
            log.error("Failed to enqueue outbox for topic {}", topic, e);
            throw new IllegalStateException(e);
        }
    }
}

