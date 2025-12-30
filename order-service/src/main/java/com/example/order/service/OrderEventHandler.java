package com.example.order.service;

import com.example.order.entity.Order;
import com.example.order.entity.OrderStatus;
import com.example.order.entity.ProcessedEvent;
import com.example.order.event.InventoryReservedEvent;
import com.example.order.event.InventoryRevertEvent;
import com.example.order.event.PaymentCompletedEvent;
import com.example.order.event.PaymentFailedEvent;
import com.example.order.repository.OrderRepository;
import com.example.order.repository.ProcessedEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.transaction.Transactional;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * 주문 서비스의 이벤트 컨슈머.
 * - payment.completed / payment.failed / inventory.reserved / inventory.revert 를 수신해 주문 상태를 전이한다.
 * - processed_event 테이블을 이용해 멱등성을 보장한다.
 */
@Service
@RequiredArgsConstructor
public class OrderEventHandler {

    private static final Logger log = LoggerFactory.getLogger(OrderEventHandler.class);
    private final OrderRepository orderRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional // JPA 트랜잭션으로 상태 업데이트
    @KafkaListener(topics = "payment.completed", groupId = "order-service") // 결제 성공 이벤트 수신
    public void handlePaymentCompleted(String message) throws Exception {
        PaymentCompletedEvent event = objectMapper.readValue(message, PaymentCompletedEvent.class); // JSON → 이벤트 객체
        // Idempotency: 이미 처리한 이벤트는 무시
        if (isProcessed(event.getEventId())) {
            return;
        }
        Optional<Order> orderOpt = orderRepository.findByOrderId(event.getOrderId()); // 주문 조회
        if (orderOpt.isEmpty()) { // 없는 주문이면 처리 기록만 남김
            log.warn("Order not found for payment.completed {}", event.getOrderId());
            markProcessed(event.getEventId()); // 멱등 기록만
            return;
        }
        Order order = orderOpt.get(); // 엔티티 추출
        order.setStatus(OrderStatus.PAID); // 결제 성공 상태 적용
        orderRepository.save(order); // DB 업데이트
        markProcessed(event.getEventId()); // 멱등 기록
    }

    @Transactional
    @KafkaListener(topics = "payment.failed", groupId = "order-service") // 결제 실패 이벤트 수신
    public void handlePaymentFailed(String message) throws Exception {
        PaymentFailedEvent event = objectMapper.readValue(message, PaymentFailedEvent.class); // 역직렬화
        if (isProcessed(event.getEventId())) {
            return;
        }
        orderRepository.findByOrderId(event.getOrderId())
                .ifPresent(order -> {
                    order.setStatus(OrderStatus.CANCELLED); // 결제 실패 → 취소
                    orderRepository.save(order); // 상태 저장
                });
        markProcessed(event.getEventId()); // 멱등 기록
    }

    @Transactional
    @KafkaListener(topics = "inventory.reserved", groupId = "order-service") // 재고 확보 성공 수신
    public void handleInventoryReserved(String message) throws Exception {
        InventoryReservedEvent event = objectMapper.readValue(message, InventoryReservedEvent.class); // 역직렬화
        if (isProcessed(event.getEventId())) {
            return;
        }
        orderRepository.findByOrderId(event.getOrderId())
                .ifPresent(order -> {
                    order.setStatus(OrderStatus.COMPLETED); // 재고 확보 성공 → 완료
                    orderRepository.save(order); // 저장
                });
        markProcessed(event.getEventId()); // 멱등 기록
    }

    @Transactional
    @KafkaListener(topics = "inventory.revert", groupId = "order-service") // 재고 확보 실패 수신
    public void handleInventoryRevert(String message) throws Exception {
        InventoryRevertEvent event = objectMapper.readValue(message, InventoryRevertEvent.class); // 역직렬화
        if (isProcessed(event.getEventId())) {
            return;
        }
        orderRepository.findByOrderId(event.getOrderId())
                .ifPresent(order -> {
                    order.setStatus(OrderStatus.CANCELLED); // 재고 확보 실패 → 취소
                    orderRepository.save(order); // 저장
                });
        markProcessed(event.getEventId()); // 멱등 기록
    }

    private boolean isProcessed(String eventId) {
        return processedEventRepository.findById(eventId).isPresent(); // 멱등 체크
    }

    private void markProcessed(String eventId) {
        processedEventRepository.save(new ProcessedEvent(eventId)); // 멱등 기록
    }
}

