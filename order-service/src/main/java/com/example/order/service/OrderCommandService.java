package com.example.order.service;

import com.example.order.dto.CreateOrderRequest;
import com.example.order.dto.CreateOrderResponse;
import com.example.order.entity.Order;
import com.example.order.entity.OrderStatus;
import com.example.order.entity.OutboxEvent;
import com.example.order.event.OrderCreatedEvent;
import com.example.order.repository.OrderRepository;
import com.example.order.repository.OutboxEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.transaction.Transactional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class OrderCommandService {

    private static final Logger log = LoggerFactory.getLogger(OrderCommandService.class);
    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public CreateOrderResponse createOrder(CreateOrderRequest request) {
        // 1) 주문 엔티티 생성 (비즈니스 데이터) - 클라이언트 요청을 내부 도메인 모델로 변환
        Order order = new Order();
        order.setOrderId(UUID.randomUUID().toString());
        order.setProductId(request.getProductId());
        order.setQuantity(request.getQuantity());
        order.setAmount(request.getAmount());
        order.setStatus(OrderStatus.PENDING);
        orderRepository.save(order);// DB insert

        // 2) 동일 트랜잭션에서 Outbox에 기록해 DB와 이벤트 발행 내용을 원자적으로 묶는다.
        //    주문 저장과 이벤트 기록이 함께 커밋되므로 “DB는 성공, 이벤트는 실패”를 줄인다.
        OrderCreatedEvent event = new OrderCreatedEvent();
        event.setOrderId(order.getOrderId());
        event.setProductId(order.getProductId());
        event.setQuantity(order.getQuantity());
        event.setAmount(order.getAmount());

        try {
            String payload = objectMapper.writeValueAsString(event);
            OutboxEvent outbox = new OutboxEvent();
            outbox.setAggregateType("order");
            outbox.setAggregateId(order.getOrderId());
            outbox.setTopic("order.created"); // 주문 생성 이벤트를 payment-service가 소비
            outbox.setPayload(payload); // 직렬화된 이벤트 페이로드
            outboxEventRepository.save(outbox);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize OrderCreatedEvent", e);
            throw new IllegalStateException("Unable to serialize event", e);
        }

        // 3) API 응답은 비동기 프로세스가 진행됨을 알리기 위해 PENDING 상태를 반환
        return new CreateOrderResponse(order.getOrderId(), order.getStatus(), order.getAmount(),
                order.getProductId(), order.getQuantity());
    }
}

