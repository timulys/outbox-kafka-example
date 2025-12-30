package com.example.order.service;

import com.example.order.entity.Order;
import com.example.order.entity.OrderStatus;
import com.example.order.entity.ProcessedEvent;
import com.example.order.repository.OrderRepository;
import com.example.order.repository.ProcessedEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * OrderEventHandler 유닛 테스트
 * 
 * 테스트 대상: Kafka 이벤트 수신 및 주문 상태 전이
 * 테스트 범위:
 * - payment.completed 이벤트 처리 → PAID 상태 전이
 * - payment.failed 이벤트 처리 → CANCELLED 상태 전이
 * - inventory.reserved 이벤트 처리 → COMPLETED 상태 전이
 * - inventory.revert 이벤트 처리 → CANCELLED 상태 전이
 * - 멱등성 보장 (중복 이벤트 무시)
 * - 존재하지 않는 주문에 대한 처리
 */
@ExtendWith(MockitoExtension.class)
class OrderEventHandlerTest {

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper();

    @InjectMocks
    private OrderEventHandler orderEventHandler;

    private Order pendingOrder;
    private Order paidOrder;

    @BeforeEach
    void setUp() {
        pendingOrder = new Order();
        pendingOrder.setId(1L);
        pendingOrder.setOrderId("order-123");
        pendingOrder.setProductId("PROD-001");
        pendingOrder.setQuantity(2);
        pendingOrder.setAmount(BigDecimal.valueOf(500));
        pendingOrder.setStatus(OrderStatus.PENDING);

        paidOrder = new Order();
        paidOrder.setId(2L);
        paidOrder.setOrderId("order-456");
        paidOrder.setProductId("PROD-002");
        paidOrder.setQuantity(1);
        paidOrder.setAmount(BigDecimal.valueOf(300));
        paidOrder.setStatus(OrderStatus.PAID);
    }

    @Nested
    @DisplayName("payment.completed 이벤트 처리 테스트")
    class PaymentCompletedTests {

        @Test
        @DisplayName("결제 완료 이벤트 수신 시 주문 상태가 PAID로 변경된다")
        void handlePaymentCompleted_success() throws Exception {
            // Given
            String eventId = "event-001";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123",
                    "productId": "PROD-001",
                    "quantity": 2,
                    "amount": 500
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(orderRepository.findByOrderId("order-123")).thenReturn(Optional.of(pendingOrder));
            when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));

            // When
            orderEventHandler.handlePaymentCompleted(message);

            // Then
            assertThat(pendingOrder.getStatus()).isEqualTo(OrderStatus.PAID);
            verify(orderRepository).save(pendingOrder);
            verify(processedEventRepository).save(any(ProcessedEvent.class));
        }

        @Test
        @DisplayName("이미 처리된 이벤트는 무시된다 (멱등성)")
        void handlePaymentCompleted_duplicateEvent_ignored() throws Exception {
            // Given
            String eventId = "event-duplicate";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123"
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId))
                    .thenReturn(Optional.of(new ProcessedEvent(eventId)));

            // When
            orderEventHandler.handlePaymentCompleted(message);

            // Then
            verify(orderRepository, never()).findByOrderId(anyString());
            verify(orderRepository, never()).save(any(Order.class));
        }

        @Test
        @DisplayName("존재하지 않는 주문에 대한 이벤트는 처리 기록만 남긴다")
        void handlePaymentCompleted_orderNotFound() throws Exception {
            // Given
            String eventId = "event-002";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "non-existent-order"
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(orderRepository.findByOrderId("non-existent-order")).thenReturn(Optional.empty());

            // When
            orderEventHandler.handlePaymentCompleted(message);

            // Then
            verify(orderRepository, never()).save(any(Order.class));
            verify(processedEventRepository).save(any(ProcessedEvent.class));
        }
    }

    @Nested
    @DisplayName("payment.failed 이벤트 처리 테스트")
    class PaymentFailedTests {

        @Test
        @DisplayName("결제 실패 이벤트 수신 시 주문 상태가 CANCELLED로 변경된다")
        void handlePaymentFailed_success() throws Exception {
            // Given
            String eventId = "event-003";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123",
                    "reason": "insufficient funds"
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(orderRepository.findByOrderId("order-123")).thenReturn(Optional.of(pendingOrder));
            when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));

            // When
            orderEventHandler.handlePaymentFailed(message);

            // Then
            assertThat(pendingOrder.getStatus()).isEqualTo(OrderStatus.CANCELLED);
            verify(orderRepository).save(pendingOrder);
            verify(processedEventRepository).save(any(ProcessedEvent.class));
        }

        @Test
        @DisplayName("이미 처리된 결제 실패 이벤트는 무시된다")
        void handlePaymentFailed_duplicateEvent_ignored() throws Exception {
            // Given
            String eventId = "event-duplicate";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123"
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId))
                    .thenReturn(Optional.of(new ProcessedEvent(eventId)));

            // When
            orderEventHandler.handlePaymentFailed(message);

            // Then
            verify(orderRepository, never()).save(any(Order.class));
        }
    }

    @Nested
    @DisplayName("inventory.reserved 이벤트 처리 테스트")
    class InventoryReservedTests {

        @Test
        @DisplayName("재고 예약 성공 이벤트 수신 시 주문 상태가 COMPLETED로 변경된다")
        void handleInventoryReserved_success() throws Exception {
            // Given
            String eventId = "event-004";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-456",
                    "productId": "PROD-002",
                    "quantity": 1
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(orderRepository.findByOrderId("order-456")).thenReturn(Optional.of(paidOrder));
            when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));

            // When
            orderEventHandler.handleInventoryReserved(message);

            // Then
            assertThat(paidOrder.getStatus()).isEqualTo(OrderStatus.COMPLETED);
            verify(orderRepository).save(paidOrder);
            verify(processedEventRepository).save(any(ProcessedEvent.class));
        }

        @Test
        @DisplayName("이미 처리된 재고 예약 이벤트는 무시된다")
        void handleInventoryReserved_duplicateEvent_ignored() throws Exception {
            // Given
            String eventId = "event-duplicate";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-456"
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId))
                    .thenReturn(Optional.of(new ProcessedEvent(eventId)));

            // When
            orderEventHandler.handleInventoryReserved(message);

            // Then
            verify(orderRepository, never()).save(any(Order.class));
        }
    }

    @Nested
    @DisplayName("inventory.revert 이벤트 처리 테스트")
    class InventoryRevertTests {

        @Test
        @DisplayName("재고 복구 이벤트 수신 시 주문 상태가 CANCELLED로 변경된다")
        void handleInventoryRevert_success() throws Exception {
            // Given
            String eventId = "event-005";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-456",
                    "reason": "insufficient stock"
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(orderRepository.findByOrderId("order-456")).thenReturn(Optional.of(paidOrder));
            when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));

            // When
            orderEventHandler.handleInventoryRevert(message);

            // Then
            assertThat(paidOrder.getStatus()).isEqualTo(OrderStatus.CANCELLED);
            verify(orderRepository).save(paidOrder);
            verify(processedEventRepository).save(any(ProcessedEvent.class));
        }

        @Test
        @DisplayName("이미 처리된 재고 복구 이벤트는 무시된다")
        void handleInventoryRevert_duplicateEvent_ignored() throws Exception {
            // Given
            String eventId = "event-duplicate";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-456"
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId))
                    .thenReturn(Optional.of(new ProcessedEvent(eventId)));

            // When
            orderEventHandler.handleInventoryRevert(message);

            // Then
            verify(orderRepository, never()).save(any(Order.class));
        }
    }

    @Nested
    @DisplayName("예외 처리 테스트")
    class ExceptionTests {

        @Test
        @DisplayName("잘못된 JSON 형식의 메시지 수신 시 예외가 발생한다")
        void handlePaymentCompleted_invalidJson_throwsException() {
            // Given
            String invalidMessage = "not a valid json";

            // When & Then
            assertThatThrownBy(() -> orderEventHandler.handlePaymentCompleted(invalidMessage))
                    .isInstanceOf(Exception.class);
        }
    }
}

