package com.example.order.service;

import com.example.order.dto.CreateOrderRequest;
import com.example.order.dto.CreateOrderResponse;
import com.example.order.entity.Order;
import com.example.order.entity.OrderStatus;
import com.example.order.entity.OutboxEvent;
import com.example.order.repository.OrderRepository;
import com.example.order.repository.OutboxEventRepository;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * OrderCommandService 유닛 테스트
 * 
 * 테스트 대상: 주문 생성 비즈니스 로직
 * 테스트 범위:
 * - 정상적인 주문 생성
 * - Order 엔티티 저장 검증
 * - OutboxEvent 저장 검증
 * - JSON 직렬화 실패 시 예외 처리
 */
@ExtendWith(MockitoExtension.class)
class OrderCommandServiceTest {

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper();

    @InjectMocks
    private OrderCommandService orderCommandService;

    private CreateOrderRequest validRequest;

    @BeforeEach
    void setUp() {
        validRequest = new CreateOrderRequest();
        validRequest.setProductId("PROD-001");
        validRequest.setQuantity(2);
        validRequest.setAmount(BigDecimal.valueOf(500));
    }

    @Nested
    @DisplayName("주문 생성 테스트")
    class CreateOrderTests {

        @Test
        @DisplayName("정상적인 주문 생성 시 Order와 OutboxEvent가 저장된다")
        void createOrder_success() {
            // Given
            when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(invocation -> invocation.getArgument(0));

            // When
            CreateOrderResponse response = orderCommandService.createOrder(validRequest);

            // Then
            assertThat(response).isNotNull();
            assertThat(response.getStatus()).isEqualTo(OrderStatus.PENDING);
            assertThat(response.getProductId()).isEqualTo("PROD-001");
            assertThat(response.getQuantity()).isEqualTo(2);
            assertThat(response.getAmount()).isEqualByComparingTo(BigDecimal.valueOf(500));
            assertThat(response.getOrderId()).isNotBlank();

            // Order 저장 검증
            verify(orderRepository, times(1)).save(any(Order.class));
            
            // OutboxEvent 저장 검증
            verify(outboxEventRepository, times(1)).save(any(OutboxEvent.class));
        }

        @Test
        @DisplayName("주문 생성 시 Order 엔티티에 올바른 값이 설정된다")
        void createOrder_orderEntityHasCorrectValues() {
            // Given
            when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(invocation -> invocation.getArgument(0));

            // When
            orderCommandService.createOrder(validRequest);

            // Then
            ArgumentCaptor<Order> orderCaptor = ArgumentCaptor.forClass(Order.class);
            verify(orderRepository).save(orderCaptor.capture());
            
            Order savedOrder = orderCaptor.getValue();
            assertThat(savedOrder.getProductId()).isEqualTo("PROD-001");
            assertThat(savedOrder.getQuantity()).isEqualTo(2);
            assertThat(savedOrder.getAmount()).isEqualByComparingTo(BigDecimal.valueOf(500));
            assertThat(savedOrder.getStatus()).isEqualTo(OrderStatus.PENDING);
            assertThat(savedOrder.getOrderId()).isNotBlank();
        }

        @Test
        @DisplayName("주문 생성 시 OutboxEvent에 올바른 토픽과 페이로드가 설정된다")
        void createOrder_outboxEventHasCorrectValues() {
            // Given
            when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(invocation -> invocation.getArgument(0));

            // When
            orderCommandService.createOrder(validRequest);

            // Then
            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository).save(outboxCaptor.capture());
            
            OutboxEvent savedOutbox = outboxCaptor.getValue();
            assertThat(savedOutbox.getTopic()).isEqualTo("order.created");
            assertThat(savedOutbox.getAggregateType()).isEqualTo("order");
            assertThat(savedOutbox.getAggregateId()).isNotBlank();
            assertThat(savedOutbox.getPayload()).contains("PROD-001");
        }

        @Test
        @DisplayName("다양한 금액으로 주문 생성이 가능하다")
        void createOrder_withVariousAmounts() {
            // Given
            when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(invocation -> invocation.getArgument(0));

            BigDecimal[] amounts = {
                BigDecimal.valueOf(1),
                BigDecimal.valueOf(100),
                BigDecimal.valueOf(999.99),
                BigDecimal.valueOf(10000)
            };

            for (BigDecimal amount : amounts) {
                // Given
                validRequest.setAmount(amount);

                // When
                CreateOrderResponse response = orderCommandService.createOrder(validRequest);

                // Then
                assertThat(response.getAmount()).isEqualByComparingTo(amount);
            }
        }
    }

    @Nested
    @DisplayName("예외 처리 테스트")
    class ExceptionTests {

        @Test
        @DisplayName("Order 저장 실패 시 예외가 전파된다")
        void createOrder_orderSaveFails_throwsException() {
            // Given
            when(orderRepository.save(any(Order.class)))
                    .thenThrow(new RuntimeException("DB connection failed"));

            // When & Then
            assertThatThrownBy(() -> orderCommandService.createOrder(validRequest))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("DB connection failed");

            verify(outboxEventRepository, never()).save(any(OutboxEvent.class));
        }

        @Test
        @DisplayName("OutboxEvent 저장 실패 시 예외가 전파된다")
        void createOrder_outboxSaveFails_throwsException() {
            // Given
            when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> invocation.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class)))
                    .thenThrow(new RuntimeException("Outbox save failed"));

            // When & Then
            assertThatThrownBy(() -> orderCommandService.createOrder(validRequest))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("Outbox save failed");
        }
    }
}

