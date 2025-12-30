package com.example.payment.service;

import com.example.payment.entity.OutboxEvent;
import com.example.payment.entity.Payment;
import com.example.payment.entity.PaymentStatus;
import com.example.payment.entity.ProcessedEvent;
import com.example.payment.repository.OutboxEventRepository;
import com.example.payment.repository.PaymentRepository;
import com.example.payment.repository.ProcessedEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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
import static org.mockito.Mockito.*;

/**
 * PaymentProcessor 유닛 테스트
 * 
 * 테스트 대상: 결제 처리 비즈니스 로직
 * 테스트 범위:
 * - order.created 이벤트 수신 및 결제 처리
 * - 금액에 따른 승인/거절 로직 (800 이하 승인)
 * - Payment 엔티티 저장
 * - OutboxEvent 저장 (payment.completed / payment.failed)
 * - 멱등성 보장
 */
@ExtendWith(MockitoExtension.class)
class PaymentProcessorTest {

    @Mock
    private PaymentRepository paymentRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper();

    @InjectMocks
    private PaymentProcessor paymentProcessor;

    @Nested
    @DisplayName("결제 승인 테스트 (금액 <= 800)")
    class PaymentApprovalTests {

        @ParameterizedTest
        @ValueSource(ints = {1, 100, 500, 800})
        @DisplayName("금액이 800 이하이면 결제가 승인되고 COMPLETED 상태가 된다")
        void handleOrderCreated_amountLessThanOrEqual800_approved(int amount) throws Exception {
            // Given
            String eventId = "event-001";
            String message = """
                {
                    "eventId": "%s",
                    "traceId": "trace-001",
                    "orderId": "order-123",
                    "productId": "PROD-001",
                    "quantity": 2,
                    "amount": %d
                }
                """.formatted(eventId, amount);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(paymentRepository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            paymentProcessor.handleOrderCreated(message);

            // Then
            ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
            verify(paymentRepository).save(paymentCaptor.capture());
            assertThat(paymentCaptor.getValue().getStatus()).isEqualTo(PaymentStatus.COMPLETED);

            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository).save(outboxCaptor.capture());
            assertThat(outboxCaptor.getValue().getTopic()).isEqualTo("payment.completed");
        }

        @Test
        @DisplayName("결제 승인 시 Payment 엔티티에 올바른 값이 저장된다")
        void handleOrderCreated_approved_paymentHasCorrectValues() throws Exception {
            // Given
            String eventId = "event-002";
            String message = """
                {
                    "eventId": "%s",
                    "traceId": "trace-002",
                    "orderId": "order-456",
                    "productId": "PROD-002",
                    "quantity": 3,
                    "amount": 600
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(paymentRepository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            paymentProcessor.handleOrderCreated(message);

            // Then
            ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
            verify(paymentRepository).save(paymentCaptor.capture());
            
            Payment savedPayment = paymentCaptor.getValue();
            assertThat(savedPayment.getOrderId()).isEqualTo("order-456");
            assertThat(savedPayment.getProductId()).isEqualTo("PROD-002");
            assertThat(savedPayment.getQuantity()).isEqualTo(3);
            assertThat(savedPayment.getAmount()).isEqualByComparingTo(BigDecimal.valueOf(600));
            assertThat(savedPayment.getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        }
    }

    @Nested
    @DisplayName("결제 거절 테스트 (금액 > 800)")
    class PaymentRejectionTests {

        @ParameterizedTest
        @ValueSource(ints = {801, 1000, 5000, 10000})
        @DisplayName("금액이 800 초과이면 결제가 거절되고 FAILED 상태가 된다")
        void handleOrderCreated_amountGreaterThan800_rejected(int amount) throws Exception {
            // Given
            String eventId = "event-003";
            String message = """
                {
                    "eventId": "%s",
                    "traceId": "trace-003",
                    "orderId": "order-789",
                    "productId": "PROD-003",
                    "quantity": 1,
                    "amount": %d
                }
                """.formatted(eventId, amount);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(paymentRepository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            paymentProcessor.handleOrderCreated(message);

            // Then
            ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
            verify(paymentRepository).save(paymentCaptor.capture());
            assertThat(paymentCaptor.getValue().getStatus()).isEqualTo(PaymentStatus.FAILED);

            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository).save(outboxCaptor.capture());
            assertThat(outboxCaptor.getValue().getTopic()).isEqualTo("payment.failed");
        }

        @Test
        @DisplayName("결제 거절 시 실패 사유가 OutboxEvent 페이로드에 포함된다")
        void handleOrderCreated_rejected_includesReason() throws Exception {
            // Given
            String eventId = "event-004";
            String message = """
                {
                    "eventId": "%s",
                    "traceId": "trace-004",
                    "orderId": "order-999",
                    "productId": "PROD-004",
                    "quantity": 1,
                    "amount": 1000
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(paymentRepository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            paymentProcessor.handleOrderCreated(message);

            // Then
            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository).save(outboxCaptor.capture());
            assertThat(outboxCaptor.getValue().getPayload()).contains("declined");
        }
    }

    @Nested
    @DisplayName("멱등성 테스트")
    class IdempotencyTests {

        @Test
        @DisplayName("이미 처리된 이벤트는 무시된다")
        void handleOrderCreated_duplicateEvent_ignored() throws Exception {
            // Given
            String eventId = "event-duplicate";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123",
                    "amount": 500
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId))
                    .thenReturn(Optional.of(new ProcessedEvent(eventId)));

            // When
            paymentProcessor.handleOrderCreated(message);

            // Then
            verify(paymentRepository, never()).save(any(Payment.class));
            verify(outboxEventRepository, never()).save(any(OutboxEvent.class));
        }

        @Test
        @DisplayName("처리 완료 후 ProcessedEvent가 저장된다")
        void handleOrderCreated_savesProcessedEvent() throws Exception {
            // Given
            String eventId = "event-005";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123",
                    "productId": "PROD-001",
                    "quantity": 1,
                    "amount": 500
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(paymentRepository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            paymentProcessor.handleOrderCreated(message);

            // Then
            ArgumentCaptor<ProcessedEvent> processedCaptor = ArgumentCaptor.forClass(ProcessedEvent.class);
            verify(processedEventRepository).save(processedCaptor.capture());
            assertThat(processedCaptor.getValue().getEventId()).isEqualTo(eventId);
        }
    }

    @Nested
    @DisplayName("OutboxEvent 저장 테스트")
    class OutboxEventTests {

        @Test
        @DisplayName("OutboxEvent에 올바른 aggregateType과 aggregateId가 설정된다")
        void handleOrderCreated_outboxHasCorrectAggregateInfo() throws Exception {
            // Given
            String eventId = "event-006";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-aggregate-test",
                    "productId": "PROD-001",
                    "quantity": 1,
                    "amount": 500
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(paymentRepository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            paymentProcessor.handleOrderCreated(message);

            // Then
            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository).save(outboxCaptor.capture());
            
            OutboxEvent savedOutbox = outboxCaptor.getValue();
            assertThat(savedOutbox.getAggregateType()).isEqualTo("payment");
            assertThat(savedOutbox.getAggregateId()).isEqualTo("order-aggregate-test");
        }
    }

    @Nested
    @DisplayName("예외 처리 테스트")
    class ExceptionTests {

        @Test
        @DisplayName("잘못된 JSON 형식의 메시지 수신 시 예외가 발생한다")
        void handleOrderCreated_invalidJson_throwsException() {
            // Given
            String invalidMessage = "not a valid json";

            // When & Then
            assertThatThrownBy(() -> paymentProcessor.handleOrderCreated(invalidMessage))
                    .isInstanceOf(Exception.class);
        }

        @Test
        @DisplayName("Payment 저장 실패 시 예외가 전파된다")
        void handleOrderCreated_paymentSaveFails_throwsException() throws Exception {
            // Given
            String eventId = "event-007";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123",
                    "productId": "PROD-001",
                    "quantity": 1,
                    "amount": 500
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(paymentRepository.save(any(Payment.class)))
                    .thenThrow(new RuntimeException("DB error"));

            // When & Then
            assertThatThrownBy(() -> paymentProcessor.handleOrderCreated(message))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("DB error");
        }
    }
}

