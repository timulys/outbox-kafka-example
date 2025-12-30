package com.example.inventory.service;

import com.example.inventory.entity.InventoryItem;
import com.example.inventory.entity.OutboxEvent;
import com.example.inventory.entity.ProcessedEvent;
import com.example.inventory.repository.InventoryItemRepository;
import com.example.inventory.repository.OutboxEventRepository;
import com.example.inventory.repository.ProcessedEventRepository;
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
 * InventoryEventHandler 유닛 테스트
 * 
 * 테스트 대상: 재고 처리 비즈니스 로직
 * 테스트 범위:
 * - payment.completed 이벤트 수신 및 재고 처리
 * - 재고 충분 시 차감 및 inventory.reserved 발행
 * - 재고 부족 시 inventory.revert 발행
 * - 새 상품 자동 생성 (기본 재고 10)
 * - 멱등성 보장
 */
@ExtendWith(MockitoExtension.class)
class InventoryEventHandlerTest {

    @Mock
    private InventoryItemRepository inventoryItemRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper();

    @InjectMocks
    private InventoryEventHandler inventoryEventHandler;

    private InventoryItem existingItem;

    @BeforeEach
    void setUp() {
        existingItem = new InventoryItem();
        existingItem.setId(1L);
        existingItem.setProductId("PROD-001");
        existingItem.setAvailableQuantity(10);
    }

    @Nested
    @DisplayName("재고 예약 성공 테스트")
    class ReservationSuccessTests {

        @ParameterizedTest
        @ValueSource(ints = {1, 5, 10})
        @DisplayName("재고가 충분하면 차감 후 inventory.reserved 이벤트를 발행한다")
        void handlePaymentCompleted_sufficientStock_reservesInventory(int quantity) throws Exception {
            // Given
            String eventId = "event-001";
            String message = """
                {
                    "eventId": "%s",
                    "traceId": "trace-001",
                    "orderId": "order-123",
                    "productId": "PROD-001",
                    "quantity": %d,
                    "amount": 500
                }
                """.formatted(eventId, quantity);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(inventoryItemRepository.findByProductId("PROD-001")).thenReturn(Optional.of(existingItem));
            when(inventoryItemRepository.save(any(InventoryItem.class))).thenAnswer(inv -> inv.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            inventoryEventHandler.handlePaymentCompleted(message);

            // Then
            assertThat(existingItem.getAvailableQuantity()).isEqualTo(10 - quantity);
            
            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository).save(outboxCaptor.capture());
            assertThat(outboxCaptor.getValue().getTopic()).isEqualTo("inventory.reserved");
        }

        @Test
        @DisplayName("재고 차감 후 InventoryItem이 저장된다")
        void handlePaymentCompleted_sufficientStock_savesInventoryItem() throws Exception {
            // Given
            String eventId = "event-002";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123",
                    "productId": "PROD-001",
                    "quantity": 3,
                    "amount": 500
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(inventoryItemRepository.findByProductId("PROD-001")).thenReturn(Optional.of(existingItem));
            when(inventoryItemRepository.save(any(InventoryItem.class))).thenAnswer(inv -> inv.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            inventoryEventHandler.handlePaymentCompleted(message);

            // Then
            verify(inventoryItemRepository).save(existingItem);
            assertThat(existingItem.getAvailableQuantity()).isEqualTo(7);
        }
    }

    @Nested
    @DisplayName("재고 부족 테스트")
    class InsufficientStockTests {

        @Test
        @DisplayName("재고가 부족하면 inventory.revert 이벤트를 발행한다")
        void handlePaymentCompleted_insufficientStock_revertsInventory() throws Exception {
            // Given
            existingItem.setAvailableQuantity(5);
            
            String eventId = "event-003";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123",
                    "productId": "PROD-001",
                    "quantity": 10,
                    "amount": 500
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(inventoryItemRepository.findByProductId("PROD-001")).thenReturn(Optional.of(existingItem));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            inventoryEventHandler.handlePaymentCompleted(message);

            // Then
            assertThat(existingItem.getAvailableQuantity()).isEqualTo(5); // 변경 없음
            
            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository).save(outboxCaptor.capture());
            assertThat(outboxCaptor.getValue().getTopic()).isEqualTo("inventory.revert");
            assertThat(outboxCaptor.getValue().getPayload()).contains("insufficient stock");
        }

        @Test
        @DisplayName("재고가 정확히 0이면 inventory.revert 이벤트를 발행한다")
        void handlePaymentCompleted_zeroStock_revertsInventory() throws Exception {
            // Given
            existingItem.setAvailableQuantity(0);
            
            String eventId = "event-004";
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
            when(inventoryItemRepository.findByProductId("PROD-001")).thenReturn(Optional.of(existingItem));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            inventoryEventHandler.handlePaymentCompleted(message);

            // Then
            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository).save(outboxCaptor.capture());
            assertThat(outboxCaptor.getValue().getTopic()).isEqualTo("inventory.revert");
        }
    }

    @Nested
    @DisplayName("새 상품 자동 생성 테스트")
    class NewProductCreationTests {

        @Test
        @DisplayName("존재하지 않는 상품은 기본 재고 10으로 생성된다")
        void handlePaymentCompleted_newProduct_createsWithDefaultStock() throws Exception {
            // Given
            String eventId = "event-005";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123",
                    "productId": "NEW-PROD",
                    "quantity": 3,
                    "amount": 500
                }
                """.formatted(eventId);

            InventoryItem newItem = new InventoryItem();
            newItem.setProductId("NEW-PROD");
            newItem.setAvailableQuantity(10);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(inventoryItemRepository.findByProductId("NEW-PROD")).thenReturn(Optional.empty());
            when(inventoryItemRepository.save(any(InventoryItem.class))).thenAnswer(inv -> {
                InventoryItem item = inv.getArgument(0);
                if (item.getId() == null) {
                    item.setId(99L);
                    return item;
                }
                return item;
            });
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            inventoryEventHandler.handlePaymentCompleted(message);

            // Then
            ArgumentCaptor<InventoryItem> itemCaptor = ArgumentCaptor.forClass(InventoryItem.class);
            verify(inventoryItemRepository, atLeast(1)).save(itemCaptor.capture());
            
            // 첫 번째 저장은 새 상품 생성
            InventoryItem firstSaved = itemCaptor.getAllValues().get(0);
            assertThat(firstSaved.getProductId()).isEqualTo("NEW-PROD");
        }

        @Test
        @DisplayName("새 상품 생성 후 요청 수량만큼 차감한다")
        void handlePaymentCompleted_newProduct_deductsQuantity() throws Exception {
            // Given
            String eventId = "event-006";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123",
                    "productId": "NEW-PROD-2",
                    "quantity": 2,
                    "amount": 500
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId)).thenReturn(Optional.empty());
            when(inventoryItemRepository.findByProductId("NEW-PROD-2")).thenReturn(Optional.empty());
            when(inventoryItemRepository.save(any(InventoryItem.class))).thenAnswer(inv -> inv.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            inventoryEventHandler.handlePaymentCompleted(message);

            // Then
            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository).save(outboxCaptor.capture());
            assertThat(outboxCaptor.getValue().getTopic()).isEqualTo("inventory.reserved");
        }
    }

    @Nested
    @DisplayName("멱등성 테스트")
    class IdempotencyTests {

        @Test
        @DisplayName("이미 처리된 이벤트는 무시된다")
        void handlePaymentCompleted_duplicateEvent_ignored() throws Exception {
            // Given
            String eventId = "event-duplicate";
            String message = """
                {
                    "eventId": "%s",
                    "orderId": "order-123",
                    "productId": "PROD-001",
                    "quantity": 1,
                    "amount": 500
                }
                """.formatted(eventId);

            when(processedEventRepository.findById(eventId))
                    .thenReturn(Optional.of(new ProcessedEvent(eventId)));

            // When
            inventoryEventHandler.handlePaymentCompleted(message);

            // Then
            verify(inventoryItemRepository, never()).findByProductId(anyString());
            verify(inventoryItemRepository, never()).save(any(InventoryItem.class));
            verify(outboxEventRepository, never()).save(any(OutboxEvent.class));
        }

        @Test
        @DisplayName("처리 완료 후 ProcessedEvent가 저장된다")
        void handlePaymentCompleted_savesProcessedEvent() throws Exception {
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
            when(inventoryItemRepository.findByProductId("PROD-001")).thenReturn(Optional.of(existingItem));
            when(inventoryItemRepository.save(any(InventoryItem.class))).thenAnswer(inv -> inv.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            inventoryEventHandler.handlePaymentCompleted(message);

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
        void handlePaymentCompleted_outboxHasCorrectAggregateInfo() throws Exception {
            // Given
            String eventId = "event-008";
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
            when(inventoryItemRepository.findByProductId("PROD-001")).thenReturn(Optional.of(existingItem));
            when(inventoryItemRepository.save(any(InventoryItem.class))).thenAnswer(inv -> inv.getArgument(0));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            inventoryEventHandler.handlePaymentCompleted(message);

            // Then
            ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outboxEventRepository).save(outboxCaptor.capture());
            
            OutboxEvent savedOutbox = outboxCaptor.getValue();
            assertThat(savedOutbox.getAggregateType()).isEqualTo("inventory");
            assertThat(savedOutbox.getAggregateId()).isEqualTo("order-aggregate-test");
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
            assertThatThrownBy(() -> inventoryEventHandler.handlePaymentCompleted(invalidMessage))
                    .isInstanceOf(Exception.class);
        }
    }
}

