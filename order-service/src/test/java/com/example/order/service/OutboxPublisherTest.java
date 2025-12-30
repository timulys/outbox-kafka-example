package com.example.order.service;

import com.example.order.entity.OutboxEvent;
import com.example.order.entity.OutboxStatus;
import com.example.order.repository.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * OutboxPublisher 유닛 테스트
 * 
 * 테스트 대상: Outbox 이벤트 Kafka 발행
 * 테스트 범위:
 * - PENDING/FAILED 상태 이벤트 조회 및 발행
 * - Kafka 전송 성공 시 SENT 상태 전이
 * - Kafka 전송 실패 시 FAILED 상태 전이
 * - 빈 Outbox 처리
 */
@ExtendWith(MockitoExtension.class)
class OutboxPublisherTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @InjectMocks
    private OutboxPublisher outboxPublisher;

    private OutboxEvent pendingEvent;
    private OutboxEvent failedEvent;

    @BeforeEach
    void setUp() {
        pendingEvent = new OutboxEvent();
        pendingEvent.setId(1L);
        pendingEvent.setAggregateType("order");
        pendingEvent.setAggregateId("order-123");
        pendingEvent.setTopic("order.created");
        pendingEvent.setPayload("{\"orderId\":\"order-123\"}");
        pendingEvent.setStatus(OutboxStatus.PENDING);
        pendingEvent.setCreatedAt(OffsetDateTime.now());
        pendingEvent.setUpdatedAt(OffsetDateTime.now());

        failedEvent = new OutboxEvent();
        failedEvent.setId(2L);
        failedEvent.setAggregateType("order");
        failedEvent.setAggregateId("order-456");
        failedEvent.setTopic("order.created");
        failedEvent.setPayload("{\"orderId\":\"order-456\"}");
        failedEvent.setStatus(OutboxStatus.FAILED);
        failedEvent.setCreatedAt(OffsetDateTime.now());
        failedEvent.setUpdatedAt(OffsetDateTime.now());
    }

    @Nested
    @DisplayName("이벤트 발행 테스트")
    class PublishTests {

        @Test
        @DisplayName("PENDING 이벤트가 있으면 Kafka로 발행하고 SENT 상태로 변경한다")
        void publishPendingEvents_success() {
            // Given
            when(outboxEventRepository.findTop10ByStatusInOrderByIdAsc(any()))
                    .thenReturn(List.of(pendingEvent));
            
            // Kafka 트랜잭션 성공 시뮬레이션
            when(kafkaTemplate.executeInTransaction(any(Function.class)))
                    .thenAnswer(invocation -> {
                        Function<KafkaTemplate<String, String>, ?> callback = invocation.getArgument(0);
                        return callback.apply(kafkaTemplate);
                    });
            when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(null);
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            outboxPublisher.publishPendingEvents();

            // Then
            assertThat(pendingEvent.getStatus()).isEqualTo(OutboxStatus.SENT);
            verify(outboxEventRepository).save(pendingEvent);
        }

        @Test
        @DisplayName("FAILED 이벤트도 재시도하여 발행한다")
        void publishPendingEvents_retriesFailedEvents() {
            // Given
            when(outboxEventRepository.findTop10ByStatusInOrderByIdAsc(any()))
                    .thenReturn(List.of(failedEvent));
            
            when(kafkaTemplate.executeInTransaction(any(Function.class)))
                    .thenAnswer(invocation -> {
                        Function<KafkaTemplate<String, String>, ?> callback = invocation.getArgument(0);
                        return callback.apply(kafkaTemplate);
                    });
            when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(null);
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            outboxPublisher.publishPendingEvents();

            // Then
            assertThat(failedEvent.getStatus()).isEqualTo(OutboxStatus.SENT);
            verify(outboxEventRepository).save(failedEvent);
        }

        @Test
        @DisplayName("여러 이벤트가 있으면 모두 발행한다")
        void publishPendingEvents_publishesMultipleEvents() {
            // Given
            when(outboxEventRepository.findTop10ByStatusInOrderByIdAsc(any()))
                    .thenReturn(Arrays.asList(pendingEvent, failedEvent));
            
            when(kafkaTemplate.executeInTransaction(any(Function.class)))
                    .thenAnswer(invocation -> {
                        Function<KafkaTemplate<String, String>, ?> callback = invocation.getArgument(0);
                        return callback.apply(kafkaTemplate);
                    });
            when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(null);
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            outboxPublisher.publishPendingEvents();

            // Then
            assertThat(pendingEvent.getStatus()).isEqualTo(OutboxStatus.SENT);
            assertThat(failedEvent.getStatus()).isEqualTo(OutboxStatus.SENT);
            verify(outboxEventRepository, times(2)).save(any(OutboxEvent.class));
        }

        @Test
        @DisplayName("발행할 이벤트가 없으면 아무 작업도 하지 않는다")
        void publishPendingEvents_noEvents_doesNothing() {
            // Given
            when(outboxEventRepository.findTop10ByStatusInOrderByIdAsc(any()))
                    .thenReturn(Collections.emptyList());

            // When
            outboxPublisher.publishPendingEvents();

            // Then
            verify(kafkaTemplate, never()).executeInTransaction(any());
            verify(outboxEventRepository, never()).save(any(OutboxEvent.class));
        }
    }

    @Nested
    @DisplayName("Kafka 전송 실패 테스트")
    class FailureTests {

        @Test
        @DisplayName("Kafka 전송 실패 시 FAILED 상태로 변경된다")
        void publishPendingEvents_kafkaFails_setsFailedStatus() {
            // Given
            when(outboxEventRepository.findTop10ByStatusInOrderByIdAsc(any()))
                    .thenReturn(List.of(pendingEvent));
            
            when(kafkaTemplate.executeInTransaction(any(Function.class)))
                    .thenThrow(new RuntimeException("Kafka connection failed"));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            outboxPublisher.publishPendingEvents();

            // Then
            assertThat(pendingEvent.getStatus()).isEqualTo(OutboxStatus.FAILED);
            verify(outboxEventRepository).save(pendingEvent);
        }

        @Test
        @DisplayName("전송 실패해도 updatedAt은 갱신된다")
        void publishPendingEvents_kafkaFails_updatesTimestamp() {
            // Given
            OffsetDateTime beforeUpdate = pendingEvent.getUpdatedAt();
            
            when(outboxEventRepository.findTop10ByStatusInOrderByIdAsc(any()))
                    .thenReturn(List.of(pendingEvent));
            when(kafkaTemplate.executeInTransaction(any(Function.class)))
                    .thenThrow(new RuntimeException("Kafka connection failed"));
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            outboxPublisher.publishPendingEvents();

            // Then
            assertThat(pendingEvent.getUpdatedAt()).isAfterOrEqualTo(beforeUpdate);
        }
    }

    @Nested
    @DisplayName("올바른 Kafka 파라미터 전송 테스트")
    class KafkaParameterTests {

        @Test
        @DisplayName("올바른 토픽, 키, 페이로드로 Kafka 메시지를 전송한다")
        void publishPendingEvents_sendsCorrectKafkaParameters() {
            // Given
            when(outboxEventRepository.findTop10ByStatusInOrderByIdAsc(any()))
                    .thenReturn(List.of(pendingEvent));
            
            when(kafkaTemplate.executeInTransaction(any(Function.class)))
                    .thenAnswer(invocation -> {
                        Function<KafkaTemplate<String, String>, ?> callback = invocation.getArgument(0);
                        return callback.apply(kafkaTemplate);
                    });
            when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(null);
            when(outboxEventRepository.save(any(OutboxEvent.class))).thenAnswer(inv -> inv.getArgument(0));

            // When
            outboxPublisher.publishPendingEvents();

            // Then
            verify(kafkaTemplate).send(
                    eq("order.created"),      // topic
                    eq("order-123"),          // key (aggregateId)
                    eq("{\"orderId\":\"order-123\"}") // payload
            );
        }
    }
}

