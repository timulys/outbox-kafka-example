package com.example.order.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.Setter;

@Entity // Outbox 레코드 (이벤트 페이로드 보관)
@Table(name = "outbox_event")
@Getter
@Setter
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id; // PK

    @Column(nullable = false)
    private String aggregateType; // 예: "order"

    @Column(nullable = false)
    private String aggregateId; // 예: orderId

    @Column(nullable = false)
    private String topic; // 발행할 Kafka 토픽명

    @Column(nullable = false, columnDefinition = "TEXT")
    private String payload; // 직렬화된 이벤트 JSON

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OutboxStatus status = OutboxStatus.PENDING; // PENDING/SENT/FAILED

    @Column(nullable = false)
    private OffsetDateTime createdAt = OffsetDateTime.now(); // 생성 시각

    @Column(nullable = false)
    private OffsetDateTime updatedAt = OffsetDateTime.now(); // 갱신 시각
}

