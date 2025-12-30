package com.example.payment.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.Setter;

@Entity // 멱등 처리를 위한 소비 이벤트 기록
@Table(name = "processed_event")
@Getter
@Setter
public class ProcessedEvent {

    @Id
    @Column(nullable = false, unique = true)
    private String eventId; // 처리된 이벤트 ID (PK)

    @Column(nullable = false)
    private OffsetDateTime processedAt = OffsetDateTime.now(); // 처리 시각

    public ProcessedEvent() {
    }

    public ProcessedEvent(String eventId) {
        this.eventId = eventId;
    }
}

