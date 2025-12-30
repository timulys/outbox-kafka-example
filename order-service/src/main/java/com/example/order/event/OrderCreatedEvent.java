package com.example.order.event;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.UUID;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class OrderCreatedEvent {
    private String eventId = UUID.randomUUID().toString();
    private String traceId = UUID.randomUUID().toString();
    private String eventType = "order.created";
    private OffsetDateTime occurredAt = OffsetDateTime.now();
    private String orderId;
    private String productId;
    private int quantity;
    private BigDecimal amount;
}

