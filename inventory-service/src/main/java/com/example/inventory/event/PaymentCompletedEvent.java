package com.example.inventory.event;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class PaymentCompletedEvent {
    private String eventId;
    private String traceId;
    private String eventType;
    private OffsetDateTime occurredAt;
    private String orderId;
    private String productId;
    private int quantity;
    private BigDecimal amount;
}

