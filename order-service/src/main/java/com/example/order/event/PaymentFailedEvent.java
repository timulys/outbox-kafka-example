package com.example.order.event;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class PaymentFailedEvent {
    private String eventId;
    private String traceId;
    private String eventType;
    private OffsetDateTime occurredAt;
    private String orderId;
    private String productId;
    private int quantity;
    private BigDecimal amount;
    private String reason;
}

