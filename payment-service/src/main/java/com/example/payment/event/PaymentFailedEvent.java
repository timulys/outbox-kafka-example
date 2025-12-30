package com.example.payment.event;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.UUID;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class PaymentFailedEvent {
    private String eventId = UUID.randomUUID().toString();
    private String traceId;
    private String eventType = "payment.failed";
    private OffsetDateTime occurredAt = OffsetDateTime.now();
    private String orderId;
    private String productId;
    private int quantity;
    private BigDecimal amount;
    private String reason;
}

