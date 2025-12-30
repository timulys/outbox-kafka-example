package com.example.order.event;

import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class InventoryRevertEvent {
    private String eventId;
    private String traceId;
    private String eventType;
    private OffsetDateTime occurredAt;
    private String orderId;
    private String productId;
    private int quantity;
    private String reason;
}

