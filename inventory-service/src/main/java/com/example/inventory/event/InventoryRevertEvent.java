package com.example.inventory.event;

import java.time.OffsetDateTime;
import java.util.UUID;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class InventoryRevertEvent {
    private String eventId = UUID.randomUUID().toString();
    private String traceId;
    private String eventType = "inventory.revert";
    private OffsetDateTime occurredAt = OffsetDateTime.now();
    private String orderId;
    private String productId;
    private int quantity;
    private String reason;
}

