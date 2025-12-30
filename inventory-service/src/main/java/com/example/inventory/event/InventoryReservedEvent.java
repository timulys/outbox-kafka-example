package com.example.inventory.event;

import java.time.OffsetDateTime;
import java.util.UUID;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class InventoryReservedEvent {
    private String eventId = UUID.randomUUID().toString();
    private String traceId;
    private String eventType = "inventory.reserved";
    private OffsetDateTime occurredAt = OffsetDateTime.now();
    private String orderId;
    private String productId;
    private int quantity;
}

