package com.example.order.dto;

import com.example.order.entity.OrderStatus;
import java.math.BigDecimal;
import lombok.AllArgsConstructor;
import lombok.Getter;

@Getter
@AllArgsConstructor
public class CreateOrderResponse {
    private final String orderId;
    private final OrderStatus status;
    private final BigDecimal amount;
    private final String productId;
    private final int quantity;
}

