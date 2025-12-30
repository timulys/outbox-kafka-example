package com.example.order.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.math.BigDecimal;
import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.Setter;

@Entity // 주문 도메인 엔티티
@Table(name = "orders")
@Getter
@Setter
public class Order {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id; // PK

    @Column(nullable = false, unique = true)
    private String orderId; // 주문 식별자 (비즈니스 키)

    @Column(nullable = false)
    private String productId; // 상품 ID

    @Column(nullable = false)
    private int quantity; // 수량

    @Column(nullable = false, scale = 2, precision = 15)
    private BigDecimal amount; // 금액

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status; // PENDING/PAID/COMPLETED/CANCELLED

    @Column(nullable = false)
    private OffsetDateTime createdAt = OffsetDateTime.now(); // 생성 시각
}

