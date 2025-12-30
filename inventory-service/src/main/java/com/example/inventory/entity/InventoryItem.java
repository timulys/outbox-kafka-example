package com.example.inventory.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.OffsetDateTime;
import lombok.Getter;
import lombok.Setter;

@Entity // 재고 엔티티
@Table(name = "inventory_item")
@Getter
@Setter
public class InventoryItem {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id; // PK

    @Column(nullable = false, unique = true)
    private String productId; // 상품 ID

    @Column(nullable = false)
    private int availableQuantity; // 현재 재고 수량

    @Column(nullable = false)
    private OffsetDateTime updatedAt = OffsetDateTime.now(); // 갱신 시각
}

