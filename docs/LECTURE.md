# Kafka + Saga + Transactional Outbox 올인원 가이드 (입문자용)

이 문서 하나로 개념 → 왜 필요한가 → 기대 효과 → 실제 코드 적용 → 실습까지 모두 볼 수 있습니다.

---

## 0. 배경과 문제 정의 (기본기부터)

-   단일 애플리케이션·단일 DB: 하나의 ACID 트랜잭션이면 충분.
-   마이크로서비스: 서비스마다 DB·트랜잭션이 따로라 “주문 저장 → 결제 → 재고 차감”을 한 트랜잭션으로 묶을 수 없다.
-   2PC(분산 트랜잭션)의 현실적 문제
    -   코디네이터 장애/지연 시 전체 서비스 영향.
    -   락 확장성, 운영 복잡도, 관리 비용 증가.
    -   클라우드 환경/마이크로서비스에 부적합한 경우가 많음.
-   목표: 2PC 없이도 “거의” 일관된 상태를 만들고, 장애·재시도·중복에도 흐름이 깨지지 않게 만든다.

### 핵심 용어 초간단 정리

-   Kafka Topic: 메시지가 쌓이는 이름 있는 스트림.
-   Partition: Topic 내부의 샤드. 같은 key면 같은 파티션으로 감(순서 보장).
-   Producer: Topic에 메시지 쓰기.
-   Consumer Group: 여러 컨슈머가 파티션을 나눠서 읽기(스케일 아웃).
-   Offset: 파티션 내 위치. 커밋하면 “여기까지 읽었다” 표시.
-   전송 보장:
    -   At-least-once: 중복 가능, 유실 최소화(일반적).
    -   At-most-once: 중복 없음, 유실 가능.
    -   Exactly-once: 프로듀서 트랜잭션 + 컨슈머 read_committed 조합 필요(여기서 활용).

## 1. 해결 전략 한눈에 보기

-   Saga (Choreography): 중앙 오케스트레이터 없이 “이벤트 듣고 → 다음 이벤트 발행”.
-   Transactional Outbox: 비즈니스 트랜잭션 안에서 Outbox 테이블에 이벤트를 함께 기록 → 이후 퍼블리셔가 Kafka로 전송.
-   Idempotent Consumer: 중복 이벤트 도착 시 DB에서 한 번만 처리(`processed_event`).
-   Kafka 트랜잭션 + read_committed: 프로듀서 트랜잭션으로 전송, 컨슈머는 커밋된 메시지만 읽어 중간 상태 노출 최소화.

### 1-1. 2PC vs Outbox 비교 (요약)

-   2PC: 강한 일관성, 높은 복잡도/비용/락 문제, 운영 난이도↑.
-   Outbox: 최종적 일관성, 단순 SQL+스케줄러, 재시도/모니터링으로 신뢰성 확보, 운영 친화적.

### 1-2. Choreography Saga의 장단

-   장점: 중앙 오케스트레이터 없이 단순, 서비스 독립성↑.
-   단점: 이벤트 흐름 추적이 어려울 수 있음(로그/모니터링 필요), 이벤트 폭증 시 관리 필요.

### 1-3. Transactional Outbox란? (무엇/왜/어떻게)

-   무엇: 비즈니스 DB 트랜잭션 안에서 “이벤트를 Outbox 테이블에 기록”하고, 이후 별도 퍼블리셔가 Outbox를 읽어 메시징 시스템(Kafka)으로 전송하는 패턴.
-   왜:
    -   “DB는 커밋됐는데 이벤트는 못 나감” 문제를 줄인다.
    -   전송 실패 시 Outbox 레이터가 남아 재전송 가능(내구성).
    -   2PC 없이도 DB 상태와 이벤트 발행의 정합성을 최대한 맞춤.
    -   장애/재시도/중복 상황을 Idempotency와 함께 다루기 용이.
-   어떻게(일반 절차):
    1. 비즈니스 트랜잭션 시작.
    2. 도메인 데이터 저장(예: 주문).
    3. 같은 트랜잭션에서 Outbox 테이블에 이벤트 JSON을 PENDING 상태로 삽입.
    4. 트랜잭션 커밋 → 도메인+Outbox 동시 커밋.
    5. 퍼블리셔(스케줄러/배치)가 PENDING을 읽어 Kafka 트랜잭션으로 전송.
    6. 성공 시 Outbox 상태 SENT, 실패 시 FAILED → 재시도/알람.
-   장점 한줄 요약: “DB 커밋”과 “이벤트 발행” 사이의 틈을 Outbox로 메운다.

### 1-4. Eventual Consistency vs Strong Consistency

-   Strong Consistency: 한 번의 트랜잭션으로 모든 상태가 즉시 일치(단일 DB, 2PC).
-   Eventual Consistency: 시간차는 있으나 결국 일치. 여기서는 Outbox+Saga로 “거의” 일관성을 확보.
-   트레이드오프: 강한 일관성을 포기하는 대신 확장성·가용성·단순한 운영을 얻는다.

### 1-5. Exactly-Once에 대한 현실적 해석

-   네트워크와 장애를 고려하면 “비즈니스적으로 멱등하게 설계된 at-least-once”가 실질 목표.
-   Kafka 트랜잭션(read_committed) + Idempotent Consumer + 비즈니스 키 기반 멱등 업데이트로 사실상 한번만 처리 효과를 얻는다.

### 1-6. 멱등(Idempotency) 설계 패턴 예시

-   이벤트 키를 비즈니스 키로 두고 `upsert` 처리 (예: `orderId` 기준 상태 전이).
-   상태 머신 검증: 이전 상태 대비 유효한 전이만 허용(PENDING→PAID→COMPLETED).
-   `processed_event` 테이블: eventId를 PK로 저장해 중복 실행 차단.

## 2. 아키텍처 흐름 (Happy Path)

### 2-0. 시퀀스 다이어그램 (텍스트 그림)

```
Client                Order              Kafka              Payment            Inventory
  | POST /api/orders    |                  |                   |                   |
  |-------------------->|                  |                   |                   |
  |                     | DB 트랜잭션: 주문 저장 + Outbox(order.created)
  |                     |------------------------------------>|                   |
  |                     |            OutboxPublisher          |                   |
  |                     |-------------------- order.created --------------------->|
  |                     |                  |                   |                   |
  |                     |                  |<------ order.created -----------------|
  |                     |                  |                   | 결제+Outbox        |
  |                     |                  |                   | payment.completed/failed
  |                     |                  |<--- payment.completed/failed ---------|
  |                     |                  |                   |                   |
  |                     |                  |                   |---->              |
  |                     |                  |                   |  OutboxPublisher  |
  |                     |                  |<---- payment.completed ---------------|
  |                     |                  |<---- payment.failed (실패 시) -------|
  |                     |                  |                   |                   |
  |                     |                  |---------------- inventory.reserved -->|
  |                     |                  |---------------- inventory.revert ---->|
  |                     |<----- inventory.reserved / inventory.revert -------------|
  |                     | 주문 상태 갱신 (COMPLETED / CANCELLED)                   |
  |                     |                  |                   |                   |
```

1. 클라이언트 → order-service `POST /api/orders`
2. order-service: 주문 저장 + Outbox(`order.created`) 적재 (동일 DB 트랜잭션)
3. order OutboxPublisher: Outbox → Kafka `order.created`
4. payment-service: `order.created` 수신 → 결제 승인 → Outbox(`payment.completed`)
5. payment OutboxPublisher: Outbox → Kafka `payment.completed`
6. inventory-service: `payment.completed` 수신 → 재고 차감 → Outbox(`inventory.reserved`)
7. inventory OutboxPublisher: Outbox → Kafka `inventory.reserved`
8. order-service: `inventory.reserved` 수신 → 주문 상태 `COMPLETED`

### 실패 흐름

-   결제 실패: payment-service가 `payment.failed` 발행 → order-service `CANCELLED`
-   재고 부족: inventory-service가 `inventory.revert` 발행 → order-service `CANCELLED`

### 2-2. 실패 시퀀스(결제 실패, 텍스트 그림)

```
Client               Order                Kafka                Payment
  |  주문 생성         |                     |                     |
  |------------------>| DB TX: 주문 + Outbox(order.created)
  |                   |--------------------->| order.created      |
  |                   |                      |------------------->| order.created
  |                   |                      |                    | 결제 실패 판단
  |                   |                      |                    | Outbox payment.failed
  |                   |                      |<-------------------|
  |                   |<---------------------| payment.failed     |
  |                   | 상태 CANCELLED       |                     |
```

### 2-3. 실패 시퀀스(재고 부족, 텍스트 그림)

```
Client               Order                Kafka                Payment              Inventory
  |  주문 생성         |                     |                     |                     |
  |------------------>| DB TX: 주문 + Outbox(order.created)
  |                   |--------------------->| order.created      |                     |
  |                   |                      |------------------->| order.created       |
  |                   |                      |                    | 결제 성공 → Outbox payment.completed
  |                   |                      |<-------------------| payment.completed   |
  |                   |                      |--------------------+--------------------->| payment.completed
  |                   |                      |                    |                     | 재고 부족 → Outbox inventory.revert
  |                   |                      |<------------------------------------------| inventory.revert
  |                   |<---------------------| inventory.revert   |                     |
  |                   | 상태 CANCELLED       |                     |                     |
```

### 2-4. 서비스별 Outbox/Kafka 흐름 요약 (토픽 매핑)

-   order-service
    -   Outbox 적재: `order.created` (주문 생성 시)
    -   Kafka 전송: `order.created`
    -   소비: `payment.completed`, `payment.failed`, `inventory.reserved`, `inventory.revert`
    -   비즈니스: 결제/재고 결과에 따라 주문 상태를 `PAID/COMPLETED/CANCELLED`로 변경
-   payment-service
    -   소비: `order.created`
    -   비즈니스: 금액 룰(<=800 승인)로 결제 승인/실패 판단 + 결제 엔티티 저장
    -   Outbox 적재→Kafka 전송: `payment.completed`(성공), `payment.failed`(실패)
    -   소비자: `payment.completed`는 order-service, inventory-service가 소비 / `payment.failed`는 order-service가 소비
-   inventory-service
    -   소비: `payment.completed`
    -   비즈니스: 재고 차감 가능 여부 판단
    -   Outbox 적재→Kafka 전송: `inventory.reserved`(성공), `inventory.revert`(실패)
    -   소비자: 두 토픽 모두 order-service가 소비해 최종 상태 COMPLETED/CANCELLED 확정

### 2-5. 단계별 Outbox + Kafka 역할

1. 서비스 내부 비즈니스 트랜잭션
    - 도메인 데이터 저장 + 같은 트랜잭션에서 Outbox(PENDING) 기록
2. Outbox 퍼블리셔
    - PENDING(+FAILED) 읽어 Kafka 트랜잭션으로 전송 → 성공 시 SENT, 실패 시 FAILED (다음 주기 재시도)
3. Kafka
    - key=aggregateId(orderId) 파티셔닝으로 순서 보존
    - 컨슈머 `read_committed`로 커밋된 메시지만 읽음
4. 컨슈머(@KafkaListener)
    - 멱등 체크(processed_event) → 비즈니스 로직 → 상태/엔티티 업데이트 → 필요 시 Outbox 적재

### 2-6. 서비스 흐름별 코드와 토픽 매칭 (상세)

#### 주문 생성 → 결제 → 재고 → 최종 주문 상태

-   주문 저장 + Outbox 적재
    -   코드: [`OrderCommandService.createOrder`](../order-service/src/main/java/com/example/order/service/OrderCommandService.java)
    -   Outbox.topic: `order.created` (소비자: payment-service)
    -   Outbox 저장 코드: `outbox.setTopic("order.created"); outboxEventRepository.save(outbox);`
-   주문 Outbox 발행
    -   코드: [`OutboxPublisher` (order)](../order-service/src/main/java/com/example/order/service/OutboxPublisher.java)
    -   Kafka 전송: `kt.send(event.getTopic(), aggregateId, payload)` → `order.created`
-   결제 서비스 소비 및 비즈니스 판단
    -   코드: [`PaymentProcessor.handleOrderCreated`](../payment-service/src/main/java/com/example/payment/service/PaymentProcessor.java)
    -   소비 토픽: `order.created`
    -   비즈니스: `shouldApprove(amount)`로 승인/거절 → `Payment` 엔티티 저장
    -   Outbox.topic: 성공 `payment.completed`, 실패 `payment.failed`
-   결제 Outbox 발행
    -   코드: [`OutboxPublisher` (payment)](../payment-service/src/main/java/com/example/payment/service/OutboxPublisher.java)
    -   Kafka 전송: `payment.completed` / `payment.failed`
    -   소비자:
        -   `payment.completed`: order-service, inventory-service
        -   `payment.failed`: order-service
-   재고 서비스 소비 및 비즈니스 판단
    -   코드: [`InventoryEventHandler.handlePaymentCompleted`](../inventory-service/src/main/java/com/example/inventory/service/InventoryEventHandler.java)
    -   소비 토픽: `payment.completed`
    -   비즈니스: 재고 차감 가능 여부 판단, 부족 시 revert
    -   Outbox.topic: 성공 `inventory.reserved`, 실패 `inventory.revert`
-   재고 Outbox 발행
    -   코드: [`OutboxPublisher` (inventory)](../inventory-service/src/main/java/com/example/inventory/service/OutboxPublisher.java)
    -   Kafka 전송: `inventory.reserved` / `inventory.revert`
    -   소비자: order-service
-   주문 서비스 최종 상태 반영
    -   코드: [`OrderEventHandler`](../order-service/src/main/java/com/example/order/service/OrderEventHandler.java)
    -   소비 토픽: `payment.completed`(→ PAID), `payment.failed`(→ CANCELLED),  
        `inventory.reserved`(→ COMPLETED), `inventory.revert`(→ CANCELLED)
    -   멱등 처리: `processed_event` 테이블에 eventId 저장

#### 주요 샘플 코드 (프로젝트 실제 코드 발췌)

**주문 생성 + Outbox 적재 (`order.created`)**

```java
// order-service/src/main/java/com/example/order/service/OrderCommandService.java
@Transactional
public CreateOrderResponse createOrder(CreateOrderRequest request) {
    Order order = new Order();
    order.setOrderId(UUID.randomUUID().toString());
    order.setProductId(request.getProductId());
    order.setQuantity(request.getQuantity());
    order.setAmount(request.getAmount());
    order.setStatus(OrderStatus.PENDING);
    orderRepository.save(order);

    OrderCreatedEvent event = new OrderCreatedEvent();
    event.setOrderId(order.getOrderId());
    event.setProductId(order.getProductId());
    event.setQuantity(order.getQuantity());
    event.setAmount(order.getAmount());

    String payload = objectMapper.writeValueAsString(event);
    OutboxEvent outbox = new OutboxEvent();
    outbox.setAggregateType("order");
    outbox.setAggregateId(order.getOrderId());
    outbox.setTopic("order.created"); // payment-service가 소비
    outbox.setPayload(payload);
    outboxEventRepository.save(outbox);

    return new CreateOrderResponse(order.getOrderId(), order.getStatus(),
            order.getAmount(), order.getProductId(), order.getQuantity());
}
```

**Outbox 퍼블리셔 (Kafka 트랜잭션 전송, PENDING+FAILED 재시도)**

```java
// order-service/src/main/java/com/example/order/service/OutboxPublisher.java
@Scheduled(fixedDelay = 2000)
public void publishPendingEvents() {
    // PENDING + FAILED 재시도(at-least-once)
    List<OutboxEvent> events = outboxEventRepository.findTop10ByStatusInOrderByIdAsc(
        Stream.of(OutboxStatus.PENDING, OutboxStatus.FAILED).collect(Collectors.toList()));
    events.forEach(this::publishSingle);
}

@Transactional
protected void publishSingle(OutboxEvent event) {
    kafkaTemplate.executeInTransaction(kt -> {
        // key=aggregateId → 동일 주문 순서 보존
        kt.send(event.getTopic(), event.getAggregateId(), event.getPayload());
        return null;
    });
    event.setStatus(OutboxStatus.SENT);
    event.setUpdatedAt(OffsetDateTime.now());
    outboxEventRepository.save(event);
}
```

**결제 로직 + Outbox (`payment.completed` / `payment.failed`)**

```java
// payment-service/src/main/java/com/example/payment/service/PaymentProcessor.java
@Transactional
@KafkaListener(topics = "order.created", groupId = "payment-service")
public void handleOrderCreated(String message) throws Exception {
    OrderCreatedEvent event = objectMapper.readValue(message, OrderCreatedEvent.class);
    if (processedEventRepository.findById(event.getEventId()).isPresent()) return;

    boolean success = shouldApprove(event.getAmount()); // 800 이하 승인
    Payment payment = new Payment();
    payment.setEventId(event.getEventId());
    payment.setOrderId(event.getOrderId());
    payment.setProductId(event.getProductId());
    payment.setQuantity(event.getQuantity());
    payment.setAmount(event.getAmount());
    payment.setStatus(success ? PaymentStatus.COMPLETED : PaymentStatus.FAILED);
    paymentRepository.save(payment);

    if (success) {
        PaymentCompletedEvent completed = new PaymentCompletedEvent();
        completed.setTraceId(event.getTraceId());
        completed.setOrderId(event.getOrderId());
        completed.setProductId(event.getProductId());
        completed.setQuantity(event.getQuantity());
        completed.setAmount(event.getAmount());
        enqueueOutbox("payment.completed", event.getOrderId(), completed); // order, inventory 소비
    } else {
        PaymentFailedEvent failed = new PaymentFailedEvent();
        failed.setTraceId(event.getTraceId());
        failed.setOrderId(event.getOrderId());
        failed.setProductId(event.getProductId());
        failed.setQuantity(event.getQuantity());
        failed.setAmount(event.getAmount());
        failed.setReason("payment declined (demo rule)");
        enqueueOutbox("payment.failed", event.getOrderId(), failed); // order 소비
    }

    processedEventRepository.save(new ProcessedEvent(event.getEventId())); // 멱등 기록
}
```

**재고 처리 + Outbox (`inventory.reserved` / `inventory.revert`)**

```java
// inventory-service/src/main/java/com/example/inventory/service/InventoryEventHandler.java
@Transactional
@KafkaListener(topics = "payment.completed", groupId = "inventory-service")
public void handlePaymentCompleted(String message) throws Exception {
    PaymentCompletedEvent event = objectMapper.readValue(message, PaymentCompletedEvent.class);
    if (processedEventRepository.findById(event.getEventId()).isPresent()) return;

    InventoryItem item = inventoryItemRepository.findByProductId(event.getProductId())
        .orElseGet(() -> {
            InventoryItem created = new InventoryItem();
            created.setProductId(event.getProductId());
            created.setAvailableQuantity(10); // 기본 재고
            return inventoryItemRepository.save(created);
        });

    boolean reserved = false;
    if (item.getAvailableQuantity() >= event.getQuantity()) {
        item.setAvailableQuantity(item.getAvailableQuantity() - event.getQuantity());
        inventoryItemRepository.save(item);
        reserved = true;
    }

    if (reserved) {
        InventoryReservedEvent reservedEvent = new InventoryReservedEvent();
        reservedEvent.setTraceId(event.getTraceId());
        reservedEvent.setOrderId(event.getOrderId());
        reservedEvent.setProductId(event.getProductId());
        reservedEvent.setQuantity(event.getQuantity());
        enqueueOutbox("inventory.reserved", event.getOrderId(), reservedEvent); // order 소비
    } else {
        InventoryRevertEvent revertEvent = new InventoryRevertEvent();
        revertEvent.setTraceId(event.getTraceId());
        revertEvent.setOrderId(event.getOrderId());
        revertEvent.setProductId(event.getProductId());
        revertEvent.setQuantity(event.getQuantity());
        revertEvent.setReason("insufficient stock");
        enqueueOutbox("inventory.revert", event.getOrderId(), revertEvent); // order 소비
    }

    processedEventRepository.save(new ProcessedEvent(event.getEventId())); // 멱등 기록
}
```

**Kafka 설정 (프로듀서/컨슈머 핵심)**

```java
// order-service/src/main/java/com/example/order/config/KafkaConfig.java
@Configuration
@EnableKafka // @KafkaListener 활성화
public class KafkaConfig {
    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true); // 중복 전송 방지
        DefaultKafkaProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(props);
        factory.setTransactionIdPrefix(transactionIdPrefix);       // 트랜잭션 활성화
        return factory;
    }

    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-service");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed"); // 커밋된 메시지만
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);         // 수동 커밋
        return new DefaultKafkaConsumerFactory<>(props);
    }
}
```

**트랜잭션 매니저 분리 (JPA vs Kafka)**

```java
// order-service/src/main/java/com/example/order/config/TransactionManagerConfig.java
@Configuration
public class TransactionManagerConfig {
    @Bean
    @Primary
    public PlatformTransactionManager transactionManager(EntityManagerFactory emf) {
        return new JpaTransactionManager(emf); // 서비스 로직 @Transactional
    }

    @Bean
    @Qualifier("kafkaTransactionManager")
    public KafkaTransactionManager<String, String> kafkaTransactionManager(
            ProducerFactory<String, String> pf) {
        return new KafkaTransactionManager<>(pf); // KafkaTemplate executeInTransaction용
    }
}
```

#### 멱등 & 트랜잭션 핵심 코드 포인트

-   멱등 체크: 모든 컨슈머의 `processedEventRepository.findById(eventId)`
    -   예: [`OrderEventHandler.isProcessed`](../order-service/src/main/java/com/example/order/service/OrderEventHandler.java)
    -   예: [`PaymentProcessor` 멱등 저장](../payment-service/src/main/java/com/example/payment/service/PaymentProcessor.java)
-   Kafka 트랜잭션/설정:
    -   프로듀서 idempotence + transaction-id-prefix:  
        [`KafkaConfig` (order)](../order-service/src/main/java/com/example/order/config/KafkaConfig.java)  
        [`KafkaConfig` (payment)](../payment-service/src/main/java/com/example/payment/config/KafkaConfig.java)  
        [`KafkaConfig` (inventory)](../inventory-service/src/main/java/com/example/inventory/config/KafkaConfig.java)
    -   컨슈머 `read_committed` + 수동 커밋: 동일 파일의 `consumerFactory` 설정
-   트랜잭션 매니저 분리(JPA vs Kafka):
    -   [`TransactionManagerConfig` (order)](../order-service/src/main/java/com/example/order/config/TransactionManagerConfig.java)
    -   [`TransactionManagerConfig` (payment)](../payment-service/src/main/java/com/example/payment/config/TransactionManagerConfig.java)
    -   [`TransactionManagerConfig` (inventory)](../inventory-service/src/main/java/com/example/inventory/config/TransactionManagerConfig.java)

#### 토픽별 발행/소비 정리표

-   `order.created`: 발행(order Outbox) → 소비(payment)
-   `payment.completed`: 발행(payment Outbox) → 소비(order, inventory)
-   `payment.failed`: 발행(payment Outbox) → 소비(order)
-   `inventory.reserved`: 발행(inventory Outbox) → 소비(order)
-   `inventory.revert`: 발행(inventory Outbox) → 소비(order)

### 2-1. 시퀀스 다이어그램을 글로 풀이

-   클라이언트 → 주문 API
-   주문 서비스: DB 트랜잭션 내 주문 저장 + Outbox 기록
-   Outbox 퍼블리셔: Kafka 전송 (트랜잭션) → 상태 SENT
-   결제 서비스: `order.created` 수신 → 결제 로직 → Outbox 기록 → 퍼블리셔가 `payment.completed/failed` 발행
-   재고 서비스: `payment.completed` 수신 → 재고 차감/실패 → Outbox 기록 → 퍼블리셔가 `inventory.reserved/revert` 발행
-   주문 서비스: 재고 이벤트 수신 → 최종 상태 갱신

## 3. 왜 이렇게 설계했나 / 얻는 효과

-   DB와 이벤트 발행 원자성 보완: 같은 트랜잭션에 Outbox를 넣어 “DB 저장 OK, 이벤트 전송 실패”를 줄인다.
-   재시도 안전성: 퍼블리셔가 실패해도 Outbox 레코드가 남아 재전송 가능.
-   중복 소비 방어: `processed_event`로 이벤트 ID 단위 멱등 처리.
-   확장 용이: 새 리스너는 토픽만 구독하면 됨.

### 3-1. Transactional Outbox 동작 단계

1. 비즈니스 트랜잭션 시작
2. 도메인 데이터 저장 (예: 주문)
3. 같은 트랜잭션에서 Outbox 테이블에 이벤트 레코드 삽입(PENDING)
4. 트랜잭션 커밋 → 도메인 데이터와 Outbox가 함께 커밋
5. 퍼블리셔 스케줄러가 PENDING Outbox를 읽어 Kafka 트랜잭션으로 전송
6. 전송 성공 시 Outbox 상태 SENT, 실패 시 FAILED (재시도 로직/알람)

### 3-2. Idempotent Consumer 구현 포인트

-   테이블 `processed_event`에 `eventId`를 PK로 저장.
-   컨슈머가 이벤트 수신 시:
    1. `processed_event` 존재 여부 체크 → 있으면 즉시 리턴.
    2. 비즈니스 로직 수행.
    3. `processed_event` insert → 커밋.
-   이렇게 하면 재시도/중복 전송에도 로직이 한 번만 실행됨.

### 3-3. Kafka 트랜잭션 + read_committed

-   프로듀서: `transaction-id-prefix` 설정 후 `KafkaTemplate.executeInTransaction` 사용.
-   컨슈머: `isolation.level=read_committed` → 커밋된 메시지만 읽음.
-   효과: “보내다 실패한 레코드”가 컨슈머에 노출되지 않음.

### 3-4. Kafka 설정 상세 (예시와 이유)

-   프로듀서 핵심
    -   `bootstrap-servers`: 브로커 주소.
    -   `enable.idempotence=true`: 중복 전송 시 브로커가 중복을 제거(필수).
    -   `acks=all`: 모든 ISR이 기록해야 성공 → 내구성↑.
    -   `retries` 충분히 크게, `max.in.flight.requests.per.connection=1`(idempotence와 함께 중복/순서 보존).
    -   `transactional.id` 또는 `transaction-id-prefix`: 트랜잭션 활성화 필수 설정.
-   컨슈머 핵심
-   `isolation.level=read_committed`: 커밋된 메시지만 읽음.
-   `auto.offset.reset=earliest`(데모/로컬), 운영 시 요구사항에 맞게.
-   `max.poll.interval.ms`, `max.poll.records`로 배치 처리량/지연을 조정.
-   토픽/브로커
-   `transaction.state.log.replication.factor`, `transaction.state.log.min.isr`: 운영환경에서는 3/2 이상 권장.
-   파티션 설계: 키(여기서는 aggregateId/orderId)로 파티셔닝하여 순서 보장.
-   application.yml 예시 스니펫

```
spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      transaction-id-prefix: order-tx-
      properties:
        enable.idempotence: true
        acks: all
    consumer:
      group-id: order-service
      auto-offset-reset: earliest
      properties:
        isolation.level: read_committed
```

## 4. 프로젝트 적용 요약 (파일 단위, 링크)

-   주문 생성 + Outbox: [`order-service/.../OrderCommandService.java`](../order-service/src/main/java/com/example/order/service/OrderCommandService.java)
-   Outbox 퍼블리셔: [`order-service/.../OutboxPublisher.java`](../order-service/src/main/java/com/example/order/service/OutboxPublisher.java) (다른 서비스도 동일 구조)
-   이벤트 핸들러 + Idempotency: [`order-service/.../OrderEventHandler.java`](../order-service/src/main/java/com/example/order/service/OrderEventHandler.java) (각 서비스별 동일 패턴)
-   트랜잭션 매니저 분리: [`order-service/.../TransactionManagerConfig.java`](../order-service/src/main/java/com/example/order/config/TransactionManagerConfig.java)
-   Kafka 설정: [`order-service/.../KafkaConfig.java`](../order-service/src/main/java/com/example/order/config/KafkaConfig.java)
-   결제 규칙/Outbox: [`payment-service/.../PaymentProcessor.java`](../payment-service/src/main/java/com/example/payment/service/PaymentProcessor.java)
-   재고 처리/Outbox: [`inventory-service/.../InventoryEventHandler.java`](../inventory-service/src/main/java/com/example/inventory/service/InventoryEventHandler.java)
-   데모 규칙: 결제 승인(금액 800 이하), 기본 재고 10개

## 5. 핵심 코드 샘플

### 5-0. Outbox 테이블 스키마 예시 (JPA 엔티티)

[`order-service/src/main/java/com/example/order/entity/OutboxEvent.java`](../order-service/src/main/java/com/example/order/entity/OutboxEvent.java)

```java
// order-service/src/main/java/com/example/order/entity/OutboxEvent.java
@Entity
@Table(name = "outbox_event")
public class OutboxEvent {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    @Column(nullable = false) private String aggregateType;   // "order"
    @Column(nullable = false) private String aggregateId;     // orderId
    @Column(nullable = false) private String topic;           // "order.created"
    @Column(nullable = false, columnDefinition = "TEXT")
    private String payload;                                   // 이벤트 JSON
    @Enumerated(EnumType.STRING)
    @Column(nullable = false) private OutboxStatus status = OutboxStatus.PENDING;
    @Column(nullable = false) private OffsetDateTime createdAt = OffsetDateTime.now();
    @Column(nullable = false) private OffsetDateTime updatedAt = OffsetDateTime.now();
}
```

### 5-1. 주문 생성 시 Outbox 함께 적재

[`order-service/src/main/java/com/example/order/service/OrderCommandService.java`](../order-service/src/main/java/com/example/order/service/OrderCommandService.java)

```java
// order-service/src/main/java/com/example/order/service/OrderCommandService.java
@Transactional
public CreateOrderResponse createOrder(CreateOrderRequest request) {
    // 1) 주문 저장
    Order order = new Order();
    order.setOrderId(UUID.randomUUID().toString());
    order.setProductId(request.getProductId());
    order.setQuantity(request.getQuantity());
    order.setAmount(request.getAmount());
    order.setStatus(OrderStatus.PENDING);
    orderRepository.save(order);

    // 2) 같은 트랜잭션에서 Outbox 적재 → DB + 이벤트 기록을 원자화
    OrderCreatedEvent event = new OrderCreatedEvent();
    event.setOrderId(order.getOrderId());
    event.setProductId(order.getProductId());
    event.setQuantity(order.getQuantity());
    event.setAmount(order.getAmount());

    String payload = objectMapper.writeValueAsString(event);
    OutboxEvent outbox = new OutboxEvent();
    outbox.setAggregateType("order");
    outbox.setAggregateId(order.getOrderId());
    outbox.setTopic("order.created");
    outbox.setPayload(payload);
    outboxEventRepository.save(outbox);

    // 3) 클라이언트에는 PENDING 상태 반환 (비동기 처리 진행)
    return new CreateOrderResponse(order.getOrderId(), order.getStatus(),
            order.getAmount(), order.getProductId(), order.getQuantity());
}
```

### 5-2. Outbox 퍼블리셔 (Kafka 트랜잭션으로 전송+상태 변경 묶기)

[`order-service/src/main/java/com/example/order/service/OutboxPublisher.java`](../order-service/src/main/java/com/example/order/service/OutboxPublisher.java)

```java
// order-service/src/main/java/com/example/order/service/OutboxPublisher.java
@Scheduled(fixedDelay = 2000)
public void publishPendingEvents() {
    List<OutboxEvent> events =
        outboxEventRepository.findTop10ByStatusOrderByIdAsc(OutboxStatus.PENDING);
    events.forEach(this::publishSingle);
}

@Transactional
protected void publishSingle(OutboxEvent event) {
    try {
        kafkaTemplate.executeInTransaction(kt -> {
            kt.send(event.getTopic(), event.getAggregateId(), event.getPayload());
            return null;
        });
        event.setStatus(OutboxStatus.SENT);
    } catch (Exception ex) {
        event.setStatus(OutboxStatus.FAILED);
    } finally {
        event.setUpdatedAt(OffsetDateTime.now());
        outboxEventRepository.save(event);
    }
}
```

### 5-3. 이벤트 핸들러 + Idempotency

[`order-service/src/main/java/com/example/order/service/OrderEventHandler.java`](../order-service/src/main/java/com/example/order/service/OrderEventHandler.java)

```java
// order-service/src/main/java/com/example/order/service/OrderEventHandler.java
@Transactional
@KafkaListener(topics = "payment.completed", groupId = "order-service")
public void handlePaymentCompleted(String message) throws Exception {
    PaymentCompletedEvent event = objectMapper.readValue(message, PaymentCompletedEvent.class);
    if (isProcessed(event.getEventId())) return; // 중복 차단

    orderRepository.findByOrderId(event.getOrderId())
        .ifPresent(order -> {
            order.setStatus(OrderStatus.PAID);
            orderRepository.save(order);
        });
    markProcessed(event.getEventId());
}
```

### 5-4. 트랜잭션 매니저 분리 (JPA vs Kafka)

[`order-service/src/main/java/com/example/order/config/TransactionManagerConfig.java`](../order-service/src/main/java/com/example/order/config/TransactionManagerConfig.java)

```java
// order-service/src/main/java/com/example/order/config/TransactionManagerConfig.java
@Configuration
public class TransactionManagerConfig {
    @Bean
    @Primary
    public PlatformTransactionManager transactionManager(EntityManagerFactory emf) {
        return new JpaTransactionManager(emf); // DB 기본 트랜잭션
    }

    @Bean
    @Qualifier("kafkaTransactionManager")
    public KafkaTransactionManager<String, String> kafkaTransactionManager(
            ProducerFactory<String, String> pf) {
        return new KafkaTransactionManager<>(pf); // KafkaTemplate executeInTransaction에서 사용
    }
}
```

### 5-5. 결제 승인/실패 규칙 & Outbox 적재

[`payment-service/src/main/java/com/example/payment/service/PaymentProcessor.java`](../payment-service/src/main/java/com/example/payment/service/PaymentProcessor.java)

```java
// payment-service/src/main/java/com/example/payment/service/PaymentProcessor.java
@Transactional
@KafkaListener(topics = "order.created", groupId = "payment-service")
public void handleOrderCreated(String message) throws Exception {
    OrderCreatedEvent event = objectMapper.readValue(message, OrderCreatedEvent.class);
    if (processedEventRepository.findById(event.getEventId()).isPresent()) return;

    boolean success = shouldApprove(event.getAmount()); // 800 이하만 승인
    Payment payment = new Payment();
    payment.setEventId(event.getEventId());
    payment.setOrderId(event.getOrderId());
    payment.setProductId(event.getProductId());
    payment.setQuantity(event.getQuantity());
    payment.setAmount(event.getAmount());
    payment.setStatus(success ? PaymentStatus.COMPLETED : PaymentStatus.FAILED);
    paymentRepository.save(payment);

    if (success) {
        PaymentCompletedEvent completed = new PaymentCompletedEvent();
        completed.setTraceId(event.getTraceId());
        completed.setOrderId(event.getOrderId());
        completed.setProductId(event.getProductId());
        completed.setQuantity(event.getQuantity());
        completed.setAmount(event.getAmount());
        enqueueOutbox("payment.completed", event.getOrderId(), completed);
    } else {
        PaymentFailedEvent failed = new PaymentFailedEvent();
        failed.setTraceId(event.getTraceId());
        failed.setOrderId(event.getOrderId());
        failed.setProductId(event.getProductId());
        failed.setQuantity(event.getQuantity());
        failed.setAmount(event.getAmount());
        failed.setReason("payment declined (demo rule)");
        enqueueOutbox("payment.failed", event.getOrderId(), failed);
    }

    processedEventRepository.save(new ProcessedEvent(event.getEventId()));
}
```

### 5-6. 재고 처리 & Outbox 적재

[`inventory-service/src/main/java/com/example/inventory/service/InventoryEventHandler.java`](../inventory-service/src/main/java/com/example/inventory/service/InventoryEventHandler.java)

```java
// inventory-service/src/main/java/com/example/inventory/service/InventoryEventHandler.java
@Transactional
@KafkaListener(topics = "payment.completed", groupId = "inventory-service")
public void handlePaymentCompleted(String message) throws Exception {
    PaymentCompletedEvent event = objectMapper.readValue(message, PaymentCompletedEvent.class);
    if (processedEventRepository.findById(event.getEventId()).isPresent()) return; // 중복 차단

    InventoryItem item = inventoryItemRepository.findByProductId(event.getProductId())
        .orElseGet(() -> {
            InventoryItem created = new InventoryItem();
            created.setProductId(event.getProductId());
            created.setAvailableQuantity(10); // 기본 재고 10
            return inventoryItemRepository.save(created);
        });

    boolean reserved = false;
    if (item.getAvailableQuantity() >= event.getQuantity()) {
        item.setAvailableQuantity(item.getAvailableQuantity() - event.getQuantity());
        inventoryItemRepository.save(item);
        reserved = true;
    }

    if (reserved) {
        InventoryReservedEvent reservedEvent = new InventoryReservedEvent();
        reservedEvent.setTraceId(event.getTraceId());
        reservedEvent.setOrderId(event.getOrderId());
        reservedEvent.setProductId(event.getProductId());
        reservedEvent.setQuantity(event.getQuantity());
        enqueueOutbox("inventory.reserved", event.getOrderId(), reservedEvent);
    } else {
        InventoryRevertEvent revertEvent = new InventoryRevertEvent();
        revertEvent.setTraceId(event.getTraceId());
        revertEvent.setOrderId(event.getOrderId());
        revertEvent.setProductId(event.getProductId());
        revertEvent.setQuantity(event.getQuantity());
        revertEvent.setReason("insufficient stock");
        enqueueOutbox("inventory.revert", event.getOrderId(), revertEvent);
    }

    processedEventRepository.save(new ProcessedEvent(event.getEventId()));
}
```

### 5-7. Kafka 설정 코드 예시 (프로듀서/컨슈머 팩토리)

[`order-service/src/main/java/com/example/order/config/KafkaConfig.java`](../order-service/src/main/java/com/example/order/config/KafkaConfig.java)

```java
// order-service/src/main/java/com/example/order/config/KafkaConfig.java
@Configuration
@EnableKafka
public class KafkaConfig {
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;
    @Value("${spring.kafka.producer.transaction-id-prefix:order-tx-}")
    private String transactionIdPrefix;

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
        DefaultKafkaProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(props);
        factory.setTransactionIdPrefix(transactionIdPrefix);
        return factory;
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-service");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        return factory;
    }
}
```

## 6. 실행/실습 가이드 (로컬)

1. 인프라 올리기
    - `docker-compose up -d` (Kafka/ZooKeeper/MySQL)
    - MySQL: `root/root`, DB는 `order_db`, `payment_db`, `inventory_db` 자동 생성 옵션 사용.
2. 빌드
    - `./gradlew clean build`
3. 서비스 실행(터미널 3개)
    - `./gradlew :order-service:bootRun` (8081)
    - `./gradlew :payment-service:bootRun` (8082)
    - `./gradlew :inventory-service:bootRun` (8083)
4. curl로 시나리오 테스트 (다음 섹션 참고)
5. Kafka 토픽 확인(옵션)
    - `docker exec -it <kafka-container> kafka-topics --bootstrap-server localhost:9092 --list`
    - `kafka-console-consumer --bootstrap-server localhost:9092 --topic order.created --from-beginning`

## 6. 바로 실행해 볼 커맨드

-   정상 흐름:

```
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{"productId":"product-1","quantity":2,"amount":150}'
```

-   결제 실패:

```
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{"productId":"product-2","quantity":1,"amount":900}'
```

-   재고 부족:

```
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{"productId":"product-3","quantity":11,"amount":100}'
```

### 6-1. API 스펙 (요약)

-   엔드포인트: `POST /api/orders`
-   요청 바디:

```
{
  "productId": "product-1",   // 상품 ID (문자열)
  "quantity": 2,              // 수량 (정수, 최소 1)
  "amount": 150               // 금액 (숫자, 최소 1.0)
}
```

-   응답 바디 (예시):

```
{
  "orderId": "7e7f2e2e-...-9c2",
  "status": "PENDING",
  "amount": 150,
  "productId": "product-1",
  "quantity": 2
}
```

-   상태 흐름:
    -   최초 생성: `PENDING`
    -   결제 완료 이벤트: `PAID`
    -   재고 확보: `COMPLETED`
    -   결제 실패/재고 실패: `CANCELLED`

### 6-2. API 플로우(텍스트 다이어그램)

```
POST /api/orders
  ↓ DB 트랜잭션 (주문 저장 + Outbox order.created)
OutboxPublisher
  ↓ Kafka 전송 (order.created)
Payment Service
  ↓ payment.completed 또는 payment.failed
Inventory Service
  ↓ inventory.reserved 또는 inventory.revert
Order Service
  ↓ 상태 COMPLETED / CANCELLED
```

## 7. 슬라이드/강의 포인트 (설명용 체크리스트)

-   문제 인식: 서비스별 DB → 한 트랜잭션 불가 → 일관성 깨짐 사례.
-   Saga(Choreo): 단순하지만 이벤트 추적 필요. 이벤트 흐름 타임라인 그림 추천.
-   Outbox: “DB 트랜잭션 + Outbox 기록” → “퍼블리셔가 나중에 Kafka로 발행” 2단계 그림.
-   Idempotent Consumer: 중복 이벤트 도식 + `processed_event` 테이블 캡처.
-   Kafka 트랜잭션/read_committed: 프로듀서 TX → 컨슈머는 커밋된 것만 읽음.
-   운영 팁: Outbox 적체 모니터링, 퍼블리셔 재시도/알람, 컨슈머 지연/오프셋 모니터링, DLQ 고려.

## 8. 트러블슈팅/운영 팁

-   Outbox 적체: 퍼블리셔 장애/실패 시 SENT 비율 모니터링, FAILED 재시도/알람.
-   중복 이벤트: `processed_event` 누락 시 중복 처리 발생 → 테이블 삭제 금지, 백업/복원 유의.
-   Kafka 설정: `transaction.state.log.replication.factor`, `min.insync.replicas` 운영 환경에 맞게 조정.
-   컨슈머 랙: Consumer Lag 모니터링으로 지연 감지, 스케일 아웃 또는 처리 시간 단축.
-   DLQ: 필요 시 실패 이벤트를 별도 토픽(DLQ)으로 보내고 운영자가 후처리.

## 9. 추가 학습 키워드

-   Exactly-once semantics in Kafka
-   Debezium Outbox 패턴(CDC 기반) vs 애플리케이션 레벨 Outbox
-   Saga Orchestrator 방식과 비교(중앙 조정 vs 분산)
-   멱등 설계 기법: 비즈니스 키 기반 Upsert, Versioning, 상태 전이 검증

## 10. 한눈에 보는 적용 요약

-   주문/결제/재고 서비스 모두 동일 패턴:
    -   DB 트랜잭션 안에서 Outbox 적재(PENDING)
    -   퍼블리셔가 Kafka 트랜잭션으로 전송 후 SENT/FAILED
    -   컨슈머는 `processed_event`로 멱등 처리
    -   Kafka read_committed로 중간 상태 차단
-   이렇게 하면 2PC 없이도 “DB 상태 ↔ 이벤트 발행”의 정합성을 최대한 근접하게 맞출 수 있다.

## 11. 네이밍 참고 (Processor vs EventHandler)

-   payment-service는 결제 비즈니스 로직까지 한 클래스에서 처리해 `PaymentProcessor`로 이름을 붙였고,
    order/inventory는 주로 이벤트 소비 후 상태 변경만 담당해 `*EventHandler`로 명명했습니다.
-   기능적으로 모두 "이벤트를 받아 도메인 로직을 수행"하므로 네이밍을 맞추고 싶다면 `PaymentEventHandler`로 변경해도 무방합니다.

---

## 12. 테스트 전략 (상세 가이드)

마이크로서비스 환경에서는 개별 서비스의 정확성뿐만 아니라 서비스 간 연동, 이벤트 흐름, 그리고 시스템 전체의 안정성까지 검증해야 합니다. 이 섹션에서는 테스트 피라미드 개념부터 실제 테스트 코드 작성법까지 상세히 다룹니다.

### 12-1. 테스트 피라미드 개념

```
                        ┌─────────────────┐
                        │   E2E 테스트    │  ← 느리지만 실제 환경과 유사
                        │ (Testcontainers)│     시스템 전체 흐름 검증
                        └────────┬────────┘
                                 │
                     ┌───────────┴───────────┐
                     │     통합 테스트        │  ← 중간 속도
                     │ (Embedded Kafka + H2) │     컴포넌트 간 상호작용
                     └───────────┬───────────┘
                                 │
             ┌───────────────────┴───────────────────┐
             │           유닛 테스트                  │  ← 빠르고 격리됨
             │      (Mockito + JUnit 5)              │     개별 클래스/메서드
             └───────────────────────────────────────┘
```

**왜 피라미드 형태인가?**

-   **유닛 테스트(하단)**: 가장 많이, 빠르게, 저렴하게 실행
-   **통합 테스트(중간)**: 적당한 수, 실제 컴포넌트 연동 검증
-   **E2E 테스트(상단)**: 최소한으로, 핵심 시나리오만, 비용 높음

### 12-2. 테스트 유형별 목적과 특징

| 테스트 유형 | 목적 | 테스트 범위 | 도구 | 실행 시간 | 비용 |
|------------|------|------------|------|----------|------|
| **유닛 테스트** | 개별 클래스/메서드의 로직 검증 | 단일 클래스 | Mockito, JUnit 5 | 수 초 | 낮음 |
| **통합 테스트** | 컴포넌트 간 상호작용 검증 | 서비스 내부 전체 | Embedded Kafka, H2 | 수십 초 | 중간 |
| **E2E 테스트** | 시스템 전체 흐름 검증 | 전체 시스템 | Testcontainers | 수 분 | 높음 |
| **부하 테스트** | 성능, 안정성, 한계점 파악 | 전체 시스템 | K6, JMeter | 수 분~수십 분 | 높음 |

### 12-3. 유닛 테스트 (Unit Test)

#### 12-3-1. 유닛 테스트란?

유닛 테스트는 **개별 클래스나 메서드가 의도대로 동작하는지** 검증합니다. 외부 의존성(DB, Kafka 등)은 Mock 객체로 대체하여 테스트 대상만 격리해서 테스트합니다.

**특징:**
-   빠른 실행 (밀리초 단위)
-   외부 시스템 불필요
-   실패 시 원인 파악 용이
-   높은 코드 커버리지 달성 가능

#### 12-3-2. Mock과 Spy의 차이

```java
@Mock   // 모든 메서드가 기본값 반환 (null, 0, false 등)
private OrderRepository orderRepository;

@Spy    // 실제 객체, 일부 메서드만 스텁 가능
private ObjectMapper objectMapper = new ObjectMapper();

@InjectMocks  // Mock/Spy를 주입받는 테스트 대상
private OrderCommandService orderCommandService;
```

-   **@Mock**: 완전히 가짜 객체. 모든 동작을 `when().thenReturn()`으로 정의해야 함
-   **@Spy**: 실제 객체 기반. 특정 메서드만 스텁하고 나머지는 실제 동작
-   **@InjectMocks**: Mock/Spy를 테스트 대상 클래스에 자동 주입

#### 12-3-3. 유닛 테스트 작성 패턴 (Given-When-Then)

```java
@Test
@DisplayName("정상적인 주문 생성 시 Order와 OutboxEvent가 저장된다")
void createOrder_success() {
    // ========== Given (준비) ==========
    // 테스트에 필요한 데이터와 Mock 동작 설정
    CreateOrderRequest request = new CreateOrderRequest();
    request.setProductId("PROD-001");
    request.setQuantity(2);
    request.setAmount(BigDecimal.valueOf(500));

    // Mock 동작 정의: save 호출 시 전달받은 객체를 그대로 반환
    when(orderRepository.save(any(Order.class)))
            .thenAnswer(invocation -> invocation.getArgument(0));
    when(outboxEventRepository.save(any(OutboxEvent.class)))
            .thenAnswer(invocation -> invocation.getArgument(0));

    // ========== When (실행) ==========
    // 테스트 대상 메서드 호출
    CreateOrderResponse response = orderCommandService.createOrder(request);

    // ========== Then (검증) ==========
    // 결과 검증
    assertThat(response).isNotNull();
    assertThat(response.getStatus()).isEqualTo(OrderStatus.PENDING);
    assertThat(response.getProductId()).isEqualTo("PROD-001");

    // 호출 검증
    verify(orderRepository, times(1)).save(any(Order.class));
    verify(outboxEventRepository, times(1)).save(any(OutboxEvent.class));
}
```

#### 12-3-4. ArgumentCaptor로 저장된 값 검증

Mock 객체에 전달된 인자를 캡처하여 상세 검증:

```java
@Test
@DisplayName("주문 생성 시 OutboxEvent에 올바른 토픽과 페이로드가 설정된다")
void createOrder_outboxEventHasCorrectValues() {
    // Given
    when(orderRepository.save(any(Order.class)))
            .thenAnswer(inv -> inv.getArgument(0));
    when(outboxEventRepository.save(any(OutboxEvent.class)))
            .thenAnswer(inv -> inv.getArgument(0));

    // When
    orderCommandService.createOrder(validRequest);

    // Then - ArgumentCaptor로 저장된 객체 캡처
    ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
    verify(outboxEventRepository).save(outboxCaptor.capture());
    
    OutboxEvent savedOutbox = outboxCaptor.getValue();
    assertThat(savedOutbox.getTopic()).isEqualTo("order.created");
    assertThat(savedOutbox.getAggregateType()).isEqualTo("order");
    assertThat(savedOutbox.getPayload()).contains("PROD-001");
}
```

#### 12-3-5. 멱등성 테스트

중복 이벤트 처리가 올바르게 무시되는지 검증:

```java
@Test
@DisplayName("이미 처리된 이벤트는 무시된다 (멱등성)")
void handlePaymentCompleted_duplicateEvent_ignored() throws Exception {
    // Given - 이미 처리된 이벤트 ID
    String eventId = "event-duplicate";
    String message = """
        {
            "eventId": "%s",
            "orderId": "order-123"
        }
        """.formatted(eventId);

    // 이미 처리됨으로 설정
    when(processedEventRepository.findById(eventId))
            .thenReturn(Optional.of(new ProcessedEvent(eventId)));

    // When
    orderEventHandler.handlePaymentCompleted(message);

    // Then - 비즈니스 로직이 실행되지 않음
    verify(orderRepository, never()).findByOrderId(anyString());
    verify(orderRepository, never()).save(any(Order.class));
}
```

#### 12-3-6. 예외 처리 테스트

```java
@Test
@DisplayName("Order 저장 실패 시 예외가 전파된다")
void createOrder_orderSaveFails_throwsException() {
    // Given
    when(orderRepository.save(any(Order.class)))
            .thenThrow(new RuntimeException("DB connection failed"));

    // When & Then
    assertThatThrownBy(() -> orderCommandService.createOrder(validRequest))
            .isInstanceOf(RuntimeException.class)
            .hasMessageContaining("DB connection failed");

    // OutboxEvent는 저장되지 않아야 함
    verify(outboxEventRepository, never()).save(any(OutboxEvent.class));
}
```

#### 12-3-7. 컨트롤러 유닛 테스트 (@WebMvcTest)

```java
@WebMvcTest(OrderController.class)  // 컨트롤러만 로드
class OrderControllerTest {

    @Autowired
    private MockMvc mockMvc;  // HTTP 요청 시뮬레이션

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean  // Spring Context의 Bean을 Mock으로 대체
    private OrderCommandService orderCommandService;

    @Test
    @DisplayName("유효한 요청으로 주문 생성 시 200 OK를 반환한다")
    void createOrder_validRequest_returnsOk() throws Exception {
        // Given
        CreateOrderRequest request = new CreateOrderRequest();
        request.setProductId("PROD-001");
        request.setQuantity(2);
        request.setAmount(BigDecimal.valueOf(500));

        CreateOrderResponse response = new CreateOrderResponse(
                "order-123", OrderStatus.PENDING, 
                BigDecimal.valueOf(500), "PROD-001", 2);

        when(orderCommandService.createOrder(any(CreateOrderRequest.class)))
                .thenReturn(response);

        // When & Then
        mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.orderId").value("order-123"))
                .andExpect(jsonPath("$.status").value("PENDING"));
    }

    @Test
    @DisplayName("productId가 없으면 400 Bad Request를 반환한다")
    void createOrder_missingProductId_returnsBadRequest() throws Exception {
        String invalidRequest = """
            {
                "quantity": 2,
                "amount": 500
            }
            """;

        mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidRequest))
                .andExpect(status().isBadRequest());
    }
}
```

### 12-4. 통합 테스트 (Integration Test)

#### 12-4-1. 통합 테스트란?

통합 테스트는 **여러 컴포넌트가 함께 올바르게 동작하는지** 검증합니다. 실제 Spring Context를 로드하고, Embedded Kafka와 H2 인메모리 DB를 사용하여 외부 시스템 없이도 전체 흐름을 테스트합니다.

**특징:**
-   Spring Boot 애플리케이션 전체 로드
-   실제 Bean 간 상호작용 검증
-   DB 트랜잭션, Kafka 이벤트 발행/소비 테스트
-   유닛 테스트보다 느리지만 더 현실적

#### 12-4-2. Embedded Kafka 설정

```java
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")  // application-test.yml 사용
@EmbeddedKafka(
    partitions = 1,
    topics = {"order.created", "payment.completed", "payment.failed", 
              "inventory.reserved", "inventory.revert"},
    brokerProperties = {
        "listeners=PLAINTEXT://localhost:9092",
        "port=9092"
    }
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class OrderIntegrationTest {
    // ...
}
```

**어노테이션 설명:**
-   `@SpringBootTest`: 전체 Spring Context 로드
-   `@AutoConfigureMockMvc`: MockMvc 자동 설정
-   `@ActiveProfiles("test")`: 테스트용 설정 파일 사용
-   `@EmbeddedKafka`: 인메모리 Kafka 브로커 시작
-   `@DirtiesContext`: 각 테스트 후 Context 초기화

#### 12-4-3. 테스트용 application-test.yml

```yaml
spring:
  datasource:
    url: jdbc:h2:mem:testdb;DB_CLOSE_DELAY=-1
    driver-class-name: org.h2.Driver
    username: sa
    password:

  jpa:
    hibernate:
      ddl-auto: create-drop  # 테스트마다 스키마 재생성
    database-platform: org.hibernate.dialect.H2Dialect

  kafka:
    bootstrap-servers: ${spring.embedded.kafka.brokers:localhost:9092}
    producer:
      transaction-id-prefix: test-tx-
    consumer:
      group-id: order-service-test
      auto-offset-reset: earliest
      properties:
        isolation.level: read_committed
```

#### 12-4-4. 통합 테스트 예시

```java
@Test
@DisplayName("주문 생성 API 호출 시 Order와 OutboxEvent가 DB에 저장된다")
void createOrder_savesOrderAndOutbox() throws Exception {
    // Given
    CreateOrderRequest request = new CreateOrderRequest();
    request.setProductId("PROD-001");
    request.setQuantity(2);
    request.setAmount(BigDecimal.valueOf(500));

    // When - 실제 HTTP 요청 시뮬레이션
    MvcResult result = mockMvc.perform(post("/api/orders")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(request)))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("PENDING"))
            .andReturn();

    // Then - 실제 DB에 저장되었는지 확인
    assertThat(orderRepository.count()).isEqualTo(1);
    Order savedOrder = orderRepository.findAll().get(0);
    assertThat(savedOrder.getProductId()).isEqualTo("PROD-001");
    assertThat(savedOrder.getStatus()).isEqualTo(OrderStatus.PENDING);

    // Outbox 이벤트도 저장되었는지 확인
    assertThat(outboxEventRepository.count()).isEqualTo(1);
    OutboxEvent savedOutbox = outboxEventRepository.findAll().get(0);
    assertThat(savedOutbox.getTopic()).isEqualTo("order.created");
}
```

#### 12-4-5. 비동기 처리 대기 (Awaitility)

Outbox Publisher가 이벤트를 Kafka로 발행하는 것처럼 **비동기 작업**은 즉시 완료되지 않습니다. Awaitility를 사용하여 조건이 만족될 때까지 대기:

```java
import static org.awaitility.Awaitility.await;

@Test
@DisplayName("OutboxPublisher가 PENDING 이벤트를 Kafka로 발행한다")
void outboxPublisher_publishesPendingEvents() throws Exception {
    // Given - 주문 생성
    mockMvc.perform(post("/api/orders")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(request)))
            .andExpect(status().isOk());

    // Then - Outbox 상태가 SENT로 변경될 때까지 대기
    await()
            .atMost(10, TimeUnit.SECONDS)     // 최대 10초 대기
            .pollInterval(Duration.ofMillis(500))  // 0.5초마다 확인
            .untilAsserted(() -> {
                OutboxEvent outbox = outboxEventRepository.findAll().get(0);
                assertThat(outbox.getStatus()).isEqualTo(OutboxStatus.SENT);
            });
}
```

### 12-5. E2E 테스트 (End-to-End Test)

#### 12-5-1. E2E 테스트란?

E2E 테스트는 **실제 운영 환경과 유사한 조건**에서 전체 시스템 흐름을 검증합니다. Testcontainers를 사용하여 실제 MySQL, Kafka Docker 컨테이너를 띄우고 테스트합니다.

**특징:**
-   실제 Docker 컨테이너 사용
-   운영 환경과 가장 유사
-   가장 느리고 비용 높음
-   핵심 시나리오에만 적용

#### 12-5-2. Testcontainers 설정

```java
@Testcontainers  // Testcontainers JUnit 5 확장 활성화
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
class OrderE2ETest {

    // MySQL 컨테이너 정의
    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>(
            DockerImageName.parse("mysql:8.0"))
            .withDatabaseName("kafka_demo")
            .withUsername("demo")
            .withPassword("demo123");

    // Kafka 컨테이너 정의
    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.5.0"));

    // 컨테이너 설정을 Spring 설정으로 동적 주입
    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", mysql::getJdbcUrl);
        registry.add("spring.datasource.username", mysql::getUsername);
        registry.add("spring.datasource.password", mysql::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }
}
```

**어노테이션 설명:**
-   `@Testcontainers`: JUnit 5와 Testcontainers 통합
-   `@Container`: 테스트 컨테이너 정의 (static = 클래스 레벨 공유)
-   `@DynamicPropertySource`: 컨테이너 정보를 Spring 설정에 동적 주입

#### 12-5-3. E2E 테스트 시나리오

```java
@Test
@DisplayName("주문 생성 → payment.completed 수신 → 주문 상태 PAID")
void paymentCompletedEventFlow() throws Exception {
    // ========== Step 1: 주문 생성 ==========
    CreateOrderRequest request = new CreateOrderRequest();
    request.setProductId("E2E-PROD-001");
    request.setQuantity(1);
    request.setAmount(BigDecimal.valueOf(300));

    MvcResult result = mockMvc.perform(post("/api/orders")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(request)))
            .andExpect(status().isOk())
            .andReturn();

    String orderId = objectMapper.readTree(result.getResponse().getContentAsString())
            .get("orderId").asText();

    // ========== Step 2: payment.completed 이벤트 발행 ==========
    // (실제로는 payment-service가 발행, 여기서는 테스트를 위해 직접 발행)
    String paymentEvent = """
        {
            "eventId": "%s",
            "traceId": "%s",
            "orderId": "%s",
            "productId": "E2E-PROD-001",
            "quantity": 1,
            "amount": 300
        }
        """.formatted(UUID.randomUUID(), UUID.randomUUID(), orderId);

    kafkaTemplate.send("payment.completed", orderId, paymentEvent);

    // ========== Step 3: 주문 상태 변경 확인 ==========
    await()
            .atMost(10, TimeUnit.SECONDS)
            .pollInterval(Duration.ofMillis(500))
            .untilAsserted(() -> {
                Order order = orderRepository.findByOrderId(orderId).orElseThrow();
                assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
            });
}
```

### 12-6. 부하 테스트 (Load Test)

#### 12-6-1. 부하 테스트란?

부하 테스트는 시스템이 **많은 요청을 처리할 때의 성능과 안정성**을 검증합니다.

**테스트 유형:**
-   **Load Test**: 정상적인 부하에서 성능 측정
-   **Stress Test**: 한계점까지 부하를 높여 시스템이 언제 무너지는지 확인
-   **Spike Test**: 급격한 트래픽 증가에 대한 대응력 확인

#### 12-6-2. K6 설치 및 실행

```bash
# macOS
brew install k6

# Ubuntu/Debian
sudo apt-get install k6

# 테스트 실행
k6 run load-tests/k6/order-load-test.js
```

#### 12-6-3. K6 스크립트 구조

```javascript
// load-tests/k6/order-load-test.js
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate } from 'k6/metrics';

// 커스텀 메트릭 정의
const orderCreated = new Counter('orders_created');
const orderSuccessRate = new Rate('order_success_rate');

// 테스트 설정
export const options = {
    stages: [
        { duration: '30s', target: 10 },   // 30초간 0→10 VU
        { duration: '1m', target: 50 },    // 1분간 10→50 VU
        { duration: '2m', target: 50 },    // 2분간 50 VU 유지
        { duration: '30s', target: 0 },    // 30초간 50→0 VU
    ],
    thresholds: {
        http_req_failed: ['rate<0.01'],        // 실패율 1% 미만
        http_req_duration: ['p(95)<500'],      // 95%가 500ms 이내
        order_success_rate: ['rate>0.99'],     // 성공률 99% 이상
    },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8081';

// 테스트 함수
export default function () {
    const request = {
        productId: `PROD-${Math.random().toString(36).substring(7)}`,
        quantity: Math.floor(Math.random() * 10) + 1,
        amount: Math.floor(Math.random() * 700) + 100,
    };

    const response = http.post(
        `${BASE_URL}/api/orders`,
        JSON.stringify(request),
        { headers: { 'Content-Type': 'application/json' } }
    );

    const success = check(response, {
        'status is 200': (r) => r.status === 200,
        'response time < 500ms': (r) => r.timings.duration < 500,
    });

    if (success) {
        orderCreated.add(1);
        orderSuccessRate.add(1);
    } else {
        orderSuccessRate.add(0);
    }

    sleep(0.1);  // 요청 간 간격
}
```

#### 12-6-4. 부하 테스트 시나리오 비교

```
[Load Test - 정상 부하]
VUs
 50 ┤                    ████████████████
    │               ████
    │          ████
 10 ┤     ████
  0 ┼────┼────┼────┼────┼────┼────┼────┼── Time
    0s   30s  1m30s 2m   3m   3m30s 4m

[Stress Test - 스트레스 부하]
VUs
300 ┤                         ████
    │                    ████
200 ┤               ████
    │          ████
100 ┤     ████
 50 ┤████                          ████████
  0 ┼────┼────┼────┼────┼────┼────┼────┼────┼── Time
    0   2m   4m   6m   8m  10m  12m  14m

[Spike Test - 급격한 부하]
VUs
300 ┤                              ████████
200 ┤     ████████████
 10 ┤████              ████████████       ████████
  0 ┼────┼────┼────┼────┼────┼────┼────┼────┼── Time
    0   40s  1m10s 1m50s 2m30s 3m10s 3m40s 4m
```

#### 12-6-5. 주요 성능 지표 해석

| 지표 | 설명 | 목표 |
|------|------|------|
| **http_req_duration p(95)** | 95% 요청의 응답 시간 | < 500ms |
| **http_req_duration p(99)** | 99% 요청의 응답 시간 | < 1000ms |
| **http_req_failed** | 실패한 요청 비율 | < 1% |
| **http_reqs** | 초당 처리 요청 수 (RPS) | 상황에 따라 |
| **order_success_rate** | 주문 성공률 | > 99% |

### 12-7. 코드 커버리지 (JaCoCo)

#### 12-7-1. 코드 커버리지란?

코드 커버리지는 **테스트가 실행하는 코드의 비율**을 측정합니다. 80% 커버리지는 전체 코드의 80%가 테스트에 의해 실행됨을 의미합니다.

#### 12-7-2. JaCoCo 설정 (build.gradle)

```groovy
subprojects {
    apply plugin: 'jacoco'
    
    jacoco {
        toolVersion = "0.8.11"
    }
    
    // 테스트 실행 후 커버리지 리포트 생성
    tasks.named('test') {
        useJUnitPlatform()
        finalizedBy jacocoTestReport
    }
    
    jacocoTestReport {
        dependsOn test
        reports {
            xml.required = true   // CI/CD 연동용
            html.required = true  // 사람이 읽기 좋은 형태
        }
    }
    
    // 커버리지 80% 미만 시 빌드 실패
    jacocoTestCoverageVerification {
        violationRules {
            rule {
                limit {
                    minimum = 0.80  // 80%
                }
            }
        }
    }
    
    check.dependsOn jacocoTestCoverageVerification
}
```

#### 12-7-3. 커버리지 리포트 생성 및 확인

```bash
# 테스트 실행 + 커버리지 리포트 생성
./gradlew test jacocoTestReport

# 커버리지 검증 (80% 미만 시 빌드 실패)
./gradlew check

# 리포트 확인 (브라우저에서 열기)
open build/reports/jacoco/test/html/index.html
```

#### 12-7-4. 커버리지 리포트 해석

```
Element         Missed  Covered  Coverage
----------------------------------------
OrderCommandService
  createOrder()    0       15     100%
  
OrderEventHandler
  handlePaymentCompleted()  2   18   90%
  handlePaymentFailed()     0   12   100%
  isProcessed()             0    3   100%
  markProcessed()           0    2   100%

OutboxPublisher
  publishPendingEvents()    0    8   100%
  publishSingle()           3   12   80%
----------------------------------------
Total                      5   70   93.3%
```

### 12-8. 테스트 실행 명령어 정리

```bash
# ========== 유닛 테스트 ==========
# 전체 테스트 실행
./gradlew test

# 특정 서비스만 테스트
./gradlew :order-service:test

# 특정 테스트 클래스만 실행
./gradlew :order-service:test --tests "*.OrderCommandServiceTest"

# 특정 테스트 메서드만 실행
./gradlew :order-service:test --tests "*.OrderCommandServiceTest.createOrder_success"

# ========== 커버리지 ==========
# 테스트 + 커버리지 리포트 생성
./gradlew test jacocoTestReport

# 커버리지 검증 (80% 미만 시 실패)
./gradlew check

# ========== 부하 테스트 ==========
cd load-tests/k6

# 기본 부하 테스트
k6 run order-load-test.js

# 스트레스 테스트
k6 run order-stress-test.js

# 스파이크 테스트
k6 run order-spike-test.js

# 간단한 빠른 테스트
k6 run --vus 10 --duration 30s order-load-test.js
```

### 12-9. 테스트 작성 Best Practices

#### 12-9-1. 테스트 명명 규칙

```java
// 형식: methodName_scenario_expectedResult
void createOrder_validRequest_returnsOrderWithPendingStatus()
void handlePaymentCompleted_duplicateEvent_ignored()
void publishPendingEvents_kafkaFails_setsFailedStatus()
```

#### 12-9-2. 테스트 클래스 구조화 (@Nested)

```java
@ExtendWith(MockitoExtension.class)
class OrderCommandServiceTest {

    @Nested
    @DisplayName("주문 생성 테스트")
    class CreateOrderTests {
        @Test void createOrder_success() { }
        @Test void createOrder_withVariousAmounts() { }
    }

    @Nested
    @DisplayName("예외 처리 테스트")
    class ExceptionTests {
        @Test void createOrder_dbError_throwsException() { }
        @Test void createOrder_outboxSaveFails() { }
    }
}
```

#### 12-9-3. 테스트 격리 원칙

```java
@BeforeEach
void setUp() {
    // 각 테스트 전에 데이터 초기화
    processedEventRepository.deleteAll();
    outboxEventRepository.deleteAll();
    orderRepository.deleteAll();
}
```

#### 12-9-4. 테스트하기 좋은 코드 작성

```java
// ❌ 테스트하기 어려운 코드
public void processOrder() {
    Order order = new Order();
    order.setOrderId(UUID.randomUUID().toString());  // 랜덤값
    order.setCreatedAt(LocalDateTime.now());         // 현재 시간
}

// ✅ 테스트하기 좋은 코드
public void processOrder(String orderId, LocalDateTime createdAt) {
    Order order = new Order();
    order.setOrderId(orderId);
    order.setCreatedAt(createdAt);
}
```

### 12-10. CI/CD 연동 (GitHub Actions 예시)

```yaml
# .github/workflows/test.yml
name: Test

on:
  push:
    branches: [ main, develop ]
  pull_request:
    branches: [ main ]

jobs:
  test:
    runs-on: ubuntu-latest

    steps:
      - uses: actions/checkout@v4

      - name: Set up JDK 17
        uses: actions/setup-java@v4
        with:
          java-version: '17'
          distribution: 'temurin'

      - name: Grant execute permission
        run: chmod +x gradlew

      - name: Run Tests
        run: ./gradlew test

      - name: Generate Coverage Report
        run: ./gradlew jacocoTestReport

      - name: Check Coverage Threshold
        run: ./gradlew jacocoTestCoverageVerification

      - name: Upload Coverage to Codecov
        uses: codecov/codecov-action@v3
        with:
          file: build/reports/jacoco/test/jacocoTestReport.xml
```

### 12-11. 테스트 관련 파일 구조

```
kafka-example/
├── build.gradle                           # JaCoCo, 테스트 의존성
├── load-tests/
│   ├── README.md                          # 부하 테스트 가이드
│   └── k6/
│       ├── order-load-test.js             # 기본 부하 테스트
│       ├── order-stress-test.js           # 스트레스 테스트
│       └── order-spike-test.js            # 스파이크 테스트
│
├── order-service/src/test/
│   ├── resources/
│   │   └── application-test.yml           # 테스트용 설정
│   └── java/com/example/order/
│       ├── service/
│       │   ├── OrderCommandServiceTest.java
│       │   ├── OrderEventHandlerTest.java
│       │   └── OutboxPublisherTest.java
│       ├── controller/
│       │   └── OrderControllerTest.java
│       ├── integration/
│       │   └── OrderIntegrationTest.java
│       └── e2e/
│           └── OrderE2ETest.java
│
├── payment-service/src/test/
│   ├── resources/application-test.yml
│   └── java/.../PaymentProcessorTest.java
│
└── inventory-service/src/test/
    ├── resources/application-test.yml
    └── java/.../InventoryEventHandlerTest.java
```

### 12-12. 테스트 체크리스트

**유닛 테스트:**
- [ ] 모든 public 메서드에 대한 테스트 작성
- [ ] 정상 케이스 (Happy Path) 테스트
- [ ] 예외 케이스 테스트
- [ ] 경계값 테스트
- [ ] 멱등성 테스트 (중복 이벤트 처리)
- [ ] Mock 객체의 호출 검증

**통합 테스트:**
- [ ] API 엔드포인트 테스트
- [ ] DB 트랜잭션 테스트 (롤백 포함)
- [ ] Outbox 이벤트 저장 및 발행 테스트
- [ ] Kafka 이벤트 수신 및 처리 테스트

**E2E 테스트:**
- [ ] 핵심 비즈니스 시나리오 (주문→결제→재고→완료)
- [ ] 실패 시나리오 (결제 실패, 재고 부족)
- [ ] 멱등성 E2E 테스트

**부하 테스트:**
- [ ] 정상 부하에서 성능 측정
- [ ] 스트레스 테스트로 한계점 파악
- [ ] 스파이크 테스트로 급격한 부하 대응력 확인

**커버리지:**
- [ ] 80% 이상 코드 커버리지 달성
- [ ] 핵심 비즈니스 로직 100% 커버
