# Kafka 기반 Saga + Transactional Outbox 예제

주문 → 결제 → 재고 흐름을 Kafka 이벤트로 연결하고, 각 서비스가 자신의 DB 트랜잭션과 Outbox 테이블을 통해 이벤트를 발행하는 마이크로서비스 예제입니다. 분산 트랜잭션(2PC) 없이도 데이터 일관성을 높이는 패턴(Saga - Choreography, Transactional Outbox, Idempotent Consumer)을 포함합니다.

## 구성
- order-service (포트 8081) : 주문 생성 API, 주문 상태 관리, outbox → `order.created` 발행, 결제/재고 이벤트 수신
- payment-service (포트 8082) : `order.created` 수신 후 결제 처리, outbox → `payment.completed` / `payment.failed` 발행
- inventory-service (포트 8083) : `payment.completed` 수신 후 재고 차감, outbox → `inventory.reserved` / `inventory.revert` 발행
- Kafka, Zookeeper, MySQL (docker-compose)

## 사전 준비
```bash
cd /Users/tim.c/Desktop/tim/workspace/vibecording-workspace/kafka-example
docker-compose up -d
```
MySQL 접속 정보: `root / root`, DB는 `order_db`, `payment_db`, `inventory_db`를 자동 생성(`createDatabaseIfNotExist=true` 옵션).

## 빌드 & 실행
```bash
./gradlew clean build

# 터미널 3개에서 각각 실행
./gradlew :order-service:bootRun
./gradlew :payment-service:bootRun
./gradlew :inventory-service:bootRun
```

## 이벤트 흐름 (Happy Path)
1. 클라이언트가 주문 생성 API 호출 → order-service가 주문 저장 + outbox에 `order.created` 기록
2. order-service OutboxPublisher가 Kafka 토픽 `order.created` 발행
3. payment-service가 `order.created` 수신 → 결제 처리 → 성공 시 outbox에 `payment.completed`
4. payment-service OutboxPublisher가 `payment.completed` 발행
5. inventory-service가 `payment.completed` 수신 → 재고 차감 → 성공 시 `inventory.reserved` 발행
6. order-service가 `inventory.reserved` 수신 → 주문 상태를 `COMPLETED`로 변경

### 실패 시나리오
- 결제 실패: 데모 규칙상 결제 금액이 800 초과 시 `payment.failed` 발행 → order-service가 상태를 `CANCELLED`로 변경
- 재고 부족: 남은 재고보다 수량이 많으면 `inventory.revert` 발행 → order-service가 상태를 `CANCELLED`로 변경

## API 예제 (order-service)
주문 생성:
```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "product-1",
    "quantity": 2,
    "amount": 150
  }'
```

## 주요 설계 포인트
- **Saga (Choreography)**: 각 서비스가 필요한 이벤트를 구독하고 후속 이벤트를 발행.
- **Transactional Outbox**: 서비스 트랜잭션 내에서 outbox 테이블에 이벤트 기록 → 별도 스케줄러가 Kafka로 전달.
- **Idempotent Consumer**: `processed_event` 테이블에 `eventId`를 기록해 중복 소비 방지.
- **Kafka Tx / read_committed**: 프로듀서 `transaction-id-prefix` 설정, 컨슈머 `isolation.level=read_committed` 적용.

## 테스트 팁
- 결제 실패 확인: `amount`를 801 이상으로 보내면 `payment.failed` → 주문 `CANCELLED`.
- 재고 부족 확인: 동일 `productId`로 재고가 10개가 기본 설정. 수량을 11 이상으로 보내면 `inventory.revert`.

## 생성 토픽
`order.created`, `payment.completed`, `payment.failed`, `inventory.reserved`, `inventory.revert` (auto-create 설정)

