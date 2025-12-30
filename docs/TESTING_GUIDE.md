# 테스트 가이드

이 문서는 Kafka 기반 마이크로서비스 프로젝트의 전체 테스트 전략과 실행 방법을 설명합니다.

---

## 목차

1. [테스트 전략 개요](#1-테스트-전략-개요)
2. [테스트 환경 설정](#2-테스트-환경-설정)
3. [유닛 테스트](#3-유닛-테스트)
4. [통합 테스트](#4-통합-테스트)
5. [E2E 테스트](#5-e2e-테스트)
6. [부하 테스트](#6-부하-테스트)
7. [코드 커버리지](#7-코드-커버리지)
8. [CI/CD 연동](#8-cicd-연동)

---

## 1. 테스트 전략 개요

### 테스트 피라미드

```
                    ┌─────────────────┐
                    │   E2E 테스트    │  느림, 비용 높음, 실제 환경
                    │   (Testcontainers)│
                    └────────┬────────┘
                             │
                 ┌───────────┴───────────┐
                 │     통합 테스트        │  중간 속도, Embedded Kafka
                 │ (Embedded Kafka + H2) │
                 └───────────┬───────────┘
                             │
         ┌───────────────────┴───────────────────┐
         │           유닛 테스트                  │  빠름, 비용 낮음, Mock
         │    (Mockito + JUnit 5)                │
         └───────────────────────────────────────┘
```

### 테스트 유형별 목적

| 테스트 유형 | 목적 | 도구 | 실행 시간 |
|------------|------|------|----------|
| **유닛 테스트** | 개별 클래스/메서드 검증 | Mockito, JUnit 5 | 수 초 |
| **통합 테스트** | 컴포넌트 간 상호작용 검증 | Embedded Kafka, H2 | 수십 초 |
| **E2E 테스트** | 전체 시스템 흐름 검증 | Testcontainers | 수 분 |
| **부하 테스트** | 성능 및 안정성 검증 | K6, JMeter | 수 분~수십 분 |

---

## 2. 테스트 환경 설정

### 2.1 의존성 (build.gradle)

```groovy
dependencies {
    // 기본 테스트
    testImplementation 'org.springframework.boot:spring-boot-starter-test'
    testImplementation 'org.springframework.kafka:spring-kafka-test'
    
    // H2 인메모리 DB
    testImplementation 'com.h2database:h2'
    
    // Testcontainers
    testImplementation 'org.testcontainers:testcontainers:1.19.3'
    testImplementation 'org.testcontainers:junit-jupiter:1.19.3'
    testImplementation 'org.testcontainers:kafka:1.19.3'
    testImplementation 'org.testcontainers:mysql:1.19.3'
    
    // AssertJ
    testImplementation 'org.assertj:assertj-core:3.24.2'
    
    // Awaitility (비동기 테스트)
    testImplementation 'org.awaitility:awaitility:4.2.0'
    
    // Mockito
    testImplementation 'org.mockito:mockito-core:5.8.0'
    testImplementation 'org.mockito:mockito-junit-jupiter:5.8.0'
}
```

### 2.2 테스트 설정 파일

**`src/test/resources/application-test.yml`**

```yaml
spring:
  datasource:
    url: jdbc:h2:mem:testdb;DB_CLOSE_DELAY=-1
    driver-class-name: org.h2.Driver
    username: sa
    password:

  jpa:
    hibernate:
      ddl-auto: create-drop
    database-platform: org.hibernate.dialect.H2Dialect

  kafka:
    bootstrap-servers: ${spring.embedded.kafka.brokers:localhost:9092}
    producer:
      transaction-id-prefix: test-tx-
    consumer:
      group-id: test-group
      auto-offset-reset: earliest
      properties:
        isolation.level: read_committed
```

---

## 3. 유닛 테스트

### 3.1 테스트 대상

| 서비스 | 테스트 클래스 | 테스트 대상 |
|--------|--------------|------------|
| order-service | `OrderCommandServiceTest` | 주문 생성 로직 |
| order-service | `OrderEventHandlerTest` | 이벤트 수신 및 상태 전이 |
| order-service | `OutboxPublisherTest` | Outbox 이벤트 발행 |
| order-service | `OrderControllerTest` | REST API 엔드포인트 |
| payment-service | `PaymentProcessorTest` | 결제 처리 로직 |
| inventory-service | `InventoryEventHandlerTest` | 재고 처리 로직 |

### 3.2 실행 방법

```bash
# 전체 유닛 테스트 실행
./gradlew test

# 특정 서비스만 테스트
./gradlew :order-service:test

# 특정 테스트 클래스만 실행
./gradlew :order-service:test --tests "*.OrderCommandServiceTest"

# 특정 테스트 메서드만 실행
./gradlew :order-service:test --tests "*.OrderCommandServiceTest.createOrder_success"
```

### 3.3 테스트 코드 예시

```java
@ExtendWith(MockitoExtension.class)
class OrderCommandServiceTest {

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Spy
    private ObjectMapper objectMapper = new ObjectMapper();

    @InjectMocks
    private OrderCommandService orderCommandService;

    @Test
    @DisplayName("정상적인 주문 생성 시 Order와 OutboxEvent가 저장된다")
    void createOrder_success() {
        // Given
        CreateOrderRequest request = new CreateOrderRequest();
        request.setProductId("PROD-001");
        request.setQuantity(2);
        request.setAmount(BigDecimal.valueOf(500));

        when(orderRepository.save(any(Order.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        when(outboxEventRepository.save(any(OutboxEvent.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        // When
        CreateOrderResponse response = orderCommandService.createOrder(request);

        // Then
        assertThat(response).isNotNull();
        assertThat(response.getStatus()).isEqualTo(OrderStatus.PENDING);
        verify(orderRepository).save(any(Order.class));
        verify(outboxEventRepository).save(any(OutboxEvent.class));
    }
}
```

---

## 4. 통합 테스트

### 4.1 Embedded Kafka 사용

```java
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@EmbeddedKafka(
    partitions = 1,
    topics = {"order.created", "payment.completed", "payment.failed"}
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class OrderIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private OrderRepository orderRepository;

    @Test
    @DisplayName("주문 생성 API 호출 시 Order와 OutboxEvent가 DB에 저장된다")
    void createOrder_savesOrderAndOutbox() throws Exception {
        // Given
        CreateOrderRequest request = new CreateOrderRequest();
        request.setProductId("PROD-001");
        request.setQuantity(2);
        request.setAmount(BigDecimal.valueOf(500));

        // When
        mockMvc.perform(post("/api/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"));

        // Then
        assertThat(orderRepository.count()).isEqualTo(1);
    }
}
```

### 4.2 실행 방법

```bash
# 통합 테스트 실행 (별도 태그 사용 시)
./gradlew test -Dgroups=integration

# 또는 전체 테스트에 포함
./gradlew test
```

---

## 5. E2E 테스트

### 5.1 Testcontainers 사용

```java
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
class OrderE2ETest {

    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>("mysql:8.0")
            .withDatabaseName("kafka_demo")
            .withUsername("demo")
            .withPassword("demo123");

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.5.0"));

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", mysql::getJdbcUrl);
        registry.add("spring.datasource.username", mysql::getUsername);
        registry.add("spring.datasource.password", mysql::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Test
    @DisplayName("주문 생성 → Outbox 저장 → Kafka 발행 전체 흐름")
    void fullOrderCreationFlow() throws Exception {
        // 전체 흐름 테스트
    }
}
```

### 5.2 실행 방법

```bash
# Docker가 실행 중이어야 함
./gradlew test -Dgroups=e2e

# 또는 전체 테스트
./gradlew test
```

---

## 6. 부하 테스트

### 6.1 K6 테스트

```bash
cd load-tests/k6

# 기본 부하 테스트
k6 run order-load-test.js

# 스트레스 테스트
k6 run order-stress-test.js

# 스파이크 테스트
k6 run order-spike-test.js
```

### 6.2 테스트 시나리오

| 시나리오 | 목적 | 최대 VU | 임계값 |
|----------|------|--------|--------|
| Load Test | 정상 부하 성능 측정 | 50 | p95 < 500ms, Error < 1% |
| Stress Test | 시스템 한계점 파악 | 300 | p95 < 2000ms, Error < 10% |
| Spike Test | 급격한 부하 대응력 | 300 | p90 < 3000ms, Error < 15% |

자세한 내용은 [부하 테스트 가이드](../load-tests/README.md)를 참조하세요.

---

## 7. 코드 커버리지

### 7.1 JaCoCo 설정

```groovy
// build.gradle
apply plugin: 'jacoco'

jacoco {
    toolVersion = "0.8.11"
}

jacocoTestReport {
    reports {
        xml.required = true
        html.required = true
    }
}

jacocoTestCoverageVerification {
    violationRules {
        rule {
            limit {
                minimum = 0.80  // 80% 커버리지 요구
            }
        }
    }
}

check.dependsOn jacocoTestCoverageVerification
```

### 7.2 커버리지 리포트 생성

```bash
# 테스트 실행 및 커버리지 리포트 생성
./gradlew test jacocoTestReport

# 커버리지 검증 (80% 미만 시 빌드 실패)
./gradlew check
```

### 7.3 리포트 위치

- HTML: `build/reports/jacoco/test/html/index.html`
- XML: `build/reports/jacoco/test/jacocoTestReport.xml`

### 7.4 커버리지 목표

| 서비스 | 목표 커버리지 | 필수 커버리지 |
|--------|-------------|--------------|
| order-service | 85% | 80% |
| payment-service | 85% | 80% |
| inventory-service | 85% | 80% |

---

## 8. CI/CD 연동

### 8.1 GitHub Actions 예시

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

    services:
      mysql:
        image: mysql:8.0
        env:
          MYSQL_ROOT_PASSWORD: rootpassword
          MYSQL_DATABASE: kafka_demo
          MYSQL_USER: demo
          MYSQL_PASSWORD: demo123
        ports:
          - 3306:3306

    steps:
      - uses: actions/checkout@v4

      - name: Set up JDK 17
        uses: actions/setup-java@v4
        with:
          java-version: '17'
          distribution: 'temurin'

      - name: Grant execute permission for gradlew
        run: chmod +x gradlew

      - name: Run Unit Tests
        run: ./gradlew test

      - name: Generate Coverage Report
        run: ./gradlew jacocoTestReport

      - name: Check Coverage Threshold
        run: ./gradlew jacocoTestCoverageVerification

      - name: Upload Coverage Report
        uses: codecov/codecov-action@v3
        with:
          file: build/reports/jacoco/test/jacocoTestReport.xml
```

### 8.2 테스트 실행 순서

```
1. 코드 체크아웃
2. JDK 17 설정
3. 유닛 테스트 실행
4. 커버리지 리포트 생성
5. 커버리지 임계값 검증 (80%)
6. 리포트 업로드
```

---

## 부록: 테스트 명명 규칙

### 테스트 메서드 명명

```java
// 형식: methodName_scenario_expectedResult
void createOrder_validRequest_returnsOrderWithPendingStatus()
void handlePaymentCompleted_duplicateEvent_ignored()
void publishPendingEvents_kafkaFails_setsFailedStatus()
```

### 테스트 클래스 구조

```java
@ExtendWith(MockitoExtension.class)
class OrderCommandServiceTest {

    @Nested
    @DisplayName("주문 생성 테스트")
    class CreateOrderTests {
        @Test void createOrder_success() { }
        @Test void createOrder_validationFails() { }
    }

    @Nested
    @DisplayName("예외 처리 테스트")
    class ExceptionTests {
        @Test void createOrder_dbError_throwsException() { }
    }
}
```

---

*마지막 업데이트: 2025-01-01*

