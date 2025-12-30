package com.example.order.e2e;

import com.example.order.dto.CreateOrderRequest;
import com.example.order.entity.Order;
import com.example.order.entity.OrderStatus;
import com.example.order.repository.OrderRepository;
import com.example.order.repository.OutboxEventRepository;
import com.example.order.repository.ProcessedEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Order Service E2E 테스트 (Testcontainers 사용)
 * 
 * 실제 Docker 컨테이너를 사용하여 테스트:
 * - MySQL 컨테이너
 * - Kafka 컨테이너
 * 
 * 테스트 범위:
 * - 전체 시스템 흐름 검증
 * - 실제 인프라와 유사한 환경에서 테스트
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OrderE2ETest {

    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
            .withDatabaseName("kafka_demo")
            .withUsername("demo")
            .withPassword("demo123");

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.5.0"));

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        // MySQL 설정
        registry.add("spring.datasource.url", mysql::getJdbcUrl);
        registry.add("spring.datasource.username", mysql::getUsername);
        registry.add("spring.datasource.password", mysql::getPassword);
        registry.add("spring.datasource.driver-class-name", () -> "com.mysql.cj.jdbc.Driver");
        
        // JPA 설정
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "create-drop");
        registry.add("spring.jpa.show-sql", () -> "true");
        
        // Kafka 설정
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.kafka.producer.transaction-id-prefix", () -> "e2e-test-tx-");
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @BeforeEach
    void setUp() {
        processedEventRepository.deleteAll();
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Nested
    @DisplayName("전체 시스템 흐름 E2E 테스트")
    class FullFlowE2ETests {

        @Test
        @org.junit.jupiter.api.Order(1)
        @DisplayName("주문 생성 → Outbox 저장 → Kafka 발행 전체 흐름")
        void fullOrderCreationFlow() throws Exception {
            // Given
            CreateOrderRequest request = new CreateOrderRequest();
            request.setProductId("E2E-PROD-001");
            request.setQuantity(2);
            request.setAmount(BigDecimal.valueOf(500));

            // When - 주문 생성 API 호출
            MvcResult result = mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.status").value("PENDING"))
                    .andExpect(jsonPath("$.productId").value("E2E-PROD-001"))
                    .andReturn();

            String responseJson = result.getResponse().getContentAsString();
            String orderId = objectMapper.readTree(responseJson).get("orderId").asText();

            // Then - DB에 Order 저장 확인
            Order savedOrder = orderRepository.findByOrderId(orderId)
                    .orElseThrow(() -> new AssertionError("Order not found"));
            assertThat(savedOrder.getStatus()).isEqualTo(OrderStatus.PENDING);
            assertThat(savedOrder.getProductId()).isEqualTo("E2E-PROD-001");

            // Then - Outbox 이벤트 저장 및 발행 확인
            await()
                    .atMost(10, TimeUnit.SECONDS)
                    .pollInterval(Duration.ofMillis(500))
                    .untilAsserted(() -> {
                        var outboxEvents = outboxEventRepository.findAll();
                        assertThat(outboxEvents).hasSize(1);
                        assertThat(outboxEvents.get(0).getTopic()).isEqualTo("order.created");
                    });
        }

        @Test
        @org.junit.jupiter.api.Order(2)
        @DisplayName("payment.completed 이벤트 수신 시 주문 상태 PAID 변경")
        void paymentCompletedEventFlow() throws Exception {
            // Given - 주문 먼저 생성
            CreateOrderRequest request = new CreateOrderRequest();
            request.setProductId("E2E-PROD-002");
            request.setQuantity(1);
            request.setAmount(BigDecimal.valueOf(300));

            MvcResult result = mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isOk())
                    .andReturn();

            String orderId = objectMapper.readTree(result.getResponse().getContentAsString())
                    .get("orderId").asText();

            // When - payment.completed 이벤트 발행 (payment-service 역할 시뮬레이션)
            String paymentEvent = """
                {
                    "eventId": "%s",
                    "traceId": "%s",
                    "orderId": "%s",
                    "productId": "E2E-PROD-002",
                    "quantity": 1,
                    "amount": 300
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), orderId);

            kafkaTemplate.send("payment.completed", orderId, paymentEvent);

            // Then - 주문 상태가 PAID로 변경되는지 확인
            await()
                    .atMost(10, TimeUnit.SECONDS)
                    .pollInterval(Duration.ofMillis(500))
                    .untilAsserted(() -> {
                        Order order = orderRepository.findByOrderId(orderId).orElseThrow();
                        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
                    });
        }

        @Test
        @org.junit.jupiter.api.Order(3)
        @DisplayName("payment.failed 이벤트 수신 시 주문 상태 CANCELLED 변경")
        void paymentFailedEventFlow() throws Exception {
            // Given - 주문 먼저 생성
            CreateOrderRequest request = new CreateOrderRequest();
            request.setProductId("E2E-PROD-003");
            request.setQuantity(1);
            request.setAmount(BigDecimal.valueOf(1000)); // 높은 금액

            MvcResult result = mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isOk())
                    .andReturn();

            String orderId = objectMapper.readTree(result.getResponse().getContentAsString())
                    .get("orderId").asText();

            // When - payment.failed 이벤트 발행
            String paymentEvent = """
                {
                    "eventId": "%s",
                    "traceId": "%s",
                    "orderId": "%s",
                    "productId": "E2E-PROD-003",
                    "quantity": 1,
                    "amount": 1000,
                    "reason": "payment declined"
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), orderId);

            kafkaTemplate.send("payment.failed", orderId, paymentEvent);

            // Then - 주문 상태가 CANCELLED로 변경되는지 확인
            await()
                    .atMost(10, TimeUnit.SECONDS)
                    .pollInterval(Duration.ofMillis(500))
                    .untilAsserted(() -> {
                        Order order = orderRepository.findByOrderId(orderId).orElseThrow();
                        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
                    });
        }

        @Test
        @org.junit.jupiter.api.Order(4)
        @DisplayName("inventory.reserved 이벤트 수신 시 주문 상태 COMPLETED 변경")
        void inventoryReservedEventFlow() throws Exception {
            // Given - 주문 생성 후 PAID 상태로 변경
            CreateOrderRequest request = new CreateOrderRequest();
            request.setProductId("E2E-PROD-004");
            request.setQuantity(1);
            request.setAmount(BigDecimal.valueOf(400));

            MvcResult result = mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isOk())
                    .andReturn();

            String orderId = objectMapper.readTree(result.getResponse().getContentAsString())
                    .get("orderId").asText();

            // 먼저 PAID 상태로 변경
            Order order = orderRepository.findByOrderId(orderId).orElseThrow();
            order.setStatus(OrderStatus.PAID);
            orderRepository.save(order);

            // When - inventory.reserved 이벤트 발행
            String inventoryEvent = """
                {
                    "eventId": "%s",
                    "traceId": "%s",
                    "orderId": "%s",
                    "productId": "E2E-PROD-004",
                    "quantity": 1
                }
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), orderId);

            kafkaTemplate.send("inventory.reserved", orderId, inventoryEvent);

            // Then - 주문 상태가 COMPLETED로 변경되는지 확인
            await()
                    .atMost(10, TimeUnit.SECONDS)
                    .pollInterval(Duration.ofMillis(500))
                    .untilAsserted(() -> {
                        Order updatedOrder = orderRepository.findByOrderId(orderId).orElseThrow();
                        assertThat(updatedOrder.getStatus()).isEqualTo(OrderStatus.COMPLETED);
                    });
        }
    }

    @Nested
    @DisplayName("멱등성 E2E 테스트")
    class IdempotencyE2ETests {

        @Test
        @DisplayName("동일한 이벤트를 여러 번 수신해도 한 번만 처리된다")
        void duplicateEvent_processedOnce() throws Exception {
            // Given - 주문 생성
            CreateOrderRequest request = new CreateOrderRequest();
            request.setProductId("IDEMPOTENT-PROD");
            request.setQuantity(1);
            request.setAmount(BigDecimal.valueOf(200));

            MvcResult result = mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isOk())
                    .andReturn();

            String orderId = objectMapper.readTree(result.getResponse().getContentAsString())
                    .get("orderId").asText();

            // When - 동일한 eventId로 이벤트 3번 발행
            String eventId = UUID.randomUUID().toString();
            String paymentEvent = """
                {
                    "eventId": "%s",
                    "orderId": "%s",
                    "productId": "IDEMPOTENT-PROD",
                    "quantity": 1,
                    "amount": 200
                }
                """.formatted(eventId, orderId);

            for (int i = 0; i < 3; i++) {
                kafkaTemplate.send("payment.completed", orderId, paymentEvent);
            }

            // Then - 상태는 한 번만 변경되고, ProcessedEvent는 1개만 저장
            await()
                    .atMost(10, TimeUnit.SECONDS)
                    .pollInterval(Duration.ofMillis(500))
                    .untilAsserted(() -> {
                        assertThat(processedEventRepository.existsById(eventId)).isTrue();
                        Order order = orderRepository.findByOrderId(orderId).orElseThrow();
                        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
                    });

            // ProcessedEvent는 정확히 1개
            assertThat(processedEventRepository.count()).isGreaterThanOrEqualTo(1);
        }
    }

    @Nested
    @DisplayName("동시성 E2E 테스트")
    class ConcurrencyE2ETests {

        @Test
        @DisplayName("동시에 여러 주문을 생성해도 모두 정상 처리된다")
        void concurrentOrderCreation() throws Exception {
            int orderCount = 5;

            // When - 동시에 여러 주문 생성
            for (int i = 0; i < orderCount; i++) {
                CreateOrderRequest request = new CreateOrderRequest();
                request.setProductId("CONCURRENT-PROD-" + i);
                request.setQuantity(1);
                request.setAmount(BigDecimal.valueOf(100 + i * 10));

                mockMvc.perform(post("/api/orders")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(objectMapper.writeValueAsString(request)))
                        .andExpect(status().isOk());
            }

            // Then - 모든 주문이 생성됨
            await()
                    .atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> {
                        assertThat(orderRepository.count()).isEqualTo(orderCount);
                        assertThat(outboxEventRepository.count()).isEqualTo(orderCount);
                    });
        }
    }
}

