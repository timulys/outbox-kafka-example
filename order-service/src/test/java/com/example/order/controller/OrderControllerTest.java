package com.example.order.controller;

import com.example.order.dto.CreateOrderRequest;
import com.example.order.dto.CreateOrderResponse;
import com.example.order.entity.OrderStatus;
import com.example.order.service.OrderCommandService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * OrderController 유닛 테스트
 * 
 * 테스트 대상: REST API 엔드포인트
 * 테스트 범위:
 * - POST /api/orders 요청 처리
 * - 요청 유효성 검증
 * - 응답 형식 검증
 */
@WebMvcTest(OrderController.class)
class OrderControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean
    private OrderCommandService orderCommandService;

    @Nested
    @DisplayName("POST /api/orders 테스트")
    class CreateOrderTests {

        @Test
        @DisplayName("유효한 요청으로 주문 생성 시 200 OK와 주문 정보를 반환한다")
        void createOrder_validRequest_returnsOk() throws Exception {
            // Given
            CreateOrderRequest request = new CreateOrderRequest();
            request.setProductId("PROD-001");
            request.setQuantity(2);
            request.setAmount(BigDecimal.valueOf(500));

            CreateOrderResponse response = new CreateOrderResponse(
                    "order-123",
                    OrderStatus.PENDING,
                    BigDecimal.valueOf(500),
                    "PROD-001",
                    2
            );

            when(orderCommandService.createOrder(any(CreateOrderRequest.class)))
                    .thenReturn(response);

            // When & Then
            mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.orderId").value("order-123"))
                    .andExpect(jsonPath("$.status").value("PENDING"))
                    .andExpect(jsonPath("$.productId").value("PROD-001"))
                    .andExpect(jsonPath("$.quantity").value(2))
                    .andExpect(jsonPath("$.amount").value(500));
        }

        @Test
        @DisplayName("productId가 없으면 400 Bad Request를 반환한다")
        void createOrder_missingProductId_returnsBadRequest() throws Exception {
            // Given
            String requestWithoutProductId = """
                {
                    "quantity": 2,
                    "amount": 500
                }
                """;

            // When & Then
            mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(requestWithoutProductId))
                    .andExpect(status().isBadRequest());
        }

        @Test
        @DisplayName("quantity가 0 이하이면 400 Bad Request를 반환한다")
        void createOrder_invalidQuantity_returnsBadRequest() throws Exception {
            // Given
            String requestWithInvalidQuantity = """
                {
                    "productId": "PROD-001",
                    "quantity": 0,
                    "amount": 500
                }
                """;

            // When & Then
            mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(requestWithInvalidQuantity))
                    .andExpect(status().isBadRequest());
        }

        @Test
        @DisplayName("amount가 null이면 400 Bad Request를 반환한다")
        void createOrder_nullAmount_returnsBadRequest() throws Exception {
            // Given
            String requestWithNullAmount = """
                {
                    "productId": "PROD-001",
                    "quantity": 2
                }
                """;

            // When & Then
            mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(requestWithNullAmount))
                    .andExpect(status().isBadRequest());
        }

        @Test
        @DisplayName("amount가 1 미만이면 400 Bad Request를 반환한다")
        void createOrder_amountLessThanOne_returnsBadRequest() throws Exception {
            // Given
            String requestWithInvalidAmount = """
                {
                    "productId": "PROD-001",
                    "quantity": 2,
                    "amount": 0.5
                }
                """;

            // When & Then
            mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(requestWithInvalidAmount))
                    .andExpect(status().isBadRequest());
        }

        @Test
        @DisplayName("서비스 예외 발생 시 500 Internal Server Error를 반환한다")
        void createOrder_serviceException_returnsInternalServerError() throws Exception {
            // Given
            CreateOrderRequest request = new CreateOrderRequest();
            request.setProductId("PROD-001");
            request.setQuantity(2);
            request.setAmount(BigDecimal.valueOf(500));

            when(orderCommandService.createOrder(any(CreateOrderRequest.class)))
                    .thenThrow(new RuntimeException("Database error"));

            // When & Then
            mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isInternalServerError());
        }
    }

    @Nested
    @DisplayName("요청 형식 테스트")
    class RequestFormatTests {

        @Test
        @DisplayName("Content-Type이 JSON이 아니면 415 Unsupported Media Type을 반환한다")
        void createOrder_wrongContentType_returnsUnsupportedMediaType() throws Exception {
            // Given
            String request = "productId=PROD-001&quantity=2&amount=500";

            // When & Then
            mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                            .content(request))
                    .andExpect(status().isUnsupportedMediaType());
        }

        @Test
        @DisplayName("잘못된 JSON 형식이면 400 Bad Request를 반환한다")
        void createOrder_invalidJson_returnsBadRequest() throws Exception {
            // Given
            String invalidJson = "{ invalid json }";

            // When & Then
            mockMvc.perform(post("/api/orders")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(invalidJson))
                    .andExpect(status().isBadRequest());
        }
    }
}

