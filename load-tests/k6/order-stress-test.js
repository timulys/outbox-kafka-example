/**
 * K6 스트레스 테스트 스크립트 - Order Service
 * 
 * 목적: 시스템의 한계점 파악
 * - 점진적으로 부하를 증가시켜 시스템이 언제 무너지는지 확인
 * - 병목 지점 식별
 * - 복구 능력 확인
 * 
 * 실행 방법:
 *   k6 run order-stress-test.js
 */

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// 커스텀 메트릭
const orderCreated = new Counter('orders_created');
const orderFailed = new Counter('orders_failed');
const orderSuccessRate = new Rate('order_success_rate');

// ============================================================
// 스트레스 테스트 설정
// ============================================================
export const options = {
    stages: [
        // 워밍업
        { duration: '1m', target: 10 },    // 10 VU까지 증가
        // 점진적 부하 증가
        { duration: '2m', target: 50 },    // 50 VU까지 증가
        { duration: '2m', target: 100 },   // 100 VU까지 증가
        { duration: '2m', target: 200 },   // 200 VU까지 증가 (스트레스)
        { duration: '2m', target: 300 },   // 300 VU까지 증가 (극한 스트레스)
        // 복구 테스트
        { duration: '2m', target: 50 },    // 50 VU로 감소
        { duration: '1m', target: 0 },     // 종료
    ],
    thresholds: {
        // 스트레스 테스트에서는 임계값을 완화
        http_req_failed: ['rate<0.10'],    // 10% 미만 실패 허용
        http_req_duration: ['p(95)<2000'], // 95%가 2초 이내
    },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8081';

function generateOrderRequest() {
    return {
        productId: `STRESS-PROD-${Math.random().toString(36).substring(7)}`,
        quantity: Math.floor(Math.random() * 10) + 1,
        amount: Math.floor(Math.random() * 700) + 100,
    };
}

export default function () {
    const orderRequest = generateOrderRequest();

    const response = http.post(
        `${BASE_URL}/api/orders`,
        JSON.stringify(orderRequest),
        {
            headers: { 'Content-Type': 'application/json' },
            tags: { name: 'CreateOrder_Stress' },
        }
    );

    const success = check(response, {
        'status is 200': (r) => r.status === 200,
        'has orderId': (r) => {
            try {
                return JSON.parse(r.body).orderId !== undefined;
            } catch (e) {
                return false;
            }
        },
    });

    if (success) {
        orderCreated.add(1);
        orderSuccessRate.add(1);
    } else {
        orderFailed.add(1);
        orderSuccessRate.add(0);
    }

    sleep(0.1);
}

export function handleSummary(data) {
    console.log('\n========================================');
    console.log('       STRESS TEST SUMMARY              ');
    console.log('========================================');
    console.log(`Total Requests: ${data.metrics.http_reqs.values.count}`);
    console.log(`Failed Requests: ${data.metrics.http_req_failed.values.passes}`);
    console.log(`Success Rate: ${(data.metrics.order_success_rate.values.rate * 100).toFixed(2)}%`);
    console.log(`Max Response Time: ${data.metrics.http_req_duration.values.max.toFixed(2)}ms`);
    console.log(`P95 Response Time: ${data.metrics.http_req_duration.values['p(95)'].toFixed(2)}ms`);
    console.log('========================================\n');

    return {
        'stress-test-summary.json': JSON.stringify(data, null, 2),
    };
}

