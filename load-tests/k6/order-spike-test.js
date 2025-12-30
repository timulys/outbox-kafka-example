/**
 * K6 스파이크 테스트 스크립트 - Order Service
 * 
 * 목적: 갑작스러운 트래픽 급증 시 시스템 동작 확인
 * - 급격한 부하 증가에 대한 대응력
 * - 자동 스케일링 동작 확인
 * - 부하 감소 후 복구 능력
 * 
 * 실행 방법:
 *   k6 run order-spike-test.js
 */

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate } from 'k6/metrics';

// 커스텀 메트릭
const orderCreated = new Counter('orders_created');
const orderFailed = new Counter('orders_failed');
const orderSuccessRate = new Rate('order_success_rate');

// ============================================================
// 스파이크 테스트 설정
// ============================================================
export const options = {
    stages: [
        // 정상 상태
        { duration: '30s', target: 10 },   // 정상 트래픽
        // 첫 번째 스파이크
        { duration: '10s', target: 200 },  // 급격한 증가!
        { duration: '30s', target: 200 },  // 스파이크 유지
        // 정상으로 복귀
        { duration: '10s', target: 10 },   // 급격한 감소
        { duration: '30s', target: 10 },   // 정상 유지
        // 두 번째 스파이크 (더 높음)
        { duration: '10s', target: 300 },  // 더 높은 스파이크!
        { duration: '30s', target: 300 },  // 스파이크 유지
        // 종료
        { duration: '20s', target: 0 },    // 종료
    ],
    thresholds: {
        // 스파이크 상황에서도 최소한의 성능 보장
        http_req_failed: ['rate<0.15'],    // 15% 미만 실패
        http_req_duration: ['p(90)<3000'], // 90%가 3초 이내
    },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8081';

function generateOrderRequest() {
    return {
        productId: `SPIKE-PROD-${Math.random().toString(36).substring(7)}`,
        quantity: Math.floor(Math.random() * 5) + 1,
        amount: Math.floor(Math.random() * 500) + 100,
    };
}

export default function () {
    const orderRequest = generateOrderRequest();

    const response = http.post(
        `${BASE_URL}/api/orders`,
        JSON.stringify(orderRequest),
        {
            headers: { 'Content-Type': 'application/json' },
            tags: { name: 'CreateOrder_Spike' },
            timeout: '30s',  // 스파이크 시 타임아웃 증가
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

    sleep(0.05);  // 빠른 요청 간격
}

export function handleSummary(data) {
    console.log('\n========================================');
    console.log('        SPIKE TEST SUMMARY              ');
    console.log('========================================');
    console.log(`Total Requests: ${data.metrics.http_reqs.values.count}`);
    console.log(`Failed Requests: ${data.metrics.http_req_failed.values.passes}`);
    console.log(`Success Rate: ${(data.metrics.order_success_rate.values.rate * 100).toFixed(2)}%`);
    console.log(`Peak RPS: ${data.metrics.http_reqs.values.rate.toFixed(2)}`);
    console.log(`Max Response Time: ${data.metrics.http_req_duration.values.max.toFixed(2)}ms`);
    console.log('========================================\n');

    return {
        'spike-test-summary.json': JSON.stringify(data, null, 2),
    };
}

