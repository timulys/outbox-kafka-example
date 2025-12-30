/**
 * K6 부하 테스트 스크립트 - Order Service
 * 
 * 테스트 시나리오:
 * 1. 주문 생성 API 부하 테스트
 * 2. 점진적 부하 증가 (Ramp-up)
 * 3. 최대 부하 유지 (Steady State)
 * 4. 부하 감소 (Ramp-down)
 * 
 * 실행 방법:
 *   k6 run order-load-test.js
 *   k6 run --vus 50 --duration 1m order-load-test.js
 */

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';
import { randomString, randomIntBetween } from 'https://jslib.k6.io/k6-utils/1.2.0/index.js';

// ============================================================
// 커스텀 메트릭 정의
// ============================================================
const orderCreated = new Counter('orders_created');           // 생성된 주문 수
const orderFailed = new Counter('orders_failed');             // 실패한 주문 수
const orderSuccessRate = new Rate('order_success_rate');      // 성공률
const orderDuration = new Trend('order_duration', true);      // 응답 시간

// ============================================================
// 테스트 설정
// ============================================================
export const options = {
    // 시나리오 정의
    scenarios: {
        // 시나리오 1: 점진적 부하 증가 테스트
        ramp_up_test: {
            executor: 'ramping-vus',
            startVUs: 0,
            stages: [
                { duration: '30s', target: 10 },   // 30초 동안 0 → 10 VU
                { duration: '1m', target: 50 },    // 1분 동안 10 → 50 VU
                { duration: '2m', target: 50 },    // 2분 동안 50 VU 유지
                { duration: '30s', target: 0 },    // 30초 동안 50 → 0 VU
            ],
            gracefulRampDown: '10s',
        },
    },

    // 성능 임계값 정의
    thresholds: {
        // HTTP 요청 실패율 1% 미만
        http_req_failed: ['rate<0.01'],
        // 95% 요청이 500ms 이내 응답
        http_req_duration: ['p(95)<500'],
        // 99% 요청이 1000ms 이내 응답
        'http_req_duration{expected_response:true}': ['p(99)<1000'],
        // 주문 성공률 99% 이상
        order_success_rate: ['rate>0.99'],
    },
};

// ============================================================
// 환경 변수
// ============================================================
const BASE_URL = __ENV.BASE_URL || 'http://localhost:8081';

// ============================================================
// 테스트 데이터 생성 함수
// ============================================================
function generateOrderRequest() {
    return {
        productId: `PROD-${randomString(8)}`,
        quantity: randomIntBetween(1, 10),
        amount: randomIntBetween(100, 800),  // 800 이하는 결제 성공
    };
}

// ============================================================
// 메인 테스트 함수
// ============================================================
export default function () {
    const orderRequest = generateOrderRequest();

    const params = {
        headers: {
            'Content-Type': 'application/json',
        },
        tags: { name: 'CreateOrder' },
    };

    // 주문 생성 API 호출
    const startTime = new Date();
    const response = http.post(
        `${BASE_URL}/api/orders`,
        JSON.stringify(orderRequest),
        params
    );
    const duration = new Date() - startTime;

    // 메트릭 기록
    orderDuration.add(duration);

    // 응답 검증
    const success = check(response, {
        'status is 200': (r) => r.status === 200,
        'response has orderId': (r) => {
            try {
                const body = JSON.parse(r.body);
                return body.orderId !== undefined;
            } catch (e) {
                return false;
            }
        },
        'response has PENDING status': (r) => {
            try {
                const body = JSON.parse(r.body);
                return body.status === 'PENDING';
            } catch (e) {
                return false;
            }
        },
        'response time < 500ms': (r) => r.timings.duration < 500,
    });

    // 성공/실패 카운트
    if (success) {
        orderCreated.add(1);
        orderSuccessRate.add(1);
    } else {
        orderFailed.add(1);
        orderSuccessRate.add(0);
        console.error(`Order creation failed: ${response.status} - ${response.body}`);
    }

    // 요청 간 간격 (think time)
    sleep(randomIntBetween(1, 3) / 10);  // 0.1 ~ 0.3초
}

// ============================================================
// 테스트 시작 전 실행
// ============================================================
export function setup() {
    console.log(`Starting load test against ${BASE_URL}`);
    
    // 헬스 체크
    const healthCheck = http.get(`${BASE_URL}/actuator/health`, { timeout: '5s' });
    if (healthCheck.status !== 200) {
        console.warn(`Health check failed: ${healthCheck.status}`);
    }
    
    return { startTime: new Date().toISOString() };
}

// ============================================================
// 테스트 종료 후 실행
// ============================================================
export function teardown(data) {
    console.log(`Load test completed. Started at: ${data.startTime}`);
}

// ============================================================
// 테스트 결과 핸들러 (선택적)
// ============================================================
export function handleSummary(data) {
    const summary = {
        'load-test-summary.json': JSON.stringify(data, null, 2),
    };
    
    // 콘솔에 요약 출력
    console.log('\n========================================');
    console.log('         LOAD TEST SUMMARY              ');
    console.log('========================================');
    console.log(`Total Requests: ${data.metrics.http_reqs.values.count}`);
    console.log(`Success Rate: ${(data.metrics.order_success_rate.values.rate * 100).toFixed(2)}%`);
    console.log(`Avg Response Time: ${data.metrics.http_req_duration.values.avg.toFixed(2)}ms`);
    console.log(`P95 Response Time: ${data.metrics.http_req_duration.values['p(95)'].toFixed(2)}ms`);
    console.log(`P99 Response Time: ${data.metrics.http_req_duration.values['p(99)'].toFixed(2)}ms`);
    console.log('========================================\n');
    
    return summary;
}

