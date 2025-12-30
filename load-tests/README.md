# 부하 테스트 가이드

이 문서는 Kafka 기반 마이크로서비스 프로젝트의 부하 테스트 실행 방법을 설명합니다.

---

## 목차

1. [K6 부하 테스트](#1-k6-부하-테스트)
2. [JMeter 부하 테스트](#2-jmeter-부하-테스트)
3. [테스트 시나리오 설명](#3-테스트-시나리오-설명)
4. [결과 분석](#4-결과-분석)

---

## 1. K6 부하 테스트

### 1.1 K6 설치

```bash
# macOS (Homebrew)
brew install k6

# Ubuntu/Debian
sudo gpg -k
sudo gpg --no-default-keyring --keyring /usr/share/keyrings/k6-archive-keyring.gpg --keyserver hkp://keyserver.ubuntu.com:80 --recv-keys C5AD17C747E3415A3642D57D77C6C491D6AC1D69
echo "deb [signed-by=/usr/share/keyrings/k6-archive-keyring.gpg] https://dl.k6.io/deb stable main" | sudo tee /etc/apt/sources.list.d/k6.list
sudo apt-get update
sudo apt-get install k6

# Windows (Chocolatey)
choco install k6

# Docker
docker pull grafana/k6
```

### 1.2 테스트 실행

#### 사전 준비
```bash
# 1. Docker 컨테이너 실행 (Kafka, MySQL)
cd /path/to/kafka-example
docker-compose up -d

# 2. 각 서비스 실행
./gradlew :order-service:bootRun &
./gradlew :payment-service:bootRun &
./gradlew :inventory-service:bootRun &
```

#### 부하 테스트 실행
```bash
cd load-tests/k6

# 기본 부하 테스트 (점진적 부하 증가)
k6 run order-load-test.js

# 환경 변수로 서버 주소 지정
k6 run -e BASE_URL=http://localhost:8081 order-load-test.js

# 스트레스 테스트 (한계점 파악)
k6 run order-stress-test.js

# 스파이크 테스트 (급격한 부하 증가)
k6 run order-spike-test.js

# 간단한 빠른 테스트 (커맨드라인 옵션)
k6 run --vus 10 --duration 30s order-load-test.js
```

#### Docker로 실행
```bash
docker run --rm -i \
  --network host \
  -v $(pwd):/scripts \
  grafana/k6 run /scripts/order-load-test.js
```

### 1.3 K6 테스트 결과 해석

```
          /\      |‾‾| /‾‾/   /‾‾/   
     /\  /  \     |  |/  /   /  /    
    /  \/    \    |     (   /   ‾‾\  
   /          \   |  |\  \ |  (‾)  | 
  / __________ \  |__| \__\ \_____/ .io

  execution: local
     script: order-load-test.js
     output: -

  scenarios: (100.00%) 1 scenario, 50 max VUs, 4m30s max duration
           └ ramp_up_test: 50 VUs for 3m30s (gracefulRampDown: 10s)

running (4m00s), 00/50 VUs, 12500 complete and 0 interrupted iterations
ramp_up_test ✓ [======================================] 00/50 VUs  4m0s

     ✓ status is 200
     ✓ response has orderId
     ✓ response has PENDING status
     ✓ response time < 500ms

     checks.........................: 100.00% ✓ 50000    ✗ 0      
     data_received..................: 5.2 MB  22 kB/s
     data_sent......................: 3.1 MB  13 kB/s
     http_req_blocked...............: avg=1.2ms   min=0s     max=50ms
     http_req_connecting............: avg=0.8ms   min=0s     max=30ms
   ✓ http_req_duration..............: avg=45ms    min=10ms   max=450ms  p(95)=120ms
     http_req_failed................: 0.00%   ✓ 0        ✗ 12500
     http_req_receiving.............: avg=0.5ms   min=0s     max=10ms
     http_req_sending...............: avg=0.2ms   min=0s     max=5ms
     http_req_tls_handshaking.......: avg=0s      min=0s     max=0s
     http_req_waiting...............: avg=44ms    min=9ms    max=448ms
     http_reqs......................: 12500   52/s
     iteration_duration.............: avg=250ms   min=100ms  max=600ms
     iterations.....................: 12500   52/s
     order_duration.................: avg=45ms    min=10ms   max=450ms
     order_success_rate.............: 100.00% ✓ 12500    ✗ 0
     orders_created.................: 12500   52/s
     orders_failed..................: 0       0/s
     vus............................: 1       min=0      max=50
     vus_max........................: 50      min=50     max=50
```

주요 지표 설명:
- `http_req_duration`: 요청 응답 시간 (p(95) < 500ms가 목표)
- `http_req_failed`: 실패율 (1% 미만이 목표)
- `order_success_rate`: 주문 성공률 (99% 이상이 목표)
- `http_reqs`: 초당 처리량 (RPS)

---

## 2. JMeter 부하 테스트

### 2.1 JMeter 설치

```bash
# macOS (Homebrew)
brew install jmeter

# 직접 다운로드
# https://jmeter.apache.org/download_jmeter.cgi
```

### 2.2 GUI 모드로 테스트 계획 작성

```bash
jmeter
```

### 2.3 CLI 모드로 테스트 실행

```bash
# 기본 실행
jmeter -n -t order-load-test.jmx -l results.jtl

# HTML 리포트 생성
jmeter -n -t order-load-test.jmx -l results.jtl -e -o ./report
```

---

## 3. 테스트 시나리오 설명

### 3.1 Load Test (부하 테스트)

**목적**: 정상적인 사용 패턴에서의 성능 측정

```
VUs (Virtual Users)
 50 ┤                    ████████████████
    │               ████
    │          ████
 10 ┤     ████
  0 ┼────┼────┼────┼────┼────┼────┼────┼── Time
    0s   30s  1m30s 2m   3m   3m30s 4m
```

- **Ramp-up**: 0 → 10 → 50 VU (점진적 증가)
- **Steady State**: 50 VU 유지 (2분)
- **Ramp-down**: 50 → 0 VU (점진적 감소)

### 3.2 Stress Test (스트레스 테스트)

**목적**: 시스템 한계점 파악

```
VUs
300 ┤                         ████
    │                    ████
200 ┤               ████
    │          ████
100 ┤     ████
 50 ┤████                          ████████
    │                                     ████
  0 ┼────┼────┼────┼────┼────┼────┼────┼────┼── Time
    0   2m   4m   6m   8m  10m  12m  14m
```

- 점진적으로 부하 증가 (10 → 50 → 100 → 200 → 300)
- 시스템이 언제 무너지는지 확인
- 복구 능력 테스트 (300 → 50)

### 3.3 Spike Test (스파이크 테스트)

**목적**: 급격한 트래픽 증가 대응력 확인

```
VUs
300 ┤                              ████████
    │
200 ┤     ████████████
    │    █           █
 10 ┤████              ████████████       ████████
  0 ┼────┼────┼────┼────┼────┼────┼────┼────┼── Time
    0   40s  1m10s 1m50s 2m30s 3m10s 3m40s 4m
```

- 정상 트래픽 → 급격한 증가 (10 → 200)
- 스파이크 유지 → 급격한 감소
- 두 번째 스파이크 (더 높은 부하)

---

## 4. 결과 분석

### 4.1 주요 성능 지표

| 지표 | 설명 | 목표 |
|------|------|------|
| **Response Time (p95)** | 95% 요청의 응답 시간 | < 500ms |
| **Response Time (p99)** | 99% 요청의 응답 시간 | < 1000ms |
| **Throughput (RPS)** | 초당 처리 요청 수 | 상황에 따라 |
| **Error Rate** | 실패한 요청 비율 | < 1% |
| **Success Rate** | 성공한 요청 비율 | > 99% |

### 4.2 병목 지점 파악

1. **응답 시간 급증**: 서버 리소스 부족 (CPU, 메모리)
2. **오류율 증가**: DB 커넥션 풀 고갈, 타임아웃
3. **처리량 정체**: 네트워크 대역폭, Kafka 처리량

### 4.3 개선 방안

1. **수평 확장**: 서비스 인스턴스 추가
2. **DB 최적화**: 인덱스 추가, 쿼리 최적화
3. **커넥션 풀 조정**: HikariCP 설정 최적화
4. **Kafka 파티션 증가**: 병렬 처리 향상
5. **캐싱 도입**: Redis 등 캐시 레이어 추가

---

## 5. 모니터링 연동

### Grafana + InfluxDB 연동

```bash
# K6 결과를 InfluxDB로 전송
k6 run --out influxdb=http://localhost:8086/k6 order-load-test.js
```

### Prometheus 연동

```bash
# Prometheus Remote Write 사용
k6 run --out experimental-prometheus-rw order-load-test.js
```

---

*마지막 업데이트: 2025-01-01*

