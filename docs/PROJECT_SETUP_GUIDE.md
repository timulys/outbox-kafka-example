# Kafka 기반 마이크로서비스 프로젝트 생성 가이드

> 이 문서는 빈 폴더에서 시작하여 IntelliJ IDEA를 사용해 Kafka 기반 마이크로서비스 프로젝트를 처음부터 구축하는 전체 과정을 단계별로 설명합니다.

---

## 목차

1. [사전 준비사항](#1-사전-준비사항)
2. [프로젝트 구조 개요](#2-프로젝트-구조-개요)
3. [Step 1: 루트 프로젝트 생성](#3-step-1-루트-프로젝트-생성)
4. [Step 2: 서브모듈 생성](#4-step-2-서브모듈-생성)
5. [Step 3: Gradle 빌드 설정](#5-step-3-gradle-빌드-설정)
6. [Step 4: Docker Compose 설정](#6-step-4-docker-compose-설정)
7. [Step 5: 각 서비스 코드 작성](#7-step-5-각-서비스-코드-작성)
8. [Step 6: 프로젝트 실행 및 테스트](#8-step-6-프로젝트-실행-및-테스트)
9. [트러블슈팅](#9-트러블슈팅)

---

## 1. 사전 준비사항

### 1.1 필수 소프트웨어 설치

| 소프트웨어         | 버전                                  | 설치 확인 명령어           |
| ------------------ | ------------------------------------- | -------------------------- |
| **JDK**            | 17 이상                               | `java -version`            |
| **IntelliJ IDEA**  | 2023.x 이상 (Community 또는 Ultimate) | -                          |
| **Docker Desktop** | 최신 버전                             | `docker --version`         |
| **Docker Compose** | 최신 버전 (Docker Desktop에 포함)     | `docker-compose --version` |
| **Git**            | 최신 버전                             | `git --version`            |

### 1.2 IntelliJ 플러그인 확인

IntelliJ에서 다음 플러그인이 설치되어 있는지 확인합니다:

1. **Settings(Preferences)** → **Plugins** 이동
2. 다음 플러그인 설치 확인:
    - **Lombok** (필수)
    - **Spring Boot** (Ultimate에 기본 포함)
    - **Docker** (선택)

### 1.3 Lombok 어노테이션 처리 활성화

1. **Settings(Preferences)** → **Build, Execution, Deployment** → **Compiler** → **Annotation Processors**
2. **Enable annotation processing** 체크

---

## 2. 프로젝트 구조 개요

최종 프로젝트 구조는 다음과 같습니다:

```
kafka-example/                          ← 루트 프로젝트 (Gradle 멀티모듈)
├── build.gradle                        ← 루트 빌드 설정 (공통 의존성)
├── settings.gradle                     ← 서브모듈 정의
├── gradle.properties                   ← Gradle 속성
├── docker-compose.yml                  ← Kafka, Zookeeper, MySQL 컨테이너
├── README.md                           ← 프로젝트 설명
├── docs/                               ← 문서 폴더
│   ├── LECTURE.md
│   └── PROJECT_SETUP_GUIDE.md
│
├── order-service/                      ← 주문 서비스 모듈
│   ├── build.gradle                    ← 모듈별 빌드 설정
│   └── src/main/
│       ├── java/com/example/order/
│       │   ├── OrderServiceApplication.java
│       │   ├── config/
│       │   ├── controller/
│       │   ├── dto/
│       │   ├── entity/
│       │   ├── event/
│       │   ├── repository/
│       │   └── service/
│       └── resources/
│           └── application.yml
│
├── payment-service/                    ← 결제 서비스 모듈
│   ├── build.gradle
│   └── src/main/...
│
└── inventory-service/                  ← 재고 서비스 모듈
    ├── build.gradle
    └── src/main/...
```

---

## 3. Step 1: 루트 프로젝트 생성

### 3.1 IntelliJ에서 새 프로젝트 생성

1. **IntelliJ IDEA** 실행
2. **File** → **New** → **Project...** 클릭
3. 왼쪽 패널에서 **New Project** 선택

### 3.2 프로젝트 설정

다음과 같이 설정합니다:

| 항목                | 값                                            |
| ------------------- | --------------------------------------------- |
| **Name**            | `kafka-example`                               |
| **Location**        | 원하는 경로 (예: `~/workspace/kafka-example`) |
| **Language**        | Java                                          |
| **Build system**    | **Gradle** ← 중요! Maven이 아닌 Gradle 선택   |
| **JDK**             | 17 이상 선택                                  |
| **Gradle DSL**      | Groovy (권장) 또는 Kotlin                     |
| **Add sample code** | 체크 해제                                     |

> ⚠️ **주의**: Spring Initializr를 사용하지 않습니다. 순수 Gradle 프로젝트로 시작합니다.

4. **Create** 버튼 클릭

### 3.3 생성된 기본 파일 확인

프로젝트가 생성되면 다음 파일들이 자동으로 생성됩니다:

```
kafka-example/
├── build.gradle          ← 기본 빌드 파일 (수정 예정)
├── settings.gradle       ← 프로젝트 이름만 포함 (수정 예정)
├── gradle/
│   └── wrapper/
│       ├── gradle-wrapper.jar
│       └── gradle-wrapper.properties
├── gradlew               ← Unix용 Gradle 래퍼
└── gradlew.bat           ← Windows용 Gradle 래퍼
```

### 3.4 불필요한 src 폴더 삭제

루트 프로젝트에 생성된 `src` 폴더가 있다면 삭제합니다 (멀티모듈에서는 각 서브모듈에만 src가 필요):

1. 프로젝트 뷰에서 `src` 폴더 우클릭
2. **Delete** 선택
3. **OK** 클릭

---

## 4. Step 2: 서브모듈 생성

### 4.1 order-service 모듈 생성

1. 프로젝트 루트(`kafka-example`) 우클릭
2. **New** → **Module...** 선택
3. 다음과 같이 설정:

| 항목                | 값              |
| ------------------- | --------------- |
| **Name**            | `order-service` |
| **Language**        | Java            |
| **Build system**    | Gradle          |
| **JDK**             | 17              |
| **Parent**          | kafka-example   |
| **Add sample code** | 체크 해제       |

4. **Create** 클릭

### 4.2 payment-service 모듈 생성

동일한 방법으로 `payment-service` 모듈 생성:

1. 루트 우클릭 → **New** → **Module...**
2. Name: `payment-service`
3. 나머지 설정 동일
4. **Create** 클릭

### 4.3 inventory-service 모듈 생성

동일한 방법으로 `inventory-service` 모듈 생성:

1. 루트 우클릭 → **New** → **Module...**
2. Name: `inventory-service`
3. 나머지 설정 동일
4. **Create** 클릭

### 4.4 settings.gradle 확인

모듈 생성 후 `settings.gradle` 파일을 확인합니다. 자동으로 include 문이 추가되어야 합니다:

```groovy
rootProject.name = 'kafka-example'
include 'order-service'
include 'payment-service'
include 'inventory-service'
```

> 만약 자동으로 추가되지 않았다면 수동으로 위 내용을 입력합니다.

### 4.5 현재 프로젝트 구조

```
kafka-example/
├── build.gradle
├── settings.gradle
├── order-service/
│   ├── build.gradle
│   └── src/
│       └── main/
│           ├── java/
│           └── resources/
├── payment-service/
│   ├── build.gradle
│   └── src/
│       └── main/
│           ├── java/
│           └── resources/
└── inventory-service/
    ├── build.gradle
    └── src/
        └── main/
            ├── java/
            └── resources/
```

---

## 5. Step 3: Gradle 빌드 설정

### 5.1 gradle.properties 생성

루트 디렉토리에 `gradle.properties` 파일을 생성합니다:

**파일 위치**: `kafka-example/gradle.properties`

```properties
# Java 버전 설정
org.gradle.java.home=/path/to/your/jdk17

# Gradle 데몬 활성화 (빌드 속도 향상)
org.gradle.daemon=true

# 병렬 빌드 활성화
org.gradle.parallel=true

# JVM 메모리 설정
org.gradle.jvmargs=-Xmx2048m -XX:+HeapDumpOnOutOfMemoryError
```

> `org.gradle.java.home`은 시스템에 JDK 17이 기본 설정되어 있다면 생략 가능합니다.

### 5.2 루트 build.gradle 수정

**파일 위치**: `kafka-example/build.gradle`

기존 내용을 삭제하고 다음 내용으로 교체합니다:

```groovy
// ============================================================
// 루트 프로젝트 build.gradle
// 목적: 모든 서브모듈에 공통으로 적용되는 플러그인과 의존성 정의
// ============================================================

plugins {
    // Spring Boot 플러그인: 서브모듈에서 사용하기 위해 선언만 하고 적용은 하지 않음 (apply false)
    id 'org.springframework.boot' version '3.2.5' apply false
    // Spring 의존성 관리 플러그인: BOM(Bill of Materials)을 통한 버전 관리
    id 'io.spring.dependency-management' version '1.1.5' apply false
    // Java 플러그인
    id 'java'
}

// 모든 서브프로젝트에 공통 설정 적용
subprojects {
    // 각 서브모듈에 플러그인 적용
    apply plugin: 'java'
    apply plugin: 'org.springframework.boot'
    apply plugin: 'io.spring.dependency-management'

    // 그룹 및 버전 설정
    group = 'com.example'
    version = '0.0.1-SNAPSHOT'

    // Java 17 사용
    java {
        sourceCompatibility = '17'
        targetCompatibility = '17'
    }

    // 의존성을 다운로드할 저장소 설정
    repositories {
        mavenCentral()  // Maven Central Repository 사용
    }

    // 모든 서브모듈에 공통으로 적용되는 의존성
    dependencies {
        // ========== Spring Boot 스타터 ==========
        // 웹 애플리케이션 개발을 위한 스타터 (내장 Tomcat, Spring MVC 포함)
        implementation 'org.springframework.boot:spring-boot-starter-web'
        // JPA(Hibernate) 사용을 위한 스타터
        implementation 'org.springframework.boot:spring-boot-starter-data-jpa'
        // Kafka 연동을 위한 스타터
        implementation 'org.springframework.kafka:spring-kafka'

        // ========== 데이터베이스 드라이버 ==========
        // MySQL JDBC 드라이버 (런타임에만 필요)
        runtimeOnly 'com.mysql:mysql-connector-j'

        // ========== 유틸리티 ==========
        // Lombok: 보일러플레이트 코드 자동 생성 (@Getter, @Setter, @RequiredArgsConstructor 등)
        compileOnly 'org.projectlombok:lombok'
        annotationProcessor 'org.projectlombok:lombok'

        // ========== 테스트 ==========
        testImplementation 'org.springframework.boot:spring-boot-starter-test'
        testImplementation 'org.springframework.kafka:spring-kafka-test'
    }

    // 테스트 실행 시 JUnit 5 사용
    tasks.named('test') {
        useJUnitPlatform()
    }
}
```

### 5.3 각 서브모듈의 build.gradle 수정

각 서브모듈의 `build.gradle`은 최소한의 내용만 유지합니다 (공통 설정은 루트에서 상속):

**파일 위치**: `order-service/build.gradle`, `payment-service/build.gradle`, `inventory-service/build.gradle`

```groovy
// ============================================================
// 서브모듈 build.gradle
// 목적: 이 모듈에만 필요한 추가 의존성 정의 (대부분 루트에서 상속)
// ============================================================

// 현재는 루트에서 모든 공통 의존성을 관리하므로 추가 내용 없음
// 모듈별로 특수한 의존성이 필요하면 여기에 추가

dependencies {
    // 예: 이 모듈에만 필요한 의존성
    // implementation 'some.special:library:1.0.0'
}
```

### 5.4 Gradle 동기화

빌드 설정을 변경한 후 Gradle을 동기화합니다:

1. IntelliJ 상단에 나타나는 **Load Gradle Changes** 아이콘 클릭

    또는

2. 우측 **Gradle** 패널 → **Reload All Gradle Projects** 버튼 클릭 (🔄 아이콘)

### 5.5 빌드 확인

터미널에서 빌드가 정상적으로 되는지 확인합니다:

```bash
./gradlew build
```

> Windows의 경우: `gradlew.bat build`

---

## 6. Step 4: Docker Compose 설정

### 6.1 docker-compose.yml 생성

루트 디렉토리에 `docker-compose.yml` 파일을 생성합니다:

**파일 위치**: `kafka-example/docker-compose.yml`

```yaml
# ============================================================
# Docker Compose 설정
# 목적: Kafka, Zookeeper, MySQL을 로컬에서 실행하기 위한 컨테이너 정의
# ============================================================

version: '3.8'

services:
    # ========== Zookeeper ==========
    # Kafka 클러스터 관리를 위한 분산 코디네이터
    # Kafka 브로커들의 메타데이터(토픽, 파티션, 리더 정보 등)를 관리
    zookeeper:
        image: confluentinc/cp-zookeeper:7.5.0
        container_name: zookeeper
        ports:
            - '2181:2181' # Zookeeper 클라이언트 포트
        environment:
            ZOOKEEPER_CLIENT_PORT: 2181 # 클라이언트 연결 포트
            ZOOKEEPER_TICK_TIME: 2000 # 하트비트 간격 (ms)

    # ========== Kafka Broker ==========
    # 메시지 브로커: 프로듀서로부터 메시지를 받아 컨슈머에게 전달
    kafka:
        image: confluentinc/cp-kafka:7.5.0
        container_name: kafka
        depends_on:
            - zookeeper # Zookeeper가 먼저 시작되어야 함
        ports:
            - '9092:9092' # 외부(호스트) 연결용 포트
            - '29092:29092' # Docker 내부 연결용 포트
        environment:
            KAFKA_BROKER_ID: 1
            KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
            # 리스너 설정: 내부(Docker)와 외부(호스트) 연결을 구분
            KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
            KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
            KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1 # 단일 브로커이므로 1
            KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1 # 트랜잭션 로그 최소 ISR
            KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1 # 트랜잭션 로그 복제 팩터
            KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true' # 토픽 자동 생성 활성화

    # ========== MySQL Database ==========
    # 각 마이크로서비스가 공유하는 데이터베이스 (실제로는 서비스별 분리 권장)
    mysql:
        image: mysql:8.0
        container_name: mysql
        ports:
            - '3306:3306' # MySQL 기본 포트
        environment:
            MYSQL_ROOT_PASSWORD: rootpassword # root 비밀번호
            MYSQL_DATABASE: kafka_demo # 기본 생성 데이터베이스
            MYSQL_USER: demo # 애플리케이션용 사용자
            MYSQL_PASSWORD: demo123 # 애플리케이션용 비밀번호
        volumes:
            - mysql_data:/var/lib/mysql # 데이터 영속화
        command:
            - --character-set-server=utf8mb4
            - --collation-server=utf8mb4_unicode_ci

# 볼륨 정의: 컨테이너 재시작 시에도 데이터 유지
volumes:
    mysql_data:
```

### 6.2 Docker 컨테이너 실행

터미널에서 다음 명령어로 컨테이너를 시작합니다:

```bash
# 프로젝트 루트 디렉토리에서 실행
docker-compose up -d
```

### 6.3 컨테이너 상태 확인

```bash
docker-compose ps
```

예상 출력:

```
NAME        COMMAND                  SERVICE     STATUS
kafka       "/etc/confluent/dock…"   kafka       running
mysql       "docker-entrypoint.s…"   mysql       running
zookeeper   "/etc/confluent/dock…"   zookeeper   running
```

### 6.4 Kafka 토픽 확인 (선택사항)

Kafka 컨테이너에 접속하여 토픽을 확인할 수 있습니다:

```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

---

## 7. Step 5: 각 서비스 코드 작성

### 7.1 패키지 구조 생성

각 서비스 모듈에 다음과 같은 패키지 구조를 생성합니다.

#### order-service 패키지 생성

1. `order-service/src/main/java` 우클릭
2. **New** → **Package** 선택
3. `com.example.order` 입력 → Enter
4. 생성된 패키지 아래에 다음 하위 패키지 생성:
    - `config`
    - `controller`
    - `dto`
    - `entity`
    - `event`
    - `repository`
    - `service`

#### payment-service 패키지 생성

동일한 방법으로 `com.example.payment` 패키지와 하위 패키지 생성:

-   `config`, `entity`, `event`, `repository`, `service`

#### inventory-service 패키지 생성

동일한 방법으로 `com.example.inventory` 패키지와 하위 패키지 생성:

-   `config`, `entity`, `event`, `repository`, `service`

### 7.2 order-service 코드 작성

#### 7.2.1 메인 애플리케이션 클래스

**파일 위치**: `order-service/src/main/java/com/example/order/OrderServiceApplication.java`

```java
package com.example.order;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Order Service 메인 애플리케이션 클래스
 *
 * @SpringBootApplication: 스프링 부트 자동 설정, 컴포넌트 스캔, 설정 클래스 지정을 통합
 * @EnableScheduling: @Scheduled 어노테이션 활성화 (Outbox 퍼블리셔에서 사용)
 */
@SpringBootApplication
@EnableScheduling
public class OrderServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}
```

#### 7.2.2 application.yml

**파일 위치**: `order-service/src/main/resources/application.yml`

```yaml
# ============================================================
# Order Service 설정
# ============================================================

server:
    port: 8081 # 서비스 포트 (각 서비스별로 다르게 설정)

spring:
    application:
        name: order-service

    # ========== 데이터베이스 설정 ==========
    datasource:
        url: jdbc:mysql://localhost:3306/kafka_demo?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC
        username: demo
        password: demo123
        driver-class-name: com.mysql.cj.jdbc.Driver

    # ========== JPA/Hibernate 설정 ==========
    jpa:
        hibernate:
            ddl-auto: update # 개발 환경: 스키마 자동 업데이트 (운영 환경에서는 validate 또는 none 사용)
        show-sql: true # SQL 로그 출력
        properties:
            hibernate:
                format_sql: true # SQL 포맷팅

    # ========== Kafka 설정 ==========
    kafka:
        bootstrap-servers: localhost:9092 # Kafka 브로커 주소

        producer:
            key-serializer: org.apache.kafka.common.serialization.StringSerializer
            value-serializer: org.apache.kafka.common.serialization.StringSerializer
            # 트랜잭션 ID 접두사: Kafka 트랜잭션 사용 시 필수
            transaction-id-prefix: order-tx-

        consumer:
            group-id: order-service # 컨슈머 그룹 ID
            key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
            value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
            auto-offset-reset: earliest # 오프셋이 없을 때 처음부터 읽기
            # read_committed: 커밋된 메시지만 읽음 (exactly-once 보장)
            properties:
                isolation.level: read_committed

# ========== 로깅 설정 ==========
logging:
    level:
        com.example.order: DEBUG
        org.springframework.kafka: INFO
```

#### 7.2.3 Entity 클래스들

각 엔티티 클래스를 생성합니다. 상세 코드는 본 프로젝트의 소스 코드를 참조하세요:

-   `entity/Order.java` - 주문 도메인 엔티티
-   `entity/OrderStatus.java` - 주문 상태 Enum (PENDING, PAID, CANCELLED, COMPLETED)
-   `entity/OutboxEvent.java` - Outbox 패턴용 이벤트 저장 엔티티
-   `entity/OutboxStatus.java` - Outbox 상태 Enum (PENDING, SENT, FAILED)
-   `entity/ProcessedEvent.java` - 멱등성 보장용 처리된 이벤트 기록 엔티티

#### 7.2.4 Event DTO 클래스들

-   `event/OrderCreatedEvent.java` - 주문 생성 이벤트
-   `event/PaymentCompletedEvent.java` - 결제 완료 이벤트 (수신용)
-   `event/PaymentFailedEvent.java` - 결제 실패 이벤트 (수신용)
-   `event/InventoryReservedEvent.java` - 재고 예약 이벤트 (수신용)
-   `event/InventoryRevertEvent.java` - 재고 복구 이벤트 (수신용)

#### 7.2.5 Repository 인터페이스들

-   `repository/OrderRepository.java`
-   `repository/OutboxEventRepository.java`
-   `repository/ProcessedEventRepository.java`

#### 7.2.6 Config 클래스들

-   `config/KafkaConfig.java` - Kafka Producer/Consumer Factory 설정
-   `config/TransactionManagerConfig.java` - JPA/Kafka 트랜잭션 매니저 설정

#### 7.2.7 Service 클래스들

-   `service/OrderCommandService.java` - 주문 생성 비즈니스 로직
-   `service/OrderEventHandler.java` - Kafka 이벤트 수신 및 처리
-   `service/OutboxPublisher.java` - Outbox 이벤트를 Kafka로 발행

#### 7.2.8 Controller 및 DTO

-   `controller/OrderController.java` - REST API 엔드포인트
-   `dto/CreateOrderRequest.java` - 주문 생성 요청 DTO
-   `dto/CreateOrderResponse.java` - 주문 생성 응답 DTO

### 7.3 payment-service 코드 작성

order-service와 유사한 구조로 작성합니다:

-   **포트**: 8082
-   **주요 클래스**:
    -   `PaymentServiceApplication.java`
    -   `entity/Payment.java`, `entity/PaymentStatus.java`
    -   `service/PaymentProcessor.java` - order.created 이벤트 수신 및 결제 처리
    -   `service/OutboxPublisher.java`

### 7.4 inventory-service 코드 작성

-   **포트**: 8083
-   **주요 클래스**:
    -   `InventoryServiceApplication.java`
    -   `entity/InventoryItem.java`
    -   `service/InventoryEventHandler.java` - payment.completed 이벤트 수신 및 재고 처리
    -   `service/OutboxPublisher.java`

---

## 8. Step 6: 프로젝트 실행 및 테스트

### 8.1 Docker 컨테이너 확인

```bash
docker-compose ps
```

모든 컨테이너가 `running` 상태인지 확인합니다.

### 8.2 각 서비스 실행

IntelliJ에서 각 서비스의 메인 클래스를 실행합니다:

1. `OrderServiceApplication` 실행 (포트 8081)
2. `PaymentServiceApplication` 실행 (포트 8082)
3. `InventoryServiceApplication` 실행 (포트 8083)

**실행 방법**:

1. 메인 클래스 파일 열기
2. `main` 메서드 옆의 실행 버튼(▶) 클릭
3. **Run '...'** 선택

### 8.3 API 테스트

#### 성공 시나리오 (금액 ≤ 800)

```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "PROD-001",
    "quantity": 2,
    "amount": 500
  }'
```

예상 응답:

```json
{
    "orderId": "550e8400-e29b-41d4-a716-446655440000",
    "status": "PENDING",
    "amount": 500,
    "productId": "PROD-001",
    "quantity": 2
}
```

#### 실패 시나리오 (금액 > 800)

```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "PROD-002",
    "quantity": 1,
    "amount": 1000
  }'
```

### 8.4 주문 상태 변화 확인

MySQL에 접속하여 주문 상태 변화를 확인합니다:

```bash
docker exec -it mysql mysql -udemo -pdemo123 kafka_demo
```

```sql
-- 주문 테이블 조회
SELECT * FROM orders;

-- Outbox 테이블 조회
SELECT * FROM outbox_event ORDER BY id DESC LIMIT 10;

-- 처리된 이벤트 조회
SELECT * FROM processed_event;
```

---

## 9. 트러블슈팅

### 9.1 Gradle 빌드 오류

**문제**: `Plugin with id 'org.springframework.boot' not found`

**해결**: 루트 `build.gradle`의 `plugins` 블록에 버전 명시 확인

```groovy
plugins {
    id 'org.springframework.boot' version '3.2.5' apply false
    id 'io.spring.dependency-management' version '1.1.5' apply false
}
```

### 9.2 Kafka 연결 오류

**문제**: `Connection refused` 또는 `Failed to connect to Kafka`

**해결**:

1. Docker 컨테이너 실행 확인: `docker-compose ps`
2. Kafka 로그 확인: `docker logs kafka`
3. `application.yml`의 `bootstrap-servers` 확인

### 9.3 MySQL 연결 오류

**문제**: `Access denied for user`

**해결**:

1. Docker Compose의 MySQL 환경변수 확인
2. `application.yml`의 username/password 일치 확인
3. MySQL 컨테이너 재시작: `docker-compose restart mysql`

### 9.4 트랜잭션 매니저 충돌

**문제**: `NoUniqueBeanDefinitionException: expected single matching bean but found 2`

**해결**: `TransactionManagerConfig.java` 생성하여 JPA 트랜잭션 매니저에 `@Primary` 지정

---

## 부록: 프로젝트 클론 대신 직접 생성하는 이유

1. **학습 효과**: 직접 구조를 만들면서 각 설정의 의미를 이해
2. **커스터마이징**: 프로젝트 요구사항에 맞게 처음부터 설계 가능
3. **문제 해결 능력**: 빌드/설정 오류를 직접 해결하며 경험 축적
4. **최신 버전 적용**: 항상 최신 버전의 의존성으로 시작 가능

---

## 다음 단계

프로젝트 기본 구조가 완성되면:

1. [LECTURE.md](./LECTURE.md) - 핵심 개념 및 아키텍처 상세 설명
2. [README.md](../README.md) - 프로젝트 개요 및 빠른 시작 가이드

---

_작성일: 2025-01-01_  
_마지막 업데이트: 2025-01-01_
