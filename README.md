# Event Streaming Pipeline

Kafka 기반의 비동기 이벤트 처리 및 분산 처리 구조를 구현하는 개인 프로젝트입니다.

Spring Boot 기반의 Producer와 Consumer를 독립적인 애플리케이션으로 구성하고, Kafka를 통해 주문 생성, 수정, 취소 이벤트를 처리합니다.

Python Consumer를 별도로 구현하여 서로 다른 개발 언어와 실행 환경에서도 동일한 이벤트를 소비할 수 있는 구조를 검증했습니다.

이벤트 처리 과정에서 발생할 수 있는 메시지 중복, 데이터 정합성, 처리 실패 및 장애 복구 문제를 중심으로 개발하고 있습니다.

---

## 1. Architecture

```mermaid
flowchart TD
    A["Client / REST API"]
    B["Spring Boot Producer"]
    K["Apache Kafka - app-events"]
    C["Java Consumer"]
    P["Python Consumer"]
    R[("Redis")]
    D[("PostgreSQL")]
    Q["Dead Letter Topic"]

    A --> B
    B -->|"Publish"| K
    K --> C
    K --> P
    P -->|"중복 확인"| R
    P -->|"업무 데이터 및 이벤트 저장"| D
    C -.->|"연동 예정"| R
    C -.->|"연동 예정"| D
    C -.->|"장애 처리 예정"| Q
```

Producer와 Consumer는 직접 통신하지 않으며 Kafka Topic을 통해 이벤트를 전달합니다.

각 서비스는 독립적으로 실행할 수 있으며, Consumer Group 설정에 따라 동일한 이벤트를 독립적으로 소비하거나 파티션 단위로 분산 처리할 수 있습니다.

현재 Python Consumer에서 DB 트랜잭션과 Redis 기반 중복 처리 구조를 검증했으며, Java Consumer에 해당 기능을 확장하고 있습니다.

## 2. Tech Stack

| 구분 | 기술 |
|---|---|
| Language | Java 17, Python |
| Framework | Spring Boot, Spring Kafka |
| Messaging | Apache Kafka 3.9.1 |
| Database | PostgreSQL 16 |
| Cache | Redis 7 |
| Persistence | Spring Data JPA, psycopg |
| Build | Gradle |
| Infrastructure | Docker, Docker Compose |
| API Documentation | Swagger / OpenAPI |
| Monitoring | Spring Boot Actuator, Kafka UI |

## 3. Repository Structure

```text
event-streaming-pipeline/
├── db/
│   └── script.sql
├── infra/
│   └── docker-compose.yml
├── services/
│   ├── api-service/
│   ├── java-consumer-service/
│   └── consumer-service/
├── .gitignore
└── README.md
```

| 서비스 | 역할 |
|---|---|
| api-service | REST API 요청 처리 및 Kafka 이벤트 발행 |
| java-consumer-service | Java 기반 이벤트 수신 및 업무 처리 |
| consumer-service | Python 기반 이벤트 처리 및 이기종 시스템 연동 검증 |
| infra | Kafka, Redis, PostgreSQL, Kafka UI 실행 환경 |
| db | 데이터베이스 초기화 스크립트 |

각 서비스는 독립적인 프로젝트로 구성하며, 하나의 Git Repository에서 관리합니다.

## 4. Event Processing

### 4.1 이벤트 발행

REST API를 통해 주문 이벤트를 요청합니다.

```http
POST /events
Content-Type: application/json
```

```json
{
  "type": "ORDER_CREATED",
  "payload": {
    "orderId": 10001,
    "userId": "user001",
    "amount": 50000
  }
}
```

Producer는 이벤트 식별을 위한 UUID와 발생 시간을 생성하고 Kafka에 메시지를 발행합니다.

```json
{
  "id": "3e6ed5f3-4582-4320-9360-5bcad7f3973a",
  "ts": "2026-12-07T07:00:00Z",
  "type": "ORDER_CREATED",
  "payload": {
    "orderId": 10001,
    "userId": "user001",
    "amount": 50000
  }
}
```

지원하는 이벤트 유형은 다음과 같습니다.

| Event Type | Description |
|---|---|
| ORDER_CREATED | 주문 생성 |
| ORDER_UPDATED | 주문 수정 |
| ORDER_CANCELLED | 주문 취소 |

KafkaTemplate과 CompletableFuture를 사용하여 메시지를 비동기로 발행하고, 발행 결과를 확인한 후 API 응답을 반환합니다.

### 4.2 Partition 및 Message Key

Kafka Topic은 3개의 Partition으로 구성했습니다.

```mermaid
flowchart TD
    A["Spring Boot Producer"]
    B["Topic: app-events"]

    A -->|"Key: orderId"| B

    B --> P0["Partition 0"]
    B --> P1["Partition 1"]
    B --> P2["Partition 2"]
```

주문 생성, 수정, 취소 이벤트는 처리 순서가 중요하므로 orderId를 Kafka Message Key로 사용합니다.

동일한 주문번호의 이벤트가 같은 Partition에 저장되도록 구성하여 파티션 내부의 메시지 순서를 유지합니다.

Partition을 기준으로 Consumer의 처리 작업을 분산할 수 있으며, 향후 Consumer 인스턴스 추가를 통한 처리량 확장을 검증할 예정입니다.

### 4.3 Consumer Group 및 Offset

Kafka는 Consumer가 메시지를 읽어도 즉시 삭제하지 않으며, Consumer Group별로 Offset을 관리합니다.

동일한 Consumer Group에서는 Partition을 나누어 처리하고, 서로 다른 Consumer Group에서는 동일한 Topic의 이벤트를 독립적으로 소비할 수 있습니다.

Python Consumer에서는 자동 Offset Commit을 비활성화하고 업무 처리가 완료된 이후 수동으로 Offset을 커밋하도록 구현했습니다.

Java Consumer에서도 MANUAL_IMMEDIATE Ack Mode를 적용하여 Offset 커밋 시점을 직접 제어합니다.

현재 Java Consumer는 별도의 테스트 Group을 사용하여 기존 업무 Consumer의 Offset에 영향을 주지 않도록 구성했습니다.

## 5. Data Consistency

### 5.1 이벤트 중복 처리

Kafka의 At-least-once 처리 방식에서는 업무 처리 완료 후 Offset Commit 이전에 장애가 발생할 경우 동일한 메시지가 다시 전달될 수 있습니다.

이를 고려하여 이벤트 UUID를 기준으로 중복 처리를 방지합니다.

```sql
INSERT INTO processed_events (
    event_id,
    event_type,
    payload,
    event_ts
)
VALUES (...)
ON CONFLICT (event_id) DO NOTHING;
```

processed_events 테이블의 event_id를 Primary Key로 지정하고, INSERT 결과를 확인하여 신규 이벤트와 중복 이벤트를 구분합니다.

이벤트 처리 이력 저장과 실제 주문 데이터 변경은 동일한 DB 트랜잭션에서 수행합니다.

업무 처리 중 예외가 발생하면 이벤트 처리 이력도 함께 Rollback되므로 재수신 시 정상적으로 다시 처리할 수 있습니다.

### 5.2 Redis 기반 중복 처리

이벤트가 재수신될 때마다 PostgreSQL에 접근하는 비용을 줄이기 위해 Redis를 적용했습니다.

```text
Key   : event:processed:{eventId}
Value : DONE
TTL   : 86400 seconds
```

Redis에는 DB 트랜잭션이 정상적으로 완료된 이벤트의 UUID를 저장합니다.

```mermaid
flowchart TD
    A["Kafka 메시지 수신"]
    B{"Redis 처리 이력 존재?"}
    C["PostgreSQL 이벤트 이력 INSERT"]
    D{"신규 이벤트?"}
    E["주문 데이터 처리"]
    F["DB Commit"]
    G["Redis 처리 이력 저장"]
    H["Kafka Offset Commit"]

    A --> B
    B -->|"Cache Hit"| H
    B -->|"Cache Miss / Redis 장애"| C
    C --> D
    D -->|"Yes"| E --> F
    D -->|"No"| F
    F --> G --> H
```

Redis는 중복 확인을 위한 캐시로 사용하며, 최종 데이터 정합성은 PostgreSQL에서 관리합니다.

Redis 데이터가 만료되거나 Redis 서버에 장애가 발생하더라도 PostgreSQL의 Primary Key 제약조건을 통해 중복 처리를 방지합니다.

### 5.3 트랜잭션 처리 순서

Python Consumer의 업무 처리 순서는 다음과 같습니다.

1. Kafka 메시지 수신
2. Redis 중복 이벤트 확인
3. PostgreSQL 이벤트 처리 이력 저장
4. 주문 생성, 수정 또는 취소
5. DB 트랜잭션 Commit
6. Redis 처리 완료 상태 저장
7. Kafka Offset Commit

DB Commit 이전에는 Redis에 처리 완료 상태를 저장하지 않습니다.

DB Commit 이후 Offset Commit에 실패하더라도 재수신된 이벤트는 Redis 또는 PostgreSQL에서 중복 여부를 확인할 수 있습니다.

Kafka와 PostgreSQL 사이에 단일 트랜잭션을 구성한 것은 아니며, 메시지 재수신을 허용하면서 업무 데이터의 중복 변경을 방지하는 방식입니다.

## 6. Java Consumer

기존 Python Consumer에서 검증한 이벤트 처리 구조를 Spring Boot 기반의 독립적인 Consumer 서비스로 확장하고 있습니다.

```text
com.yj.consumer/
├── kafka/
│   ├── consumer/
│   │   └── KafkaEventConsumer.java
│   └── topic/
│       └── KafkaTopics.java
└── event/
    ├── dto/
    │   └── EventMessage.java
    ├── type/
    │   └── EventType.java
    └── service/
        └── EventService.java
```

현재 구현된 메시지 처리 흐름은 다음과 같습니다.

```mermaid
flowchart TD
    A["KafkaListener"]
    B["JSON 역직렬화"]
    C["Bean Validation"]
    D["EventService"]
    E["이벤트 유형별 처리 분기"]
    F["Offset Commit"]

    A --> B --> C --> D --> E --> F
```

- Spring Kafka Listener를 통한 메시지 수신
- Jackson 3 기반 JSON 역직렬화
- Java Record 기반 이벤트 DTO
- Enum 기반 이벤트 유형 관리
- Bean Validation을 통한 공통 필드 검증
- Acknowledgment를 통한 수동 Offset Commit

현재는 메시지 역직렬화와 이벤트 유형별 분기까지 구현했으며, JPA 기반 업무 데이터 처리 및 Redis 연동을 진행할 예정입니다.

## 7. Infrastructure

Kafka, PostgreSQL, Redis, Kafka UI는 Docker Compose를 통해 실행합니다.

Kafka는 ZooKeeper 없이 KRaft 모드로 구성했으며, 로컬 애플리케이션과 Docker 내부 서비스에서 각각 접근할 수 있도록 Listener를 분리했습니다.

| Service | Image | Port |
|---|---|---|
| Kafka | apache/kafka:3.9.1 | 9092 |
| Kafka UI | provectuslabs/kafka-ui:v0.7.2 | 8088 |
| PostgreSQL | postgres:16 | 5433 |
| Redis | redis:7 | 6379 |

Kafka, PostgreSQL, Redis의 데이터는 Docker Named Volume을 통해 관리합니다.

컨테이너 삭제 및 재생성 시에도 데이터베이스 데이터, Kafka 메시지와 Offset, Redis 데이터가 유지되도록 구성했습니다.

현재 인프라는 로컬 개발 및 테스트를 위한 단일 Kafka Broker 환경이며, 운영 수준의 고가용성 구성은 포함하지 않습니다.

## 8. Getting Started

### 8.1 Docker Infrastructure

프로젝트 최상위 디렉토리에서 실행합니다.

```bash
docker compose -f infra/docker-compose.yml up -d
```

컨테이너 상태 확인:

```bash
docker ps
```

Kafka Topic 생성:

```bash
docker exec pipeline-kafka /opt/kafka/bin
