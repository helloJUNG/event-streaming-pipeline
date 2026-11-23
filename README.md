# Event Streaming Pipeline

Kafka 기반 이벤트 스트리밍 파이프라인 프로젝트입니다.  
Spring(Java) Producer와 Python Consumer를 분리하여  
대용량 이벤트를 안정적으로 처리하는 구조를 구현합니다.

---

## Architecture
- Spring Boot API → Kafka Producer
- Kafka Topic (partition 기반)
- Python Consumer
- Redis (상태 저장소)
- PostgreSQL (영속 저장)

---

## Tech Stack
- Java 17 / Spring Boot
- Apache Kafka
- Python
- Redis
- PostgreSQL
- Docker / Docker Compose

---

## Repository Structure


## 🔗 Local URLs

### API / Docs
- Swagger UI: http://localhost:8080/swagger-ui/index.html
- OpenAPI JSON: http://localhost:8080/v3/api-docs

### Health / Monitoring (Spring Actuator)
- Health: http://localhost:8080/actuator/health
- Info: http://localhost:8080/actuator/info
- Prometheus: http://localhost:8080/actuator/prometheus

### Kafka
- Kafka UI: http://localhost:8088

### Datastores
- PostgreSQL: localhost:5432 (DB: pipeline, user: pipeline, password: pipeline)
- Redis: localhost:6379

## System Architecture

### 1. 전체 시스템 구성

```mermaid
flowchart TD
    A["Spring Boot Producer"]
    B["Apache Kafka"]
    C["Python Consumer"]
    D[("PostgreSQL")]
    E[("Redis - 예정")]

    A -->|"KafkaTemplate.send()"| B
    B -->|"poll()"| C
    C -->|"INSERT / 중복 방지"| D
    C -.->|"추후 연동"| E
```

### 2. Kafka 메시지 저장 구조

Kafka는 메시지를 파티션별 **Append-only Log** 방식으로 디스크에 기록한다.

Consumer가 메시지를 읽어도 즉시 삭제되지 않는다.

```mermaid
flowchart TD
    P["Spring Boot Producer"]
    K["Kafka Broker"]
    T["Topic: app-events"]

    P --> K
    K --> T

    T --> P0["Partition 0"]
    T --> P1["Partition 1"]
    T --> P2["Partition 2"]
```

### 3. Consumer Group 및 Offset 관리

- **Topic**: 메시지를 논리적으로 분류하는 단위
- **Partition**: 메시지가 저장되는 분산 로그 단위
- **Offset**: 파티션 내 메시지 위치
- **Consumer Group**: 메시지 소비 위치를 독립적으로 관리하는 그룹
- **Retention**: 메시지 보관 정책

### 4. PostgreSQL 중복 처리

```mermaid
flowchart TD
    A["Kafka 메시지 수신"]
    B["JSON 역직렬화"]
    C["PostgreSQL INSERT"]
    D{"event_id 중복?"}
    E["신규 이벤트 저장"]
    F["중복 저장 생략"]
    G["DB Commit"]
    H["Kafka Offset Commit"]

    A --> B --> C --> D
    D -->|"NO"| E --> G
    D -->|"YES"| F --> G
    G --> H
```

중복 이벤트는 PostgreSQL의 Primary Key로 방지한다.

```sql
ON CONFLICT (event_id) DO NOTHING
```

DB 트랜잭션 커밋이 성공한 이후 Kafka Offset을 커밋한다.