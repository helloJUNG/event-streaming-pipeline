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
