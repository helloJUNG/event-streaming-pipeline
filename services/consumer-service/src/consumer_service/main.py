
import json
from confluent_kafka import Consumer, KafkaException
from database import save_event


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    # "group.id": "pipeline-consumer",
    # "auto.offset.reset": "earliest",
    # 중복테스트용
    "group.id": "pipeline-consumer-duplicate-test",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.auto.offset.store": False
})

consumer.subscribe(["app-events"])

print("Kafka Consumer started...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            raise KafkaException(msg.error())

        event = json.loads(msg.value().decode("utf-8"))

        # PostgreSQL 저장
        inserted = save_event(event)

        if inserted:
            print(f"Saved event: {event['id']}")
        else:
            print(f"Duplicate event skipped: {event['id']}")

        # DB 저장 성공 또는 중복 확인 후 Offset Commit
        consumer.commit(message=msg, asynchronous=False)

except KeyboardInterrupt:
    print("Consumer stopped")

finally:
    consumer.close()
