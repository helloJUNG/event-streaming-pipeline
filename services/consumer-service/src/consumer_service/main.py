
import json
from confluent_kafka import Consumer, KafkaException
from event_service import process_event


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "pipeline-consumer",
    # "group.id": "pipeline-redis-ttl-test",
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

        event = json.loads(
            msg.value().decode("utf-8")
        )

        processed = process_event(event)

        if processed:
            print(f"Processed event: {event['id']}")
        else:
            print(f"Duplicate event skipped: {event['id']}")

        consumer.commit(
            message=msg,
            asynchronous=False
        )

except KeyboardInterrupt:
    print("Consumer stopped")

finally:
    consumer.close()
