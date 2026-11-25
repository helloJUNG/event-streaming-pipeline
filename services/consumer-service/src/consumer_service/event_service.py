
from database import get_connection, save_event
from order_repository import (
    create_order,
    update_order,
    cancel_order
)
from redis_repository import (
    is_processed,
    mark_processed
)


def process_event(event):

    event_id = event["id"]

    # 1. Redis 중복 확인
    if is_processed(event_id):
        print(f"[REDIS][HIT] {event_id}")
        return False

    print(f"[REDIS][MISS] {event_id}")

    # 2. PostgreSQL 트랜잭션
    with get_connection() as conn:
        with conn.cursor() as cursor:

            inserted = save_event(cursor, event)

            if inserted:
                event_type = event["type"]
                payload = event["payload"]

                match event_type:
                    case "ORDER_CREATED":
                        create_order(cursor, payload)

                    case "ORDER_UPDATED":
                        update_order(cursor, payload)

                    case "ORDER_CANCELLED":
                        cancel_order(cursor, payload)

                    case _:
                        raise ValueError(
                            f"Unsupported event type: {event_type}"
                        )

    # 3. DB Commit 성공 후 Redis 기록
    mark_processed(event_id)

    return inserted
