
import redis
from redis.exceptions import RedisError


redis_client = redis.Redis(
    host="localhost",
    port=6379,
    db=0,
    decode_responses=True,
    socket_connect_timeout=2,
    socket_timeout=2
)

KEY_PREFIX = "event:processed:"
EVENT_TTL = 86400


def is_processed(event_id):
    key = f"{KEY_PREFIX}{event_id}"

    try:
        return redis_client.exists(key) == 1

    except RedisError as e:
        print(f"[REDIS][ERROR] {e}")
        return False


def mark_processed(event_id):
    key = f"{KEY_PREFIX}{event_id}"

    try:
        redis_client.set(
            key,
            "DONE",
            ex=EVENT_TTL
        )

    except RedisError as e:
        print(f"[REDIS][ERROR] {e}")
