
import json
import psycopg


def get_connection():
    return psycopg.connect(
        host="localhost",
        port=5433,
        dbname="pipeline",
        user="pipeline",
        password="pipeline"
    )


def save_event(cursor, event):
    cursor.execute(
        """
        INSERT INTO processed_events (
            event_id,
            event_type,
            payload,
            event_ts
        )
        VALUES (%s, %s, %s::jsonb, %s)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (
            event["id"],
            event["type"],
            json.dumps(event["payload"]),
            event["ts"]
        )
    )

    return cursor.rowcount == 1
