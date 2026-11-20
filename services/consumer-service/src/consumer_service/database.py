
import json
import psycopg


def save_event(event):
    with psycopg.connect(
        host="localhost",
        port=5433,
        dbname="pipeline",
        user="pipeline",
        password="pipeline"
    ) as conn:

        with conn.cursor() as cursor:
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

            inserted = cursor.rowcount == 1

    return inserted
