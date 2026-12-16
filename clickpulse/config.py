import os

import clickhouse_connect

KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "clickpulse.events")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")


def clickhouse_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        username=os.getenv("CLICKHOUSE_USER", "clickpulse"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "clickpulse"),
        database=os.getenv("CLICKHOUSE_DB", "clickpulse"),
        connect_timeout=3,
        send_receive_timeout=10,
        autogenerate_session_id=False,
    )
