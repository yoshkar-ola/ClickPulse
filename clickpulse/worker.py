import asyncio
import json
import time

from aiokafka import AIOKafkaConsumer
from prometheus_client import Counter, Histogram, start_http_server

from .config import KAFKA, TOPIC, clickhouse_client
from .models import Event

stored = Counter("clickpulse_worker_events_written", "Rows written, including Kafka retries")
batch_size = Histogram(
    "clickpulse_worker_batch_size", "Rows per ClickHouse insert",
    buckets=(1, 10, 25, 50, 100, 250, 500),
)
delivery = Histogram(
    "clickpulse_event_delay_seconds", "Delay from API receipt to ClickHouse insert",
    buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60),
)
MAX_BATCH = 500
FLUSH_INTERVAL = 0.5
COLUMNS = ("project", "event_id", "name", "user_id", "occurred_at", "path")


async def collect(consumer):
    partitions = await consumer.getmany(timeout_ms=1000, max_records=MAX_BATCH)
    if not partitions:
        return [], {}
    records = []
    offsets = {}
    deadline = time.monotonic() + FLUSH_INTERVAL
    while partitions:
        for partition, messages in partitions.items():
            records.extend(messages)
            offsets[partition] = messages[-1].offset + 1
        remaining = MAX_BATCH - len(records)
        timeout_ms = int((deadline - time.monotonic()) * 1000)
        if remaining <= 0 or timeout_ms <= 0:
            break
        partitions = await consumer.getmany(timeout_ms=timeout_ms, max_records=remaining)
    return records, offsets


async def run():
    consumer = AIOKafkaConsumer(
        TOPIC, bootstrap_servers=KAFKA, group_id="clickpulse-warehouse",
        enable_auto_commit=False, auto_offset_reset="earliest",
    )
    warehouse = None
    try:
        await consumer.start()
        warehouse = await asyncio.to_thread(clickhouse_client)
        start_http_server(9100)
        while True:
            records, offsets = await collect(consumer)
            if not records:
                continue
            events = [json.loads(record.value) for record in records]
            validated = [Event.model_validate(envelope["event"]) for envelope in events]
            rows = [tuple(getattr(event, column) for column in COLUMNS) for event in validated]
            await asyncio.to_thread(warehouse.insert, "events", rows, column_names=COLUMNS)
            finished_at = time.time()
            for envelope in events:
                delivery.observe(max(0, finished_at - envelope["received_at"]))
            stored.inc(len(rows))
            batch_size.observe(len(rows))
            await consumer.commit(offsets)
    finally:
        await consumer.stop()
        if warehouse is not None:
            await asyncio.to_thread(warehouse.close)


if __name__ == "__main__":
    asyncio.run(run())
