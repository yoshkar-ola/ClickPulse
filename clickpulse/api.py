import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from clickhouse_connect.driver.exceptions import ClickHouseError
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from redis.asyncio import Redis
from redis.exceptions import RedisError
from urllib3.exceptions import HTTPError

from .config import KAFKA, REDIS_URL, TOPIC, clickhouse_client
from .models import Event, Project
from .reports import ReportWindow, build_report

log = logging.getLogger(__name__)
accepted = Counter("clickpulse_events_accepted", "Events acknowledged by Kafka")
failures = Counter("clickpulse_api_dependency_errors", "Dependency errors", ["service"])
cache_requests = Counter("clickpulse_cache_requests", "Report cache lookups", ["result"])
report_duration = Histogram("clickpulse_report_duration_seconds", "Report response time")

CACHE_TTL_SECONDS = 10


@asynccontextmanager
async def lifespan(app: FastAPI):
    redis = Redis.from_url(REDIS_URL, decode_responses=True, socket_timeout=1, socket_connect_timeout=1)
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA, enable_idempotence=True, request_timeout_ms=5000
    )
    warehouse = None
    try:
        warehouse = await asyncio.to_thread(clickhouse_client)
        await producer.start()
        app.state.producer = producer
        app.state.warehouse = warehouse
        app.state.redis = redis
        yield
    finally:
        await producer.stop()
        await redis.aclose()
        if warehouse is not None:
            await asyncio.to_thread(warehouse.close)


app = FastAPI(title="ClickPulse", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.post("/api/v1/events", status_code=202)
async def ingest(event: Event, request: Request) -> dict[str, UUID]:
    envelope = {"received_at": time.time(), "event": event.model_dump(mode="json")}
    try:
        await asyncio.wait_for(
            request.app.state.producer.send_and_wait(
                TOPIC, json.dumps(envelope).encode(), key=event.project.encode()
            ),
            timeout=6,
        )
    except (KafkaError, TimeoutError) as error:
        failures.labels("kafka").inc()
        raise HTTPException(503, "Event delivery could not be confirmed") from error
    accepted.inc()
    return {"event_id": event.event_id}


@app.get("/api/v1/projects/{project}/report")
async def report(request: Request, project: Project, window: ReportWindow = "24h"):
    with report_duration.time():
        redis = request.app.state.redis
        key = f"clickpulse:report:v1:{project}:{window}"
        try:
            cached = await redis.get(key)
            if cached is not None:
                body = json.loads(cached)
                cache_requests.labels("hit").inc()
                return JSONResponse(body, headers={"X-Cache": "HIT"})
            cache_requests.labels("miss").inc()
        except (RedisError, ValueError):
            cache_requests.labels("error").inc()
            failures.labels("redis").inc()

        try:
            body = jsonable_encoder(await asyncio.to_thread(
                build_report, request.app.state.warehouse, project, window, int(time.time()) + 1
            ))
        except (ClickHouseError, HTTPError) as error:
            log.warning("Report query failed", exc_info=True)
            failures.labels("clickhouse").inc()
            raise HTTPException(503, "Report temporarily unavailable") from error
        try:
            await redis.set(key, json.dumps(body), ex=CACHE_TTL_SECONDS)
        except RedisError:
            failures.labels("redis").inc()
        return JSONResponse(body, headers={"X-Cache": "MISS"})


app.mount("/", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="dashboard")
