"""Verify ingestion, report deduplication, and Redis via a running ClickPulse."""

import json
import os
import time
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

BASE = os.getenv("CLICKPULSE_URL", "http://localhost:8000").rstrip("/")


def request(path, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    with urlopen(Request(BASE + path, data=data, headers={"Content-Type": "application/json"}), timeout=10) as response:
        return response.status, response.headers, json.load(response)


def verify(condition, message):
    if not condition:
        raise RuntimeError(message)


def main():
    project = f"smoke-{uuid4().hex}"
    event = {
        "event_id": str(uuid4()),
        "project": project,
        "name": "button_click",
        "user_id": "test-visitor",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
    }
    try:
        request("/api/v1/events", {**event, "project": ""})
    except HTTPError as error:
        verify(error.code == 422, f"Expected validation error, received {error.code}")
    else:
        raise RuntimeError("API accepted an invalid project")

    for _ in range(2):
        status, _, result = request("/api/v1/events", event)
        verify(status == 202 and result["event_id"] == event["event_id"], "Unexpected producer response")

    path = f"/api/v1/projects/{project}/report?window=1h"
    deadline = time.monotonic() + 35
    completed_reports = 0
    while time.monotonic() < deadline:
        _, headers, report = request(path)
        if headers["X-Cache"] == "MISS" and report["total_events"]:
            verify(report["total_events"] == 1, "Duplicate event counted")
            verify(report["unique_users_estimate"] == 1, "Unexpected user count")
            verify(report["top_events"] == [{"name": "button_click", "count": 1}], "Unexpected top events")
            verify(sum(point["count"] for point in report["series"]) == 1, "Unexpected time series")
            _, cached_headers, cached = request(path)
            verify(cached_headers["X-Cache"] == "HIT" and cached == report, "Redis cache check failed")
            completed_reports += 1
            if completed_reports == 2:
                print("OK: validation, Kafka ingestion, ClickHouse report and deduplication, Redis cache")
                return
        time.sleep(1)
    raise RuntimeError("Timed out waiting for two fresh ClickHouse reports")


if __name__ == "__main__":
    try:
        main()
    except URLError as error:
        raise SystemExit(f"Could not reach ClickPulse at {BASE}: {error}") from error
