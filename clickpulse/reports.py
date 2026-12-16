from datetime import datetime, timezone
from typing import Literal

from clickhouse_connect.driver.client import Client

ReportWindow = Literal["1h", "24h", "7d"]
WINDOWS: dict[ReportWindow, tuple[int, int]] = {"1h": (3600, 60), "24h": (86400, 3600), "7d": (604800, 86400)}


def build_report(warehouse: Client, project: str, window: ReportWindow, end: int):
    seconds, bucket = WINDOWS[window]
    start = end - seconds
    params = {"project": project, "start": start, "end": end, "bucket": bucket}
    settings = {"optimize_move_to_prewhere_if_final": 0}
    rows = warehouse.query(
        """
        SELECT intDiv(toUnixTimestamp(occurred_at), {bucket:UInt32}) * {bucket:UInt32} AS bucket_start,
               name, count(), uniqCombined64(user_id), GROUPING(bucket_start, name)
        FROM events FINAL
        WHERE project = {project:String}
          AND occurred_at >= fromUnixTimestamp({start:UInt32})
          AND occurred_at < fromUnixTimestamp({end:UInt32})
        GROUP BY GROUPING SETS ((), (bucket_start), (name))
        """,
        parameters=params, settings=settings,
    ).result_rows
    counts = {}
    events = []
    total = users = 0
    for timestamp, name, count, unique_users, grouping in rows:
        # The bitmask identifies which keys were omitted in each grouping set.
        if grouping == 1:
            counts[timestamp] = count
        elif grouping == 2:
            events.append({"name": name, "count": count})
        else:
            total, users = count, unique_users
    events.sort(key=lambda event: (-event["count"], event["name"]))
    first_bucket = start - start % bucket
    return {
        "project": project,
        "window": window,
        "start": datetime.fromtimestamp(start, timezone.utc),
        "end": datetime.fromtimestamp(end, timezone.utc),
        "total_events": total,
        "unique_users_estimate": users,
        "top_events": events[:10],
        "series": [
            {"timestamp": datetime.fromtimestamp(timestamp, timezone.utc), "count": counts.get(timestamp, 0)}
            for timestamp in range(first_bucket, end, bucket)
        ],
    }
