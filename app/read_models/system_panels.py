"""Bounded display projection; live readiness, jobs and errors are never taken from it."""
from __future__ import annotations

import json
from datetime import datetime

from app.shared.db import mysql_conn, mysql_read_conn
from app.shared.market_clock import SHANGHAI_TZ, to_shanghai_wall_clock

FIELDS = ("latest", "sentiment_quality", "data_baseline", "realtime_lifecycle", "market_opinion_storage")
# 5-minute producer + 30s lateness; allow at most another 30s of response caching.
MAX_AGE = 330


def publish_panels(panels: dict, captured_at: datetime) -> dict:
    captured_at = to_shanghai_wall_clock(captured_at).replace(microsecond=0)
    payload = json.dumps({key: panels[key] for key in FIELDS}, default=str, ensure_ascii=False,
                         allow_nan=False, separators=(",", ":"))
    if len(payload.encode()) > 512 * 1024:
        raise ValueError("system panel projection exceeds size budget")
    snapshot_id = f"panels-v1-{captured_at:%Y%m%d%H%M%S}"
    with mysql_conn() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO operational_status_snapshot
                    (snapshot_id, captured_at, component_type, component_name, status, metrics_json)
                VALUES (%s, %s, 'display', 'system-summary-v1', 'ready', %s)
                ON DUPLICATE KEY UPDATE metrics_json=VALUES(metrics_json)
                """,
                (snapshot_id, captured_at, payload),
            )
    return {"status": "published", "snapshot_id": snapshot_id, "captured_at": str(captured_at)}


def read_panels() -> dict | None:
    now = to_shanghai_wall_clock(datetime.now(SHANGHAI_TZ))
    with mysql_read_conn() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT snapshot_id, captured_at, metrics_json
                FROM operational_status_snapshot
                WHERE component_type='display' AND component_name='system-summary-v1'
                  AND status='ready' AND captured_at BETWEEN %s AND %s
                ORDER BY captured_at DESC LIMIT 1
                """,
                (now.date(), now),
            )
            row = cursor.fetchone()
    if not row:
        return None
    age = (now - row["captured_at"]).total_seconds()
    if not 0 <= age <= MAX_AGE:
        return None
    raw = row["metrics_json"]
    try:
        panels = raw if isinstance(raw, dict) else json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(panels, dict) or not all(isinstance(panels.get(key), dict) for key in FIELDS):
        return None
    return {**{key: panels[key] for key in FIELDS}, "panel_source": {
        "mode": "snapshot", "snapshot_id": row["snapshot_id"], "captured_at": str(row["captured_at"]),
    }}
