"""Rollout boundary used by existing realtime workers. One HTTP response per run."""
from __future__ import annotations

import math
import os
from datetime import date, datetime
from typing import Any, Literal

from app.shared.db import mysql_read_conn
from .contracts import Moneyflow, Quote, Session, SourceQuery
from .executor import normalize_batch
from .registry import SOURCES


class RejectedBatch(ValueError):
    def __init__(self, audit: dict[str, Any]):
        self.audit = audit
        super().__init__(f"{audit['reason']} provider batch; previous snapshot retained")


def routing(dataset: Literal["quote", "moneyflow"]) -> str:
    mode = os.getenv(f"PROVIDER_ROUTING_{dataset.upper()}", os.getenv("PROVIDER_ROUTING", "legacy"))
    if mode not in {"legacy", "shadow", "standard"}:
        raise ValueError("invalid PROVIDER_ROUTING; expected legacy, shadow or standard")
    return mode


def read_scope(day: date) -> tuple[frozenset[str], tuple[Session, ...]]:
    with mysql_read_conn() as conn, conn.cursor() as cursor:
        cursor.execute("""
            SELECT code FROM stock_basic
            WHERE instrument_type='stock' AND COALESCE(is_delisted, 0)=0
        """)
        codes = frozenset(row["code"] for row in cursor.fetchall())
        cursor.execute("""
            SELECT is_open FROM etf_rotation_trade_calendar
            WHERE exchange_code='SSE' AND source='tushare.trade_cal' AND cal_date=%s
                AND is_open IN (0, 1)
        """, (day,))
        calendar = tuple(Session(cal_date=day, is_open=int(row["is_open"]) == 1) for row in cursor.fetchall())
    return codes, calendar


def _storage_row(row: Quote | Moneyflow, received: datetime, request: datetime) -> dict:
    clock = row.source_time or request  # compatibility column only, NOT provider_observed_at
    values = row.model_dump(exclude={"source_time", "trade_date"})
    values.update(
        trade_date=clock.date().isoformat(), quote_time=clock.strftime("%Y-%m-%d %H:%M:%S"),
        quote_minute=clock.strftime("%Y-%m-%d %H:%M:00"),
    )
    if isinstance(row, Quote):
        values.update(received_at=received.strftime("%Y-%m-%d %H:%M:%S"),
                      freshness_seconds=math.ceil((received - clock).total_seconds()), is_stale=0)
    else:
        values.update(received_at=received, provider_observed_at=row.source_time)
    return values


def route_frame(
    *, provider: str, batch_id: str, frame: Any, requested_at: datetime, received_at: datetime,
    mode: str, storage_type: type, legacy_rows: list | None,
) -> tuple[list, dict]:
    if mode == "legacy":
        if legacy_rows is None:
            raise ValueError("missing legacy response")
        return legacy_rows, {"routing": mode, "provider": provider}
    if mode not in ("shadow", "standard"):
        raise ValueError("invalid provider routing")
    dataset = SOURCES[provider].dataset
    if dataset not in ("quote", "moneyflow"):
        raise ValueError("unsupported realtime provider")
    if requested_at > received_at or requested_at.date() != received_at.date():
        raise ValueError("invalid collector clock")
    try:
        codes, sessions = read_scope(received_at.date())
        query = SourceQuery(dataset=dataset, decision_at=received_at, universe=codes, sessions=sessions)
        raw = () if frame is None else frame.to_dict("records")
        batch = normalize_batch(query, provider, batch_id, raw, received_at)
    except Exception as exc:
        if mode != "shadow" or legacy_rows is None:
            raise
        return legacy_rows, {
            "provider": provider, "batch_id": batch_id, "routing": "shadow",
            "status": "failed", "reason": "shadow_validation_unavailable", "error_type": type(exc).__name__,
        }
    audit = {"routing": mode, **batch.summary()}
    if batch.status == "rejected" and mode == "standard":
        raise RejectedBatch(audit)
    projected = [storage_type(**_storage_row(row, received_at, requested_at)) for row in batch.rows]
    if mode == "shadow":
        if legacy_rows is None:
            raise ValueError("missing legacy response")
        original = {row.code: row for row in legacy_rows}
        current = {row.code: row for row in projected}
        audit.update(legacy_only=len(original.keys() - current.keys()),
                     standard_only=len(current.keys() - original.keys()),
                     changed=sum(original[code] != current[code] for code in original.keys() & current.keys()))
        return legacy_rows, audit
    # Collection-only THS data stays diagnostic. Its provider_observed_at stays
    # NULL, so storage never upgrades it to a verifiable provider timestamp.
    return projected, audit
