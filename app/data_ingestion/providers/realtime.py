"""Rollout boundary used by existing realtime workers. One HTTP response per run."""
from __future__ import annotations

import math
import os
from collections import Counter
from datetime import date, datetime
from typing import Any, Literal

from app.shared.db import mysql_read_conn
from .adapters.local import FLOW
from .adapters.ths import ActiveStocks, check_flow_clock, flow_differences, legacy_row, prepare_flow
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


def read_flow_stocks() -> ActiveStocks:
    with mysql_read_conn() as conn, conn.cursor() as cursor:
        cursor.execute("""
            SELECT code, market, name FROM stock_basic
            WHERE instrument_type='stock' AND COALESCE(is_delisted, 0)=0
        """)
        return {row["code"]: (row["market"], row["name"]) for row in cursor.fetchall()}


def read_scope(day: date, *, codes: frozenset[str] | None = None) -> tuple[frozenset[str], tuple[Session, ...]]:
    with mysql_read_conn() as conn, conn.cursor() as cursor:
        if codes is None:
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
        quote_time=clock.strftime("%Y-%m-%d %H:%M:%S"),
        quote_minute=clock.strftime("%Y-%m-%d %H:%M:00"),
    )
    if isinstance(row, Quote):
        values.update(trade_date=clock.date().isoformat(), received_at=received.strftime("%Y-%m-%d %H:%M:%S"),
                      freshness_seconds=math.ceil((received - clock).total_seconds()), is_stale=0)
    else:
        values.update(trade_date=row.trade_date.isoformat(), received_at=received, provider_observed_at=row.source_time)
    return values


def _compare(legacy: list, projected: list, provider: str) -> dict:
    original = {row.code: row for row in legacy}
    current = {row.code: row for row in projected}
    common = original.keys() & current.keys()
    counts = {"legacy_only": len(original.keys() - current.keys()),
              "standard_only": len(current.keys() - original.keys())}
    if provider != FLOW:
        return {**counts, "changed": sum(original[code] != current[code] for code in common)}
    fields = Counter()
    changed = 0
    for code in common:
        differences = flow_differences(original[code], current[code])
        fields.update(differences)
        changed += bool(differences)
    return {**counts, "changed": changed, "changed_fields": dict(fields)}


def route_frame(
    *, provider: str, batch_id: str, frame: Any, requested_at: datetime, received_at: datetime,
    mode: str, storage_type: type, legacy_rows: list | None,
) -> tuple[list, dict]:
    if mode not in ("legacy", "shadow", "standard"):
        raise ValueError("invalid provider routing")
    extra = {}
    if provider == FLOW:
        check_flow_clock(requested_at, received_at)
        # One reference, one response. Never accept caller-supplied old rows.
        active = read_flow_stocks()
        raw = () if frame is None else frame.to_dict("records")
        if mode != "standard":
            legacy = prepare_flow(
                raw, active, batch_id,
                lambda code, item: legacy_row(code, item, requested_at, received_at, storage_type),
            )
            legacy_rows = legacy.rows
            extra = {"ths": legacy.audit, "time_quality": "collection_only", "source_time": None}
    if mode == "legacy":
        if legacy_rows is None:
            raise ValueError("missing legacy response")
        return legacy_rows, {"routing": mode, "provider": provider, **extra}
    if mode == "shadow" and legacy_rows is None:
        raise ValueError("missing legacy response")
    if provider != FLOW:
        if SOURCES[provider].dataset not in ("quote", "moneyflow"):
            raise ValueError("unsupported realtime provider")
        if requested_at > received_at or requested_at.date() != received_at.date():
            raise ValueError("invalid collector clock")
    try:
        source = SOURCES[provider]
        if provider == FLOW:
            codes, sessions = read_scope(received_at.date(), codes=frozenset(active))
            # Group independently, including invalid fields and conflicting duplicates.
            # Do not restrict the standard adapter to rows that passed legacy parsing.
            prepared = prepare_flow(raw, active, batch_id, lambda _, item: source.adapter(item, received_at))
            raw = prepared.records
        else:
            codes, sessions = read_scope(received_at.date())
            raw = () if frame is None else frame.to_dict("records")
        query = SourceQuery(dataset=source.dataset, decision_at=received_at, universe=codes, sessions=sessions)
        batch = normalize_batch(query, provider, batch_id, raw, received_at)
        audit = {"routing": mode, **batch.summary()}
        if provider == FLOW:
            # Count discarded rows, retaining strict whole-batch provenance gates.
            audit["ths"] = extra.get("ths", prepared.audit)
            for reason, count in prepared.audit["rejected_rows"].items():
                audit["rejected"][reason] = audit["rejected"].get(reason, 0) + count
            if prepared.audit["duplicate_codes"]:
                audit.update(status="rejected", reason="duplicate")
            elif prepared.audit["rejected_rows"].get("wrong_batch"):
                audit.update(status="rejected", reason="wrong_batch")
            elif batch.source_time is not None or any(row.source_time is not None for row in batch.rows):
                audit.update(status="rejected", reason="unexpected_source_time")
            elif any(row.trade_date != received_at.date() for row in batch.rows):
                audit.update(status="rejected", reason="wrong_session")
        if audit["status"] == "rejected" and mode == "standard":
            raise RejectedBatch(audit)
        projected = [storage_type(**_storage_row(row, received_at, requested_at)) for row in batch.rows]
        if mode == "shadow":
            audit.update(_compare(legacy_rows, projected, provider))
            return legacy_rows, audit
        return projected, audit
    except Exception as exc:
        if mode != "shadow" or legacy_rows is None:
            raise
        return legacy_rows, {
            "provider": provider, "batch_id": batch_id, "routing": "shadow",
            **extra, "status": "failed", "reason": "shadow_validation_unavailable", "error_type": type(exc).__name__,
        }
