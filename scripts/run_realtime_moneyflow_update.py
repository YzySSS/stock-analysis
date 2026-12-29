from __future__ import annotations

import argparse
import json
import os
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, time as dtime, timedelta
from decimal import Decimal
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.stock_selection.source_windows import COLLECTION_TTL_MINUTES, QUOTE_TTL_SECONDS
from app.shared.mysql_lock import acquire_mysql_advisory_lock, release_mysql_advisory_lock
from app.shared.settings import _get_bool_env
from app.display_cache.events import TaskRunLogger
from app.data_ingestion.providers.adapters.local import FLOW as SOURCE
from app.data_ingestion.providers.adapters.ths import check_flow_batch
from app.data_ingestion.providers.deadline import fetch_deadline
from app.data_ingestion.providers.paging import FeedFailure, fetch_code_frame
from app.data_ingestion.providers.moneyflow_bridge import check_verified, load_moneyflow
from app.data_ingestion.providers.publication import (
    CommitUnconfirmed, CoverageError, fenced_upsert, publication, require_owner,
)
from app.data_ingestion.providers.realtime import RejectedBatch, route_frame, routing
from app.data_ingestion.providers.receipts import Attempt

TASK_NAME = "stock_realtime_moneyflow_update"
LOCK_NAME = "stock_realtime_moneyflow_update_lock"
SOURCE_UNIT = "元"
FETCH_BUDGET_SECONDS = 90


@dataclass
class RealtimeMoneyflowRow:
    code: str
    source_code: str
    name: str | None
    trade_date: str
    quote_time: str
    quote_minute: str
    latest_price: float | None
    pct_chg: float | None
    turnover_rate: float | None
    inflow_amount: float | None
    outflow_amount: float | None
    net_amount: float | None
    amount: float | None
    received_at: datetime
    provider_observed_at: datetime | None = None


def is_trading_time(now: datetime) -> bool:
    if now.weekday() >= 5:
        return False
    t = now.time()
    return (dtime(9, 25) <= t <= dtime(11, 30)) or (dtime(13, 0) <= t <= dtime(15, 8))


def _fetch_frame(progress=None):
    try:
        with fetch_deadline(FETCH_BUDGET_SECONDS, SOURCE):
            df = fetch_code_frame(progress)
    except Exception as exc:
        raise FeedFailure("realtime moneyflow", exc, progress) from None
    received_at = datetime.now()
    if df is None or getattr(df, "empty", False):
        raise RuntimeError("realtime moneyflow source returned an empty response")
    return df, received_at


def fetch_rows(now: datetime) -> list[RealtimeMoneyflowRow]:
    df, received_at = _fetch_frame()
    return convert_rows(df, now, received_at)


def convert_rows(df, now: datetime, received_at: datetime) -> list[RealtimeMoneyflowRow]:
    rows, _ = route_frame(
        provider=SOURCE, batch_id="unpersisted", frame=df, mode="legacy",
        requested_at=now, received_at=received_at, storage_type=RealtimeMoneyflowRow, legacy_rows=None,
    )
    return rows


def _history_cutoff(cursor, current_trade_date: str, retention_days: int):
    """Keep at most one preceding observed session for a delayed tape worker.

    The trade_date index crosses weekends and holidays without guessing the
    previous session. This never extends the live snapshot or changes scoring.
    """
    cutoff = date.fromisoformat(current_trade_date) - timedelta(days=max(retention_days - 1, 0))
    if _get_bool_env("RESEARCH_TAPE_ENABLED", False):
        cursor.execute("""
            SELECT prior_day.trade_date, t.status
            FROM (
                SELECT MAX(trade_date) AS trade_date
                FROM stock_realtime_moneyflow_intraday WHERE trade_date < %s
            ) prior_day
            LEFT JOIN research_tape_day t ON t.trade_date=prior_day.trade_date
        """, (current_trade_date,))
        previous, status = cursor.fetchone()
        if previous and status not in ("sealed", "no_targets"):
            cutoff = min(cutoff, previous)
    return cutoff.isoformat()


def save_rows(rows: list[RealtimeMoneyflowRow], retention_days: int, *, batch_id: str, lock_owner=None,
              standard: bool = False, source: str = SOURCE) -> dict:
    verified = source != SOURCE
    if verified:
        check_verified(rows, batch_id, source)
    else:
        check_flow_batch(rows, batch_id)
    require_owner(lock_owner, LOCK_NAME)
    current_trade_date = rows[0].trade_date
    if any(r.net_amount is None or r.amount is None or r.amount < 0 for r in rows):
        raise ValueError("incomplete moneyflow fields; previous snapshot retained")

    values = [
        (
            r.code,
            r.source_code,
            r.name,
            r.trade_date,
            r.quote_time,
            r.latest_price,
            r.pct_chg,
            r.turnover_rate,
            r.inflow_amount,
            r.outflow_amount,
            r.net_amount,
            r.amount,
            source,
            SOURCE_UNIT,
            batch_id,
            r.received_at,
            r.provider_observed_at,
        )
        for r in rows
    ]
    intraday_values = [
        (
            r.code,
            r.source_code,
            r.name,
            r.trade_date,
            r.quote_time,
            r.quote_minute,
            r.latest_price,
            r.pct_chg,
            r.turnover_rate,
            r.inflow_amount,
            r.outflow_amount,
            r.net_amount,
            r.amount,
            source,
            SOURCE_UNIT,
            batch_id,
            r.received_at,
            r.provider_observed_at,
        )
        for r in rows
    ]
    snapshot_sql = fenced_upsert("""
    INSERT INTO stock_realtime_moneyflow_snapshot (
        code, source_code, name, trade_date, quote_time, latest_price, pct_chg, turnover_rate,
        inflow_amount, outflow_amount, net_amount, amount, source, source_unit,
        batch_id, received_at, provider_observed_at
    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """,
        "batch_id provider_observed_at source_code name trade_date latest_price pct_chg turnover_rate inflow_amount outflow_amount net_amount amount source source_unit",
        snapshot=True,
    )
    intraday_sql = fenced_upsert("""
    INSERT INTO stock_realtime_moneyflow_intraday (
        code, source_code, name, trade_date, quote_time, quote_minute, latest_price, pct_chg, turnover_rate,
        inflow_amount, outflow_amount, net_amount, amount, source, source_unit,
        batch_id, received_at, provider_observed_at
    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """,
        "batch_id provider_observed_at source_code name latest_price pct_chg turnover_rate inflow_amount outflow_amount net_amount amount source source_unit",
        snapshot=False,
    )
    ttl = timedelta(seconds=QUOTE_TTL_SECONDS) if verified else timedelta(minutes=COLLECTION_TTL_MINUTES)
    guard = dict(stamp=rows[0].quote_time, receipt=rows[0].received_at, ttl=ttl, moneyflow=True)
    audit = {}
    collected = datetime.fromisoformat(rows[0].quote_time)
    clocks = {r.code: r.provider_observed_at if verified else collected for r in rows}
    with publication(lock_owner, LOCK_NAME, clocks=clocks, batch_id=batch_id, audit=audit,
                     standard=verified or standard, restrict_universe=verified,
                     verified_flow=verified, **guard) as cursor:
        cursor.executemany(snapshot_sql, values)
        snapshot_rows = cursor.rowcount
        cursor.execute("DELETE FROM stock_realtime_moneyflow_snapshot WHERE trade_date < %s", (current_trade_date,))
        deleted_stale_snapshot_rows = cursor.rowcount
        cursor.executemany(intraday_sql, intraday_values)
        intraday_rows = cursor.rowcount
        cutoff = _history_cutoff(cursor, current_trade_date, retention_days)
        cursor.execute("DELETE FROM stock_realtime_moneyflow_intraday WHERE trade_date < %s", (cutoff,))
        deleted_old_rows = cursor.rowcount
    return {
        "publication_audit": audit,
        "published_rows": len(rows),
        "snapshot_rows": snapshot_rows,
        "intraday_rows": intraday_rows,
        "deleted_stale_snapshot_rows": deleted_stale_snapshot_rows,
        "deleted_old_rows": deleted_old_rows,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--force", action="store_true", help="ignore trading time")
    parser.add_argument("--retention-days", type=int, default=1, help="intraday history retention days")
    args = parser.parse_args()

    now = datetime.now()
    run_id = f"stock_realtime_moneyflow_{now.strftime('%Y%m%d_%H%M%S_%f')}"
    vendor = os.getenv("REALTIME_MONEYFLOW_PROVIDER", "").strip()
    with Attempt("moneyflow", run_id, "licensed_" + vendor if vendor else SOURCE,
                 scheduled=not args.force) as attempt:
        _scheduled(args, now, run_id, attempt)


def _scheduled(args, now, run_id, attempt):
    if not args.force and not is_trading_time(now):
        attempt.finish("off_session")
        print(json.dumps({"status": "skipped", "reason": "outside_trading_time", "now": now.isoformat(timespec="seconds")}, ensure_ascii=False))
        return
    lock_handle = acquire_mysql_advisory_lock(LOCK_NAME)
    if lock_handle is None:
        attempt.finish("lock_conflict")
        print(json.dumps({"status": "skipped", "reason": "previous_run_still_running"}, ensure_ascii=False))
        return

    logger = TaskRunLogger()
    started = time.time()
    audit = None
    db_result = None
    progress = {"budget_seconds": FETCH_BUDGET_SECONDS}
    stage = "startup"
    try:
        logger.start(TASK_NAME, run_id, {"retention_days": args.retention_days})
        mode = routing("moneyflow")
        filename = os.getenv("REALTIME_MONEYFLOW_FILE", "").strip()
        provider = os.getenv("REALTIME_MONEYFLOW_PROVIDER", "").strip()
        if bool(filename) != bool(provider):
            raise ValueError("both authorized moneyflow settings are required")
        stage = "fetch"
        attempt.request(progress)
        requested_at = datetime.now()
        fetch_started = time.monotonic()
        source, batch_id = SOURCE, run_id
        try:
            if filename:
                rows, audit = load_moneyflow(filename, provider, now=requested_at, storage_type=RealtimeMoneyflowRow)
                source, batch_id = audit["provider"], audit["batch_id"]
            else:
                df, received_at = _fetch_frame(progress)
        finally:
            progress["elapsed_seconds"] = round(time.monotonic() - fetch_started, 3)
        if not filename:
            stage = "normalize"
            started_stage = time.monotonic()
            rows, audit = route_frame(
                provider=SOURCE, batch_id=run_id, frame=df, mode=mode,
                requested_at=requested_at, received_at=received_at, storage_type=RealtimeMoneyflowRow,
                legacy_rows=None,
            )
            progress["normalize_seconds"] = round(time.monotonic() - started_stage, 3)
        stage = "publish"
        attempt.publishing(rows, source, batch_id)
        started_stage = time.monotonic()
        db_result = save_rows(rows, retention_days=args.retention_days, batch_id=batch_id, lock_owner=lock_handle,
                              standard=mode == "standard", source=source)
        attempt.committed(db_result)
        progress["publish_seconds"] = round(time.monotonic() - started_stage, 3)
        stage = "finish"
        elapsed = round(time.time() - started, 2)
        payload = {
            "run_id": run_id,
            "status": "success",
            "published": True,
            "rows": len(rows),
            "elapsed_seconds": elapsed,
            "latest_quote_time": max((row.quote_time for row in rows), default=None),
            "quote_time_basis": "collector_request_time",
            "received_at": rows[0].received_at.isoformat(),
            "provider": source,
            "batch_id": batch_id,
            "provider_time_verified": db_result["publication_audit"]["provider_time_verified"],
            "strict_confirmation": False,  # only the decision-time verifier may confirm a candidate
            "flow_reconciliation": {
                "comparable": sum(r.inflow_amount is not None and r.outflow_amount is not None for r in rows),
                "difference_ge_cent": sum(
                    r.inflow_amount is not None and r.outflow_amount is not None
                    and abs(Decimal(str(r.net_amount)) - Decimal(str(r.inflow_amount))
                            + Decimal(str(r.outflow_amount))) >= Decimal("0.01") for r in rows
                ),
            },
            "source_audit": audit,
            "transport": progress,
            **db_result,
        }
        logger.finish(TASK_NAME, run_id, "success", f"stock realtime moneyflow updated, rows={len(rows)}, elapsed={elapsed}s", payload)
        attempt.finish("published", payload)
        print(json.dumps(payload, ensure_ascii=False))
    except Exception as exc:
        attempt.failed(exc)
        payload = {"run_id": run_id, "status": "failed", "error_type": type(exc).__name__, "error": str(exc)[:500]}
        payload["transport"] = progress
        payload["failure_stage"] = stage
        payload["elapsed_seconds"] = round(time.time() - started, 2)
        payload["published"] = None if isinstance(exc, CommitUnconfirmed) else db_result is not None
        if isinstance(exc, CoverageError):
            payload["publication_audit"] = exc.audit
        elif db_result is not None:
            payload["publication_audit"] = db_result.get("publication_audit")
        if isinstance(exc, RejectedBatch):
            payload["source_audit"] = exc.audit
        elif audit is not None:
            payload["source_audit"] = audit
        logger.finish(TASK_NAME, run_id, "failed", str(exc)[:500], payload)
        print(json.dumps(payload, ensure_ascii=False))
        raise
    finally:
        release_error = release_mysql_advisory_lock(lock_handle)
        if release_error:
            print(json.dumps({"status": "warning", "reason": "release_lock_failed", "error": release_error}, ensure_ascii=False), file=sys.stderr)


if __name__ == "__main__":
    main()
