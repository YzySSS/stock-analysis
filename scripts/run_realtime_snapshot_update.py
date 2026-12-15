from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from datetime import datetime, time as dtime, timedelta
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.shared.file_lock import lock_until_close
from app.shared.mysql_lock import acquire_mysql_advisory_lock, release_mysql_advisory_lock
from app.display_cache.events import TaskRunLogger
from app.data_ingestion.realtime_lifecycle import ensure_intraday_hot_partition
from app.data_ingestion.providers.adapters.local import SPOT as SOURCE
from app.data_ingestion.providers.deadline import RealtimeFetchTimeout, fetch_deadline
from app.data_ingestion.providers.publication import (
    CommitUnconfirmed, CoverageError, fenced_upsert, publication, require_owner,
)
from app.stock_selection.source_windows import QUOTE_TTL_SECONDS
from app.data_ingestion.providers.executor import failure_reason
from app.data_ingestion.providers.realtime import RejectedBatch, route_frame, routing

TASK_NAME = "stock_realtime_snapshot_update"
LOCK_NAME = "stock_realtime_snapshot_update_lock"
STATE_FILE = PROJECT_ROOT / "logs" / "realtime_snapshot_state.json"
STALE_AFTER_SECONDS = QUOTE_TTL_SECONDS


@dataclass
class RealtimeRow:
    code: str
    source_code: str
    name: str | None
    trade_date: str
    quote_time: str
    quote_minute: str
    latest_price: float | None
    change_amount: float | None
    pct_chg: float | None
    bid_price: float | None
    ask_price: float | None
    pre_close: float | None
    open_price: float | None
    high_price: float | None
    low_price: float | None
    volume: int | None
    amount: float | None
    received_at: str
    freshness_seconds: int
    is_stale: int


def load_state() -> dict:
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {"consecutive_failures": 0, "degraded_until": None, "last_success_at": None}


def save_state(state: dict) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    temporary = STATE_FILE.with_suffix(f".{os.getpid()}.tmp")
    temporary.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    temporary.replace(STATE_FILE)


def parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except Exception:
        return None


def is_trading_time(now: datetime) -> bool:
    if now.weekday() >= 5:
        return False
    t = now.time()
    # Do not publish post-session rows during the lunch recess.  Upstream quote
    # timestamps stop around 11:30; repeatedly writing them until 11:35 marks
    # the otherwise valid morning-close snapshot stale and breaks lunch-time
    # materialization.  The final in-session snapshot remains valid through the
    # recess and is replaced after continuous trading resumes.
    return (dtime(9, 15) <= t <= dtime(11, 30)) or (dtime(13, 0) <= t <= dtime(15, 5))


def _collector_session(now: datetime):
    # 09:25 opens the observation window. Do not let pre-auction empty
    # quotes suppress its first run or morning failures suppress 13:00.
    return now.date(), now.time() >= dtime(9, 25), now.time() >= dtime(13)


def should_skip_for_degrade(now: datetime, state: dict) -> tuple[bool, str | None]:
    previous = parse_dt(state.get("last_failed_request_at") or state.get("last_failed_at"))
    if previous and _collector_session(previous) != _collector_session(now):
        state.update(consecutive_failures=0, degraded_until=None)
        return False, None
    degraded_until = parse_dt(state.get("degraded_until"))
    if degraded_until and now < degraded_until:
        return True, f"degraded until {degraded_until.isoformat(timespec='seconds')}"
    return False, None


def normalize_code(raw: Any) -> str | None:
    text = str(raw or "").strip().lower()
    if not text:
        return None
    if text.startswith(("sh", "sz", "bj")) and len(text) >= 8:
        return f"{text[:2]}.{text[-6:]}"
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) < 6:
        return None
    code = digits[-6:]
    if code.startswith(("60", "68", "90")):
        return f"sh.{code}"
    if code.startswith(("00", "30", "20")):
        return f"sz.{code}"
    if code.startswith(("43", "83", "87", "88", "92")):
        return f"bj.{code}"
    return code


def to_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(num) or math.isinf(num):
        return None
    return num


def to_int(value: Any) -> int | None:
    num = to_float(value)
    return int(num) if num is not None else None


def parse_quote_datetime(value: Any, received_at: datetime) -> datetime | None:
    """A time-only provider field supplies the clock; receipt supplies only its date."""
    raw = str(value).strip()
    for fmt in ["%Y-%m-%d %H:%M:%S", "%H:%M:%S", "%H:%M"]:
        try:
            parsed = datetime.strptime(raw, fmt)
        except ValueError:
            continue
        observed = parsed if fmt.startswith("%Y") else datetime.combine(received_at.date(), parsed.time())
        if observed.date() != received_at.date() or observed > received_at:
            return None
        return observed
    return None


def minute_floor(dt: datetime) -> datetime:
    return dt.replace(second=0, microsecond=0)


def _refused_connection(error):
    # requests -> urllib3 MaxRetryError.reason -> NewConnectionError.__cause__.
    # Do not retry a wrapped read timeout, HTTP error or generic failure.
    from requests.exceptions import ConnectionError as HTTPConnectionError

    if isinstance(error, ConnectionRefusedError):
        return True
    if not isinstance(error, HTTPConnectionError) or not error.args:
        return False
    reason = getattr(error.args[0], "reason", None)
    return isinstance(getattr(reason, "__cause__", None), ConnectionRefusedError)


def fetch_spot_rows(
    ak_module: Any,
    attempts: int,
    retry_seconds: float,
    timeout_seconds: float,
    *,
    quiet_source_output: bool = True,
):
    # A timeout is the budget for the entire batch, not each retry.
    # Only explicitly requested retries of early connection failures are allowed.
    with fetch_deadline(timeout_seconds):
        with open(os.devnull, "w", encoding="utf-8") as sink:
            for attempt in range(max(1, attempts)):
                try:
                    if not quiet_source_output:
                        return ak_module.stock_zh_a_spot()
                    with redirect_stdout(sink), redirect_stderr(sink):
                        return ak_module.stock_zh_a_spot()
                except Exception as exc:
                    progress = getattr(ak_module, "progress", None)
                    if (attempt + 1 >= attempts or not _refused_connection(exc)
                            or (isinstance(progress, dict) and progress.get("stage", "count") != "count")):
                        raise
                    time.sleep(max(0, retry_seconds))


def convert_rows(df, now: datetime) -> list[RealtimeRow]:
    rows: list[RealtimeRow] = []
    if df is None:
        return rows
    for _, item in df.iterrows():
        code = normalize_code(item.get("代码"))
        if not code:
            continue
        quote_dt = parse_quote_datetime(item.get("时间戳"), now)
        if quote_dt is None:
            continue
        freshness_seconds = math.ceil((now - quote_dt).total_seconds())
        rows.append(
            RealtimeRow(
                code=code,
                source_code=str(item.get("代码") or "")[:16],
                name=str(item.get("名称") or "")[:64] or None,
                trade_date=quote_dt.date().isoformat(),
                quote_time=quote_dt.strftime("%Y-%m-%d %H:%M:%S"),
                quote_minute=minute_floor(quote_dt).strftime("%Y-%m-%d %H:%M:%S"),
                latest_price=to_float(item.get("最新价")),
                change_amount=to_float(item.get("涨跌额")),
                pct_chg=to_float(item.get("涨跌幅")),
                bid_price=to_float(item.get("买入")),
                ask_price=to_float(item.get("卖出")),
                pre_close=to_float(item.get("昨收")),
                open_price=to_float(item.get("今开")),
                high_price=to_float(item.get("最高")),
                low_price=to_float(item.get("最低")),
                volume=to_int(item.get("成交量")),
                amount=to_float(item.get("成交额")),
                received_at=now.strftime("%Y-%m-%d %H:%M:%S"),
                freshness_seconds=freshness_seconds,
                is_stale=1 if freshness_seconds > STALE_AFTER_SECONDS else 0,
            )
        )
    return rows


def save_rows(rows: list[RealtimeRow], batch_id: str, lock_owner=None) -> dict:
    if not any(not row.is_stale and (row.latest_price or 0) > 0 for row in rows):
        raise ValueError("empty or entirely stale/unpriced realtime batch; previous snapshot retained")

    require_owner(lock_owner, LOCK_NAME)
    if not batch_id.strip() or len(batch_id) > 64 or len({row.code for row in rows}) != len(rows):
        raise ValueError("duplicate or invalid quote batch")
    receipt = datetime.fromisoformat(rows[0].received_at)
    clocks = {}
    for row in rows:
        quote = datetime.fromisoformat(row.quote_time)
        # DATETIME(0) rounds fractional inputs in MySQL. The collector
        # already floors both clocks and ceils age from the precise receipt.
        if (row.received_at != rows[0].received_at or receipt.microsecond or quote.microsecond
                or quote.tzinfo or receipt.tzinfo or quote > receipt or quote.date() != receipt.date()
                or row.trade_date != receipt.date().isoformat()
                or row.freshness_seconds not in ((receipt - quote).seconds, (receipt - quote).seconds + 1)
                or row.is_stale != int(row.freshness_seconds > STALE_AFTER_SECONDS)
                or row.quote_minute != quote.strftime("%Y-%m-%d %H:%M:00")):
            raise ValueError("mixed or invalid quote clock")
        # Keep zero turnover/volume during the auction; missing is not zero.
        if (not row.is_stale and (row.latest_price or 0) > 0 and (row.pre_close or 0) > 0
                and row.pct_chg is not None and row.amount is not None and row.amount >= 0
                and row.volume is not None and row.volume >= 0
                and (dtime(9, 15) <= quote.time() <= dtime(11, 30)
                     or dtime(13) <= quote.time() <= dtime(15, 5))):
            clocks[row.code] = quote
    if not clocks:
        raise ValueError("no usable quotes; previous snapshot retained")
    rows = [row for row in rows if row.code in clocks]

    created_partitions: list[str] = []
    values = [
        (
            r.code,
            r.source_code,
            r.name,
            r.trade_date,
            r.quote_time,
            r.latest_price,
            r.change_amount,
            r.pct_chg,
            r.bid_price,
            r.ask_price,
            r.pre_close,
            r.open_price,
            r.high_price,
            r.low_price,
            r.volume,
            r.amount,
            batch_id,
            r.received_at,
            r.freshness_seconds,
            r.is_stale,
            SOURCE,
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
            r.change_amount,
            r.pct_chg,
            r.bid_price,
            r.ask_price,
            r.pre_close,
            r.open_price,
            r.high_price,
            r.low_price,
            r.volume,
            r.amount,
            batch_id,
            r.received_at,
            r.freshness_seconds,
            r.is_stale,
            SOURCE,
        )
        for r in rows
    ]

    snapshot_sql = fenced_upsert("""
    INSERT INTO stock_realtime_snapshot (
        code, source_code, name, trade_date, quote_time, latest_price, change_amount, pct_chg,
        bid_price, ask_price, pre_close, open_price, high_price, low_price, volume, amount,
        batch_id, received_at, freshness_seconds, is_stale, source
    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """,
        "source_code name trade_date latest_price change_amount pct_chg bid_price ask_price pre_close open_price high_price low_price volume amount batch_id freshness_seconds is_stale source",
        snapshot=True,
    )
    intraday_sql = fenced_upsert("""
    INSERT INTO stock_realtime_intraday (
        code, source_code, name, trade_date, quote_time, quote_minute, latest_price, change_amount, pct_chg,
        bid_price, ask_price, pre_close, open_price, high_price, low_price, volume, amount,
        batch_id, received_at, freshness_seconds, is_stale, source
    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """,
        "source_code name latest_price change_amount pct_chg bid_price ask_price pre_close open_price high_price low_price volume amount batch_id freshness_seconds is_stale source",
        snapshot=False,
    )
    latest_trade_date = max((r.trade_date for r in rows if r.trade_date), default=None)
    latest = max(rows, key=lambda r: r.quote_time)
    guard = dict(stamp=latest.quote_time, receipt=latest.received_at,
                 ttl=timedelta(seconds=STALE_AFTER_SECONDS), moneyflow=False)
    audit = {}
    with publication(lock_owner, LOCK_NAME, clocks=clocks, batch_id=batch_id, audit=audit, **guard) as cursor:
        # Existing partition maintenance uses its own connection, never
        # implicit-commit DDL on the lock/transaction session.
        created_partitions.extend(ensure_intraday_hot_partition(latest_trade_date))
        cursor.executemany(snapshot_sql, values)
        snapshot_rows = cursor.rowcount
        cursor.executemany(intraday_sql, intraday_values)
        intraday_rows = cursor.rowcount
    return {
        "publication_audit": audit,
        "published_rows": len(rows),
        "latest_quote_time": latest.quote_time,
        "snapshot_rows": snapshot_rows,
        "intraday_rows": intraday_rows,
        "deleted_old_rows": 0,
        "retention_deferred": True,
        "retention_task": "stock_realtime_lifecycle",
        "latest_trade_date": latest_trade_date,
        "created_partitions": created_partitions,
    }


def mark_success(state: dict, now: datetime) -> dict:
    state.update({
        "consecutive_failures": 0,
        "degraded_until": None,
        "last_success_at": now.isoformat(timespec="seconds"),
        "last_error": None,
    })
    save_state(state)
    return state


def mark_failure(state: dict, now: datetime, error: Exception, threshold: int, degraded_minutes: int) -> dict:
    failures = int(state.get("consecutive_failures") or 0) + 1
    state["consecutive_failures"] = failures
    state["last_error"] = f"{type(error).__name__}: {str(error)[:300]}"
    state["last_failed_at"] = now.isoformat(timespec="seconds")
    if failures >= threshold:
        state["degraded_until"] = (now + timedelta(minutes=degraded_minutes)).isoformat(timespec="seconds")
    save_state(state)
    return state


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--force", action="store_true", help="ignore trading time and degrade window")
    parser.add_argument(
        "--retention-days",
        type=int,
        default=2,
        help="deprecated compatibility flag; retention is handled by the end-of-day lifecycle task",
    )
    parser.add_argument("--failure-threshold", type=int, default=3)
    parser.add_argument("--degraded-minutes", type=int, default=5)
    parser.add_argument("--fetch-attempts", type=int, default=1, help="max connection attempts in one batch budget")
    parser.add_argument("--fetch-retry-seconds", type=float, default=2.0)
    parser.add_argument("--fetch-timeout-seconds", type=float, default=50.0, help="total fetch budget; includes all pages and backoff")
    parser.add_argument("--show-source-progress", action="store_true", help="show AkShare progress output for manual debugging")
    args = parser.parse_args()

    if not math.isfinite(args.fetch_timeout_seconds) or args.fetch_timeout_seconds <= 0:
        parser.error("a positive finite total fetch timeout is required")
    now = datetime.now()
    run_id = f"realtime_snapshot_{now.strftime('%Y%m%d_%H%M%S_%f')}"
    logger = TaskRunLogger()

    if not args.force and not is_trading_time(now):
        payload = {"reason": "outside_trading_time", "now": now.isoformat(timespec="seconds")}
        print(json.dumps({"status": "skipped", **payload}, ensure_ascii=False))
        return

    lock_handle = acquire_mysql_advisory_lock(LOCK_NAME)
    if lock_handle is None:
        payload = {"reason": "previous_run_still_running"}
        print(json.dumps({"status": "skipped", **payload}, ensure_ascii=False))
        return

    try:
        # Keep the local read-modify-replace serialized even across a lost
        # database connection. A second run must never race the stale owner.
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        with STATE_FILE.with_suffix(".lock").open("a") as state_lock:
            try:
                lock_until_close(state_lock, blocking=False)
            except BlockingIOError:
                print(json.dumps({"status": "skipped", "reason": "previous_run_still_running"}))
                return
            _collect(args, logger, run_id, now, lock_handle)
    finally:
        release_error = release_mysql_advisory_lock(lock_handle)
        if release_error:
            print(json.dumps({"status": "warning", "reason": "release_lock_failed", "error": release_error}, ensure_ascii=False), file=sys.stderr)


def _collect(args, logger, run_id, now, lock_handle):
    started = time.time()
    state = {}
    db_result = None
    audit = None
    progress = {"budget_seconds": args.fetch_timeout_seconds}
    try:
        state = load_state()
        should_skip, reason = should_skip_for_degrade(now, state)
        if not args.force and should_skip:
            print(json.dumps({"status": "skipped", "reason": reason, "state": state}, ensure_ascii=False))
            return
        logger.start(TASK_NAME, run_id, {"retention_days": args.retention_days, "state": state})
        from app.data_ingestion.providers.paging import SinaSpot

        mode = routing("quote")
        requested_at = datetime.now()
        fetch_started = time.monotonic()
        try:
            df = fetch_spot_rows(
                SinaSpot(progress),
                args.fetch_attempts,
                args.fetch_retry_seconds,
                args.fetch_timeout_seconds,
                quiet_source_output=not args.show_source_progress,
            )
        except Exception as exc:
            raise RuntimeError(f"quote source unavailable: {failure_reason(exc)}") from None
        finally:
            progress["elapsed_seconds"] = round(time.monotonic() - fetch_started, 3)
        received_at = datetime.now()
        if requested_at.date() != received_at.date() or received_at < requested_at:
            raise ValueError("invalid collector clock")
        rows, audit = route_frame(
            provider=SOURCE, batch_id=run_id, frame=df, mode=mode,
            requested_at=requested_at, received_at=received_at, storage_type=RealtimeRow,
            legacy_rows=convert_rows(df, received_at) if mode != "standard" else None,
        )
        db_result = save_rows(rows, batch_id=run_id, lock_owner=lock_handle)
        elapsed = round(time.time() - started, 2)
        state = mark_success(state, datetime.now())
        payload = {
            "run_id": run_id,
            "status": "success",
            "published": True,
            "rows": len(rows),
            "rejected_rows": len(df) - len(rows),
            "source_audit": audit,
            "stale_rows": sum(row.is_stale for row in rows),
            "elapsed_seconds": elapsed,
            "transport": progress,
            "retention_days": args.retention_days,
            **db_result,
        }
        logger.finish(TASK_NAME, run_id, "success", f"realtime snapshot updated, rows={len(rows)}, elapsed={elapsed}s", payload)
        print(json.dumps(payload, ensure_ascii=False))
    except Exception as exc:
        elapsed = round(time.time() - started, 2)
        if db_result is None:
            state["last_failed_request_at"] = now.isoformat(timespec="seconds")
            state = mark_failure(state, datetime.now(), exc, args.failure_threshold, args.degraded_minutes)
        payload = {
            "run_id": run_id,
            "status": "failed",
            "source_audit": exc.audit if isinstance(exc, RejectedBatch) else audit,
            "publication_audit": (exc.audit if isinstance(exc, CoverageError)
                                  else (db_result or {}).get("publication_audit")),
            "published": None if isinstance(exc, CommitUnconfirmed) else db_result is not None,
            "elapsed_seconds": elapsed,
            "transport": progress,
            "error_type": type(exc).__name__,
            "error": str(exc)[:500],
            "state": state,
        }
        logger.finish(TASK_NAME, run_id, "failed", str(exc)[:500], payload)
        print(json.dumps(payload, ensure_ascii=False))
        raise


if __name__ == "__main__":
    main()
