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
from app.data_ingestion.providers.paging import FeedFailure, SinaSpot
from app.data_ingestion.providers.quote_bridge import load_quotes
from app.data_ingestion.providers.receipts import Attempt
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
    # Independent first probes for observation, continuous trading, lunch
    # recovery and the close. A vendor access denial is not a probe signal.
    return now.date(), sum(now.time() >= start for start in (
        dtime(9, 25), dtime(9, 30), dtime(13), dtime(14, 55), dtime(15),
    ))


def should_skip_for_degrade(now: datetime, state: dict) -> tuple[bool, str | None]:
    previous = parse_dt(state.get("last_failed_request_at") or state.get("last_failed_at"))
    degraded_until = parse_dt(state.get("degraded_until"))
    expired = degraded_until and now >= degraded_until
    changed = previous and _collector_session(previous) != _collector_session(now)
    if expired or (changed and state.get("failure_class") != "access"):
        state.update(consecutive_failures=0, degraded_until=None, failure_class=None,
                     probe="cooldown_elapsed" if expired else "session_open")
        return False, None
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
                    if isinstance(progress, dict):
                        progress["connection_retries"] = attempt + 1
                    time.sleep(max(0, retry_seconds))


def convert_rows(df, now: datetime, *, excluded=None) -> list[RealtimeRow]:
    rows: list[RealtimeRow] = []
    if df is None:
        return rows
    for _, item in df.iterrows():
        code = normalize_code(item.get("代码"))
        if not code:
            continue
        quote_dt = parse_quote_datetime(item.get("时间戳"), now)
        if quote_dt is None:
            if excluded is not None:
                excluded[code] = "missing_or_invalid_time"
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


class UnusableQuotes(ValueError):
    """An unusable feed is not equivalent to a transport failure."""


def _quote_issue(row, quote):
    if row.is_stale:
        return "stale"
    if not (dtime(9, 15) <= quote.time() <= dtime(11, 30) or dtime(13) <= quote.time() <= dtime(15, 5)):
        return "outside_session"
    if (row.latest_price or 0) <= 0:
        return "missing_or_invalid_price"
    if (row.pre_close or 0) <= 0 or row.pct_chg is None:
        return "missing_reference"
    if row.amount is None or row.amount < 0:
        return "missing_or_invalid_amount"
    if row.volume is None or row.volume < 0:
        return "missing_or_invalid_volume"
    return None


def save_rows(rows: list[RealtimeRow], batch_id: str, lock_owner=None, *, source=SOURCE, excluded=None) -> dict:
    if not any(not row.is_stale and (row.latest_price or 0) > 0 for row in rows):
        raise UnusableQuotes("empty or entirely stale/unpriced realtime batch; previous snapshot retained")

    require_owner(lock_owner, LOCK_NAME)
    if not batch_id.strip() or len(batch_id) > 64 or len({row.code for row in rows}) != len(rows):
        raise ValueError("duplicate or invalid quote batch")
    receipt = datetime.fromisoformat(rows[0].received_at)
    clocks = {}
    excluded = {} if excluded is None else excluded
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
        issue = _quote_issue(row, quote)
        if issue:
            excluded[row.code] = issue
        else:
            clocks[row.code] = quote
    if not clocks:
        raise UnusableQuotes("no usable quotes; previous snapshot retained")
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
            source,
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
            source,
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
    with publication(lock_owner, LOCK_NAME, clocks=clocks, batch_id=batch_id, audit=audit,
                     excluded=excluded, restrict_universe=source != SOURCE, **guard) as cursor:
        # Existing partition maintenance uses its own connection, never
        # implicit-commit DDL on the lock/transaction session.
        created_partitions.extend(ensure_intraday_hot_partition(latest_trade_date))
        cursor.executemany(snapshot_sql, values)
        snapshot_rows = cursor.rowcount
        cursor.executemany(intraday_sql, intraday_values)
        intraday_rows = cursor.rowcount
    return {
        "publication_audit": audit,
        "batch_id": batch_id,
        "provider": source,
        "published_rows": len(rows),
        "earliest_quote_time": min(clocks.values()).isoformat(),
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
        "failure_class": None,
        "last_failed_request_at": None,
        "last_failed_at": None,
        "probe": None,
    })
    save_state(state)
    return state


def mark_failure(state: dict, now: datetime, error: Exception, threshold: int, degraded_minutes: int) -> dict:
    category = error.category if isinstance(error, FeedFailure) else "coverage"
    failures = 1
    if state.get("failure_class") == category:
        failures += int(state.get("consecutive_failures") or 0)
    state.update(failure_class=category, degraded_until=None, probe=None)
    state["consecutive_failures"] = failures
    state["last_error"] = f"{type(error).__name__}: {str(error)[:300]}"
    state["last_failed_at"] = now.isoformat(timespec="seconds")
    if category == "access":
        cooldown = max(300, degraded_minutes * 60, error.retry_after_seconds)
        state["degraded_until"] = (now + timedelta(seconds=cooldown)).isoformat(timespec="seconds")
    elif category == "transport" and failures >= threshold:
        # A coverage shortfall is not a failed network probe: the next batch
        # is allowed to recover at the ordinary once-per-minute cadence.
        state["degraded_until"] = (now + timedelta(minutes=degraded_minutes)).isoformat(timespec="seconds")
    elif category == "decode" and failures >= threshold:
        state["degraded_until"] = (now + timedelta(minutes=1)).isoformat(timespec="seconds")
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
    parser.add_argument("--degraded-minutes", type=int, default=1)
    parser.add_argument("--fetch-attempts", type=int, default=1, help="max connection attempts in one batch budget")
    parser.add_argument("--fetch-retry-seconds", type=float, default=2.0)
    parser.add_argument("--fetch-timeout-seconds", type=float, default=50.0, help="total fetch budget; includes all pages and backoff")
    parser.add_argument("--show-source-progress", action="store_true", help="show AkShare progress output for manual debugging")
    args = parser.parse_args()

    if args.failure_threshold < 1 or args.degraded_minutes < 1:
        parser.error("failure threshold and cooldown must be positive")
    if not math.isfinite(args.fetch_timeout_seconds) or args.fetch_timeout_seconds <= 0:
        parser.error("a positive finite total fetch timeout is required")
    now = datetime.now()
    run_id = f"realtime_snapshot_{now.strftime('%Y%m%d_%H%M%S_%f')}"
    with Attempt("quote", run_id, SOURCE, scheduled=not args.force) as attempt:
        _scheduled(args, now, run_id, attempt)


def _scheduled(args, now, run_id, attempt):
    logger = TaskRunLogger()

    if not args.force and not is_trading_time(now):
        attempt.finish("off_session")
        payload = {"reason": "outside_trading_time", "now": now.isoformat(timespec="seconds")}
        print(json.dumps({"status": "skipped", **payload}, ensure_ascii=False))
        return

    lock_handle = acquire_mysql_advisory_lock(LOCK_NAME)
    if lock_handle is None:
        attempt.finish("lock_conflict")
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
                attempt.finish("state_lock_conflict")
                print(json.dumps({"status": "skipped", "reason": "previous_run_still_running"}))
                return
            _collect(args, logger, run_id, now, lock_handle, attempt)
    finally:
        release_error = release_mysql_advisory_lock(lock_handle)
        if release_error:
            print(json.dumps({"status": "warning", "reason": "release_lock_failed", "error": release_error}, ensure_ascii=False), file=sys.stderr)


def _primary(args, run_id, mode, progress):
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
        raise FeedFailure("quote", exc, progress) from None
    finally:
        progress["elapsed_seconds"] = round(time.monotonic() - fetch_started, 3)
    received_at = datetime.now()
    if requested_at.date() != received_at.date() or received_at < requested_at:
        raise ValueError("invalid collector clock")
    normalize_start = time.monotonic()
    excluded = {}
    rows, audit = route_frame(
        provider=SOURCE, batch_id=run_id, frame=df, mode=mode,
        requested_at=requested_at, received_at=received_at, storage_type=RealtimeRow,
        legacy_rows=convert_rows(df, received_at, excluded=excluded) if mode != "standard" else None,
    )
    progress["normalize_seconds"] = round(time.monotonic() - normalize_start, 3)
    return rows, audit, excluded, len(df) if df is not None else 0


def _fallback(filename, provider):
    items, receipt, audit = load_quotes(filename, provider, now=datetime.now(), ttl=STALE_AFTER_SECONDS)
    rows = []
    for item in items:
        rows.append(RealtimeRow(
            **item.model_dump(exclude={"trade_date", "source_time"}),
            quote_time=str(item.source_time),
            quote_minute=str(minute_floor(item.source_time)),
            trade_date=item.trade_date.isoformat(), received_at=str(receipt),
            freshness_seconds=int((receipt - item.source_time).total_seconds()), is_stale=0,
        ))
    return rows, audit


def _collect(args, logger, run_id, now, lock_handle, attempt=None):
    if attempt is None:
        attempt = Attempt("quote", run_id, SOURCE, scheduled=False)
    started = time.time()
    state = {}
    db_result = None
    audit = None
    progress = {"budget_seconds": args.fetch_timeout_seconds}
    primary_failure = None
    fallback_file = os.getenv("REALTIME_QUOTE_FALLBACK_FILE", "").strip()
    fallback_provider = os.getenv("REALTIME_QUOTE_FALLBACK_PROVIDER", "").strip()
    fallback_enabled = bool(fallback_file and fallback_provider)
    try:
        state = load_state()
        should_skip, reason = should_skip_for_degrade(now, state)
        skip_primary = should_skip and (not args.force or state.get("failure_class") == "access")
        if skip_primary:
            attempt.finish("circuit_open")
        if skip_primary and not fallback_enabled:
            print(json.dumps({"status": "skipped", "reason": reason, "state": state}, ensure_ascii=False))
            return
        logger.start(TASK_NAME, run_id, {"retention_days": args.retention_days, "state": state})
        mode = routing("quote")
        if skip_primary:
            primary_failure = {"failure_class": "circuit_open", "reason": reason}
        else:
            progress["probe"] = state.get("probe")
            try:
                attempt.request(progress)
                rows, audit, excluded, raw_count = _primary(args, run_id, mode, progress)
                attempt.publishing(rows, SOURCE, run_id)
                publish_start = time.monotonic()
                db_result = save_rows(rows, batch_id=run_id, lock_owner=lock_handle, excluded=excluded)
                attempt.committed(db_result)
                progress["publish_seconds"] = round(time.monotonic() - publish_start, 3)
            except (FeedFailure, UnusableQuotes, CoverageError, RejectedBatch) as exc:
                attempt.failed(exc)
                state["last_failed_request_at"] = now.isoformat(timespec="seconds")
                state = mark_failure(state, datetime.now(), exc, args.failure_threshold, args.degraded_minutes)
                primary_failure = {"failure_class": state["failure_class"], "reason": state["last_error"],
                                   "audit": getattr(exc, "audit", None)}
                if not fallback_enabled or (isinstance(exc, CoverageError) and exc.audit["phase"] != "before_write"):
                    raise
        if primary_failure:
            # One disjoint, local whole-batch attempt. Never retry a write,
            # a lost lock, a superseded batch or an unknown commit outcome.
            audit = None
            attempt.fallback("bridge_" + fallback_provider)
            fallback_started = time.monotonic()
            rows, audit = _fallback(fallback_file, fallback_provider)
            raw_count = len(rows)
            progress["fallback_seconds"] = round(time.monotonic() - fallback_started, 3)
            attempt.publishing(rows, audit["provider"], audit["batch_id"])
            publish_start = time.monotonic()
            db_result = save_rows(rows, batch_id=audit["batch_id"], lock_owner=lock_handle, source=audit["provider"])
            attempt.committed(db_result)
            progress["publish_seconds"] = round(time.monotonic() - publish_start, 3)
        else:
            state = mark_success(state, datetime.now())
        elapsed = round(time.time() - started, 2)
        payload = {
            "run_id": run_id,
            "status": "success",
            "published": True,
            "rows": len(rows),
            "rejected_rows": raw_count - len(rows),
            "primary_failure": primary_failure,
            "source_audit": audit,
            "stale_rows": sum(row.is_stale for row in rows),
            "elapsed_seconds": elapsed,
            "transport": progress,
            "retention_days": args.retention_days,
            **db_result,
        }
        logger.finish(TASK_NAME, run_id, "success", f"realtime snapshot updated, rows={len(rows)}, elapsed={elapsed}s", payload)
        attempt.finish("published", payload)
        print(json.dumps(payload, ensure_ascii=False))
    except Exception as exc:
        attempt.failed(exc)
        elapsed = round(time.time() - started, 2)
        payload = {
            "run_id": run_id,
            "status": "failed",
            "source_audit": exc.audit if isinstance(exc, RejectedBatch) else audit,
            "publication_audit": (exc.audit if isinstance(exc, CoverageError)
                                  else (db_result or {}).get("publication_audit")),
            "published": None if isinstance(exc, CommitUnconfirmed) else db_result is not None,
            "elapsed_seconds": elapsed,
            "transport": progress,
            "primary_failure": primary_failure,
            "error_type": type(exc).__name__,
            "error": str(exc)[:500],
            "state": state,
        }
        logger.finish(TASK_NAME, run_id, "failed", str(exc)[:500], payload)
        print(json.dumps(payload, ensure_ascii=False))
        raise


if __name__ == "__main__":
    main()
