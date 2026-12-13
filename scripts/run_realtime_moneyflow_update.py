from __future__ import annotations

import argparse
import json
import math
import re
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, time as dtime, timedelta
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.shared.db import mysql_conn
from app.shared.mysql_lock import acquire_mysql_advisory_lock, release_mysql_advisory_lock
from app.display_cache.events import TaskRunLogger
from app.data_ingestion.providers.adapters.local import FLOW as SOURCE
from app.data_ingestion.providers.executor import failure_reason
from app.data_ingestion.providers.realtime import RejectedBatch, route_frame, routing

TASK_NAME = "stock_realtime_moneyflow_update"
LOCK_NAME = "stock_realtime_moneyflow_update_lock"
SOURCE_UNIT = "元"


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


def minute_floor(dt: datetime) -> datetime:
    return dt.replace(second=0, microsecond=0)


def clean_text(value: Any, limit: int = 64) -> str | None:
    text = str(value or "").strip()
    return text[:limit] if text else None


def normalize_code(raw: Any) -> str | None:
    digits = "".join(ch for ch in str(raw or "") if ch.isdigit())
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


def parse_number(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        number = float(value)
        return None if math.isnan(number) or math.isinf(number) else number
    text = str(value).strip().replace(",", "")
    if not text or text in {"-", "--", "None", "nan"}:
        return None
    multiplier = 1.0
    if text.endswith("%"):
        text = text[:-1]
    if "万" in text:
        multiplier = 10_000.0
        text = text.replace("万元", "").replace("万", "")
    elif "亿" in text:
        multiplier = 100_000_000.0
        text = text.replace("亿元", "").replace("亿", "")
    match = re.search(r"[-+]?\d+(?:\.\d+)?", text)
    if not match:
        return None
    try:
        number = float(match.group(0)) * multiplier
    except ValueError:
        return None
    return None if math.isnan(number) or math.isinf(number) else number


def _fetch_frame():
    import akshare as ak

    try:
        df = ak.stock_fund_flow_individual(symbol="即时")
    except Exception as exc:
        raise RuntimeError(f"realtime moneyflow source unavailable: {failure_reason(exc)}") from None
    received_at = datetime.now()
    if df is None or getattr(df, "empty", False):
        raise RuntimeError("realtime moneyflow source returned an empty response")
    return df, received_at


def fetch_rows(now: datetime) -> list[RealtimeMoneyflowRow]:
    df, received_at = _fetch_frame()
    return convert_rows(df, now, received_at)


def convert_rows(df, now: datetime, received_at: datetime) -> list[RealtimeMoneyflowRow]:
    quote_time = now.strftime("%Y-%m-%d %H:%M:%S")
    quote_minute = minute_floor(now).strftime("%Y-%m-%d %H:%M:%S")
    trade_date = now.date().isoformat()
    rows: list[RealtimeMoneyflowRow] = []
    for _, item in df.iterrows():
        code = normalize_code(item.get("股票代码"))
        source_code = str(item.get("股票代码") or "").strip()
        if not code or not source_code:
            continue
        rows.append(
            RealtimeMoneyflowRow(
                code=code,
                source_code=source_code[:16],
                name=clean_text(item.get("股票简称")),
                trade_date=trade_date,
                quote_time=quote_time,
                quote_minute=quote_minute,
                latest_price=parse_number(item.get("最新价")),
                pct_chg=parse_number(item.get("涨跌幅")),
                turnover_rate=parse_number(item.get("换手率")),
                inflow_amount=parse_number(item.get("流入资金")),
                outflow_amount=parse_number(item.get("流出资金")),
                net_amount=parse_number(item.get("净额")),
                amount=parse_number(item.get("成交额")),
                # THS 即时 provides no verified provider timestamp. quote_time
                # remains the historical request clock for display consumers.
                received_at=received_at,
            )
        )
    return rows


def save_rows(rows: list[RealtimeMoneyflowRow], retention_days: int, *, batch_id: str) -> dict:
    if not rows:
        raise ValueError("empty moneyflow batch; previous snapshot retained")

    current_trade_date = max(row.trade_date for row in rows)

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
            SOURCE,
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
            SOURCE,
            SOURCE_UNIT,
            batch_id,
            r.received_at,
            r.provider_observed_at,
        )
        for r in rows
    ]
    snapshot_sql = """
    INSERT INTO stock_realtime_moneyflow_snapshot (
        code, source_code, name, trade_date, quote_time, latest_price, pct_chg, turnover_rate,
        inflow_amount, outflow_amount, net_amount, amount, source, source_unit,
        batch_id, received_at, provider_observed_at
    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    ON DUPLICATE KEY UPDATE
        batch_id=VALUES(batch_id), received_at=VALUES(received_at), provider_observed_at=VALUES(provider_observed_at),
        source_code=VALUES(source_code), name=VALUES(name), trade_date=VALUES(trade_date), quote_time=VALUES(quote_time),
        latest_price=VALUES(latest_price), pct_chg=VALUES(pct_chg), turnover_rate=VALUES(turnover_rate),
        inflow_amount=VALUES(inflow_amount), outflow_amount=VALUES(outflow_amount), net_amount=VALUES(net_amount),
        amount=VALUES(amount), source=VALUES(source), source_unit=VALUES(source_unit), updated_at=CURRENT_TIMESTAMP
    """
    intraday_sql = """
    INSERT INTO stock_realtime_moneyflow_intraday (
        code, source_code, name, trade_date, quote_time, quote_minute, latest_price, pct_chg, turnover_rate,
        inflow_amount, outflow_amount, net_amount, amount, source, source_unit,
        batch_id, received_at, provider_observed_at
    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    ON DUPLICATE KEY UPDATE
        batch_id=VALUES(batch_id), received_at=VALUES(received_at), provider_observed_at=VALUES(provider_observed_at),
        source_code=VALUES(source_code), name=VALUES(name), quote_time=VALUES(quote_time), latest_price=VALUES(latest_price),
        pct_chg=VALUES(pct_chg), turnover_rate=VALUES(turnover_rate), inflow_amount=VALUES(inflow_amount),
        outflow_amount=VALUES(outflow_amount), net_amount=VALUES(net_amount), amount=VALUES(amount),
        source=VALUES(source), source_unit=VALUES(source_unit)
    """
    cutoff = (date.today() - timedelta(days=max(retention_days - 1, 0))).isoformat()
    with mysql_conn(dict_cursor=False) as conn:
        with conn.cursor() as cursor:
            cursor.executemany(snapshot_sql, values)
            snapshot_rows = cursor.rowcount
            cursor.execute("DELETE FROM stock_realtime_moneyflow_snapshot WHERE trade_date < %s", (current_trade_date,))
            deleted_stale_snapshot_rows = cursor.rowcount
            cursor.executemany(intraday_sql, intraday_values)
            intraday_rows = cursor.rowcount
            cursor.execute("DELETE FROM stock_realtime_moneyflow_intraday WHERE trade_date < %s", (cutoff,))
            deleted_old_rows = cursor.rowcount
    return {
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
    if not args.force and not is_trading_time(now):
        print(json.dumps({"status": "skipped", "reason": "outside_trading_time", "now": now.isoformat(timespec="seconds")}, ensure_ascii=False))
        return
    lock_handle = acquire_mysql_advisory_lock(LOCK_NAME)
    if lock_handle is None:
        print(json.dumps({"status": "skipped", "reason": "previous_run_still_running"}, ensure_ascii=False))
        return

    run_id = f"stock_realtime_moneyflow_{now.strftime('%Y%m%d_%H%M%S_%f')}"
    logger = TaskRunLogger()
    started = time.time()
    try:
        logger.start(TASK_NAME, run_id, {"retention_days": args.retention_days})
        mode = routing("moneyflow")
        requested_at = datetime.now()
        df, received_at = _fetch_frame()
        rows, audit = route_frame(
            provider=SOURCE, batch_id=run_id, frame=df, mode=mode,
            requested_at=requested_at, received_at=received_at, storage_type=RealtimeMoneyflowRow,
            legacy_rows=convert_rows(df, requested_at, received_at) if mode != "standard" else None,
        )
        db_result = save_rows(rows, retention_days=args.retention_days, batch_id=run_id)
        elapsed = round(time.time() - started, 2)
        payload = {
            "run_id": run_id,
            "status": "success",
            "rows": len(rows),
            "elapsed_seconds": elapsed,
            "latest_quote_time": max((row.quote_time for row in rows), default=None),
            "quote_time_basis": "collector_request_time",
            "received_at": rows[0].received_at.isoformat(),
            "provider_time_verified": False,
            "source_audit": audit,
            **db_result,
        }
        logger.finish(TASK_NAME, run_id, "success", f"stock realtime moneyflow updated, rows={len(rows)}, elapsed={elapsed}s", payload)
        print(json.dumps(payload, ensure_ascii=False))
    except Exception as exc:
        payload = {"run_id": run_id, "status": "failed", "error_type": type(exc).__name__, "error": str(exc)[:500]}
        if isinstance(exc, RejectedBatch):
            payload["source_audit"] = exc.audit
        logger.finish(TASK_NAME, run_id, "failed", str(exc)[:500], payload)
        print(json.dumps(payload, ensure_ascii=False))
        raise
    finally:
        release_error = release_mysql_advisory_lock(lock_handle)
        if release_error:
            print(json.dumps({"status": "warning", "reason": "release_lock_failed", "error": release_error}, ensure_ascii=False), file=sys.stderr)


if __name__ == "__main__":
    main()
