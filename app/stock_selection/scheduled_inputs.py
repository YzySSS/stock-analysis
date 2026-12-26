"""Short read-only probes; the selector must audit the exact observed batch again."""
from __future__ import annotations

import time
from datetime import datetime, timedelta

from app.shared.db import mysql_read_conn
from app.shared.market_clock import SHANGHAI_TZ, to_shanghai_wall_clock
from app.stock_selection.source_windows import moneyflow_window_sql, quote_window_sql


def local_time():
    return to_shanghai_wall_clock(datetime.now(SHANGHAI_TZ))


def probe(now: datetime) -> dict:
    quote, values = quote_window_sql(now)
    flow, flow_values = moneyflow_window_sql(now)
    # A new read view per check: never hold a transaction during sleep.
    with mysql_read_conn() as conn, conn.cursor() as cursor:
        cursor.execute(f"""
            SELECT COUNT(*) AS expected, COUNT(realtime.code) AS covered,
                   SUM(LEFT(sb.code, 3) IN ('sh.', 'sz.')) AS expected_sh_sz,
                   SUM(realtime.code IS NOT NULL AND LEFT(sb.code, 3) IN ('sh.', 'sz.')) AS covered_sh_sz,
                   MAX(realtime.batch_id) AS batch_id, MAX(realtime.received_at) AS received_at,
                   (SELECT MAX(realtime_mf.received_at)
                    FROM stock_realtime_moneyflow_snapshot realtime_mf
                    WHERE {flow}) AS flow_received_at
            FROM stock_basic sb
            LEFT JOIN stock_realtime_snapshot realtime ON sb.code = realtime.code AND {quote}
            WHERE sb.instrument_type='stock' AND COALESCE(sb.is_delisted,0)=0
              AND EXISTS (SELECT 1 FROM etf_rotation_trade_calendar
                          WHERE exchange_code='SSE' AND source='tushare.trade_cal'
                            AND cal_date=%s AND is_open=1)
        """, [*flow_values, *values, now.date()])
        return dict(cursor.fetchone() or {})


def wait_for_inputs(slot: datetime, *, prebuy=False, read=probe, clock=local_time, sleep=time.sleep):
    """Prefer previous minute or newer. F receipt is not a provider timestamp."""
    if prebuy and slot.strftime("%H:%M") not in {"10:59", "13:29", "14:29"}:
        raise ValueError("unexpected prebuy slot")
    earliest = slot - timedelta(minutes=1)
    deadline = slot + timedelta(seconds=60 if prebuy else 100)
    stop = deadline - timedelta(seconds=30)
    attempts = 0
    while True:
        now = clock()
        if now < slot or now >= stop:
            return {"ready": False, "attempts": attempts, "reason": "probe_window_elapsed"}
        row = read(now)
        attempts += 1
        expected, covered = int(row.get("expected") or 0), int(row.get("covered") or 0)
        after = clock()
        if after < now or after >= stop:
            return {"ready": False, "attempts": attempts, "reason": "probe_window_elapsed"}
        sh_sz = int(row.get("expected_sh_sz") or 0)
        sh_sz_covered = int(row.get("covered_sh_sz") or 0)
        fresh = (row.get("batch_id") and 0 < covered <= expected and covered * 100 >= expected * 98
                 and 0 < sh_sz_covered <= sh_sz <= expected and sh_sz_covered * 100 >= sh_sz * 98
                 and row.get("received_at") and earliest <= row["received_at"] <= now)
        flow_ready = bool(row.get("flow_received_at") and earliest <= row["flow_received_at"] <= now)
        details = {**row, "attempts": attempts, "slot": slot, "deadline": deadline,
                   "recent_flow_receipt": flow_ready}
        if fresh and (not prebuy or flow_ready or after >= slot + timedelta(seconds=18)):
            return {**details, "ready": True}
        if not expected or (stop - after).total_seconds() < 4 or attempts >= 18:
            return {**details, "ready": False,
                    "reason": "calendar_or_universe_missing" if not expected else "quote_not_ready"}
        sleep(4)
