"""Optional single-shot adapters for existing worker clients; no SDK startup.

The caller supplies an authorized client instance and a clock. These functions
do not commit data. Prior historical observations cannot be recreated by a
fresh download; normalize_batch will reject receipts after the decision.
"""
from __future__ import annotations

from datetime import datetime
from typing import Callable

from ..contracts import SourceQuery
from ..registry import resolve
from .local import CALENDAR, DAILY, NEWS


def collect(
    query: SourceQuery, provider: str, client, *, now: Callable[[], datetime],
) -> tuple[list[dict], datetime]:
    resolve(provider, query.dataset)
    if provider == NEWS:
        if len(query.universe) != 1:
            raise ValueError("news requires one code per request")
        code = next(iter(query.universe))
        data = client.get_stock_news(code.split(".")[1])
        received = now()
        return [{**row, "code": code} for row in data], received
    if provider == DAILY:
        frame = client.daily(
            trade_date=query.reference_day().strftime("%Y%m%d"),
            fields="ts_code,trade_date,open,high,low,close,vol,amount",
        )
    elif provider == CALENDAR:
        if not query.sessions:
            raise ValueError("missing requested calendar range")
        days = sorted(s.cal_date for s in query.sessions)
        if (days[-1] - days[0]).days + 1 != len(days) or days[-1].year != days[0].year:
            raise ValueError("calendar requires one continuous range per year")
        frame = client.trade_cal(
            exchange="SSE", start_date=days[0].strftime("%Y%m%d"),
            end_date=days[-1].strftime("%Y%m%d"), fields="exchange,cal_date,is_open",
        )
    else:
        raise ValueError("use the realtime worker with its timeout and retry policy")
    received = now()
    return (frame.to_dict("records") if frame is not None else []), received
