"""Shared point-in-time predicates for source audits, intersection and scoring.

Both snapshot tables are updated by code; a partial response can leave rows
from an earlier batch. Select the newest *batch* first and only then test its
individual rows. Never fall back to another batch when that one is incomplete.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta
from typing import Any


QUOTE_TTL_SECONDS = 180
COLLECTION_TTL_MINUTES = 20


def daily_valid_sql(dataset: str, alias: str) -> str:
    """One definition of a usable daily row for publication, audit and selection."""
    if not alias.isidentifier():
        raise ValueError("invalid daily dataset alias")
    condition = {
        "daily_kline": "{a}.open>0 AND {a}.close>0",
        "factor_input_daily": "{a}.turnover_rate>=0 AND {a}.total_mv>0 AND {a}.circ_mv>0",
        "stock_moneyflow_daily": "{a}.net_mf_amount IS NOT NULL",
        "stock_chip_daily": "{a}.cost_50pct>0 AND {a}.weight_avg>0 AND {a}.winner_rate BETWEEN 0 AND 100",
        "stock_technical_feature_daily": "{a}.latest_close>0 AND {a}.source_trade_date={a}.trade_date",
    }[dataset]
    return condition.format(a=alias)


def _batch_as_of(
    decision_as_of: datetime | str | None,
    *,
    moneyflow: bool,
) -> tuple[str, list[Any]]:
    table = "stock_realtime_moneyflow_snapshot" if moneyflow else "stock_realtime_snapshot"
    # The quote table also contains unrelated portfolio ETF refreshes.
    scope = "" if moneyflow else "AND LEFT(src.batch_id, 18) = 'realtime_snapshot_'"
    cutoff = "%s" if decision_as_of is not None else "NOW(6)"
    sql = f"""
        SELECT src.batch_id FROM {table} src
        WHERE src.batch_id <> '' {scope}
          AND src.trade_date = DATE({cutoff})
          AND src.received_at <= {cutoff} AND src.updated_at <= {cutoff}
        ORDER BY src.received_at DESC, src.batch_id DESC LIMIT 1
    """
    return sql, [decision_as_of] * 3 if decision_as_of is not None else []


def quote_window_sql(
    decision_as_of: datetime | str | None,
    *,
    pinned_batch_id: str | None = None,
) -> tuple[str, list[Any]]:
    cutoff = "%s" if decision_as_of is not None else "NOW(6)"
    batch_sql, params = _batch_as_of(decision_as_of, moneyflow=False)
    sql = f"""
        realtime.batch_id = ({batch_sql})
        AND realtime.trade_date = DATE({cutoff})
        AND realtime.quote_time <= {cutoff}
        AND realtime.quote_time >= DATE_SUB({cutoff}, INTERVAL {QUOTE_TTL_SECONDS} SECOND)
        AND realtime.quote_time <= realtime.received_at
        AND realtime.received_at <= {cutoff}
        AND realtime.updated_at <= {cutoff}
        AND realtime.latest_price > 0
        AND realtime.is_stale = 0
    """
    if decision_as_of is not None:
        params.extend([decision_as_of] * 5)
    if pinned_batch_id is not None:
        sql += " AND realtime.batch_id = %s"
        params.append(pinned_batch_id)
    return sql, params


def moneyflow_window_sql(decision_as_of: datetime | str | None) -> tuple[str, list[Any]]:
    """Retain the collection-based legacy contract; do not invent source time."""
    cutoff = "%s" if decision_as_of is not None else "NOW(6)"
    batch_sql, params = _batch_as_of(decision_as_of, moneyflow=True)
    sql = f"""
        realtime_mf.batch_id = ({batch_sql})
        AND realtime_mf.trade_date = DATE({cutoff})
        AND realtime_mf.quote_time <= {cutoff}
        AND realtime_mf.quote_time >= DATE_SUB({cutoff}, INTERVAL {COLLECTION_TTL_MINUTES} MINUTE)
        AND realtime_mf.quote_time <= realtime_mf.received_at
        AND realtime_mf.received_at <= {cutoff}
        AND realtime_mf.updated_at <= {cutoff}
        AND (realtime_mf.provider_observed_at IS NULL OR (
            DATE(realtime_mf.provider_observed_at) = realtime_mf.trade_date
            AND realtime_mf.provider_observed_at <= realtime_mf.received_at
        ))
    """
    if decision_as_of is not None:
        params.extend([decision_as_of] * 5)
    return sql, params


def daily_reference_error(
    cursor: Any, reference: date, decision: datetime, clock_mode: str
) -> str | None:
    """Check the whole interval, not just MAX(daily_kline.trade_date)."""
    cutoff = decision.date()
    if decision.time() < time(15, 5):
        cutoff -= timedelta(days=1)
    cursor.execute(
        """
        SELECT COUNT(*) AS calendar_days,
               MAX(CASE WHEN cal_date=%s THEN is_open END) AS today_open,
               MAX(CASE WHEN is_open=1 AND cal_date<=%s THEN cal_date END) AS expected_date
        FROM etf_rotation_trade_calendar
        WHERE exchange_code='SSE' AND source='tushare.trade_cal'
          AND is_open IN (0,1) AND cal_date BETWEEN %s AND %s
        """,
        (decision.date(), cutoff, reference, decision.date()),
    )
    row = cursor.fetchone() or {}
    if row.get("calendar_days") != (decision.date() - reference).days + 1:
        return "SSE trading calendar missing or incomplete for selection interval"
    if clock_mode == "intraday":
        if row.get("today_open") != 1:
            return "intraday decision on closed SSE session"
        if time(11, 30) < decision.time() < time(13):
            return "intraday decision during lunch recess"
    if row.get("expected_date") != reference:
        return "daily_kline reference is not the latest completed SSE trading session"
    return None
