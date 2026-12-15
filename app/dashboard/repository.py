from __future__ import annotations

from contextlib import AbstractContextManager
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Callable

from app.shared.db import mysql_read_conn
from app.shared.instrument_policy import (
    STOCK_DAILY_COMPLETENESS_LOOKBACK_DAYS,
    STOCK_DAILY_COMPLETENESS_RATIO,
    STOCK_INSTRUMENT_TYPE,
)


ConnectionFactory = Callable[..., AbstractContextManager]


class DashboardRepository:
    """Persistence boundary for dashboard read models."""

    def __init__(self, connection_factory: ConnectionFactory | None = None) -> None:
        self._connection_factory = connection_factory or mysql_read_conn

    def _connect(self, *, dict_cursor: bool = True):
        return self._connection_factory(dict_cursor=dict_cursor)

    @staticmethod
    def _placeholders(items: list[Any]) -> str:
        if not items:
            raise ValueError("at least one item is required")
        return ", ".join(["%s"] * len(items))

    @staticmethod
    def _limit_rate(code: str, name: str | None) -> Decimal:
        if code.startswith("bj."):
            return Decimal("0.30")
        if code.startswith(("sz.300", "sz.301", "sh.688")):
            return Decimal("0.20")
        normalized_name = str(name or "")
        if normalized_name.startswith(("*ST", "ST", "退市")):
            return Decimal("0.05")
        return Decimal("0.10")

    @classmethod
    def _summarize_open_board_rows(
        cls,
        rows: list[dict[str, Any]],
        *,
        trade_date: Any = None,
        names_by_code: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        names_by_code = names_by_code or {}
        summaries: dict[str, dict[str, Any]] = {}
        previous_by_code: dict[str, bool] = {}
        for row in rows:
            code = str(row.get("code") or "")
            latest_price = row.get("latest_price")
            pre_close = row.get("pre_close")
            if not code or latest_price is None or pre_close is None:
                continue
            price = Decimal(str(latest_price))
            previous_close = Decimal(str(pre_close))
            limit_price = (
                previous_close
                * (Decimal("1") + cls._limit_rate(code, names_by_code.get(code)))
            ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            is_sealed = price >= limit_price
            summary = summaries.setdefault(
                code,
                {
                    "code": code,
                    "trade_date": trade_date,
                    "open_board_count": 0,
                    "first_limit_time": None,
                    "last_open_time": None,
                },
            )
            previous = previous_by_code.get(code)
            if is_sealed and summary["first_limit_time"] is None:
                summary["first_limit_time"] = row.get("quote_minute")
            if previous is True and not is_sealed:
                summary["open_board_count"] += 1
                summary["last_open_time"] = row.get("quote_minute")
            previous_by_code[code] = is_sealed
        return list(summaries.values())

    def load_emotion_board_inputs(self, limit: int) -> dict[str, Any]:
        final_limit = max(1, int(limit))
        st_name_sql = "(COALESCE(r.name, sb.name) LIKE '*ST%%' OR COALESCE(r.name, sb.name) LIKE 'ST%%' OR COALESCE(r.name, sb.name) LIKE '退市%%')"
        limit_rate_sql = f"""
            CASE
                WHEN sb.code LIKE 'bj.%%' THEN 0.30
                WHEN sb.code LIKE 'sz.300%%' OR sb.code LIKE 'sz.301%%' OR sb.code LIKE 'sh.688%%' THEN 0.20
                WHEN {st_name_sql} THEN 0.05
                ELSE 0.10
            END
        """

        with self._connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    f"""
                    SELECT
                        r.code,
                        COALESCE(r.name, sb.name) AS name,
                        sb.industry,
                        r.trade_date,
                        r.latest_price,
                        r.pct_chg,
                        r.pre_close,
                        r.amount AS realtime_amount,
                        r.quote_time,
                        fid.turnover_rate,
                        fid.volume_ratio,
                        sb.pe_tushare,
                        sb.eps,
                        sb.roe,
                        sb.profit_yoy
                    FROM stock_realtime_snapshot r
                    LEFT JOIN stock_basic sb ON r.code = sb.code
                    LEFT JOIN factor_input_daily fid ON fid.code = r.code
                      AND fid.trade_date = (SELECT MAX(trade_date) FROM factor_input_daily)
                    WHERE sb.instrument_type = 'stock'
                      AND r.code NOT LIKE 'bj.%%'
                      AND r.code NOT LIKE 'sh.688%%'
                      AND r.code NOT LIKE 'sz.300%%'
                      AND r.code NOT LIKE 'sz.301%%'
                      AND COALESCE(r.name, sb.name) NOT LIKE '*ST%%'
                      AND COALESCE(r.name, sb.name) NOT LIKE 'ST%%'
                      AND COALESCE(r.name, sb.name) NOT LIKE '退市%%'
                      AND r.pre_close > 0
                      AND r.latest_price > 0
                      AND r.latest_price >= ROUND(r.pre_close * (1 + ({limit_rate_sql})), 2)
                    ORDER BY r.pct_chg DESC, r.amount DESC
                    LIMIT %s
                    """,
                    (max(final_limit * 3, 20),),
                )
                limit_rows = cursor.fetchall() or []

                cursor.execute(
                    """
                    SELECT id, payload_version, sector_type, sector_name,
                           as_of_datetime, sector_score, top_stocks_json,
                           top_news_json, source_json
                    FROM sector_opinion_daily
                    WHERE as_of_datetime = (SELECT MAX(as_of_datetime) FROM sector_opinion_daily)
                      AND sector_type = 'theme'
                    ORDER BY sector_score DESC
                    LIMIT 40
                    """
                )
                theme_rows = cursor.fetchall() or []

                cursor.execute(
                    f"""
                    SELECT
                        r.code,
                        COALESCE(r.name, sb.name) AS name,
                        sb.industry,
                        r.latest_price,
                        r.pct_chg,
                        r.pre_close,
                        r.amount AS realtime_amount,
                        r.quote_time,
                        fid.turnover_rate,
                        fid.volume_ratio,
                        sb.pe_tushare,
                        sb.eps,
                        sb.roe,
                        sb.profit_yoy,
                        mf.net_amount AS realtime_net_amount,
                        mf.inflow_amount AS realtime_inflow_amount,
                        mf.outflow_amount AS realtime_outflow_amount,
                        mf.source_unit AS realtime_moneyflow_unit,
                        pop.source_rank AS popularity_rank,
                        pop.popularity_score
                    FROM stock_realtime_snapshot r
                    LEFT JOIN stock_basic sb ON r.code = sb.code
                    LEFT JOIN factor_input_daily fid ON fid.code = r.code
                      AND fid.trade_date = (SELECT MAX(trade_date) FROM factor_input_daily)
                    LEFT JOIN stock_realtime_moneyflow_snapshot mf ON mf.code = r.code
                      AND mf.trade_date = r.trade_date
                      AND mf.quote_time >= DATE_SUB(
                          (SELECT MAX(quote_time) FROM stock_realtime_moneyflow_snapshot),
                          INTERVAL 20 MINUTE
                      )
                    LEFT JOIN stock_popularity_snapshot pop ON pop.code = r.code
                    WHERE sb.instrument_type = 'stock'
                      AND r.code NOT LIKE 'bj.%%'
                      AND COALESCE(r.name, sb.name) NOT LIKE '*ST%%'
                      AND COALESCE(r.name, sb.name) NOT LIKE 'ST%%'
                      AND COALESCE(r.name, sb.name) NOT LIKE '退市%%'
                      AND r.pre_close > 0
                      AND r.latest_price > 0
                      AND r.amount >= 80000000
                      AND r.pct_chg >= 2.5
                      AND r.latest_price < ROUND(r.pre_close * (1 + ({limit_rate_sql})), 2)
                    ORDER BY r.pct_chg DESC, r.amount DESC
                    LIMIT %s
                    """,
                    (max(final_limit * 20, 120),),
                )
                hot_limit_rows = cursor.fetchall() or []

                # Scan newest dates first; a stock-first join scans every code's history.
                cursor.execute(
                    f"""
                    SELECT k.trade_date AS latest_trade_date
                    FROM daily_kline k FORCE INDEX (idx_trade_date)
                    STRAIGHT_JOIN stock_basic complete_sb ON complete_sb.code = k.code
                    WHERE complete_sb.instrument_type = '{STOCK_INSTRUMENT_TYPE}'
                      AND COALESCE(complete_sb.is_delisted, 0) = 0
                      AND k.trade_date >= DATE_SUB(
                          (SELECT MAX(trade_date) FROM daily_kline),
                          INTERVAL {STOCK_DAILY_COMPLETENESS_LOOKBACK_DAYS} DAY
                      )
                    GROUP BY k.trade_date
                    HAVING COUNT(DISTINCT k.code) >= (
                        SELECT COUNT(*) * {STOCK_DAILY_COMPLETENESS_RATIO}
                        FROM stock_basic
                        WHERE instrument_type = '{STOCK_INSTRUMENT_TYPE}'
                          AND COALESCE(is_delisted, 0) = 0
                    )
                    ORDER BY k.trade_date DESC
                    LIMIT 1
                    """
                )
                latest_kline_date = (cursor.fetchone() or {}).get("latest_trade_date")

                reversal_rows: list[dict[str, Any]] = []
                if latest_kline_date:
                    cursor.execute(
                        """
                        SELECT
                            r.code,
                            COALESCE(r.name, sb.name) AS name,
                            sb.industry,
                            r.latest_price,
                            r.pct_chg,
                            r.pre_close,
                            r.amount AS realtime_amount,
                            r.quote_time,
                            dk.open AS prev_open,
                            dk.high AS prev_high,
                            dk.low AS prev_low,
                            dk.close AS prev_close,
                            dk.amount AS prev_amount,
                            fid.turnover_rate,
                            fid.volume_ratio,
                            sb.pe_tushare,
                            sb.eps,
                            sb.roe,
                            sb.profit_yoy
                        FROM stock_realtime_snapshot r
                        INNER JOIN daily_kline dk ON dk.code = r.code AND dk.trade_date = %s
                        LEFT JOIN stock_basic sb ON r.code = sb.code
                        LEFT JOIN factor_input_daily fid ON fid.code = r.code
                          AND fid.trade_date = (SELECT MAX(trade_date) FROM factor_input_daily)
                        WHERE sb.instrument_type = 'stock'
                          AND r.code NOT LIKE 'bj.%%'
                          AND r.code NOT LIKE 'sh.688%%'
                          AND r.code NOT LIKE 'sz.300%%'
                          AND r.code NOT LIKE 'sz.301%%'
                          AND COALESCE(r.name, sb.name) NOT LIKE '*ST%%'
                          AND COALESCE(r.name, sb.name) NOT LIKE 'ST%%'
                          AND COALESCE(r.name, sb.name) NOT LIKE '退市%%'
                          AND r.latest_price > 0
                          AND r.pct_chg >= 3
                          AND r.amount >= 100000000
                          AND dk.high > 0
                          AND dk.close > 0
                          AND ((dk.high - dk.close) / dk.high * 100) >= 4
                        ORDER BY r.pct_chg DESC, r.amount DESC
                        LIMIT %s
                        """,
                        (latest_kline_date, max(final_limit * 20, 120)),
                    )
                    reversal_rows = cursor.fetchall() or []

                limit_codes = list(dict.fromkeys(str(row.get("code")) for row in limit_rows if row.get("code")))
                limit_names_by_code = {
                    str(row.get("code")): row.get("name")
                    for row in limit_rows
                    if row.get("code")
                }
                intraday_trade_date = max(
                    (row.get("trade_date") for row in limit_rows if row.get("trade_date")),
                    default=None,
                )
                history_codes = list(
                    dict.fromkeys(
                        [*limit_codes, *[str(row.get("code")) for row in reversal_rows if row.get("code")]]
                    )
                )

                open_board_rows: list[dict[str, Any]] = []
                if limit_codes and intraday_trade_date:
                    placeholders = self._placeholders(limit_codes)
                    cursor.execute(
                        f"""
                        SELECT code, quote_minute, latest_price, pre_close
                        FROM stock_realtime_intraday FORCE INDEX (idx_realtime_intraday_code_time)
                        WHERE code IN ({placeholders})
                          AND trade_date = %s
                          AND quote_minute >= TIMESTAMP(%s, '09:25:00')
                          AND quote_minute < TIMESTAMP(%s, '15:06:00')
                          AND latest_price IS NOT NULL
                          AND pre_close IS NOT NULL
                        ORDER BY code, quote_minute
                        """,
                        [
                            *limit_codes,
                            intraday_trade_date,
                            intraday_trade_date,
                            intraday_trade_date,
                        ],
                    )
                    open_board_rows = self._summarize_open_board_rows(
                        cursor.fetchall() or [],
                        trade_date=intraday_trade_date,
                        names_by_code=limit_names_by_code,
                    )

                history_by_code: dict[str, list[dict[str, Any]]] = {}
                if history_codes:
                    placeholders = self._placeholders(history_codes)
                    cursor.execute(
                        f"""
                        SELECT code, trade_date, close
                        FROM daily_kline FORCE INDEX (uniq_code_date)
                        WHERE code IN ({placeholders})
                          AND trade_date <= %s
                          AND trade_date >= DATE_SUB(%s, INTERVAL 90 DAY)
                        ORDER BY code, trade_date DESC
                        """,
                        [*history_codes, latest_kline_date, latest_kline_date],
                    )
                    for row in cursor.fetchall() or []:
                        values = history_by_code.setdefault(str(row["code"]), [])
                        if len(values) < 9:
                            values.append(row)
                    for values in history_by_code.values():
                        values.reverse()

        return {
            "limit_rows": limit_rows,
            "theme_rows": theme_rows,
            "hot_limit_rows": hot_limit_rows,
            "latest_kline_date": latest_kline_date,
            "reversal_rows": reversal_rows,
            "open_board_rows": open_board_rows,
            "history_by_code": history_by_code,
        }

    def load_market_overview_inputs(self) -> dict[str, Any]:
        # Rows are upserted by code. A partial publication can leave older
        # batches on the same date, and portfolio ETFs share the table.
        stock_rows = """
            FROM stock_realtime_snapshot r
            INNER JOIN stock_instrument_lifecycle l
              ON l.code = r.code
             AND l.instrument_type = 'stock'
             AND l.listing_date < r.trade_date
             AND (l.delisting_date IS NULL OR l.delisting_date >= r.trade_date)
        """
        visible_stock = """
            r.quote_time <= r.received_at
            AND r.received_at <= NOW(6) AND r.updated_at <= NOW(6)
            AND DATE(r.quote_time) = r.trade_date
            AND (r.code LIKE 'sh.%%' OR r.code LIKE 'sz.%%' OR r.code LIKE 'bj.%%')
        """
        st_name_sql = "(COALESCE(r.name, sb.name, l.name) LIKE '*ST%' OR COALESCE(r.name, sb.name, l.name) LIKE 'ST%' OR COALESCE(r.name, sb.name, l.name) LIKE '退市%')"
        limit_rate_sql = f"""
            CASE
                WHEN sb.code LIKE 'bj.%%' THEN 0.30
                WHEN sb.code LIKE 'sz.300%%' OR sb.code LIKE 'sz.301%%' OR sb.code LIKE 'sh.688%%' THEN 0.20
                WHEN {st_name_sql} THEN 0.05
                ELSE 0.10
            END
        """
        with self._connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    f"""
                    WITH stock_batch AS (
                        SELECT r.trade_date, r.batch_id
                        {stock_rows}
                        WHERE LEFT(r.batch_id, 18) = 'realtime_snapshot_'
                          AND r.trade_date <= DATE(NOW(6))
                          AND {visible_stock}
                        ORDER BY r.trade_date DESC, r.received_at DESC, r.batch_id DESC
                        LIMIT 1
                    )
                    SELECT
                        COUNT(*) AS total,
                        (SELECT batch_id FROM stock_batch) AS snapshot_batch_id,
                        (
                            SELECT COUNT(*)
                            FROM stock_instrument_lifecycle expected
                            WHERE expected.instrument_type = 'stock'
                              AND expected.listing_date < (SELECT trade_date FROM stock_batch)
                              AND (
                                  expected.delisting_date IS NULL
                                  OR expected.delisting_date >= (SELECT trade_date FROM stock_batch)
                              )
                        ) AS expected_total,
                        COUNT(CASE WHEN r.is_stale = 0 AND r.latest_price > 0
                                    AND r.trade_date = DATE(NOW(6))
                                    AND r.quote_time >= DATE_SUB(NOW(6), INTERVAL 180 SECOND)
                                    AND (TIME(NOW(6)) BETWEEN '09:15:00' AND '11:30:00'
                                         OR TIME(NOW(6)) BETWEEN '13:00:00' AND '15:00:00')
                                   THEN 1 END) AS fresh_count,
                        COUNT(DISTINCT r.batch_id) AS snapshot_batch_count,
                        SUM(r.pct_chg > 0) AS up_count,
                        SUM(r.pct_chg < 0) AS down_count,
                        SUM(r.pct_chg = 0) AS flat_count,
                        SUM(CASE WHEN r.pre_close > 0 AND r.latest_price > 0 AND r.latest_price >= ROUND(r.pre_close * (1 + ({limit_rate_sql})), 2) THEN 1 ELSE 0 END) AS limit_up_count,
                        SUM(CASE WHEN r.pre_close > 0 AND r.latest_price > 0 AND r.latest_price <= ROUND(r.pre_close * (1 - ({limit_rate_sql})), 2) THEN 1 ELSE 0 END) AS limit_down_count,
                        SUM(CASE WHEN {st_name_sql} AND NOT (r.code LIKE 'bj.%%' OR r.code LIKE 'sz.300%%' OR r.code LIKE 'sz.301%%' OR r.code LIKE 'sh.688%%') AND r.pre_close > 0 AND r.latest_price > 0 AND r.latest_price >= ROUND(r.pre_close * (1 + ({limit_rate_sql})), 2) THEN 1 ELSE 0 END) AS st_limit_up_count,
                        SUM(CASE WHEN {st_name_sql} AND NOT (r.code LIKE 'bj.%%' OR r.code LIKE 'sz.300%%' OR r.code LIKE 'sz.301%%' OR r.code LIKE 'sh.688%%') AND r.pre_close > 0 AND r.latest_price > 0 AND r.latest_price <= ROUND(r.pre_close * (1 - ({limit_rate_sql})), 2) THEN 1 ELSE 0 END) AS st_limit_down_count,
                        SUM(CASE WHEN (r.code LIKE 'sz.300%%' OR r.code LIKE 'sz.301%%' OR r.code LIKE 'sh.688%%') AND r.pre_close > 0 AND r.latest_price > 0 AND r.latest_price >= ROUND(r.pre_close * (1 + ({limit_rate_sql})), 2) THEN 1 ELSE 0 END) AS board20_limit_up_count,
                        SUM(CASE WHEN (r.code LIKE 'sz.300%%' OR r.code LIKE 'sz.301%%' OR r.code LIKE 'sh.688%%') AND r.pre_close > 0 AND r.latest_price > 0 AND r.latest_price <= ROUND(r.pre_close * (1 - ({limit_rate_sql})), 2) THEN 1 ELSE 0 END) AS board20_limit_down_count,
                        SUM(CASE WHEN r.code LIKE 'bj.%%' AND r.pre_close > 0 AND r.latest_price > 0 AND r.latest_price >= ROUND(r.pre_close * (1 + ({limit_rate_sql})), 2) THEN 1 ELSE 0 END) AS board30_limit_up_count,
                        SUM(CASE WHEN r.code LIKE 'bj.%%' AND r.pre_close > 0 AND r.latest_price > 0 AND r.latest_price <= ROUND(r.pre_close * (1 - ({limit_rate_sql})), 2) THEN 1 ELSE 0 END) AS board30_limit_down_count,
                        SUM(CASE WHEN NOT {st_name_sql} AND NOT (r.code LIKE 'bj.%%') AND NOT (r.code LIKE 'sz.300%%' OR r.code LIKE 'sz.301%%' OR r.code LIKE 'sh.688%%') AND r.pre_close > 0 AND r.latest_price > 0 AND r.latest_price >= ROUND(r.pre_close * (1 + ({limit_rate_sql})), 2) THEN 1 ELSE 0 END) AS board10_limit_up_count,
                        SUM(CASE WHEN NOT {st_name_sql} AND NOT (r.code LIKE 'bj.%%') AND NOT (r.code LIKE 'sz.300%%' OR r.code LIKE 'sz.301%%' OR r.code LIKE 'sh.688%%') AND r.pre_close > 0 AND r.latest_price > 0 AND r.latest_price <= ROUND(r.pre_close * (1 - ({limit_rate_sql})), 2) THEN 1 ELSE 0 END) AS board10_limit_down_count,
                        SUM(r.pct_chg >= 5) AS strong_up_count,
                        SUM(r.pct_chg <= -5) AS strong_down_count,
                        AVG(r.pct_chg) AS avg_pct_chg,
                        SUM(r.amount * r.pct_chg) / NULLIF(SUM(r.amount), 0) AS amount_weighted_pct_chg,
                        SUM(CASE WHEN r.pct_chg > 0 THEN r.amount ELSE 0 END) AS up_amount,
                        SUM(CASE WHEN r.pct_chg < 0 THEN r.amount ELSE 0 END) AS down_amount,
                        SUM(r.amount) AS total_amount,
                        MIN(r.quote_time) AS earliest_quote_time,
                        MAX(r.quote_time) AS latest_quote_time,
                        MAX(r.received_at) AS latest_received_at,
                        (SELECT trade_date FROM stock_batch) AS trade_date
                    {stock_rows}
                    INNER JOIN stock_batch b ON b.trade_date = r.trade_date AND b.batch_id = r.batch_id
                    LEFT JOIN stock_basic sb ON r.code = sb.code
                    WHERE r.pct_chg IS NOT NULL
                      AND {visible_stock}
                    """
                )
                breadth = cursor.fetchone() or {}
                current_trade_date = breadth.get("trade_date")
                batch_id = breadth.pop("snapshot_batch_id", None)

                sector_columns = """
                    sector_type, sector_name, pct_chg, inflow_amount,
                    outflow_amount, net_amount, company_count, leading_stock,
                    leading_stock_pct_chg, leading_stock_price, quote_time, source_unit
                """
                cursor.execute(
                    f"""
                    SELECT {sector_columns}
                    FROM market_sector_fund_flow_snapshot
                    WHERE net_amount IS NOT NULL
                      AND trade_date = (SELECT MAX(trade_date) FROM market_sector_fund_flow_snapshot)
                      AND quote_time >= DATE_SUB(
                          (SELECT MAX(quote_time) FROM market_sector_fund_flow_snapshot),
                          INTERVAL 20 MINUTE
                      )
                    ORDER BY net_amount DESC, pct_chg DESC
                    LIMIT 8
                    """
                )
                fund_strong_rows = cursor.fetchall() or []
                cursor.execute(
                    f"""
                    SELECT {sector_columns}
                    FROM market_sector_fund_flow_snapshot
                    WHERE net_amount IS NOT NULL
                      AND trade_date = (SELECT MAX(trade_date) FROM market_sector_fund_flow_snapshot)
                      AND quote_time >= DATE_SUB(
                          (SELECT MAX(quote_time) FROM market_sector_fund_flow_snapshot),
                          INTERVAL 20 MINUTE
                      )
                    ORDER BY net_amount ASC, pct_chg ASC
                    LIMIT 8
                    """
                )
                fund_weak_rows = cursor.fetchall() or []
                cursor.execute(
                    """
                    SELECT MAX(quote_time) AS latest_fund_flow_time, COUNT(*) AS fund_flow_rows
                    FROM market_sector_fund_flow_snapshot
                    WHERE trade_date = (SELECT MAX(trade_date) FROM market_sector_fund_flow_snapshot)
                      AND quote_time >= DATE_SUB(
                          (SELECT MAX(quote_time) FROM market_sector_fund_flow_snapshot),
                          INTERVAL 20 MINUTE
                      )
                    """
                )
                fund_flow_meta = cursor.fetchone() or {}

                industry_columns = """
                    sb.industry,
                    COUNT(*) AS stock_count,
                    AVG(r.pct_chg) AS avg_pct_chg,
                    SUM(r.amount * r.pct_chg) / NULLIF(SUM(r.amount), 0) AS amount_weighted_pct_chg,
                    SUM(r.pct_chg > 0) AS up_count,
                    SUM(r.pct_chg < 0) AS down_count,
                    SUM(CASE WHEN r.pct_chg > 0 THEN r.amount ELSE 0 END) AS up_amount,
                    SUM(CASE WHEN r.pct_chg < 0 THEN r.amount ELSE 0 END) AS down_amount,
                    SUM(r.amount) AS amount
                """
                industry_from = f"""
                    {stock_rows}
                    INNER JOIN stock_basic sb ON r.code = sb.code
                    WHERE sb.instrument_type = 'stock'
                      AND r.trade_date = %s AND r.batch_id = %s
                      AND {visible_stock}
                      AND r.pct_chg IS NOT NULL
                      AND sb.industry IS NOT NULL
                      AND sb.industry <> ''
                    GROUP BY sb.industry
                    HAVING stock_count >= 5
                """
                # The two rankings share the same market aggregation. MySQL
                # materializes this grouped CTE once, rather than rescanning
                # every stock separately for the strongest and weakest list.
                cursor.execute(
                    f"""
                    WITH industry_strength AS (
                        SELECT {industry_columns} {industry_from}
                    ), ranked_industries AS (
                        (SELECT 'strong' AS ranking_side, industry_strength.*
                         FROM industry_strength
                         ORDER BY amount_weighted_pct_chg DESC, avg_pct_chg DESC LIMIT 8)
                        UNION ALL
                        (SELECT 'weak' AS ranking_side, industry_strength.*
                         FROM industry_strength
                         ORDER BY amount_weighted_pct_chg ASC, avg_pct_chg ASC LIMIT 8)
                    )
                    SELECT * FROM ranked_industries
                    ORDER BY ranking_side,
                        CASE WHEN ranking_side='strong' THEN amount_weighted_pct_chg END DESC,
                        CASE WHEN ranking_side='strong' THEN avg_pct_chg END DESC,
                        CASE WHEN ranking_side='weak' THEN amount_weighted_pct_chg END ASC,
                        CASE WHEN ranking_side='weak' THEN avg_pct_chg END ASC
                    """,
                    (current_trade_date, batch_id),
                )
                strong_rows, weak_rows = [], []
                for row in cursor.fetchall() or []:
                    ranking_side = row.pop("ranking_side")
                    (strong_rows if ranking_side == "strong" else weak_rows).append(row)

                cursor.execute(
                    """
                    SELECT trade_date, AVG(market_strength) AS market_strength
                    FROM market_context_daily
                    WHERE market_strength IS NOT NULL
                      AND index_code IN ('000300.SH', '000905.SH', '000852.SH')
                      AND trade_date < %s
                    GROUP BY trade_date
                    ORDER BY trade_date DESC
                    LIMIT 1
                    """,
                    (current_trade_date,),
                )
                previous_strength_row = cursor.fetchone() or {}

        return {
            "breadth": breadth,
            "fund_strong_rows": fund_strong_rows,
            "fund_weak_rows": fund_weak_rows,
            "fund_flow_meta": fund_flow_meta,
            "strong_rows": strong_rows,
            "weak_rows": weak_rows,
            "previous_strength": {
                "trade_date": str(previous_strength_row.get("trade_date")) if previous_strength_row.get("trade_date") else None,
                "market_strength": round(float(previous_strength_row.get("market_strength")), 2)
                if previous_strength_row.get("market_strength") is not None
                else None,
            },
        }

    def load_hot_theme_inputs(self) -> dict[str, list[dict[str, Any]]]:
        with self._connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT
                        id, payload_version, trade_date, sector_type, sector_name,
                        as_of_datetime, sector_score, weighted_impact_score,
                        news_count, source_count, stock_count, positive_news_count,
                        negative_news_count, top_stocks_json, top_news_json
                    FROM sector_opinion_daily
                    WHERE as_of_datetime = (SELECT MAX(as_of_datetime) FROM sector_opinion_daily)
                      AND sector_type = 'theme'
                    ORDER BY sector_score DESC, weighted_impact_score DESC
                    LIMIT 30
                    """
                )
                opinion_rows = cursor.fetchall() or []
                cursor.execute(
                    """
                    SELECT sector_type, sector_name, pct_chg, net_amount,
                           company_count, leading_stock, leading_stock_pct_chg, quote_time
                    FROM market_sector_fund_flow_snapshot
                    WHERE sector_type = 'concept'
                      AND net_amount IS NOT NULL
                      AND trade_date = (SELECT MAX(trade_date) FROM market_sector_fund_flow_snapshot)
                      AND quote_time >= DATE_SUB((SELECT MAX(quote_time) FROM market_sector_fund_flow_snapshot), INTERVAL 20 MINUTE)
                    ORDER BY net_amount DESC, pct_chg DESC
                    LIMIT 40
                    """
                )
                fund_rows = cursor.fetchall() or []
                cursor.execute(
                    """
                    SELECT concept_name, concept_code, summary_date, quote_time,
                           driver_event, leading_stock, member_count, ths_score
                    FROM ths_concept_hot_snapshot
                    WHERE quote_time >= DATE_SUB((SELECT MAX(quote_time) FROM ths_concept_hot_snapshot), INTERVAL 120 MINUTE)
                    ORDER BY ths_score DESC, summary_date DESC
                    LIMIT 40
                    """
                )
                ths_rows = cursor.fetchall() or []
        return {
            "opinion_rows": opinion_rows,
            "fund_rows": fund_rows,
            "ths_rows": ths_rows,
        }
