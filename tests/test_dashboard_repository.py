from __future__ import annotations

import inspect
import sqlite3
import unittest
from contextlib import closing, contextmanager
from typing import Any
from unittest.mock import patch

from app.api.routes import dashboard
from app.dashboard.repository import DashboardRepository


class ScriptedCursor:
    def __init__(self, executions: list[tuple[str, Any]]) -> None:
        self.executions = executions
        self._rows: list[dict[str, Any]] = []
        self._row: dict[str, Any] = {}

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, sql: str, params=None) -> None:
        normalized = " ".join(sql.split())
        self.executions.append((normalized, params))
        self._rows = []
        self._row = {}
        if "WITH stock_batch AS" in normalized:
            self._row = {"trade_date": "2026-07-16", "snapshot_batch_id": "realtime_snapshot_new"}
        elif "r.latest_price >= ROUND" in normalized:
            self._rows = [
                {"code": "sh.600000", "name": "浦发银行", "trade_date": "2026-07-16"},
                {"code": "sz.000001", "name": "平安银行", "trade_date": "2026-07-16"},
            ]
        elif "FROM sector_opinion_daily" in normalized:
            self._rows = []
        elif "r.latest_price < ROUND" in normalized:
            self._rows = []
        elif "SELECT k.trade_date AS latest_trade_date FROM daily_kline k" in normalized:
            self._row = {"latest_trade_date": "2026-07-15"}
        elif "MAX(quote_time) AS latest_fund_flow_time" in normalized:
            self._row = {"latest_fund_flow_time": None, "fund_flow_rows": 0}
        elif "FROM market_context_daily" in normalized:
            self._row = {"trade_date": "2026-07-15", "market_strength": 50.0}
        elif "FROM market_sector_fund_flow_snapshot" in normalized:
            self._rows = []
        elif "GROUP BY sb.industry" in normalized:
            self._rows = []
        elif "FROM ths_concept_hot_snapshot" in normalized:
            self._rows = []
        elif "INNER JOIN daily_kline dk" in normalized:
            self._rows = [{"code": "sh.600000", "name": "浦发银行"}]
        elif "FROM stock_realtime_intraday FORCE INDEX" in normalized:
            self._rows = [
                {
                    "code": "sh.600000",
                    "quote_minute": "2026-07-16 09:31:00",
                    "latest_price": 11.0,
                    "pre_close": 10.0,
                },
                {
                    "code": "sh.600000",
                    "quote_minute": "2026-07-16 10:02:00",
                    "latest_price": 10.8,
                    "pre_close": 10.0,
                },
            ]
        elif "FROM daily_kline FORCE INDEX (uniq_code_date)" in normalized:
            self._rows = [
                {"code": "sh.600000", "trade_date": "2026-07-15", "close": 9.9},
                {"code": "sh.600000", "trade_date": "2026-07-14", "close": 9.0},
                {"code": "sz.000001", "trade_date": "2026-07-15", "close": 11.0},
            ]
        else:
            raise AssertionError(f"unexpected SQL: {normalized}")

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return dict(self._row)


class ScriptedConnection:
    def __init__(self, executions: list[tuple[str, Any]]) -> None:
        self.executions = executions

    def cursor(self):
        return ScriptedCursor(self.executions)


class ScriptedConnectionFactory:
    def __init__(self) -> None:
        self.executions: list[tuple[str, Any]] = []

    @contextmanager
    def __call__(self, **_kwargs):
        yield ScriptedConnection(self.executions)


class StubDashboardRepository:
    def __init__(self) -> None:
        self.calls: list[int] = []

    def load_emotion_board_inputs(self, limit: int):
        self.calls.append(limit)
        return {
            "limit_rows": [
                {
                    "code": "sh.600000",
                    "name": "浦发银行",
                    "industry": "银行",
                    "latest_price": 11.0,
                    "pct_chg": 10.0,
                    "realtime_amount": 100_000_000,
                }
            ],
            "theme_rows": [],
            "hot_limit_rows": [],
            "latest_kline_date": "2026-07-15",
            "reversal_rows": [],
            "open_board_rows": [
                {
                    "code": "sh.600000",
                    "trade_date": "2026-07-15",
                    "open_board_count": 1,
                    "first_limit_time": "2026-07-15 09:31:00",
                    "last_open_time": "2026-07-15 10:02:00",
                }
            ],
            "history_by_code": {
                "sh.600000": [
                    {"trade_date": "2026-07-14", "close": 9.0},
                    {"trade_date": "2026-07-15", "close": 9.9},
                ]
            },
        }


class DashboardRepositoryTests(unittest.TestCase):
    def test_compact_dashboard_preserves_single_market_mainline_summary(self):
        payload = {
            "market_timing": {
                "scenario_forecast": {
                    "model_id": "market_scenario_forecast_v1",
                    "market_mainline": {
                        "status": "present",
                        "label": "当前市场主线：银行",
                        "selection_policy": "single_primary_or_none",
                        "branch_policy": "maximum_two_deduplicated_branches",
                        "qualification_note": "完整门槛",
                        "strength_qualified_count": 2,
                        "fully_qualified_count": 1,
                        "deduplicated_qualified_count": 1,
                        "branch_count": 1,
                        "price_strengthening_count": 4,
                        "deduplicated_price_strengthening_count": 3,
                        "price_strengthening_names": ["银行", "白酒"],
                        "startup_candidate_count": 1,
                        "startup_candidate_names": ["医药"],
                        "sector": {
                            "sector_type": "industry",
                            "sector_name": "银行",
                            "role": "primary",
                            "role_label": "主线确认",
                            "hierarchy_group": "finance",
                            "leadership_state": "core",
                            "state_label": "核心",
                            "cycle_state": "main_up",
                            "cycle_label": "主升阶段",
                            "leadership_score": 78.0,
                            "confidence": 0.9,
                        },
                        "branches": [
                            {
                                "sector_type": "theme",
                                "sector_name": "医药",
                                "role": "branch",
                                "role_label": "强支线",
                                "hierarchy_group": "medical",
                                "leadership_state": "confirmed",
                                "state_label": "强度达标",
                                "cycle_state": "first_impulse",
                                "cycle_label": "多周期转强",
                                "leadership_score": 70.0,
                                "confidence": 0.9,
                            }
                        ],
                    },
                    "leadership": [],
                    "forecasts": [],
                }
            }
        }

        result = dashboard._compact_dashboard_payload(payload)
        mainline = result["market_timing"]["scenario_forecast"]["market_mainline"]

        self.assertEqual(mainline["status"], "present")
        self.assertEqual(mainline["sector"]["sector_name"], "银行")
        self.assertEqual(mainline["price_strengthening_count"], 4)
        self.assertEqual(mainline["branches"][0]["sector_name"], "医药")

    def test_dashboard_cache_warmer_builds_compact_shared_payload(self):
        with patch('app.display_cache.service.refresh', return_value={'payload': {'latest_trade_date': '2026-07-21'}}) as refresh:
            result = dashboard.warm_dashboard_compact_cache(8)
        refresh.assert_called_once_with('dashboard')
        self.assertEqual(result['status'], 'success')
        self.assertEqual(result['cache_key'], 'display:v1:dashboard')

    def test_dashboard_cache_warmer_rejects_invalid_limit(self):
        with self.assertRaises(ValueError):
            dashboard.warm_dashboard_compact_cache(21)

    def test_compact_dashboard_uses_stale_while_refresh_cache(self):
        self.assertGreater(
            dashboard._DASHBOARD_CACHE_STORAGE_SECONDS,
            dashboard._DASHBOARD_CACHE_FRESH_SECONDS,
        )
        source = inspect.getsource(dashboard.dashboard_summary)
        self.assertIn("_start_dashboard_refresh", source)
        self.assertIn("with lock", source)

    def test_emotion_inputs_use_fixed_seven_queries_with_batch_history(self):
        factory = ScriptedConnectionFactory()
        repository = DashboardRepository(connection_factory=factory)

        result = repository.load_emotion_board_inputs(limit=10)

        self.assertEqual(len(factory.executions), 7)
        self.assertEqual(len(result["limit_rows"]), 2)
        self.assertEqual(len(result["reversal_rows"]), 1)
        complete_date_sql = factory.executions[3][0]
        # Keep the completeness contract while preventing a per-stock historical scan.
        self.assertIn("FROM daily_kline k FORCE INDEX (idx_trade_date)", complete_date_sql)
        self.assertIn("STRAIGHT_JOIN stock_basic complete_sb", complete_date_sql)
        self.assertIn("COALESCE(complete_sb.is_delisted, 0) = 0", complete_date_sql)
        self.assertIn("INTERVAL 45 DAY", complete_date_sql)
        self.assertIn("HAVING COUNT(DISTINCT k.code)", complete_date_sql)
        self.assertIn("SELECT COUNT(*) * 0.95", complete_date_sql)
        self.assertEqual(len(result["history_by_code"]["sh.600000"]), 2)
        self.assertEqual(result["open_board_rows"][0]["open_board_count"], 1)
        self.assertNotIn("LAG(is_sealed)", factory.executions[-2][0])
        self.assertIn(
            "SELECT code, quote_minute, latest_price, pre_close",
            factory.executions[-2][0],
        )
        self.assertNotIn("SELECT code, trade_date", factory.executions[-2][0])
        self.assertIn("ORDER BY code, quote_minute", factory.executions[-2][0])
        self.assertIn("FORCE INDEX (idx_realtime_intraday_code_time)", factory.executions[-2][0])
        self.assertIn("quote_minute >= TIMESTAMP(%s, '09:25:00')", factory.executions[-2][0])
        self.assertIn("quote_minute < TIMESTAMP(%s, '15:06:00')", factory.executions[-2][0])
        self.assertEqual(
            factory.executions[-2][1][-3:],
            ["2026-07-16", "2026-07-16", "2026-07-16"],
        )
        self.assertNotIn("ROW_NUMBER() OVER", factory.executions[-1][0])
        self.assertIn("FORCE INDEX (uniq_code_date)", factory.executions[-1][0])
        self.assertEqual(result["open_board_rows"][0]["first_limit_time"], "2026-07-16 09:31:00")
        self.assertEqual(result["open_board_rows"][0]["last_open_time"], "2026-07-16 10:02:00")
        self.assertEqual(result["open_board_rows"][0]["trade_date"], "2026-07-16")

    def test_open_board_summary_uses_snapshot_name_for_st_limit_rate(self):
        rows = [
            {
                "code": "sh.600001",
                "quote_minute": "2026-07-16 09:31:00",
                "latest_price": 10.5,
                "pre_close": 10.0,
            },
            {
                "code": "sh.600001",
                "quote_minute": "2026-07-16 10:02:00",
                "latest_price": 10.4,
                "pre_close": 10.0,
            },
        ]

        result = DashboardRepository._summarize_open_board_rows(
            rows,
            trade_date="2026-07-16",
            names_by_code={"sh.600001": "ST示例"},
        )

        self.assertEqual(result[0]["open_board_count"], 1)
        self.assertEqual(result[0]["trade_date"], "2026-07-16")

    def test_emotion_board_calls_repository_once_without_per_stock_sql(self):
        repository = StubDashboardRepository()

        with patch.object(dashboard, "_DASHBOARD_REPOSITORY", repository):
            payload = dashboard._dashboard_emotion_board(limit=10)

        self.assertEqual(repository.calls, [10])
        self.assertEqual(len(payload["limit_up_pool"]), 1)
        self.assertEqual(payload["limit_up_pool"][0]["code"], "sh.600000")
        self.assertEqual(payload["limit_up_pool"][0]["open_board_count"], 1)
        self.assertEqual(payload["limit_up_pool"][0]["open_board_label"], "开板1次")
        source = inspect.getsource(dashboard._dashboard_emotion_board)
        self.assertNotIn("cursor", source)
        self.assertNotIn("mysql_conn", source)

    def test_market_overview_and_hot_themes_have_fixed_repository_queries(self):
        overview_factory = ScriptedConnectionFactory()
        overview_repository = DashboardRepository(connection_factory=overview_factory)

        overview = overview_repository.load_market_overview_inputs()

        self.assertEqual(len(overview_factory.executions), 6)
        self.assertEqual(overview["previous_strength"]["market_strength"], 50.0)
        breadth_sql = overview_factory.executions[0][0]
        self.assertIn("INNER JOIN stock_instrument_lifecycle l", breadth_sql)
        self.assertIn("l.listing_date < r.trade_date", breadth_sql)
        self.assertNotIn("MAX(trade_date) FROM stock_realtime_snapshot", breadth_sql)
        self.assertIn("COUNT(DISTINCT r.batch_id) AS snapshot_batch_count", breadth_sql)
        self.assertNotIn("snapshot_batch_id", overview["breadth"])
        industry_sql, industry_args = overview_factory.executions[4]
        self.assertIn("r.trade_date = %s AND r.batch_id = %s", industry_sql)
        self.assertIn("INNER JOIN stock_instrument_lifecycle l", industry_sql)
        self.assertEqual(industry_args, ("2026-07-16", "realtime_snapshot_new"))
        previous_sql, previous_args = overview_factory.executions[5]
        self.assertIn("trade_date < %s", previous_sql)
        self.assertEqual(previous_args, ("2026-07-16",))

        class RankedCursor(ScriptedCursor):
            def execute(self, sql, params=None):
                super().execute(sql, params)
                if "WITH industry_strength" in sql:
                    self._rows = [
                        {"ranking_side": "strong", "industry": "银行", "amount": 20},
                        {"ranking_side": "weak", "industry": "煤炭", "amount": 10},
                    ]

        with patch.object(ScriptedConnection, "cursor", lambda connection: RankedCursor(connection.executions)):
            split = overview_repository.load_market_overview_inputs()
        self.assertEqual(split["strong_rows"], [{"industry": "银行", "amount": 20}])
        self.assertEqual(split["weak_rows"], [{"industry": "煤炭", "amount": 10}])

        themes_factory = ScriptedConnectionFactory()
        themes_repository = DashboardRepository(connection_factory=themes_factory)

        themes = themes_repository.load_hot_theme_inputs()

        self.assertEqual(len(themes_factory.executions), 3)
        self.assertEqual(themes, {"opinion_rows": [], "fund_rows": [], "ths_rows": []})

    def test_market_breadth_uses_one_stock_batch_and_read_time_not_ingestion_freshness(self):
        factory = ScriptedConnectionFactory()
        DashboardRepository(connection_factory=factory).load_market_overview_inputs()
        # Execute the actual aggregate; translate only MySQL clock/substring syntax.
        sql = factory.executions[0][0].replace("LEFT(r.batch_id, 18)", "substr(r.batch_id, 1, 18)")
        sql = sql.replace("DATE_SUB(NOW(6), INTERVAL 180 SECOND)", "datetime(:clock, '-180 seconds')")
        sql = sql.replace("NOW(6)", ":clock")
        with closing(sqlite3.connect(":memory:")) as db:
            db.row_factory = sqlite3.Row
            db.executescript("""
                CREATE TABLE stock_realtime_snapshot (
                    code TEXT PRIMARY KEY, batch_id TEXT, trade_date TEXT, quote_time TEXT,
                    received_at TEXT, updated_at TEXT, latest_price REAL, is_stale INTEGER,
                    name TEXT, pct_chg REAL DEFAULT 1, amount REAL, pre_close REAL
                );
                CREATE TABLE stock_instrument_lifecycle (
                    code TEXT PRIMARY KEY, instrument_type TEXT, listing_date TEXT, delisting_date TEXT, name TEXT
                );
                CREATE TABLE stock_basic (code TEXT PRIMARY KEY, name TEXT);
            """)

            def breadth(clock):
                return dict(db.execute(sql, {"clock": clock}).fetchone())

            def publish(code, batch, quote, received, price=10, stale=0, kind="stock"):
                db.execute("INSERT INTO stock_instrument_lifecycle VALUES (?, ?, '2020-01-01', NULL, NULL)",
                           (code, kind))
                db.execute("""INSERT INTO stock_realtime_snapshot
                            (code, batch_id, trade_date, quote_time, received_at, updated_at, latest_price, is_stale)
                            VALUES (?,?,?,?,?,?,?,?)""",
                           (code, batch, quote[:10], quote, received, received, price, stale))

            now = "2026-07-16 11:00:00"
            latest = "realtime_snapshot_new"
            publish("sh.etf", "portfolio_etf", now, now, kind="etf")
            self.assertIsNone(breadth(now)["trade_date"])
            publish("sh.old", "realtime_snapshot_old", "2026-07-16 10:59:30", "2026-07-16 10:59:40")
            publish("sh.a", latest, "2026-07-16 10:57:00", now)
            publish("sh.b", latest, "2026-07-16 10:56:59", now)
            publish("sh.c", latest, now, now, price=0)
            publish("sh.d", latest, now, now, stale=1)
            publish("sh.e", latest, now, "2026-07-16 10:59:59")
            publish("sh.f", "realtime_snapshot_future", now, "2026-07-16 11:01:00")
            current = breadth(now)
            self.assertEqual(current["snapshot_batch_id"], latest)
            self.assertEqual(current["snapshot_batch_count"], 1)
            self.assertEqual(current["total"], 4)
            self.assertEqual(current["expected_total"], 7)
            self.assertEqual(current["fresh_count"], 1)
            self.assertEqual(breadth("2026-07-16 11:00:01")["fresh_count"], 0)

            close = "2026-07-16 15:00:00"
            publish("sh.close", "realtime_snapshot_close", close, close)
            self.assertEqual(breadth(close)["fresh_count"], 1)
            self.assertEqual(breadth("2026-07-16 15:00:01")["fresh_count"], 0)
            tomorrow = "2026-07-17 10:00:00"
            publish("sh.etf2", "realtime_snapshot_etf", tomorrow, tomorrow, kind="etf")
            db.execute("INSERT INTO stock_instrument_lifecycle VALUES ('sh.ipo','stock','2026-07-16',NULL,NULL)")
            prior = breadth(tomorrow)
            self.assertEqual(prior["trade_date"], "2026-07-16")
            self.assertEqual(prior["expected_total"], 8)
            self.assertEqual(prior["total"], 1)
            self.assertEqual(prior["fresh_count"], 0)

    def test_dashboard_route_has_no_direct_sql_connection(self):
        source = inspect.getsource(dashboard)
        self.assertNotIn("mysql_conn", source)
        self.assertNotIn("SELECT ", source)


if __name__ == "__main__":
    unittest.main()
