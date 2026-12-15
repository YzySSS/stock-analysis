from __future__ import annotations

import sqlite3
import sys
import unittest
from contextlib import closing
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch

from app.orchestration import realtime_moneyflow_clock_schema as clocks
from app.stock_selection.sentiment_snapshot import validate_sentiment_snapshot
from app.stock_selection.sentiment_snapshot_materializer import (
    MySQLSentimentSnapshotInputRepository,
    SentimentSnapshotMaterializationService,
)
from app.stock_selection.source_windows import daily_reference_error, quote_window_sql
from scripts import run_realtime_moneyflow_update as flow
from scripts import run_realtime_snapshot_update as spot
from tests.test_ths_moneyflow import writer_owner
from tests.test_selection_repository import FakeCursor, connection_factory
from tests.test_sentiment_snapshot_materializer import input_audit, source_batch


NOW = datetime(2026, 12, 14, 11)
FRIDAY = date(2026, 12, 11)


class IngestionClockTests(unittest.TestCase):
    def test_invalid_and_future_quotes_are_excluded_and_zeroes_preserved(self):
        df = Mock()
        values = [None, "", "bad", "11:02:00", "2026-12-11 11:00:00", "10:56:59", "10:57:00", "10:59:30"]
        df.iterrows.return_value = [
            (i, {"代码": str(600000 + i), "时间戳": value, "最新价": 10, "成交额": 0, "涨跌幅": 0})
            for i, value in enumerate(values)
        ]
        rows = spot.convert_rows(df, NOW)
        self.assertEqual([r.freshness_seconds for r in rows], [181, 180, 30])
        self.assertEqual([r.is_stale for r in rows], [1, 0, 0])
        self.assertEqual((rows[-1].amount, rows[-1].pct_chg), (0, 0))
        with patch.object(spot, "publication") as connect:
            for batch in (rows[:1], [], spot.convert_rows(None, NOW)):
                with self.assertRaisesRegex(ValueError, "previous snapshot retained"):
                    spot.save_rows(batch, "realtime_snapshot_test")
            connect.assert_not_called()

    def test_empty_batch_cannot_advance_success_state(self):
        with patch.dict(sys.modules, {"akshare": Mock()}), patch.object(sys, "argv", ["update", "--force"]), \
             patch.object(spot, "fetch_spot_rows", return_value=None), patch.object(spot, "load_state", return_value={}), \
             patch.object(spot, "TaskRunLogger") as logger, patch.object(spot, "acquire_mysql_advisory_lock"), \
             patch.object(spot, "release_mysql_advisory_lock", return_value=None), patch.object(spot, "save_state"), \
             patch.object(spot, "mark_success") as mark, patch("builtins.print"):
            with self.assertRaisesRegex(ValueError, "empty"):
                spot.main()
            mark.assert_not_called()
            self.assertEqual(logger.return_value.finish.call_args.args[2], "failed")

    @patch("app.data_ingestion.providers.realtime.read_flow_stocks", lambda: {"sh.600000": ("sh", "浦发银行")})
    def test_moneyflow_receipt_is_advanced_on_upsert_without_overwriting_creation(self):
        cursor = FakeCursor()
        source = SimpleNamespace(
            empty=False,
            to_dict=lambda _: [{"股票代码": "600000", "净额": 0, "成交额": 10}],
        )
        with patch.object(flow, "fetch_code_frame", return_value=source), patch.object(flow, "datetime", wraps=datetime) as clock:
            for i in (1, 2):
                clock.now.return_value = NOW + timedelta(seconds=i)
                rows = flow.fetch_rows(NOW)
                flow.save_rows(rows, 1, batch_id=f"mf-{i}", lock_owner=writer_owner(
                    cursor, clock.now.return_value, universe=["sh.600000"]))
                self.assertEqual(rows[0].net_amount, 0)
            with self.assertRaisesRegex(ValueError, "empty"):
                flow.save_rows([], 1, batch_id="bad")
        self.assertEqual(len(cursor.executed_many), 4)
        for index, (sql, payload) in enumerate(cursor.executed_many):
            i = 1 + index // 2
            self.assertEqual(sql.count("%s"), len(payload[0]))
            self.assertEqual(payload[0][-3:], (f"mf-{i}", NOW + timedelta(seconds=i), None))
            self.assertIn("received_at=IF(VALUES(quote_time) >= quote_time", sql)
            self.assertTrue(sql.endswith(", VALUES(received_at), received_at)"))
            self.assertNotIn("created_at=", sql)

    def test_migration_adds_nullable_clocks_and_resumes_without_backfill(self):
        existing = [
            dict(name=name, col_type=kind, is_nullable="YES", default_value=None)
            for name, kind in clocks.COLUMNS.items()
        ]
        cursor = FakeCursor(fetchall_values=[[], existing[:1], existing, existing])
        with patch.object(clocks, "mysql_maintenance_conn", connection_factory(cursor)):
            added = clocks.ensure_realtime_moneyflow_clock_schema()["added"]
            self.assertEqual(added[clocks.TABLES[0]], list(clocks.COLUMNS))
            self.assertEqual(added[clocks.TABLES[1]], list(clocks.COLUMNS)[1:])
            self.assertFalse(any(clocks.ensure_realtime_moneyflow_clock_schema()["added"].values()))
        ddl = [sql for sql, _ in cursor.executed if sql.startswith("ALTER")]
        self.assertEqual(len(ddl), 2)
        for sql in ddl:
            self.assertIn("NULL DEFAULT NULL", sql)
            self.assertIn("ALGORITHM=INPLACE, LOCK=NONE", sql)
        self.assertFalse(any(sql.startswith("UPDATE") for sql, _ in cursor.executed))

    def test_migration_refuses_incompatible_clocks_before_alter(self):
        column = dict(name="received_at", col_type="datetime(6)", is_nullable="YES", default_value=None)
        for conflict in ({"col_type": "timestamp"}, {"is_nullable": "NO"},
                         {"default_value": "CURRENT_TIMESTAMP"}):
            cursor = FakeCursor(fetchall_values=[[{**column, **conflict}]])
            with self.subTest(conflict=conflict), patch.object(
                    clocks, "mysql_maintenance_conn", connection_factory(cursor)):
                with self.assertRaisesRegex(RuntimeError, "incompatible existing column"):
                    clocks.ensure_realtime_moneyflow_clock_schema()
                self.assertFalse(any(sql.startswith("ALTER") for sql, _ in cursor.executed))


class DecisionWindowTests(unittest.TestCase):
    def test_partial_market_batch_cannot_borrow_other_codes_or_stale_rows(self):
        # Execute the shared predicate with just the two MySQL function
        # spellings translated for the in-memory test database.
        sql, params = quote_window_sql(str(NOW))
        sql = sql.replace("%s", "?").replace("LEFT(src.batch_id, 18)", "substr(src.batch_id, 1, 18)")
        sql = sql.replace("DATE_SUB(?, INTERVAL 180 SECOND)", "datetime(?, '-180 seconds')")
        query = "SELECT COUNT(*) FROM stock_realtime_snapshot realtime WHERE " + sql
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("""
                CREATE TABLE stock_realtime_snapshot (
                    code INTEGER PRIMARY KEY, batch_id TEXT, received_at TEXT,
                    quote_time TEXT, trade_date TEXT, updated_at TEXT, latest_price REAL, is_stale INTEGER
                )
            """)

            def publish(batch: str, count: int, seconds: int):
                clock = str(NOW - timedelta(seconds=seconds))
                db.executemany(
                    "INSERT OR REPLACE INTO stock_realtime_snapshot VALUES (?,?,?,?,?,?,10,0)",
                    [(i, batch, clock, clock, str(NOW.date()), clock) for i in range(count)],
                )

            publish("realtime_snapshot_a", 100, 90)
            self.assertEqual(db.execute(query, params).fetchone()[0], 100)
            publish("realtime_snapshot_b", 60, 30)
            self.assertEqual(db.execute(query, params).fetchone()[0], 60)
            db.execute("UPDATE stock_realtime_snapshot SET quote_time='2026-12-14 10:56:59' WHERE code=1")
            db.execute("UPDATE stock_realtime_snapshot SET quote_time='2026-12-14 10:59:55' WHERE code=2")
            db.execute("UPDATE stock_realtime_snapshot SET latest_price=NULL WHERE code=3")
            self.assertEqual(db.execute(query, params).fetchone()[0], 57)
            self.assertEqual(db.execute(query, [str(NOW + timedelta(minutes=5))] * len(params)).fetchone()[0], 0)

    def test_freshness_after_weekend_and_old_news(self):
        audit = input_audit()
        audit.decision_as_of = NOW
        audit.reference_trade_date = FRIDAY
        audit.clock_mode = "intraday"
        sources = [
            source_batch("daily_kline", 1, source_time=datetime(2026, 12, 11, 15)),
            source_batch("stock_realtime_snapshot", 2, source_time=NOW - timedelta(seconds=30),
                         metadata={"source_time_min": NOW - timedelta(seconds=60)}),
        ]
        def metadata():
            return SentimentSnapshotMaterializationService._input_audit_metadata(
                audit=audit, strategy_meta={"capability": {"maximum_data_age_days": 0}}, datasets=sources
            )
        self.assertEqual(metadata()["freshness_seconds"], 60)
        self.assertEqual(metadata()["freshness_status"], "fresh")
        sources.append(source_batch("sector_opinion_daily", 3, source_time=NOW - timedelta(hours=2)))
        self.assertEqual(metadata()["freshness_status"], "stale")

    def test_calendar_requires_complete_interval_open_session_and_exact_reference(self):
        def issue(decision=NOW, reference=FRIDAY, *, missing=0, today=1, expected=None, mode="intraday"):
            cursor = FakeCursor(fetchone_values=[{
                "calendar_days": (decision.date() - reference).days + 1 - missing,
                "expected_date": expected or reference,
                "today_open": today,
            }])
            result = daily_reference_error(cursor, reference, decision, mode)
            self.assertIn("source='tushare.trade_cal'", cursor.executed[0][0])
            self.assertEqual(cursor.executed[0][1][1], decision.date() - timedelta(days=int(decision.hour < 15)))
            return result
        self.assertIsNone(issue())
        self.assertIsNone(issue(datetime(2026, 10, 9, 11), date(2026, 9, 30)))
        self.assertIsNone(issue(NOW.replace(hour=16), NOW.date(), mode="postclose"))
        self.assertIn("incomplete", issue(missing=1))
        self.assertIn("closed", issue(today=0))
        self.assertIn("lunch", issue(NOW.replace(hour=12)))
        self.assertIn("latest completed", issue(NOW.replace(hour=16), expected=NOW.date(), mode="postclose"))

    def test_same_sql_for_audit_and_intersection(self):
        repository = MySQLSentimentSnapshotInputRepository()
        cursor = FakeCursor(fetchone_values=[{"actual_entities": 60}, {"covered_entities": 60}])
        batch = repository._probe_realtime(cursor, decision_as_of=NOW, expected_entities=100)
        count = repository._covered_entity_intersection(
            cursor, expected_entities=100, required_datasets=["stock_realtime_snapshot"],
            reference_trade_date=FRIDAY, decision_as_of=NOW,
        )
        self.assertEqual(batch.coverage_ratio, .6)
        self.assertEqual(count, 60)
        for sql, args in cursor.executed:
            self.assertIn(quote_window_sql(NOW)[0], sql)
            self.assertEqual(sql.count("%s"), len(args))

    def test_coverage_boundary(self):
        for covered, passed in [(9799, False), (9800, True)]:
            result = validate_sentiment_snapshot(
                [], expected_entity_count=10000, covered_entity_count=covered,
                decision_as_of=NOW, source_manifest_ids=[1],
            )
            self.assertEqual(result.passed, passed)
