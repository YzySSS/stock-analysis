from __future__ import annotations

import unittest
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

from app.api.routes import dashboard, system
from app.data_ingestion import intraday_bar_sync as bars
from app.display_cache import service as display
from app.display_cache import events
from app.jobs import durable_tasks as tasks, readiness
from app.read_models import system_panels
from app.shared import db
from app.shared.cache import InMemoryCacheBackend
from app.shared.market_clock import SHANGHAI_TZ
from app.shared.observability import DatabaseMetrics, RequestDatabaseTime, request_database_time
from scripts import benchmark_read_slo as bench


def _connection():
    factory = MagicMock()
    cursor = factory.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
    return factory, cursor


class SystemReadTests(unittest.TestCase):
    def test_projection_publish_does_not_discard_just_warmed_dashboard(self):
        with patch.object(events.BaseTaskRunLogger, "finish"), patch.object(display, "invalidate") as invalidate:
            events.TaskRunLogger().finish("operational_read_models_refresh", "run", "success")
            invalidate.assert_called_once_with("system")

    def test_projection_uses_one_complete_row_and_rejects_corrupt_or_late_panels(self):
        factory, cursor = _connection()
        clock = datetime(2026, 12, 22, 11, 0)
        panels = {key: {"as_of": str(clock)} for key in system_panels.FIELDS}
        with patch.object(system_panels, "mysql_conn", factory):
            published = system_panels.publish_panels(panels, clock)
        sql, params = cursor.execute.call_args.args
        self.assertIn("INSERT INTO operational_status_snapshot", sql)
        self.assertEqual(params[0], published["snapshot_id"])
        row = dict(snapshot_id=params[0], captured_at=params[1], metrics_json=params[2])
        with patch.object(system_panels, "mysql_read_conn", factory), patch.object(system_panels, "datetime") as dt:
            dt.now.return_value = clock.replace(tzinfo=SHANGHAI_TZ)
            cursor.fetchone.return_value = row
            self.assertEqual(system_panels.read_panels()["panel_source"]["mode"], "snapshot")
            for override in (dict(captured_at=clock - timedelta(seconds=331)),
                             dict(captured_at=clock + timedelta(seconds=1)),
                             dict(metrics_json="{"), dict(metrics_json='{"latest":{}}')):
                cursor.fetchone.return_value = {**row, **override}
                self.assertIsNone(system_panels.read_panels())

    def test_compact_cold_read_repopulates_cache_and_uses_correct_revision(self):
        backend = InMemoryCacheBackend()
        ready = {"status": "ready", "database": {"health": "healthy", "database": "db"}}
        with patch.object(display, "get_cache_backend", return_value=backend), \
             patch.object(system, "_latest_task_runs", return_value=[]), \
             patch.object(system, "recent_error_summaries", return_value=[]), \
             patch.object(system, "build_operational_readiness", return_value=ready) as live, \
             patch.object(system, "_build_system_panels") as heavy, \
             patch.object(system, "read_panels", return_value={"panel_source": {"mode": "snapshot"}}):
            first = system.system_status(compact=True)
            self.assertFalse(first["cache"]["hit"])
            self.assertEqual(first["panel_source"]["mode"], "snapshot")
            second = system.system_status(compact=True)
            self.assertTrue(second["cache"]["hit"])
            self.assertEqual(second["health"]["database"], "db")
            self.assertNotIn("cache", display.entry("system-compact")["payload"])
            self.assertIsNone(display.entry("system"))
            self.assertEqual(live.call_count, 1)
            display.invalidate("system")
            self.assertFalse(system.system_status(compact=True)["cache"]["hit"])
            self.assertEqual(live.call_count, 2)
            heavy.assert_not_called()

    def test_factor_sync_window_does_not_mask_overdue_or_incomplete_partitions(self):
        source = readiness._serialize_data_snapshot({
            "daily_kline_latest_complete_trade_date": "2026-12-22",
            "factor_input_latest_trade_date": "2026-12-21",
            "stock_basic_latest_updated_at": "2026-12-22",
        })
        calendar = dict(health="healthy", current_date_is_open=True, current_date="2026-12-22",
                        completed_through_date="2026-12-21", expected_latest_trade_date="2026-12-21")
        pending = readiness._merge_independent_freshness(source, calendar)
        self.assertEqual(pending["health"], "healthy")
        self.assertTrue(pending["factor_input_lags_daily_kline"])
        self.assertEqual(pending["factor_sync_state"], "pending_within_window")
        broken = readiness._merge_factor_partition_coverage(pending, {"expected_rows": 100, "covered_rows": 2})
        self.assertTrue(readiness._data_hard_reasons(broken))
        for override in (dict(health="error"), dict(factor_input_missing_trade_days=1),
                         dict(daily_kline_missing_trade_days=1)):
            self.assertEqual(readiness._merge_independent_freshness(source, {**calendar, **override})["health"],
                             "error")
        future = {**source, "daily_kline_latest_trade_date": "2026-12-23"}
        self.assertEqual(readiness._merge_independent_freshness(future, calendar)["health"], "warning")


class DashboardReadTests(unittest.TestCase):
    def test_cached_market_freshness_is_rechecked_instead_of_renewed(self):
        market = dict(fresh_count=980, total=1000, expected_total=1000,
                      snapshot_batch_count=1, trade_date="2026-12-22",
                      earliest_quote_time="2026-12-22 10:57:00", latest_quote_time="2026-12-22 10:59:00",
                      latest_received_at="2026-12-22 10:59:30", risk_alert={"active": True})
        source = {"market_overview": market}
        now = datetime(2026, 12, 22, 11)
        live = dashboard._dashboard_at_read(source, now=now)["market_overview"]
        self.assertEqual(live["freshness_status"], "fresh")
        stale = dashboard._dashboard_at_read(source, now=now + timedelta(microseconds=1))
        self.assertEqual(stale["market_overview"]["freshness_status"], "stale")
        self.assertFalse(stale["market_overview"]["risk_alert"]["active"])
        self.assertEqual(bench.classify("dashboard_compact", stale, now.replace(tzinfo=SHANGHAI_TZ), 180)[0],
                         "stale")
        lunch = dashboard._dashboard_at_read(source, now=now.replace(hour=12))["market_overview"]
        self.assertEqual(lunch["freshness_status"], "outside_session")
        self.assertEqual(lunch["fresh_count"], 0)
        for override in (dict(snapshot_batch_count=None), dict(fresh_count=979), dict(snapshot_batch_count=2)):
            check = dashboard._dashboard_at_read({"market_overview": {**market, **override}}, now=now)
            self.assertEqual(check["market_overview"]["freshness_status"], "degraded")
        self.assertTrue(market["risk_alert"]["active"])
        self.assertNotIn("freshness_status", market)


class EnrichmentTests(unittest.TestCase):
    def test_partial_windows_are_not_marked_successful(self):
        with patch.object(tasks, "_run_intraday_isolated", return_value={"source_status": "partial"}), \
             self.assertRaisesRegex(RuntimeError, "incomplete selection"):
            tasks.DurableTaskService()._dispatch(
                tasks.SELECTION_INTRADAY_ENRICHMENT_JOB,
                {"code": "sh.600000", "trade_date": "2026-12-22", "through": "2026-12-22 09:35:00", "refresh": False},
                task_id="one", worker_id="two",
            )

    def test_completed_tasks_require_actual_complete_rows_and_keep_retries(self):
        factory, cursor = _connection()
        repo = tasks.DurableTaskRepository(factory)
        service = tasks.DurableTaskService(repository=repo)
        def enqueue():
            return service.enqueue_selection_enrichment("sh.600000", "2026-12-22",
                                                        through="2026-12-22 09:34:09")
        with patch.object(repo, "insert_with_cursor", return_value="new") as insert:
            cursor.fetchone.side_effect = [{"task_id": "original"}, {"covered": 4}]
            result = enqueue()
            self.assertEqual((result["task_id"], result["status"]), ("original", "success"))
            insert.assert_not_called()
            self.assertIn("status='success'", cursor.execute.call_args_list[0].args[0])
            cursor.fetchone.side_effect = [{"task_id": "original"}, {"covered": 3}]
            self.assertEqual(enqueue()["status"], "queued")
            cursor.fetchone.side_effect = [None]
            self.assertEqual(enqueue()["status"], "queued")
            self.assertEqual(insert.call_count, 2)

    def test_distinct_windows_respect_lunch_and_date(self):
        self.assertEqual(tasks._enrichment_window("2026-12-22", "2026-12-22 12:05:00"),
                         ("2026-12-22 11:30:00", 120))
        self.assertEqual(tasks._enrichment_window("2026-12-22", "2026-12-22 13:02:05")[1], 122)
        self.assertEqual(tasks._enrichment_window("2026-12-22", None)[1], 240)
        with self.assertRaises(ValueError):
            tasks._enrichment_window("2026-12-22", "2026-12-23 10:00:00")

    def test_worker_only_writes_missing_range_without_overwriting_or_including_later_bars(self):
        code, day = "sh.600000", "2026-12-22"
        items = [dict(minute_time=f"{day} 09:{n}:00", close=10) for n in range(31, 36)]
        provider = [MagicMock(minute_time=item["minute_time"], close=10) for item in items]
        with patch.object(bars, "cached_bars", side_effect=[[items[0], items[2]], items[:4], items[:4]]), \
             patch.object(bars, "fetch_akshare_bars", return_value=provider) as fetch, \
             patch.object(bars, "save_bars", return_value=2) as save:
            result = bars.get_or_fetch_intraday_bars(code, day, through=f"{day} 09:34:00")
            self.assertEqual(result["saved_rows"], 2)
            save.assert_called_once_with([provider[1], provider[3]])
            self.assertEqual(bars.get_or_fetch_intraday_bars(code, day, through=f"{day} 09:34:00")["saved_rows"], 0)
            self.assertEqual(fetch.call_count, 1)


class DatabaseTimingTests(unittest.TestCase):
    def test_queries_counted_without_sql_or_credentials_and_queue_wait_measured_separately(self):
        metrics = DatabaseMetrics(window_size=1)
        timing = RequestDatabaseTime()
        token = request_database_time.set(timing)
        self.addCleanup(request_database_time.reset, token)
        with patch.object(db, "database_metrics", metrics):
            for cursor in (db.Cursor, db.DictCursor):
                with patch.object(db.PyMySQLCursor, "_query", side_effect=RuntimeError):
                    with self.assertRaises(RuntimeError):
                        cursor(MagicMock())._query("sensitive client data")
            queue = db._TimedPoolQueue(1)
            with self.assertRaises(db.pool_queue.Empty):
                queue.get(True, 0.001)
        snapshot = metrics.snapshot()
        self.assertEqual(snapshot["sql_count"], 2)
        self.assertEqual(snapshot["sql_samples"], 1)
        self.assertEqual(snapshot["sql_error_count"], 2)
        self.assertEqual(snapshot["pool_queue_timeouts"], 1)
        self.assertNotIn("sensitive", str(snapshot))
        self.assertGreater(timing.pool_wait_ms, 0)
        self.assertGreater(timing.sql_ms, 0)
