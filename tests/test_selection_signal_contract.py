import json
import unittest
from datetime import datetime
from unittest.mock import Mock, patch

from app.stock_selection.repository import SelectionRepository
from app.stock_selection.run_tasks import SelectionRunService, SelectionTaskPayload
from app.stock_selection.sentiment_snapshot import (
    SentimentCandidateSnapshotRepository, SnapshotNotPublishableError,
)
from app.stock_selection.signal_contract import project_visibility, recorded_selection
from app.strategies.service import StrategyService
from tests.test_selection_repository import FakeCursor, connection_factory
from tests.test_selection_worker_queue import FakeJobStates


SID = "a_share_sentiment_v06"
VERSION = "0.6.0"


class SignalContractTests(unittest.TestCase):
    def setUp(self):
        self.identity = {"run_id": "r", "strategy_id": SID, "strategy_version": VERSION,
                         "input_snapshot_id": "s"}
        self.fresh = {"decision_as_of": "2026-12-14 11:00:00", "decision_clock_mode": "intraday",
                      "published_at": "2026-12-14 11:01:00", "trade_date": "2026-12-11"}
        self.stock = {"code": "sh.600001", "selected_price": 9, "score": 71,
                      "valid_until": "2026-12-14 11:05:00",
                      "explain": {"raw_metrics": {"realtime_price": 10,
                          "realtime_trade_date": "2026-12-14", "realtime_quote_time": "2026-12-14 10:59:00"}}}
        self.result = {**self.identity, "data_freshness": self.fresh, "score_threshold": 68,
                       "results": [self.stock]}
        self.row = {**self.identity, "status": "success", "result_json": self.result,
                    "request_json": json.dumps(self.identity)}

    def save(self, **kwargs):
        return recorded_selection(self.row, run_id="r", strategy_id=SID, version=VERSION,
                                  submitted={"code": self.stock["code"], **kwargs})

    def test_member_price_threshold_and_timing_come_from_server(self):
        item, threshold = self.save(selected_price=888, score=99, trade_date="2026-12-15")
        self.assertEqual((item["selected_price"], item["score"], threshold), (10, 71, 68))
        self.assertEqual(item["trade_date"], "2026-12-14")
        self.assertEqual(item["selected_price_quote_time"], "2026-12-14 10:59:00")
        self.assertEqual(item["decision_clock_mode"], "intraday")
        self.assertEqual(self.stock["selected_price"], 9)

    def test_old_snapshot_clock_inferred_from_decision_not_save_time(self):
        del self.fresh["decision_clock_mode"]
        self.fresh["decision_as_of"] = "2026-12-14 08:59:00"
        item, _ = self.save()
        self.assertEqual((item["decision_clock_mode"], item["selected_price"]), ("preopen", 9))

    def test_reject_non_member_mismatch_and_unfinished(self):
        for key in ("code", "snapshot_id", "run_id", "strategy_version", "strategy_id"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.save(**{key: "wrong"})
        self.row["status"] = "running"
        with self.assertRaises(ValueError):
            self.save()

    def test_no_substitution_of_save_day_or_future_quote(self):
        for timestamp in (None, "2026-12-14 11:01:01"):
            self.stock["explain"]["raw_metrics"]["realtime_quote_time"] = timestamp
            with self.assertRaises(ValueError):
                self.save()
        self.fresh["decision_clock_mode"] = "postclose"
        item, _ = self.save()
        self.assertEqual((item["selected_price"], item["trade_date"]), (9, "2026-12-11"))

    def test_window_changes_but_original_signal_does_not(self):
        for minute, state in [(0, "unknown"), (2, "within_window"), (4, "insufficient_time"), (5, "expired")]:
            output = project_visibility(self.result, datetime(2026, 12, 14, 11, minute))
            self.assertEqual(output["results"][0]["window_status"], state)
            self.assertTrue(output["results"][0]["observation_only"])
        self.assertNotIn("window_status", self.stock)

    def test_display_and_save_agree_and_strict_inputs_expire_before_signal(self):
        self.fresh["coverage_ratio"] = .98
        self.fresh["status"] = "fresh"
        self.stock["input_quality"] = dict(quote_time="2026-12-14 10:59:00",
            moneyflow_source_time="2026-12-14 10:59:00", moneyflow_grade="A", strict_market_confirmed=True,
            quote_batch_id="q", moneyflow_batch_id="m")
        def read(seconds):
            return project_visibility(self.result, datetime(2026, 12, 14, 11, 2, seconds))["results"][0]
        self.assertTrue(read(0)["market_inputs_current"])
        self.assertFalse(read(1)["market_inputs_current"])
        self.assertTrue(read(0)["observation_only"])
        self.assertEqual(read(0)["decision_price"]["selected_price"], self.save()[0]["selected_price"])
        self.stock["input_quality"]["moneyflow_grade"] = "B"
        self.assertFalse(read(0)["market_inputs_current"])
        self.stock.pop("valid_until")
        self.assertEqual(read(0)["window_status"], "unknown")
        self.stock.pop("explain")
        self.assertIsNone(read(0)["decision_price"])

    def test_recent_quotes_do_not_extend_session_into_lunch_or_close(self):
        for hour, minute in ((11, 31), (14, 57)):
            decision = datetime(2026, 12, 14, hour, minute - 1)
            self.fresh.update(coverage_ratio=1, status="fresh", decision_as_of=decision, published_at=decision)
            self.stock["valid_until"] = decision.replace(hour=15, minute=5)
            self.stock["explain"]["raw_metrics"]["realtime_quote_time"] = decision
            self.stock["input_quality"] = dict(quote_time=decision, moneyflow_source_time=decision,
                moneyflow_grade="A", strict_market_confirmed=True, quote_batch_id="q", moneyflow_batch_id="m")
            item = project_visibility(self.result, decision.replace(minute=minute))["results"][0]
            self.assertFalse(item["market_inputs_current"])
            self.assertIn("outside_continuous_session", item["market_input_blocks"])

    def test_explicit_read_never_silently_recomputes(self):
        service = SelectionRunService(job_states=FakeJobStates())
        with self.assertRaisesRegex(ValueError, "不可同时"):
            service.submit(dict(strategy_id=SID, refresh_snapshot=True, published_only=True))
        with patch("app.stock_selection.run_tasks.StrategyService") as strategy:
            strategy.return_value.require_runtime_ready.return_value = {"version": VERSION}
            service._latest_data_trade_date = Mock()
            service._resolve_submission_snapshot_meta = Mock(return_value={})
            with self.assertRaisesRegex(ValueError, "隐式重算"):
                service.submit(dict(strategy_id=SID, published_only=True))

    def test_old_pointer_never_selects_a_snapshot(self):
        service = Mock()
        service._sentiment_read_model_enabled.return_value = False
        service.sentiment_snapshots.latest_complete_manifest.return_value = {"snapshot_id": "new"}
        with patch("app.stock_selection.run_tasks.get_cache_backend") as cache:
            cache.return_value.get.return_value = {"snapshot_id": "old", "strategy_version": VERSION}
            resolved = SelectionRunService._resolve_submission_snapshot_meta(
                strategy_service=service, strategy_id=SID, strategy_version=VERSION)
        self.assertEqual(resolved["snapshot_id"], "new")
        cache.assert_not_called()

    def test_board_not_silently_ignored(self):
        service = StrategyService()
        service.require_runtime_ready = Mock(return_value={})
        with self.assertRaisesRegex(ValueError, "板块"):
            service.run_strategy(strategy_id=SID, market_board="main", input_snapshot_id="s", save=False)

    def test_summary_queries_exclude_result_blob(self):
        cursor = FakeCursor()
        repository = SelectionRepository(connection_factory(cursor))
        repository.list_runs(5)
        repository.get_run("r", include_result=False)
        repository.get_active_run_by_idempotency("k")
        for sql, _ in cursor.executed:
            self.assertNotIn("result_json", sql.lower())
            self.assertNotIn("*", sql)
            self.assertIn("request_json", sql)
        repository.get_run("r")
        self.assertIn("result_json", cursor.executed[-1][0])

    def test_publish_requires_active_owner_same_version_and_no_cancel(self):
        repository = SentimentCandidateSnapshotRepository(publication_owner=("run", "worker"))
        cursor = FakeCursor()
        manifest = {**self.identity, "snapshot_id": "s", **self.fresh}
        with self.assertRaises(SnapshotNotPublishableError):
            repository._bind_refresh(cursor, manifest, {}, datetime(2026, 12, 14, 11, 1))
        sql, params = cursor.executed[-1]
        self.assertIn("cancel_requested=0", sql)
        self.assertIn("worker_id=%s", sql)
        self.assertEqual(params[-4:], ("run", "worker", SID, VERSION))
        cursor.rowcount = 1
        repository._bind_refresh(cursor, manifest, {}, datetime(2026, 12, 14, 11, 1))

    def test_manual_recompute_pins_then_recovers_without_recomputing(self):
        service = SelectionRunService(job_states=FakeJobStates())
        service._mark_execution_stage = Mock()
        service._finish_success = Mock()
        service._refresh_inputs = Mock(return_value="pinned")
        with patch("app.stock_selection.run_tasks.StrategyService") as strategy:
            for previous in (None, "pinned"):
                service.get_run = Mock(return_value={"request": {"strategy_id": SID, "strategy_version": VERSION,
                    "refresh_snapshot": True, "input_snapshot_id": previous}})
                service.run_claimed("run", "worker")
                self.assertEqual(strategy.return_value.run_strategy.call_args.kwargs["input_snapshot_id"], "pinned")
        service._refresh_inputs.assert_called_once()
        self.assertEqual(service._finish_success.call_count, 2)

    def test_rejected_refresh_does_not_return_previous_snapshot(self):
        request = SelectionTaskPayload(strategy_id=SID, strategy_version=VERSION, refresh_snapshot=True)
        with patch("app.stock_selection.sentiment_snapshot_materializer.SentimentSnapshotMaterializationService") as factory:
            factory.return_value.materialize.return_value = {"snapshot_status": "rejected", "snapshot_id": "bad"}
            with self.assertRaises(ValueError):
                SelectionRunService._refresh_inputs(request, "run", "worker")
