from contextlib import contextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from app.stock_selection.scheduled_inputs import probe, wait_for_inputs
from app.stock_selection.sentiment_snapshot import (
    SentimentCandidateSnapshotRepository, SnapshotNotPublishableError,
)
from app.stock_selection.sentiment_snapshot_materializer import (
    SentimentSnapshotMaterializationService, SentimentSnapshotMaterializationError,
)
from tests.test_sentiment_snapshot import (
    RecordingCache, RecordingConnection, RecordingCursor, RecordingFactory, building_manifest, stored_candidate,
)


class ScheduledInputsTests(unittest.TestCase):
    def setUp(self):
        self.slot = self.now = datetime(2026, 12, 28, 10, 59)
        self.row = dict(batch_id="q", expected=100, covered=98, expected_sh_sz=90, covered_sh_sz=89,
                        received_at=self.slot - timedelta(seconds=20))

    def run_probe(self, read, prebuy=True):
        def advance(seconds):
            self.now += timedelta(seconds=seconds)
        return wait_for_inputs(self.slot, prebuy=prebuy, read=read, clock=lambda: self.now, sleep=advance)

    def test_rejected_publish_is_not_logged_as_success_or_sealed(self):
        from scripts import materialize_sentiment_candidate_snapshot as command
        with patch.object(command, "TaskRunLogger") as logger, \
                patch("app.backtest.sentiment_evidence.archiving_materializer") as service, \
                patch("app.backtest.sentiment_evidence.seal_published_result") as seal, patch("sys.stderr"):
            service.return_value.materialize_dual.return_value = {"status": "rejected"}
            self.assertEqual(command.main(["--dual-run"]), 2)
        seal.assert_not_called()
        self.assertEqual(logger.return_value.finish.call_args.args[2], "failed")

    def test_wait_for_arriving_batch_without_backdating(self):
        for hour, minute in [(11, 2), (15, 2)]:
            self.slot = self.now = self.slot.replace(hour=hour, minute=minute)
            arrival = self.slot + timedelta(seconds=41)
            result = self.run_probe(lambda t: dict(self.row, covered=97 if t < arrival else 99,
                                                  received_at=arrival), False)
            self.assertTrue(result["ready"])
            self.assertGreaterEqual(self.now, arrival)
            self.assertLess(self.now, result["deadline"])

    def test_prebuy_does_not_require_or_promote_unverified_flow(self):
        result = self.run_probe(lambda t: self.row)
        self.assertTrue(result["ready"])
        self.assertFalse(result["recent_flow_receipt"])
        self.assertLess(self.now, result["deadline"])
        self.assertEqual(result["deadline"], self.slot + timedelta(minutes=1))

    def test_low_coverage_expired_missing_calendar_and_future_fail_closed(self):
        for diff in ({"covered": 97}, {"covered_sh_sz": 88}, {"received_at": self.slot - timedelta(minutes=2)},
                     {"expected": 0}, {"received_at": self.slot + timedelta(seconds=60)}, {"batch_id": None}):
            self.now = self.slot
            result = self.run_probe(lambda t: {**self.row, **diff})
            self.assertFalse(result["ready"])
            self.assertLess(self.now, self.slot + timedelta(seconds=30))
        self.slot = self.now = self.slot.replace(hour=11, minute=0)
        with self.assertRaises(ValueError):
            self.run_probe(lambda t: self.row)

    def test_query_uses_latest_batch_and_trading_calendar(self):
        cursor = RecordingCursor(fetchone_results=[self.row])
        with patch("app.stock_selection.scheduled_inputs.mysql_read_conn", RecordingFactory(cursor)):
            self.assertEqual(probe(self.now), self.row)
        sql, args = cursor.execute_calls[0]
        self.assertEqual(sql.count("%s"), len(args))
        self.assertIn("INTERVAL 180 SECOND", sql)
        self.assertIn("tushare.trade_cal", sql)
        self.assertIn("ORDER BY src.received_at DESC", sql)

    def test_readiness_race_must_reject_even_newer_batch(self):
        service = SentimentSnapshotMaterializationService()
        deadline = self.slot + timedelta(minutes=1)
        service.bind_schedule(batch_id="q", earliest=self.slot, deadline=deadline)
        dataset = SimpleNamespace(dataset_name="stock_realtime_snapshot", metadata={"provider_batch_ids": "q"})
        audit = SimpleNamespace(decision_as_of=self.now, clock_mode="intraday", datasets=[dataset])
        service._check_schedule(audit)
        dataset.metadata["provider_batch_ids"] = "q2"
        with self.assertRaises(SentimentSnapshotMaterializationError):
            service._check_schedule(audit)
        dataset.metadata["provider_batch_ids"] = "q"
        audit.decision_as_of = deadline
        with self.assertRaises(SentimentSnapshotMaterializationError):
            service._check_schedule(audit)

    def test_both_publications_and_cache_or_neither(self):
        for fail in (True, False):
            events, cache = [], RecordingCache()
            cursor = RecordingCursor(
                fetchone_results=[building_manifest(), {}, dict(building_manifest(), strategy_id="other",
                                                                  snapshot_id="s2"), {}],
                fetchall_results=[[stored_candidate()], [stored_candidate()]],
            )

            @contextmanager
            def transaction(**kwargs):
                events.append("begin")
                try:
                    yield RecordingConnection(cursor)
                except Exception:
                    events.append("rollback")
                    raise
                self.assertEqual(cache.set_calls, [])
                events.append("commit")

            repo = SentimentCandidateSnapshotRepository(transaction, cache)
            end = self.now + timedelta(seconds=1)
            with patch("app.stock_selection.sentiment_snapshot._local_now_naive",
                       side_effect=[self.now, end if fail else self.now, self.now]):
                try:
                    with repo.atomic_pair(end) as unit:
                        unit.publish_snapshot("sentiment-snapshot-2")
                        unit.publish_snapshot("s2")
                except SnapshotNotPublishableError:
                    self.assertTrue(fail)
            self.assertEqual(events, ["begin", "rollback" if fail else "commit"])
            self.assertEqual(len(cache.set_calls), 0 if fail else 2)
