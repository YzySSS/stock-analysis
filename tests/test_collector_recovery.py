"""Offline recovery, market rejection, and authorized fallback contracts."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import requests

from app.data_ingestion.providers.paging import FeedFailure, InvalidPage
from app.data_ingestion.providers.moneyflow_bridge import PROFILE as FLOW_PROFILE
from app.data_ingestion.providers.publication import CoverageError, CommitUnconfirmed
from app.data_ingestion.providers.quote_bridge import PROFILE, load_quotes
from scripts import run_realtime_moneyflow_update as flow, run_realtime_snapshot_update as spot
from tests.test_publication_coverage import NOW, STOCKS, quotes
from tests.test_selection_repository import FakeCursor
from tests.test_ths_moneyflow import writer_owner


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(spot, "save_state"))

    def test_coverage_does_not_inherit_transport_failures_or_block_next_probe(self):
        state = {}
        timeout = FeedFailure("quote", requests.ReadTimeout(), {})
        bad = CoverageError({"phase": "before_write"})
        for error in (timeout, timeout, bad, bad, bad, timeout):
            spot.mark_failure(state, NOW, error, 3, 1)
            self.assertFalse(spot.should_skip_for_degrade(NOW, state)[0])
        self.assertEqual(state["consecutive_failures"], 1)
        spot.mark_failure(state, NOW, timeout, 3, 1)
        spot.mark_failure(state, NOW, timeout, 3, 1)
        self.assertTrue(spot.should_skip_for_degrade(NOW + timedelta(seconds=59), state)[0])
        end = NOW + timedelta(seconds=60)
        self.assertFalse(spot.should_skip_for_degrade(end, state)[0])
        self.assertEqual(state["probe"], "cooldown_elapsed")
        spot.mark_failure(state, end, timeout, 3, 1)
        self.assertEqual(state["consecutive_failures"], 1)
        self.assertIsNone(state["degraded_until"])

    def test_access_cooldown_not_bypassed_by_session_probe(self):
        for hour, minute in [(9, 25), (9, 30), (13, 0), (14, 55), (15, 0)]:
            current = NOW.replace(hour=hour, minute=minute)
            failed = current - timedelta(seconds=40)
            for error, skip in ((requests.ConnectTimeout(), False),
                                (requests.HTTPError(response=Mock(status_code=429)), True),
                                (requests.HTTPError(response=Mock(status_code=403)), True)):
                state = spot.mark_failure({}, failed, FeedFailure("quote", error, {}), 1, 1)
                self.assertEqual(spot.should_skip_for_degrade(current, state)[0], skip)
                self.assertFalse(spot.should_skip_for_degrade(failed + timedelta(minutes=5), state)[0])

    def test_ths_detail_codes_are_redacted(self):
        for exc, code in [(InvalidPage("ths_order", "private"), "ths_order"),
                          (requests.ConnectTimeout("private"), "connect_timeout"),
                          (requests.ReadTimeout("private"), "read_timeout"),
                          (spot.RealtimeFetchTimeout("remaining pages private"), "page_budget"),
                          (spot.RealtimeFetchTimeout("private"), "batch_deadline")]:
            progress = {}
            with patch.object(flow, "fetch_code_frame", side_effect=exc), self.assertRaises(FeedFailure) as thrown:
                flow._fetch_frame(progress)
            self.assertEqual(progress["failure_code"], code)
            self.assertNotIn("private", str(progress) + str(thrown.exception))

    def test_numeric_retry_after_takes_precedence_over_default_quiet_period(self):
        error = requests.HTTPError(response=Mock(status_code=429, headers={"Retry-After": "900"}))
        state = spot.mark_failure({}, NOW, FeedFailure("quote", error, {}), 3, 1)
        self.assertTrue(spot.should_skip_for_degrade(NOW + timedelta(seconds=899), state)[0])
        self.assertFalse(spot.should_skip_for_degrade(NOW + timedelta(seconds=900), state)[0])

    def test_market_specific_counts_balance_and_zero_volume_is_valid(self):
        universe = STOCKS + ["bj.920001", "bj.920002", "sz.000001", "sz.000002"]
        owner = writer_owner(FakeCursor(), NOW, name=spot.LOCK_NAME, universe=universe)
        rows = quotes(100)
        rows.extend([
            replace(rows[0], code="bj.920001", amount=None),
            replace(rows[0], code="bj.920002", latest_price=0),
            replace(rows[0], code="sz.000001", volume=None),
        ])
        with self.assertRaises(CoverageError) as rejected:
            spot.save_rows(rows, "quotes", owner, excluded={"sz.000002": "missing_or_invalid_time"})
        audit = rejected.exception.audit
        self.assertEqual(audit["bj"]["missing_by_reason"],
                         {"missing_or_invalid_amount": 1, "missing_or_invalid_price": 1})
        self.assertEqual(audit["sz"]["missing_by_reason"],
                         {"missing_or_invalid_volume": 1, "missing_or_invalid_time": 1})
        self.assertEqual(audit["sh"]["covered"], 100)
        self.assertEqual(sum(audit["all"]["missing_by_reason"].values()), audit["all"]["missing"])
        owner.conn.rollback.assert_called_once()


class BridgeTests(unittest.TestCase):
    def setUp(self):
        self.file = Path(self.enterContext(tempfile.TemporaryDirectory())) / "whole.json"
        self.row = dict(
            code="sh.600000", latest_price=10.2, pre_close=10, pct_chg=2, amount=0, volume=0,
            source_time="2026-12-14T14:29:30+08:00", open_price=10, low_price=9.9, high_price=10.4,
        )
        self.data = dict(PROFILE, provider="vendor", batch_id="b1",
                         received_at="2026-12-14T14:29:50+08:00", rows=[self.row], count=1)
        self.file.write_text(json.dumps(self.data), encoding="utf-8")
        self.enterContext(patch.dict(os.environ, REALTIME_QUOTE_FALLBACK_FILE=str(self.file),
                                    REALTIME_QUOTE_FALLBACK_PROVIDER="vendor"))
        self.enterContext(patch.object(spot, "ensure_intraday_hot_partition", return_value=[]))
        self.enterContext(patch("builtins.print"))
        self.enterContext(patch.object(spot, "save_state"))
        self.clock = self.enterContext(patch.object(spot, "datetime", wraps=datetime))
        self.clock.now.return_value = NOW
        self.state = {}
        self.enterContext(patch.object(spot, "load_state", return_value=self.state))
        self.fetch = self.enterContext(patch.object(spot, "fetch_spot_rows", side_effect=requests.ReadTimeout()))
        self.args = SimpleNamespace(force=False, fetch_timeout_seconds=5, retention_days=2, fetch_attempts=1,
                                    fetch_retry_seconds=0, show_source_progress=False, failure_threshold=3,
                                    degraded_minutes=1)
        self.cursor = FakeCursor()
        self.owner = writer_owner(self.cursor, NOW, name=spot.LOCK_NAME)
        self.logger = Mock()

    def test_primary_timeout_uses_whole_fallback_without_resetting_primary(self):
        spot._collect(self.args, self.logger, "primary", NOW, self.owner)
        self.fetch.assert_called_once()
        self.assertEqual(self.state["consecutive_failures"], 1)
        payload = self.logger.finish.call_args.args[-1]
        self.assertEqual(payload["primary_failure"]["failure_class"], "transport")
        self.assertEqual(payload["transport"]["failure_code"], "read_timeout")
        self.assertTrue(payload["published"])
        self.assertEqual(payload["provider"], "bridge_vendor")
        self.assertTrue(payload["batch_id"].startswith("realtime_snapshot_bridge_"))
        self.assertEqual(len(self.cursor.executed_many), 2)
        for _, values in self.cursor.executed_many:
            self.assertEqual(values[0][-5:], (payload["batch_id"], "2026-12-14 14:29:50", 20, 0, "bridge_vendor"))
        self.owner.conn.commit.assert_called_once()

    def test_open_circuit_attempts_bridge_only_once_and_never_relabels_repeated_batch(self):
        self.state.update(degraded_until=str(NOW + timedelta(minutes=1)), consecutive_failures=3)
        self.cursor.fetchone_values[0] = (None, NOW - timedelta(seconds=10), 1)
        with self.assertRaisesRegex(ValueError, "superseded"):
            spot._collect(self.args, self.logger, "run", NOW, self.owner)
        self.fetch.assert_not_called()
        self.assertFalse(self.cursor.executed_many)
        self.assertFalse(self.logger.finish.call_args.args[-1]["published"])
        self.assertEqual(self.state["consecutive_failures"], 3)

    def test_before_write_rejection_only_not_after_write_or_commit_uncertainty(self):
        self.fetch.side_effect = None
        self.fetch.return_value = Mock()
        with patch.object(spot, "_primary", return_value=([], {}, {}, 0)), patch.object(
            spot, "save_rows"
        ) as save, patch.object(spot, "_fallback", wraps=spot._fallback) as fallback:
            for error in (CommitUnconfirmed("unknown"), RuntimeError("lost lock"),
                          CoverageError({"phase": "before_commit"})):
                save.side_effect = error
                with self.assertRaises(type(error)):
                    spot._collect(self.args, self.logger, "n", NOW, self.owner)
                fallback.assert_not_called()
            save.side_effect = [CoverageError({"phase": "before_write"}), {}]
            spot._collect(self.args, self.logger, "n", NOW, self.owner)
            fallback.assert_called_once()
            self.assertEqual(save.call_args.kwargs["source"], "bridge_vendor")

    def test_disabled_or_invalid_bridge_never_publishes(self):
        with patch.dict(os.environ, REALTIME_QUOTE_FALLBACK_PROVIDER=""), patch.object(
            spot, "_fallback"
        ) as fallback, self.assertRaises(FeedFailure):
            spot._collect(self.args, self.logger, "run", NOW, self.owner)
        fallback.assert_not_called()
        for change in [
            {"provider": "another"}, {"count": 2}, {"rows": [self.row, self.row], "count": 2},
            {"received_at": "2026-12-14T14:30:01+08:00"}, {"volume": "lots"},
            {"rows": [dict(self.row, latest_price=11)]}, {"rows": [dict(self.row, source_time="14:29:30")]},
            {"rows": [dict(self.row, source_time="2026-12-14T14:26:59+08:00")]},
            {"rows": [dict(self.row, source_time="2026-12-14T14:29:51+08:00")]},
            {"rows": [dict(self.row, provider="mixed")]}, {"rows": [dict(self.row, batch_id="other")]},
        ]:
            self.file.write_text(json.dumps(self.data | change), encoding="utf-8")
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "invalid or unavailable"):
                load_quotes(self.file, "vendor", now=NOW, ttl=180)
        self.file.write_text(json.dumps(self.data | {"rows": [dict(self.row, code="sh.600001")]}), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "unexpected stock"):
            spot._collect(self.args, self.logger, "run", NOW, self.owner)
        self.assertFalse(self.cursor.executed_many)


class MoneyflowBridgeTests(unittest.TestCase):
    def setUp(self):
        self.file = Path(self.enterContext(tempfile.TemporaryDirectory())) / "full_moneyflow.json"
        self.row = dict(code="sz.002019", provider_observed_at="2026-12-14T14:28:20+08:00",
                        inflow_amount=90, outflow_amount=10, net_amount=80, amount=120)
        self.payload = dict(FLOW_PROFILE, provider="vendor", batch_id="x4",
                            collected_at="2026-12-14T14:29:10+08:00",
                            received_at="2026-12-14T14:29:59+08:00", count=1, rows=[self.row])
        self.file.write_text(json.dumps(self.payload), encoding="utf-8")
        self.enterContext(patch.dict(os.environ, REALTIME_MONEYFLOW_FILE=str(self.file),
                                    REALTIME_MONEYFLOW_PROVIDER="vendor"))
        self.cursor = FakeCursor()
        self.owner = writer_owner(self.cursor, NOW)
        self.cursor.fetchone_values.insert(2, (None, None))
        self.enterContext(patch.object(sys, "argv", ["moneyflow", "--force"]))
        self.enterContext(patch.object(flow, "datetime", wraps=datetime)).now.return_value = NOW
        self.enterContext(patch.object(flow, "acquire_mysql_advisory_lock", return_value=self.owner))
        self.enterContext(patch.object(flow, "release_mysql_advisory_lock", return_value=None))
        self.enterContext(patch("builtins.print"))
        self.logger = self.enterContext(patch.object(flow, "TaskRunLogger")).return_value
        self.ths = self.enterContext(patch.object(flow, "_fetch_frame", side_effect=AssertionError("THS")))

    def test_verified_clocks_are_distinct_and_single_source_survives_both_writes(self):
        flow.main()
        payload = self.logger.finish.call_args.args[-1]
        self.assertTrue(payload["provider_time_verified"])
        self.assertFalse(payload["strict_confirmation"])
        self.assertEqual(payload["publication_audit"]["scope"], "all")
        self.assertEqual(payload["source_audit"]["collection_time"], "2026-12-14T14:29:10")
        self.assertTrue(payload["batch_id"].startswith("verified_flow_"))
        self.assertEqual(len(self.cursor.executed_many), 2)
        for _, values in self.cursor.executed_many:
            self.assertEqual(values[0][4], "2026-12-14 14:29:10")
            self.assertEqual(values[0][-5:], ("licensed_vendor", "元", payload["batch_id"],
                                              NOW - timedelta(seconds=1), NOW - timedelta(seconds=100)))
        self.owner.conn.commit.assert_called_once()
        self.ths.assert_not_called()

    def test_invalid_clocks_untrusted_provider_units_or_duplicate_do_not_use_ths(self):
        with patch.dict(os.environ, REALTIME_MONEYFLOW_PROVIDER=""), self.assertRaises(ValueError):
            flow.main()
        changes = [{"amount": "kCNY"}, {"provider": "other"}, {"count": 2, "rows": [self.row] * 2},
                   {"collected_at": "2026-12-14T14:30:01+08:00"}]
        changes.extend({"rows": [dict(self.row, **change)]} for change in (
            {"provider_observed_at": None}, {"provider_observed_at": "2026-12-14T14:26:59+08:00"},
            {"provider_observed_at": self.payload["collected_at"]}, {"code": "sh.002019"},
            {"provider_observed_at": "2026-12-14T14:30:00+08:00"}, {"batch_id": "x5"},
            {"amount": -3}, {"net_amount": "80万"}, {"net_amount": 5}, {"inflow_amount": 125},
            {"turnover_rate": -1}, {"source": "THS"},
        ))
        for change in changes:
            self.file.write_text(json.dumps(self.payload | change), encoding="utf-8")
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "authorized moneyflow"):
                flow.main()
        self.ths.assert_not_called()
        self.assertFalse(self.cursor.executed_many)

    def test_reused_or_superseded_batch_rejected(self):
        for values in ((None, 1), (NOW - timedelta(seconds=100), 0)):
            self.cursor.fetchone_values = [(None, None, 0), (21, 21, NOW), values]
            with self.assertRaisesRegex(ValueError, "non-increasing"):
                flow.main()
        self.assertFalse(self.cursor.executed_many)

    def test_coverage_requires_full_and_sh_sz_including_beijing_gap(self):
        self.cursor.fetchall_values = [[("sz.002019",), ("bj.920001",)]]
        with self.assertRaises(CoverageError):
            flow.main()
        self.assertFalse(self.cursor.executed_many)
        self.owner.conn.rollback.assert_called_once()

    def test_expired_during_write_rolls_back_even_with_recent_collection_timestamp(self):
        self.cursor.fetchone_values[-1] = (21, 21, NOW + timedelta(seconds=80, microseconds=1))
        with self.assertRaisesRegex(ValueError, "expired"):
            flow.main()
        self.assertEqual(len(self.cursor.executed_many), 2)
        self.owner.conn.rollback.assert_called_once()
        self.owner.conn.commit.assert_not_called()
