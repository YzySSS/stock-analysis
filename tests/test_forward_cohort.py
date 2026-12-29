"""Offline engineering fixtures. These are not historical or profitability tests."""
from __future__ import annotations

import os
import unittest
from contextlib import ExitStack
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

from app.orchestration.forward_cohort_schema import ensure_forward_cohort_schema
from app.research import forward_cohort as fc
from app.research import visibility as vis
from app.stock_selection.sentiment_v06_evaluation import sentiment_v06_evaluation_spec_hash
from app.stock_selection.candidate_pools import digest
from app.stock_selection.run_tasks import SelectionRunService, SelectionTaskPayload
from scripts import run_intraday_research_observation as cli

SLOT = datetime(2027, 1, 5, 11)
DECISION = SLOT - timedelta(seconds=30, microseconds=302105)
SEEN = SLOT + timedelta(seconds=3)
SPEC = fc.load_protocol()
ARMS = SPEC["inputs"]["arms"]
IDENTITY = {"digest": "A", "configs": {k: k + "_hash" for k in ARMS}}


def native(arm, manual=False):
    published = DECISION + timedelta(seconds=9)
    names = ["stock_basic", "daily_kline", "factor_input_daily", "stock_technical_feature_daily",
             "stock_moneyflow_daily", "stock_chip_daily", "sector_opinion_daily",
             "stock_realtime_snapshot", "sentiment_selection_input"]
    rows = [{"provider": "mysql", "manifest_id": i, "batch_id": name, "dataset_name": name,
             "source_time": str(DECISION), "received_at": str(DECISION), "required": True}
            for i, name in enumerate(names, start=1)]
    ids = [r["manifest_id"] for r in rows]
    rows[-2]["metadata"] = {"source_time_min": str(DECISION), "provider_batch_ids": "batch"}
    rows[-1].update(payload_hash="view_" + arm, metadata={"parent_manifest_ids": ids[:-1]})
    meta = {
        "clock_v1": {"decision_as_of": str(DECISION), "published_at": str(published),
                     "generated_at": str(DECISION)},
        "research_trigger": "manual" if manual else "scheduled:10:59",
        "paired_input_hash": "pair", "input_read_view_hash": "view_" + arm,
        "input_read_view_batch_id": names[-1], "output_hash": "output",
        "freshness_status": "fresh", "decision_clock_mode": "intraday",
        "input_audit": {"strategy_id": arm, "strategy_version": ARMS[arm],
                        "decision_as_of": str(DECISION), "clock_mode": "intraday",
                        "passed": True, "coverage_ratio": .98, "datasets": rows},
    }
    return {
        "snapshot_id": "native_" + arm, "strategy_id": arm, "strategy_version": ARMS[arm],
        "observed_version": ARMS[arm], "decision_as_of": DECISION, "generated_at": DECISION,
        "published_at": published, "original_decision": DECISION, "original_publication": published,
        "visible_at": SLOT - timedelta(microseconds=1), "identity_sha256": "A",
        "trade_date": date(2027, 1, 4), "coverage_ratio": .98, "source_manifest_ids_json": ids,
        "source_batch_set_hash": fc._sha256(sorted(names)), "strategy_config_hash": arm + "_hash",
        "implementation_hash": "code", "metadata_json": meta, "candidate_count": 0,
        "actual_candidates": 0, "status": "ready", "quality_status": "passed",
    }


class ForwardCohortTest(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(patch.dict(os.environ, RESEARCH_FORWARD_ENABLED="true",
                                             RESEARCH_FORWARD_EPOCH="pilot_01"))
        self.cur = MagicMock()
        self.conn = MagicMock()
        self.conn.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value = self.cur

    def mock(self, name, **kwargs):
        return self.stack.enter_context(patch.object(fc, name, **kwargs))

    def test_protocol_and_identity_switches_frozen(self):
        self.assertEqual(SPEC["fixed_slots"], ["11:00", "13:30", "14:30"])
        self.assertFalse(SPEC["promotion_allowed"])
        self.assertEqual(sentiment_v06_evaluation_spec_hash(),
                         "037f57554eaa79dbf849d6f78e84714ec0235ec1e67b9c1bd1af816864582eb5")
        self.mock("implementation_identity", return_value={"source_sha256": "fake"})
        with patch.dict(os.environ, RESEARCH_TAPE_ENABLED="false"):
            original = fc.runtime_identity()
        with patch.dict(os.environ, RESEARCH_TAPE_ENABLED="true"):
            self.assertNotEqual(original["digest"], fc.runtime_identity()["digest"])
        self.mock("SPEC").read_bytes.return_value = b'{}'
        with self.assertRaises(RuntimeError):
            fc.load_protocol()

    def test_registration_prior_day_dry_run_idempotent_and_immutable(self):
        self.mock("runtime_identity", return_value=IDENTITY)
        self.mock("database_time", return_value=SLOT)
        self.mock("mysql_read_conn", new=self.conn)
        self.mock("mysql_conn", new=self.conn)
        self.cur.fetchone.return_value = None
        tomorrow = SLOT.date() + timedelta(days=1)
        with self.assertRaises(ValueError):
            fc.register(SLOT.date(), apply=True)
        self.assertEqual(fc.register(tomorrow)["state"], "would_register")
        self.assertNotIn("INSERT", str(self.cur.execute.call_args_list))
        self.assertEqual(fc.register(tomorrow, apply=True)["state"], "registered")
        self.cur.fetchone.return_value = {"start_on": tomorrow, "identity_sha256": "A",
                                          "protocol_sha256": fc.SPEC_SHA256, "registered_at": SLOT}
        self.assertEqual(fc.register(tomorrow, apply=True)["state"], "already_registered")
        self.assertEqual(fc.cohort_state(self.cur, "pilot_01", SLOT, IDENTITY), "before_start")
        self.cur.fetchone.return_value["identity_sha256"] = "B"
        with self.assertRaisesRegex(ValueError, "immutable"):
            fc.register(tomorrow, apply=True)
        self.assertEqual(fc.cohort_state(self.cur, "pilot_01", SLOT, IDENTITY), "identity_drift")

    def test_disabled_never_accesses_database_or_task_log(self):
        with patch.dict(os.environ, RESEARCH_FORWARD_ENABLED="false"), patch.object(cli, "TaskRunLogger") as log:
            db = self.mock("mysql_conn")
            with patch.object(vis, "mysql_conn") as vdb:
                self.assertEqual(cli._sample("11:00", True)["state"], "disabled")
                vis.record_snapshot_visibility({})
                fc.record_manual_observation("r", "s")
                vdb.assert_not_called()
                log.assert_not_called()
                db.assert_not_called()

    def test_visibility_post_commit_and_pre_registration_replay(self):
        self.mock("runtime_identity", return_value=IDENTITY)
        gate = self.mock("cohort_state", return_value="before_start")
        payload = native(fc.V05)
        with patch.object(vis, "mysql_conn", self.conn), patch.object(vis, "database_time", return_value=SLOT):
            vis.record_snapshot_visibility(payload)
            gate.assert_called_once_with(self.cur, "pilot_01", DECISION, IDENTITY)
            self.cur.execute.assert_not_called()
            gate.return_value = None
            vis.record_snapshot_visibility(payload, manual_run_id="manual-7")
            sql, values = self.cur.execute.call_args.args
            self.assertIn("ON DUPLICATE KEY UPDATE snapshot_id=snapshot_id", sql)
            self.assertEqual(values[-3:], (SLOT, "manual-7", "A"))

    def test_calendar_no_weekday_proxy(self):
        self.cur.fetchone.return_value = {"n": 0, "is_open": None}
        self.assertEqual(fc.calendar_state(self.cur, SLOT.date()), "calendar_missing")
        self.cur.fetchone.return_value = {"n": 46, "is_open": 0}
        self.assertEqual(fc.calendar_state(self.cur, SLOT.date()), "holiday")
        self.assertEqual(fc.calendar_state(self.cur, date(2027, 1, 3)), "weekend")

    def capture(self, when=SEEN, issue=None, calendar="open", rows=None):
        with (patch.object(fc, "cohort_state", return_value=issue),
              patch.object(fc, "calendar_state", return_value=calendar),
              patch.object(fc, "_load_native", side_effect=lambda c, e, arm, t, m: rows.get(arm) if rows else None),
              patch.object(fc, "_verify_receipts")):
            return fc._capture(self.cur, epoch="pilot", observed=when, scheduled=SLOT, slot_key="11:00",
                               identity=IDENTITY, spec=SPEC, arms=ARMS)

    def test_scheduled_true_zeros_no_pair_splice_projection_or_late_refill(self):
        rows = {arm: native(arm) for arm in fc.PAIR}
        projected = [{"pool": "hot", "pool_rank": i + 1, "code": str(i)} for i in range(4)]
        self.cur.fetchall.return_value = [{"payload_json": r} for r in projected]
        self.cur.fetchone.return_value = {
            "projection_hash": digest(["view_" + fc.V05, {}, projected]),
            "input_view_hash": "view_" + fc.V05, "summary_json": {}, "row_count": 4,
        }
        samples = self.capture(rows=rows)
        self.assertEqual([r["state"] for r in samples], ["captured_empty", "captured_empty", "no_visible_snapshot"])
        self.assertEqual(samples[0]["decision_at"], DECISION)
        self.assertEqual(samples[0]["scheduled_at"], SLOT)
        self.assertEqual(samples[0]["first_visible_at"], SLOT - timedelta(microseconds=1))
        self.assertFalse(samples[1]["evidence"]["strict_evaluation"])
        self.assertEqual(samples[1]["evidence"]["projected_count"], 4)
        self.assertEqual(samples[1]["evidence"]["projection_summary"], {})
        rows[fc.V05]["metadata_json"]["paired_input_hash"] = "other"
        self.assertEqual(self.capture(rows=rows)[0]["state"], "pair_incomplete")
        projected[-1]["code"] = "mutated"
        self.assertEqual(self.capture(rows=rows)[1]["state"], "projection_incomplete")
        for opts, expected in [
            ({"issue": "not_registered"}, "not_registered"), ({"calendar": "holiday"}, "holiday"),
            ({"calendar": "calendar_missing"}, "calendar_missing"),
            ({"when": SLOT + timedelta(seconds=60)}, "missed_window"),
        ]:
            self.assertEqual({r["state"] for r in self.capture(rows=rows, **opts)}, {expected})

    def test_rejects_clock_drift_and_modified_input(self):
        for field, value, reason in [
            ("visible_at", SLOT + timedelta(microseconds=1), "clock_mismatch"),
            ("actual_candidates", 1, "incomplete_snapshot"),
            ("identity_sha256", "other", "snapshot_identity_mismatch"),
            ("source_batch_set_hash", "other", "batch_mismatch"),
            ("source_manifest_ids_json", [], "batch_mismatch"),
        ]:
            bad = native(fc.V05)
            bad[field] = value
            self.assertEqual(self.capture(rows={fc.V05: bad})[1]["state"], reason)
        bad = native(fc.V05)
        rows = bad["metadata_json"]["input_audit"]["datasets"]
        rows[-2]["metadata"]["source_time_min"] = SLOT - timedelta(seconds=180, microseconds=1)
        self.assertEqual(self.capture(rows={fc.V05: bad})[1]["state"], "quote_expired")
        rows[0]["received_at"] = str(SLOT)
        self.assertEqual(self.capture(rows={fc.V05: bad})[1]["state"], "future_source")
        bad["metadata_json"]["research_trigger"] = "manual"
        self.assertEqual(self.capture(rows={fc.V05: bad})[1]["state"], "preparation_missing")

    def test_manual_worker_uses_only_successful_owned_id_and_postcommit_result_time(self):
        self.mock("mysql_conn", new=self.conn)
        self.mock("runtime_identity", return_value=IDENTITY)
        self.mock("cohort_state", return_value=None)
        self.mock("calendar_state", return_value="open")
        self.mock("database_time", return_value=SEEN)
        self.mock("_verify_receipts")
        arm = fc.PAIR[0]
        self.cur.fetchone.return_value = {"strategy_id": arm, "strategy_version": ARMS[arm]}
        record = self.mock("_persist")
        loaded = self.mock("_load_native", return_value=native(arm, manual=True))
        fc.record_manual_observation("m1", "native_" + arm)
        loaded.assert_called_once_with(self.cur, "pilot_01", arm, SEEN, ("m1", "native_" + arm))
        sample = record.call_args.args[1]
        self.assertEqual(sample["first_visible_at"], SEEN)
        self.assertEqual(sample["slot_key"], "manual:m1")
        self.assertEqual(sample["state"], "captured_empty")
        self.assertIsNone(sample["scheduled_at"])
        self.assertIn("refresh_snapshot", self.cur.execute.call_args.args[0])
        self.cur.fetchone.return_value = None
        with self.assertLogs(fc.logger, level="ERROR"):
            fc.record_manual_observation("m1", "other")
        record.assert_called_once()

    def test_only_owned_fresh_manual_completion_triggers_receipt(self):
        repo = MagicMock()
        service = SelectionRunService(repository=repo)
        request = SelectionTaskPayload(strategy_id=fc.V05, input_snapshot_id="s")
        with (patch.object(service, "_refresh_cached_status"),
              patch.object(fc, "record_manual_observation") as witness):
            repo.finish_success.return_value = True
            service._finish_success("r", "worker", {}, request)
            request.refresh_snapshot = True
            repo.finish_success.return_value = False
            with self.assertLogs("app.stock_selection.run_tasks", level="WARNING"):
                service._finish_success("r", "worker", {}, request)
            witness.assert_not_called()
            repo.finish_success.return_value = True
            service._finish_success("r", "worker", {}, request)
            witness.assert_called_once_with("r", "s")

    def test_pinned_sql_avoids_future_snapshots_and_cross_manual_replay(self):
        fc._load_native(self.cur, "pilot", fc.V05, SLOT, None)
        query, params = self.cur.execute.call_args.args
        self.assertIn("v.manual_run_id IS NULL", query)
        self.assertIn("v.visible_at<=%s", query)
        self.assertEqual(params[-2:], (SLOT, SLOT))
        fc._load_native(self.cur, "pilot", fc.V05, SLOT, ("run-1", "snap-1"))
        query, params = self.cur.execute.call_args.args
        self.assertIn("v.manual_run_id=%s AND v.snapshot_id=%s", query)
        self.assertEqual(params[-2:], ("run-1", "snap-1"))

    def test_unverified_funds_are_never_upgraded_by_quote_or_late_timestamps(self):
        evidence = {"quote_batch": "quote", "moneyflow_batch": "flow",
                    "moneyflow_source_verified": False}
        with patch("app.data_ingestion.providers.receipts.verified_publication", return_value=True) as check:
            fc._verify_receipts(self.cur, DECISION, evidence)
            self.assertTrue(evidence["quote_receipt_verified"])
            self.assertFalse(evidence["moneyflow_receipt_verified"])
            check.assert_called_once_with(self.cur, dataset="quote", batch_id="quote", decision_at=DECISION)

    def test_early_slot_skips_and_repeated_late_receipt_returns_original(self):
        self.mock("mysql_conn", new=self.conn)
        self.mock("runtime_identity", return_value=IDENTITY)
        clock = self.mock("database_time", return_value=DECISION)
        self.assertEqual(fc.observe_slot("11:00", apply=True)["state"], "not_due")
        self.cur.execute.assert_not_called()
        self.mock("cohort_state", return_value=None)
        self.mock("calendar_state", return_value="open")
        clock.return_value = SLOT + timedelta(minutes=2)
        self.cur.fetchone.return_value = {"state": "captured"}
        result = fc.observe_slot("11:00", apply=True)
        self.assertEqual(result["counts"], {"captured": 3})
        self.assertIn("ON DUPLICATE KEY UPDATE state=state", str(self.cur.execute.call_args_list))

    def test_read_only_audit_includes_absent_slots_and_separates_manual(self):
        self.mock("mysql_read_conn", new=self.conn)
        self.mock("database_time", return_value=SLOT.replace(hour=16))
        self.mock("calendar_state", return_value="open")
        self.cur.fetchone.side_effect = [{"start_on": SLOT.date(), "identity_sha256": "a"},
                                         {"n": 2, "matched": 1}]
        self.cur.fetchall.side_effect = [[{"run_id": "m1", "state": "captured"}],
                                         [{"status": "success", "n": 2}, {"status": "failed", "n": 1}]]
        result = fc.audit(SLOT.date())
        self.assertEqual(result["fixed_due_arms"], 9)
        self.assertEqual(result["fixed_recorded_arms"], 0)
        self.assertEqual(result["fixed_counts"], {"not_started": 9})
        self.assertEqual(result["manual_this_epoch"], {"captured": 1})
        self.assertEqual(result["manual_successes_unmatched_in_epoch"], 1)
        self.assertEqual(result["manual_submitted_all_epochs_by_status"]["failed"], 1)
        self.assertNotIn("INSERT", str(self.cur.execute.call_args_list))

    def test_no_confirmation_lookahead_or_execution_after_expiry(self):
        def allowed(seconds, confirmed=95):
            return vis.entry_clock_allows(decision=SLOT, visible=SLOT + timedelta(seconds=80),
                                          confirmed_at=SLOT + timedelta(seconds=confirmed),
                                          opportunity=SLOT + timedelta(seconds=seconds),
                                          expires=SLOT + timedelta(minutes=5))
        self.assertFalse(allowed(79, 61))
        self.assertFalse(allowed(95))
        self.assertTrue(allowed(95.001))
        self.assertFalse(allowed(300))
        self.assertFalse(vis.entry_clock_allows(
            decision=SLOT.replace(minute=28), visible=SLOT.replace(minute=29),
            confirmed_at=SLOT.replace(minute=29), opportunity=SLOT.replace(minute=31),
            expires=SLOT.replace(minute=33)))

    def test_schema_and_cron_are_additive(self):
        ensure_forward_cohort_schema(self.cur)
        statements = [call.args[0] for call in self.cur.execute.call_args_list]
        self.assertEqual(len(statements), 3)
        sql = "\n".join(statements)
        self.assertIn("PRIMARY KEY (epoch, observation_day, slot_key, strategy_id)", sql)
        self.assertIn("UNIQUE KEY uq_forward_manual_run (run_id)", sql)
        cron = Path("scripts/setup_kline_cron.sh").read_text(encoding="utf-8")
        self.assertEqual(cron.count("RESEARCH_PROVIDER_SLOT="), 5)
        self.assertEqual(cron.count("scripts.run_intraday_research_observation --slot"), 3)
        for slot in SPEC["fixed_slots"]:
            self.assertIn("--slot " + slot + " --apply", cron)
        self.assertIn("scripts.audit_provider_slots --register", cron)
        self.assertIn("scripts/run_observation_tape.py --enqueue", cron)
