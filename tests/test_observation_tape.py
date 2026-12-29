from __future__ import annotations

import json
import os
import unittest
from datetime import date, datetime, time, timedelta
from unittest.mock import Mock, patch

from app.data_ingestion import realtime_lifecycle as lifecycle
from app.jobs import durable_tasks
from app.orchestration import observation_tape_schema
from app.research import observation_tape as tape
from tests.test_selection_repository import FakeCursor, connection_factory


DAY = date(2025, 1, 6)
T = datetime.combine(DAY, time(11, 0))
A, B = "sh.600001", "sz.000001"
REGISTERED = {"missing": 0}


def target(codes, *, day=DAY, snapshot="s1", status="registered"):
    at = datetime.combine(day, time(11))
    return dict(snapshot_id=snapshot, codes_json=json.dumps(codes), codes_sha256=tape._digest(codes),
                decision_at=at, registered_at=at + timedelta(seconds=20), status=status)


def calendar(end):
    return [{"cal_date": d, "is_open": int(d.weekday() < 5)}
            for d in (DAY + timedelta(days=i) for i in range((end - DAY).days + 1))]


def complete(code=A):
    quotes = []
    for start in (time(9, 30), time(13)):
        for offset in range(121):
            minute = datetime.combine(DAY, start) + timedelta(minutes=offset)
            quotes.append(dict(
                code=code, quote_minute=minute, quote_time=minute, received_at=minute + timedelta(seconds=1),
                batch_id=str(minute), source="sample", is_stale=0, latest_price=10,
                volume=100, amount=1000, bid_price=9.9, ask_price=10.1,
            ))
    flows = [dict(code=code, provider_observed_at=slot, quote_minute=slot, quote_time=slot + timedelta(seconds=1),
                  received_at=slot + timedelta(seconds=1), batch_id="f" + str(slot), source="fund",
                  source_unit="元", net_amount=20, amount=150)
             for slot in sorted(tape._flow_slots(DAY))]
    return dict(code=code, method=tape.METHOD, day=str(DAY), quotes=quotes, flows=flows,
                bars=[], suspensions=[], executable=None, limit_status="unknown")


def receipt_set(item):
    return {
        dataset: {
            r["batch_id"]: dict(provider=r["source"], finished_at=r["received_at"],
                                slot_at=r["quote_minute"], collected_at=r["quote_time"],
                                published_at=r["received_at"], source_min=r[stamp], source_max=r[stamp],
                                received_at=r["received_at"])
            for r in item[key]
        } for dataset, key, stamp in [
            ("quote", "quotes", "quote_time"), ("moneyflow", "flows", "provider_observed_at")]
    }


class TapeTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {"RESEARCH_TAPE_ENABLED": "true"}))
        self.receipts = self.enterContext(patch(
            "app.data_ingestion.providers.receipts.batch_verified_publications", return_value={}))

    def test_migration_is_additive_and_disabled_requires_no_database(self):
        cur = FakeCursor()
        self.assertEqual(observation_tape_schema.ensure_observation_tape_schema(cur)["tables"],
                         list(observation_tape_schema.TABLES))
        self.assertTrue(all("CREATE TABLE IF NOT EXISTS" in sql for sql, _ in cur.executed))
        with patch.dict(os.environ, {"RESEARCH_TAPE_ENABLED": "false"}):
            tape.register_targets(None, snapshot_id="a", decision_at=T, codes=[A])
            self.assertIsNone(tape.retention_check(DAY, grace=True))
            self.assertEqual(tape.enqueue_day(DAY), {"status": "disabled"})
            with self.assertRaisesRegex(RuntimeError, "disabled"):
                tape.execute_tape({}, owns_job=lambda: True)

    def test_registration_is_atomic_deduplicated_and_never_changes(self):
        cur = FakeCursor(fetchone_values=[(T, tape._digest([A, B])), (T, tape._digest([A, B]))])
        tape.register_targets(cur, snapshot_id="s", decision_at=T, codes=[B, A, A])
        self.assertEqual(json.loads(cur.executed[0][1][-2]), [A, B])
        self.assertIn("ineligible_late", cur.executed[0][0])
        self.assertNotIn("selection_result", str(cur.executed))
        with self.assertRaisesRegex(ValueError, "conflict"):
            tape.register_targets(cur, snapshot_id="s", decision_at=T, codes=[B])
        tape.register_targets(None, snapshot_id="s", decision_at=T.replace(hour=16), codes=[B])

    def test_sse_sessions_union_unseen_controls_gap_and_delayed_exit_boundary(self):
        records = [target([A]), target([A, B], snapshot="s2")]
        last = DAY + timedelta(days=17)  # Thu Jan 23, D+13
        codes, scope = tape._scope(FakeCursor(fetchall_values=[calendar(last), records],
                                              fetchone_values=[REGISTERED]), last)
        self.assertEqual((codes, scope["registrations"], scope["issues"]), ([A, B], 2, {}))
        after = last + timedelta(days=1)
        cur = FakeCursor(fetchall_values=[calendar(after), records], fetchone_values=[REGISTERED])
        self.assertEqual(tape._scope(cur, after)[0], [])
        incomplete = calendar(last)
        del incomplete[1]
        codes, scope = tape._scope(FakeCursor(fetchall_values=[incomplete, records],
                                              fetchone_values=[REGISTERED]), last)
        self.assertEqual(codes, [A, B])
        self.assertEqual(scope["issues"], {"window_calendar_gap": 2})
        late = [target([A], status="ineligible_late"), {**target([A]), "codes_sha256": "bad"}]
        codes, scope = tape._scope(FakeCursor(fetchall_values=[calendar(DAY), late],
                                              fetchone_values=[REGISTERED]), DAY)
        self.assertEqual(codes, [])
        self.assertEqual(scope["issues"], {"ineligible_late": 1, "target_hash_mismatch": 1})

    def test_missing_registration_is_not_silent_no_targets(self):
        cur = FakeCursor(fetchall_values=[calendar(DAY), []], fetchone_values=[{"missing": 1}])
        codes, scope = tape._scope(cur, DAY)
        self.assertEqual(scope["issues"], {"registration_missing": 1})
        self.assertEqual(tape._insert(cur, DAY, codes, scope)["status"], "incomplete")

    def test_mixed_quality_is_not_imputed_and_no_real_trades(self):
        item = complete()
        self.assertEqual(tape._reasons(item), ["flow_clock_unverified", "flow_slot_gap", "quote_publication_unverified"])
        tape._attach_receipts(item, receipt_set(item))
        self.assertEqual(tape._reasons(item), [])
        item["quotes"][0]["bid_price"] = None
        item["quotes"][1]["batch_id"] = None
        item["quotes"][2]["received_at"] += timedelta(seconds=180)
        item["flows"][0]["provider_observed_at"] = None
        self.assertEqual(tape._reasons(item), ["flow_clock_unverified", "flow_slot_gap", "minute_gap",
                                              "quote_lineage", "unverified_book"])
        self.assertIsNone(item["executable"])

    def test_active_slots_include_prebuy_and_distinguish_missed_delayed_and_wrong_receipts(self):
        item = complete()
        self.assertIn(T - timedelta(minutes=2), tape._flow_slots(DAY))
        self.assertEqual(max(tape._flow_slots(DAY)).time(), time(15, 5))
        receipts = receipt_set(item)
        flow = item["flows"][1]
        receipts["moneyflow"][flow["batch_id"]]["slot_at"] += timedelta(minutes=1)
        tape._attach_receipts(item, receipts)
        self.assertEqual(tape._reasons(item), ["flow_slot_gap"])
        flow["slot_at"] = flow["quote_minute"]
        self.assertEqual(tape._reasons(item), [])
        item["flows"] = item["flows"][:1]
        self.assertEqual(tape._reasons(item), ["flow_slot_gap"])

    def test_after_raw_retention_seal_is_replayable_and_no_backfill_on_retry(self):
        item = complete()
        self.receipts.side_effect = list(receipt_set(item).values())
        regs = [target([A])]
        cur = FakeCursor(fetchall_values=[calendar(DAY), regs, item["quotes"], item["flows"], [], []],
                         fetchone_values=[None, REGISTERED])
        job = dict(method=tape.METHOD, trade_date=str(DAY))
        with patch.object(tape, "mysql_conn", connection_factory(cur)):
            result = tape.execute_tape(job, owns_job=lambda: True)
        self.assertEqual(result["status"], "sealed")
        sql = str(cur.executed)
        self.assertIn("stock_realtime_intraday", sql)
        self.assertNotIn("stock_realtime_snapshot", sql)
        self.assertNotIn("selection_result", sql)
        day, code, status, reasons, data, digest = cur.executed_many[0][1][0]
        row = dict(trade_date=day, code=code, status=status, reasons_json=reasons,
                   payload_gzip=bytes.fromhex(data), payload_sha256=digest)
        self.assertEqual(tape.decode_slice(row)["quotes"][0]["batch_id"], item["quotes"][0]["batch_id"])
        manifest = dict(status=result["status"], summary_json=json.dumps(result),
                        summary_sha256=tape._digest(result))
        retry = FakeCursor(fetchone_values=[manifest, REGISTERED, manifest, {"n": 1},
                                           REGISTERED, manifest, {"n": 1}],
                           fetchall_values=[calendar(DAY), regs, [row], calendar(DAY), regs, []])
        with patch.object(tape, "mysql_conn", connection_factory(retry)), patch.object(
            tape, "mysql_read_conn", connection_factory(retry)
        ):
            self.assertTrue(tape.execute_tape(job, owns_job=lambda: True)["integrity_verified"])
            self.assertEqual(tape.audit_day(DAY)["reason"], "integrity_error")
        self.assertNotIn("stock_realtime_intraday", str(retry.executed))
        self.assertNotIn("INSERT", str(retry.executed))
        with self.assertRaisesRegex(ValueError, "membership"):
            tape.decode_slice({**row, "code": B})
        with self.assertRaisesRegex(ValueError, "checksum"):
            tape.decode_slice({**row, "payload_sha256": "wrong"})

    def test_loss_of_lease_before_manifest_forces_rollback(self):
        cur = FakeCursor()
        with self.assertRaisesRegex(RuntimeError, "ownership lost"):
            tape._insert(cur, DAY, [A], {}, owns_job=Mock(side_effect=[True, False]))
        self.assertEqual(len(cur.executed_many), 1)
        self.assertNotIn("INSERT INTO research_tape_day", str(cur.executed))

    def test_missing_receipt_or_mutated_rows_never_inherit_visibility(self):
        item = complete()
        receipts = receipt_set(item)
        item["quotes"][0]["received_at"] += timedelta(seconds=1)
        item["quotes"][1]["source"] = "other"
        item["quotes"][2]["batch_id"] = "mixed"
        item["flows"][0]["source_unit"] = None
        tape._attach_receipts(item, receipts)
        for quote in item["quotes"][:3]:
            self.assertNotIn("published_at", quote)
        self.assertEqual(tape._reasons(item), ["flow_fields", "quote_publication_unverified"])

    def test_clock_and_calendar_gaps_never_report_verified_empty_day(self):
        cur = FakeCursor(fetchall_values=[[], []], fetchone_values=[REGISTERED, None])
        with patch.object(tape, "mysql_read_conn", connection_factory(cur)):
            report = tape.audit_day(DAY)
        self.assertEqual(report["status"], "unsealed")
        self.assertEqual(report["issues"], {"calendar_missing": 1})
        self.assertFalse(report["strict_evaluation"])
        self.assertNotIn("INSERT", str(cur.executed))

    def test_quotas_have_terminal_gap_rows_and_worker_alert(self):
        cur = FakeCursor(fetchall_values=[calendar(DAY), [target([A, B])]], fetchone_values=[None, REGISTERED])
        with patch.object(tape, "mysql_conn", connection_factory(cur)), patch.object(
            tape, "MAX_CODES", 1
        ), patch.object(tape, "MAX_DAY_BYTES", 1), self.assertLogs(tape.logger, level="WARNING"):
            with self.assertRaisesRegex(RuntimeError, "incomplete"):
                tape.execute_tape(dict(method=tape.METHOD, trade_date=str(DAY)), owns_job=lambda: True)
        summary = json.loads(cur.executed[-1][1][2])
        self.assertEqual(summary["reasons"], {"byte_quota": 1, "code_quota": 1})
        self.assertEqual((summary["expected"], summary["captured"], summary["incomplete"]), (2, 0, 2))
        self.assertEqual(len(cur.executed_many[0][1]), 2)

    def test_retention_bounds_grace_and_seals_missing_worker_without_source_scans(self):
        cur = FakeCursor(fetchall_values=[calendar(DAY), [target([A])]] * 2, fetchone_values=[REGISTERED, None] * 2)
        with patch.object(tape, "mysql_conn", connection_factory(cur)), self.assertLogs(
            tape.logger, level="WARNING"
        ):
            self.assertEqual(tape.retention_check(DAY, grace=True)["status"], "pending")
            self.assertEqual(tape.retention_check(DAY, grace=False)["reasons"], {"retention_deadline": 1})
        self.assertNotIn("stock_realtime_intraday", str(cur.executed))
        dates = [DAY + timedelta(days=i) for i in range(4)]
        with patch.object(lifecycle, "_date_rows", return_value=dates), patch.object(
            lifecycle, "_rollup_complete", return_value=True
        ), patch.object(lifecycle, "_delete_trade_date", return_value={"method": "delete"}) as delete, patch.object(
            tape, "retention_check", side_effect=[{"status": "incomplete"}, {"status": "pending"}]
        ) as guard:
            actions = lifecycle.apply_retention()["raw"]
        self.assertEqual([c.kwargs["grace"] for c in guard.call_args_list], [False, True])
        self.assertEqual(actions[1]["method"], "protected_pending_research_tape")
        delete.assert_called_once_with("stock_realtime_intraday", dates[0])

    def test_retention_rechecks_slices_and_gives_one_session_on_corruption(self):
        scope = {"expected": 1, "status": "sealed"}
        cur = FakeCursor(fetchone_values=[{"n": 0}, {"n": 0}])
        with patch.object(tape, "mysql_conn", connection_factory(cur)), patch.object(
            tape, "_scope", return_value=([A], scope)
        ), patch.object(tape, "_manifest", return_value=scope), self.assertLogs(tape.logger, level="WARNING"):
            self.assertEqual(tape.retention_check(DAY, grace=True)["status"], "pending")
            self.assertEqual(tape.retention_check(DAY, grace=False),
                             {"status": "incomplete", "reason": "integrity_error"})
        self.assertNotIn("INSERT", str(cur.executed))

    def test_queue_idempotency_cutoff_and_durable_dispatch(self):
        with self.assertRaisesRegex(ValueError, "15:08"):
            tape.enqueue_day(date.max)
        with patch.object(durable_tasks.DurableTaskRepository, "enqueue_spec") as enqueue:
            tape.enqueue_day(DAY)
            tape.enqueue_day(DAY)
        a, b = [call.args[0] for call in enqueue.call_args_list]
        self.assertEqual(a.idempotency_key, b.idempotency_key)
        self.assertEqual(a.job_type, durable_tasks.OBSERVATION_TAPE_JOB)
        with patch.object(tape, "execute_tape", return_value={"status": "sealed"}) as worker:
            result = durable_tasks.DurableTaskService()._dispatch(
                a.job_type, a.payload, task_id="id", worker_id="worker")
        self.assertEqual(result["status"], "sealed")
        self.assertEqual(worker.call_args.args[0], a.payload)


if __name__ == "__main__":
    unittest.main()
