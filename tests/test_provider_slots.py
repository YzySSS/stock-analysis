"""No market, clock, filesystem, network or database dependencies."""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import unittest
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import requests

from app.data_ingestion.news_history import live_receipts
from app.data_ingestion.providers import receipts as r
from app.data_ingestion.providers.paging import FeedFailure
from app.data_ingestion.providers.publication import CommitUnconfirmed, CoverageError
from app.orchestration.provider_receipts_schema import ensure_provider_receipts_schema
from app.shared.task_log import _serialize_metadata
from app.stock_selection.repository import SelectionRepository
from scripts import audit_provider_slots as cli
from scripts import run_market_opinion_update as news
from scripts import run_realtime_moneyflow_update as flow
from scripts import run_realtime_snapshot_update as spot


SLOT = datetime(2026, 12, 14, 11)
NOW = SLOT + timedelta(seconds=20)
DAY = SLOT.date()
EARLY = SLOT.replace(hour=8, minute=40)
EOD = SLOT.replace(hour=16, minute=15)
FIELDS = """slot_at dataset run_id attempt_no event_kind attempt_id retry_parent_id routing_hash
            provider batch_id started_at finished_at collected_at received_at source_min source_max
            published_at outcome evidence_json""".split()


def plan(is_open=True):
    slots = r.schedule(DAY, is_open)
    digest = r.schedule_hash(slots)
    routes = {d: r.routing_hash(d) for d in r.DATASETS}
    return [dict(slot_at=t, dataset=d, eligible=eligible, schedule_version=r.VERSION,
                 calendar_open=is_open, schedule_hash=digest, routing_hash=routes[d], registered_at=EARLY)
            for (t, d), eligible in slots.items()]


def coverage():
    return dict(phase="before_commit", provider_time_verified=True,
                **{k: {"expected": 100, "covered": 98} for k in ("all", "sh_sz", "sh", "sz")})


def publish(attempt, *, metadata=None, audit=None):
    attempt.publishing([SimpleNamespace(received_at=NOW, quote_time=SLOT)], r.SPOT, "batch1")
    attempt.committed({"publication_audit": audit or coverage(), "published_rows": 98})
    attempt.finish("published", metadata if metadata is not None else {"run_id": "run1"})


def db_cursor(factory):
    return factory.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value


class ProviderSlotsTests(unittest.TestCase):
    def setUp(self):
        self.rows = []
        self.enterContext(patch.dict(os.environ, RESEARCH_PROVIDER_RECEIPTS_ENABLED="true",
                                     RESEARCH_PROVIDER_SLOT="2026-12-14T11:00+08:00"))
        self.clock = self.enterContext(patch.object(r, "now", return_value=NOW))
        self.write = self.enterContext(patch.object(
            r, "_persist", side_effect=lambda v: self.rows.append(dict(zip(FIELDS, v, strict=True)))))
        self.enterContext(patch("builtins.print"))

    def summary(self, **kwargs):
        return cli.reconcile(DAY, plan(), self.rows, is_open=True, at=EOD, **kwargs)

    def test_calendar_cron_denominators_include_prebuy_funds_and_missing_starts(self):
        slots = r.schedule(DAY, True)
        self.assertEqual(len(slots), 535)
        self.assertEqual(Counter(k for (_, k), ok in slots.items() if ok),
                         dict(quote=260, moneyflow=54, news=28))
        for h, m in [(10, 58), (13, 28), (14, 28)]:
            self.assertTrue(slots[SLOT.replace(hour=h, minute=m), "moneyflow"])
        self.assertFalse(slots[SLOT.replace(minute=30), "quote"])
        self.assertFalse(slots[SLOT.replace(hour=12), "moneyflow"])
        self.assertFalse(any(r.schedule(DAY, False).values()))
        self.assertEqual(r.schedule(DAY - timedelta(days=1), True), {})
        result = self.summary()
        self.assertEqual(result["datasets"]["quote"]["states"], {"missing_start": 260})
        self.assertEqual(result["quote_gap_seconds"], {"am": 7200, "pm": 7020})
        template = Path("scripts/setup_kline_cron.sh").read_text(encoding="utf-8")
        self.assertEqual(template.count("RESEARCH_PROVIDER_SLOT="), 5)
        self.assertIn("scripts.audit_provider_slots --register", template)

    @patch.object(r, "mysql_conn")
    def test_plan_immutable_before_open_and_missing_calendar_blocks(self, connect):
        c = db_cursor(connect)
        self.clock.return_value = EARLY
        c.fetchall.side_effect = [[], [{"is_open": 1}], [], [{"is_open": 1}], plan(),
                                  [{"is_open": 1}], plan(), [{"is_open": 1}], []]
        with self.assertRaisesRegex(ValueError, "calendar"):
            r.register(DAY)
        self.assertEqual(r.register(DAY)["status"], "registered")
        self.assertEqual(len(c.executemany.call_args.args[1]), 535)
        self.assertEqual(r.register(DAY)["status"], "matched")
        with patch.dict(os.environ, PROVIDER_ROUTING_QUOTE="different"):
            with self.assertRaisesRegex(ValueError, "drift"):
                r.register(DAY)
        self.clock.return_value = SLOT
        with self.assertRaisesRegex(ValueError, "window"):
            r.register(DAY)
        c.executemany.assert_called_once()

    def test_no_registration_cannot_be_forged_by_running_collectors(self):
        with r.Attempt("quote", "run1", r.SPOT) as a:
            a.request()
            publish(a)
        blocked = cli.reconcile(DAY, [], self.rows, is_open=True, at=EOD)
        self.assertEqual(blocked["status"], "blocked")
        self.assertIn("missing_registration", blocked["problems"])
        self.assertIsNone(blocked["datasets"]["quote"]["verified_ratio"])
        self.assertEqual(blocked["datasets"]["quote"]["verified_at_publication"], 0)
        drift = plan()
        drift[0]["registered_at"] = SLOT
        self.assertEqual(cli.reconcile(DAY, drift, self.rows, is_open=True, at=EOD)["status"], "blocked")

    @patch.object(r, "mysql_conn")
    def test_disabled_manual_dryrun_invalid_slots_never_write(self, conn):
        with patch.dict(os.environ, RESEARCH_PROVIDER_RECEIPTS_ENABLED="false"):
            self.assertEqual(cli.main(["--register"]), 0)
            self.assertEqual(cli.main([]), 0)
            r.Attempt("quote", "manual", r.SPOT).request()
        conn.assert_not_called()
        r.Attempt("news", "dry", "newsnow", scheduled=False).request()
        for value in ("", "2026-12-14T11:01+08:00", "2026-12-14T11:00Z", "2026-12-13T11:00+08:00"):
            with patch.dict(os.environ, RESEARCH_PROVIDER_SLOT=value), patch.object(r.LOG, "warning"):
                r.Attempt("quote", "manual", r.SPOT).request()
        self.write.assert_not_called()

    def test_early_locks_and_circuit_appear_without_task_log_or_requests(self):
        for script, lock in [(spot, "acquire_mysql_advisory_lock"),
                             (flow, "acquire_mysql_advisory_lock"), (news, "acquire_lock")]:
            with patch.object(script, lock, return_value=None), patch.object(script, "TaskRunLogger") as logger, \
                    patch.object(script, "datetime", wraps=datetime) as dt, patch.object(sys, "argv", ["script"]):
                dt.now.return_value = NOW
                script.main()
                logger.return_value.start.assert_not_called()
        args = SimpleNamespace(force=False, fetch_timeout_seconds=5)
        with patch.object(spot, "load_state", return_value={}), \
                patch.object(spot, "should_skip_for_degrade", return_value=(True, "cooldown")), \
                patch.dict(os.environ, REALTIME_QUOTE_FALLBACK_FILE=""), \
                r.Attempt("quote", "run1", r.SPOT) as a:
            spot._collect(args, Mock(), "run1", NOW, Mock(), a)
        self.assertEqual(Counter(rw["outcome"] for rw in self.rows if rw["event_kind"] == "finish"),
                         dict(lock_conflict=3, circuit_open=1))
        self.assertEqual(self.summary()["datasets"]["quote"]["provider_reads"], 0)

    def test_two_attempts_one_publication_and_immutable_parent(self):
        with r.Attempt("quote", "run1", r.SPOT) as a:
            progress = {}
            a.request(progress)
            a.failed(FeedFailure("quote", requests.ReadTimeout("private"), progress))
            a.fallback("bridge_vendor")
            a.publishing([SimpleNamespace(received_at=SLOT, quote_time=SLOT)], "bridge_vendor", "b")
            a.committed({"publication_audit": coverage(), "published_rows": 98})
            a.finish("published", {"run_id": "run1"})
            a.finish("failed")
        self.assertEqual(len(self.rows), 6)
        self.assertNotIn("private", str(self.rows))
        self.assertEqual(self.rows[3]["retry_parent_id"], self.rows[0]["attempt_id"])
        data = self.summary(details=True)["datasets"]["quote"]
        self.assertEqual((data["provider_reads"], data["published_slots"], data["verified_at_publication"]),
                         (2, 1, 1))
        self.assertEqual(data["outcomes"], {"failed": 1, "published": 1})
        self.assertEqual(data["verified_ratio"], 1 / 260)

    def test_stale_future_missing_or_low_coverage_and_duplicate_receipts_not_usable(self):
        with r.Attempt("quote", "run1", r.SPOT) as a:
            a.request()
            publish(a)
        c = Mock()
        row = self.rows[-1]
        c.fetchall.return_value = [row]
        verify = lambda: r.verified_publication(c, dataset="quote", batch_id="batch1", decision_at=NOW)
        self.assertTrue(verify())
        sql, args = c.execute.call_args.args
        self.assertEqual(sql.count("%s"), len(args))
        self.assertIn("r.finished_at <= %s", sql)
        for wrong in ([], [row, row], [dict(row, source_min=None)],
                      [dict(row, source_min=NOW - timedelta(seconds=181))],
                      [dict(row, source_max=NOW + timedelta(seconds=1))]):
            c.fetchall.return_value = wrong
            self.assertFalse(verify())
        bad = r.evidence(row)
        bad["coverage"]["sz"]["covered"] = 97
        c.fetchall.return_value = [dict(row, evidence_json=bad)]
        self.assertFalse(verify())
        self.assertEqual(self.summary()["datasets"]["quote"]["verified_at_publication"], 1)
        self.rows.pop()
        self.assertEqual(self.summary()["datasets"]["quote"]["states"]["incomplete"], 1)

    def test_ths_cannot_gain_provider_time_even_with_full_coverage(self):
        with r.Attempt("moneyflow", "run1", r.FLOW) as a:
            a.request()
            a.publishing([SimpleNamespace(received_at=NOW, quote_time=SLOT, provider_observed_at=None)], r.FLOW, "b")
            a.committed({"publication_audit": coverage()})
            a.finish("published", {"run_id": "run1"})
        row = self.rows[-1]
        self.assertIsNone(row["source_min"])
        self.assertFalse(r.verified_clock(row, NOW))
        row.update(source_min=SLOT, source_max=SLOT)
        self.assertFalse(r.verified_clock(row, NOW))
        row.update(provider="licensed_vendor")
        self.assertFalse(r.verified_clock(row, NOW))
        row.update(collected_at=SLOT + timedelta(seconds=1))
        self.assertTrue(r.verified_clock(row, NOW))

    def test_one_read_per_tape_day_no_ambiguous_batch_or_untrusted_feed(self):
        with r.Attempt("quote", "run1", r.SPOT) as a:
            a.request()
            publish(a)
        row = self.rows[-1]
        c = Mock()
        c.fetchall.return_value = [
            row, dict(row, batch_id="dup"), dict(row, batch_id="dup"),
            dict(row, batch_id="stale", source_min=NOW - timedelta(minutes=4)),
        ]
        data = r.batch_verified_publications(c, dataset="quote", day=DAY)
        c.execute.assert_called_once()
        sql, args = c.execute.call_args.args
        self.assertEqual(sql.count("%s"), len(args))
        self.assertEqual(set(data), {"batch1"})
        self.assertEqual(data["batch1"]["source_min"], SLOT)
        self.assertEqual(data["batch1"]["slot_at"], SLOT)
        self.assertEqual(data["batch1"]["collected_at"], NOW)
        self.assertNotIn("evidence_json", data["batch1"])

    def test_bridge_reread_rejection_is_not_a_duplicate_but_unknown_commit_is(self):
        with r.Attempt("quote", "run1", "bridge_test") as a:
            a.request()
            a.publishing([SimpleNamespace(received_at=NOW, quote_time=SLOT)], "bridge_test", "b1")
            a.committed({"publication_audit": coverage(), "published_rows": 98})
            a.finish("published", {"run_id": "run1"})
        original = list(self.rows)
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.row_factory = sqlite3.Row
        db.execute("CREATE TABLE provider_attempt_receipt (" + ",".join(FIELDS) + ")")
        db.execute("""CREATE TABLE provider_schedule_slot
                      (slot_at,dataset,eligible,calendar_open,registered_at,routing_hash)""")
        db.execute("INSERT INTO provider_schedule_slot VALUES (?,?,?,?,?,?)",
                   (str(SLOT), "quote", 1, 1, str(EARLY), r.routing_hash("quote")))
        cur = Mock()

        def query(sql, args):
            sql = sql.replace("%s", "?").replace("TIMESTAMPADD(MINUTE,1,f.slot_at)",
                                                 "datetime(f.slot_at,'+1 minute')")
            records = db.execute(sql, [str(x) for x in args]).fetchall()
            cur.fetchall.return_value = [next(v for v in self.rows if v["attempt_id"] == row["attempt_id"]
                                              and v["event_kind"] == "finish") for row in records]

        cur.execute.side_effect = query
        for error, allowed in [(ValueError("superseded"), True), (CommitUnconfirmed("unknown"), False)]:
            self.rows[:] = original
            with r.Attempt("quote", "run2", "bridge_test") as a:
                a.request()
                a.publishing([SimpleNamespace(received_at=NOW, quote_time=SLOT)], "bridge_test", "b1")
                a.failed(error)
            db.execute("DELETE FROM provider_attempt_receipt")
            db.executemany("INSERT INTO provider_attempt_receipt VALUES (" + ",".join("?" for k in FIELDS) + ")",
                           [[str(v) if isinstance(v, datetime) else v for v in row.values()] for row in self.rows])
            self.assertEqual(r.verified_publication(cur, dataset="quote", batch_id="b1", decision_at=NOW), allowed)
            self.assertEqual("b1" in r.batch_verified_publications(cur, dataset="quote", day=DAY), allowed)

    def test_funds_grace_uses_last_observed_session_and_expires_after_seal(self):
        previous = DAY - timedelta(days=3)  # Friday before Monday
        c = Mock()
        with patch.dict(os.environ, RESEARCH_TAPE_ENABLED="false"):
            self.assertEqual(flow._history_cutoff(c, str(DAY), 1), str(DAY))
            c.execute.assert_not_called()
        with patch.dict(os.environ, RESEARCH_TAPE_ENABLED="true"):
            for status in (None, "incomplete", "sealed", "no_targets"):
                c.fetchone.return_value = (previous, status)
                expected = DAY if status in ("sealed", "no_targets") else previous
                self.assertEqual(flow._history_cutoff(c, str(DAY), 1), str(expected))
            sql, params = c.execute.call_args.args
            self.assertIn("MAX(trade_date)", sql)
            self.assertEqual(params, (str(DAY),))
            c.fetchone.return_value = (None, None)
            self.assertEqual(flow._history_cutoff(c, str(DAY), 1), str(DAY))
            c.fetchone.return_value = (previous, None)
            self.assertEqual(flow._history_cutoff(c, str(DAY), 6), str(DAY - timedelta(days=5)))

    def test_window_never_backdates_late_publication_or_selects_prior_good_batch(self):
        with patch.dict(os.environ, RESEARCH_PROVIDER_SLOT="2026-12-14T10:59+08:00"):
            self.clock.return_value = SLOT - timedelta(seconds=1)
            with r.Attempt("quote", "run1", r.SPOT) as a:
                a.request()
                a.publishing([SimpleNamespace(received_at=r.now(), quote_time=r.now())], r.SPOT, "b")
                a.committed({"publication_audit": coverage(), "published_rows": 98})
                a.finish("published", {"run_id": "run1"})
        self.clock.return_value = NOW
        with r.Attempt("quote", "run2", r.SPOT) as a:
            a.request()
            publish(a, metadata={"run_id": "run2"})
        report = self.summary()["windows"]
        self.assertEqual(report["11:00"]["quote"]["slot"], "10:59")
        self.assertEqual(report["11:00"]["quote"]["status"], "clock_verified")
        self.assertEqual(report["13:30"]["quote"]["status"], "stale")
        self.rows[2]["finished_at"] = NOW
        self.assertEqual(self.summary()["windows"]["11:00"]["quote"]["status"], "late_receipt")

    def test_receipt_with_mismatched_task_is_never_accepted(self):
        with r.Attempt("quote", "run1", r.SPOT) as a:
            a.request()
            publish(a, metadata={"run_id": "another"})
        self.assertEqual(self.summary()["datasets"]["quote"]["states"]["incomplete"], 1)
        self.assertFalse(r.verified_clock(self.rows[-1], NOW))

    def test_transport_failures_commit_unknown_and_coverage_are_explicit(self):
        for status in (401, 403, 429):
            progress = {}
            with r.Attempt("quote", str(status), r.SPOT) as a:
                a.request(progress)
                a.failed(FeedFailure("quote", requests.HTTPError(response=Mock(status_code=status)), progress))
            self.assertEqual(r.evidence(self.rows[-1])["transport"]["failure_class"], "access")
        for error in [CoverageError({"phase": "before_write"}), CommitUnconfirmed("private")]:
            with self.assertRaises(type(error)), r.Attempt("quote", type(error).__name__, r.SPOT) as a:
                a.request()
                raise error
        report = self.summary()["datasets"]["quote"]
        self.assertEqual(report["outcomes"], {"failed": 3, "coverage_rejected": 1, "commit_unknown": 1})
        self.assertEqual(report["states"]["commit_unknown"], 1)
        self.assertEqual(report["published_slots"], 0)

    @patch.object(r, "mysql_read_conn")
    def test_news_digest_binds_original_task_and_marker_only_cannot_hide_version(self, reader):
        meta = dict(run_id="run1", status="success", as_of=NOW, summary_published=True,
                    news_history_archive=live_receipts([dict(status="sealed", sha256="a"*64,
                    provider="newsnow.cls", rows=1, sealed_at=NOW.isoformat())]))
        data = json.loads(_serialize_metadata(meta))
        c = db_cursor(reader)
        for payload in (meta, dict(meta, extra=["private"*1000]*100)):
            with r.Attempt("news", "run1", "newsnow") as a:
                a.request()
                a.news_response("cls", [SimpleNamespace(published_at=SLOT)])
                a.news_summary()
                a.finish("published", payload)
            row = self.rows[-1]
            self.assertNotIn("private", row["evidence_json"])
            self.assertEqual(r.evidence(row)["metadata_digest"], r.fingerprint(json.loads(_serialize_metadata(payload))))
            c.fetchall.return_value = [row]
            if payload is meta:
                r.verify_news_tasks([data], NOW)
                with self.assertRaises(ValueError):
                    r.verify_news_tasks([dict(data, summary_published=False)], NOW)
            else:
                self.assertTrue(r.evidence(row)["truncated"])
                with self.assertRaises(ValueError):
                    r.verify_news_tasks([data], NOW)
        c.fetchall.return_value = [dict(run_id="r", metadata_json={"_task_log_metadata": {"truncated": True}})]
        pit = {}
        SelectionRepository(read_connection_factory=reader, replay_evidence=pit).capture_news_runs(NOW)
        self.assertEqual(pit["news_runs"], {"status": "truncated"})

    def test_late_start_or_routing_change_cannot_repair_prior_slot(self):
        self.clock.return_value = SLOT + timedelta(minutes=1)
        with r.Attempt("quote", "run1", r.SPOT) as a:
            a.request()
            publish(a)
        self.assertEqual(self.summary()["datasets"]["quote"]["states"]["late_start"], 1)
        with patch.dict(os.environ, PROVIDER_ROUTING_QUOTE="different"):
            self.assertEqual(self.summary()["datasets"]["quote"]["states"]["routing_drift"], 1)

    def test_journal_failure_does_not_repeat_or_hide_market_commit(self):
        self.write.side_effect = RuntimeError("private")
        with self.assertLogs(r.LOG, level="WARNING") as logged, r.Attempt("quote", "run1", r.SPOT) as a:
            a.request()
            publish(a)
        self.assertNotIn("private", str(logged.output))
        self.assertEqual(self.write.call_count, 3)
        self.assertEqual(self.summary()["datasets"]["quote"]["states"], {"missing_start": 260})

    @patch.object(r, "mysql_conn")
    def test_insert_only_journal_and_additive_schema(self, factory):
        c = db_cursor(factory)
        ensure_provider_receipts_schema(c)
        self.assertEqual(c.execute.call_count, 2)
        for call in c.execute.call_args_list:
            self.assertIn("CREATE TABLE IF NOT EXISTS", call.args[0])
            self.assertIn("PRIMARY KEY", call.args[0])
        self.write.side_effect = None
        with patch.object(r, "_persist", self.persist):
            with r.Attempt("quote", "run1", r.SPOT) as a:
                a.finish("lock_conflict")
        for call in c.execute.call_args_list[2:]:
            sql, args = call.args
            self.assertIn("INSERT INTO provider_attempt_receipt", sql)
            self.assertNotIn("UPDATE", sql)
            self.assertEqual(sql.count("%s"), len(args))

    persist = staticmethod(r._persist)
