from __future__ import annotations

import gzip
import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from app.backtest.r4_inputs import project_inputs, projection_diagnostics
from app.backtest.sentiment_evidence import EvidenceArchive, archiving_materializer
from app.backtest.sentiment_replay import digest
from app.data_ingestion.news_history import NewsHistoryArchive, capture_news, live_receipts
from app.stock_selection.repository import SelectionRepository
from app.strategies.active.sentiment_shadow import input_blocks, price_path
from app.stock_selection.sentiment_v06_intraday import summarize_intraday_path
from app.data_ingestion.providers.adapters.local import SPOT
from tests.test_selection_repository import FakeCursor, connection_factory

CODE = "sh.600000"
DECISION = datetime(2026, 12, 14, 13, 32, 2, 27144)
SOURCE = "2026-12-14 13:00:00"
OBSERVED = "2026-12-14 13:03:00.123456"
SEALED = "2026-12-14 13:03:00.234567"
AS_OF = "2026-12-14 13:30:28"


class R4InputsTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.inputs = EvidenceArchive(root/"inputs")
        self.news = NewsHistoryArchive(root/"news")
        self.article = dict(source_id="cls", title="测试", published_at=SOURCE, raw_id=9)
        self.vendor = dict(id="9", url="https://example.invalid/a", title="测试", pubDate=SOURCE)
        self.minutes = [
            dict(code=CODE, trade_date="2026-12-14", quote_time=f"2026-12-14 13:{i}:01",
                 quote_minute=f"2026-12-14 13:{i}:00", received_at=f"2026-12-14 13:{i}:20",
                 created_at=f"2026-12-14 13:{i}:21", freshness_seconds=19, batch_id=f"b{i}",
                 source=SPOT, is_stale=0, volume=i*10, amount=i*100, latest_price=10)
            for i in (29, 30, 31)
        ]
        self.row = dict(code=CODE, decision_as_of=str(DECISION), opinion_stock_news=[self.article],
                        opinion_as_of_datetime=AS_OF, opinion_sector_name="测试板块", opinion_sector_type="theme",
                        intraday_path=summarize_intraday_path(self.minutes, decision_as_of=DECISION),
                        realtime_batch_id="b31", realtime_quote_time=self.minutes[-1]["quote_time"],
                        realtime_received_at=self.minutes[-1]["received_at"], realtime_price=10)
        self.ref = dict(self.article, stock_code=CODE, item_id="9", url=self.vendor["url"],
                        raw_updated_at="2026-12-14 13:04:00", ref_created_at=AS_OF,
                        snapshot_id=1, rank_no=1, sector_name="测试板块", sector_type="theme",
                        as_of_datetime=AS_OF, vendor_sha256=digest(self.vendor))
        self.pit = dict(news_refs=[self.ref], minute_rows=self.minutes + [{"code": "sz.000001"}])

    def seal(self, *, legacy=False):
        value = dict(rows=[self.row], decision_as_of=str(DECISION))
        if not legacy:
            value["pit_v1"] = self.pit
        return self.inputs.put("inputs", value)["sha256"]

    def live(self, source=SOURCE, observed=OBSERVED, sealed=SEALED, mode="live_observation", **changes):
        payload = dict(title="测试", source_id="cls", url=self.ref["url"], item_id="9",
                       raw=dict(self.vendor, pubDate=source), **changes)
        with patch("app.data_ingestion.news_history.local_now", return_value=sealed):
            return capture_news([payload], provider="newsnow.cls", archive=self.news, mode=mode,
                                observed_at=observed)["sha256"]

    def project(self, *keys):
        key = self.seal()
        return project_inputs(self.inputs, key, news_archive=self.news, news_keys=keys,
                              expected_pit_sha256=digest({"inputs": key, "pit_v1": self.pit}))[0]

    def test_project_sealed_minutes_and_live_article_without_rewriting_frozen_rows(self):
        news_key = self.live()
        result = self.project(news_key)
        self.assertEqual(result["minute_rows"], self.minutes)
        self.assertEqual(price_path(result, DECISION, None)["data_status"], "complete")
        proof = result["opinion_stock_news"][0]
        self.assertEqual((proof["source_time"], proof["received_at"], proof["available_at"]),
                         (SOURCE, OBSERVED, SEALED))
        self.assertEqual(proof["news_archive_sha256"], news_key)
        self.assertNotIn("first_seen_at", proof)
        self.assertNotIn("news_clock", input_blocks(result, DECISION))
        self.assertIn("realtime_mf_clock_or_batch", input_blocks(result, DECISION))
        self.assertEqual(self.inputs.load("inputs", digest([self.row]))["rows"], [self.row])

    def test_new_receipt_chain_no_substitution_or_dropped_revision(self):
        archive_key = self.live()
        receipt = dict(sha256=archive_key, status="sealed", rows=1, provider="newsnow.cls", sealed_at=SEALED)
        task = dict(run_id="news_daily", as_of=AS_OF, status="success", sources=["cls"],
                    summary_published=True, news_history_archive=live_receipts([receipt]))
        cursor = FakeCursor(fetchall_values=[[dict(run_id=task["run_id"], metadata_json=json.dumps(task))]])
        repo = SelectionRepository(connection_factory=connection_factory(cursor), replay_evidence=self.pit)
        repo.capture_news_runs(DECISION)
        key = self.seal()
        def project(**kwargs):
            return project_inputs(self.inputs, key, news_archive=self.news,
                                  expected_pit_sha256=digest({"inputs": key, "pit_v1": self.pit}), **kwargs)[0]
        self.assertEqual(project(news_receipts=[task])["opinion_stock_news"][0]["news_archive_sha256"], archive_key)
        for invalid in (dict(news_keys=[archive_key]), dict(news_receipts=[]), dict(news_receipts=[task, task]),
                        dict(news_receipts=[dict(task, as_of=SOURCE)]), dict(news_receipts=[dict(task, status="failed")])):
            with self.assertRaises(ValueError):
                project(**invalid)

    def test_operator_audit_requires_independent_manifest_read_view_and_publication(self):
        from scripts import audit_intraday_evidence as cli
        news = dict(run_id="news", as_of=AS_OF, status="success", sources=["cls"],
                    summary_published=True, news_history_archive=live_receipts([dict(
                        sha256=self.live(), status="sealed", rows=1, provider="newsnow.cls", sealed_at=SEALED)]))
        self.pit["news_runs"] = dict(status="complete", scope="same_day_visible_summaries",
                                     receipts={"news": digest(news)})
        key = self.inputs.put("inputs", dict(rows=[self.row], source_manifest_ids=[1],
                              decision_as_of=str(DECISION), pit_v1=self.pit))["sha256"]
        task = dict(snapshot_id="s", strategy_id="a_share_sentiment_v06", strategy_version="0.6.0",
                    decision_as_of=str(DECISION), published_at="2026-12-14 13:32:20", status="success",
                    clock_mode="intraday")
        sources = [dict(id=i, dataset_name=name, source_event_time_max=SOURCE, received_at=OBSERVED,
                        status="published", quality_status="passed", payload_hash=key)
                   for i, name in enumerate(("daily_kline", "sentiment_selection_input"), 1)]
        manifest = dict(task, status="ready", strategy_config_hash="c", implementation_hash="i",
                        quality_status="passed", candidate_count=0, coverage_ratio=.99,
                        metadata_json={"input_read_view_hash": key}, source_manifest_ids_json=[1, 2])
        snapshot = self.inputs.put("snapshot", dict(manifest=manifest, candidates=[], sources=sources))
        task["evidence_archive"] = dict(status="sealed", events=[
            dict(status="sealed", stage="inputs", sha256=key, pit_sha256=digest({"inputs": key, "pit_v1": self.pit})),
            dict(status="sealed", stage="snapshot", sha256=snapshot["sha256"], snapshot_id="s")])
        with patch.object(cli, "_read_tasks", side_effect=[[task], [news], [task]]), \
                patch.object(cli, "EvidenceArchive", return_value=self.inputs), \
                patch.object(cli, "NewsHistoryArchive", return_value=self.news):
            result = cli.inspect_run("example")
            self.assertEqual(result["stock_news_bound"], 1)
            self.assertNotIn(CODE, json.dumps(result))
            task["published_at"] = task["decision_as_of"]
            with self.assertRaisesRegex(ValueError, "identity mismatch"):
                cli.inspect_run("example")

    def test_projection_diagnostics_separates_truncation_and_rejects_mixed_windows(self):
        row = self.project(self.live())
        row["candidate_lanes"] = ["direct_catalyst"]
        other = dict(row, code="sz.000002", minute_rows=[], opinion_stock_news=[],
                     intraday_path={"data_status": "not_loaded_candidate_cap"})
        stats = projection_diagnostics([row, other])
        self.assertEqual((stats["mapped"], stats["planned_minute_load"], stats["truncated"]), (2, 1, 1))
        self.assertEqual(stats["complete_minutes"], 1)
        self.assertEqual(stats["moneyflow_rows"]["D"], 2)
        self.assertEqual(stats["stock_news_bound"], 1)
        self.assertEqual(stats["common_pass"], 0)
        for invalid in (row, dict(other, decision_as_of=SOURCE)):
            with self.assertRaisesRegex(ValueError, "single decision"):
                projection_diagnostics([row, invalid])

    def test_missing_date_only_future_ambiguous_backfill_or_late_not_repaired(self):
        for key in (self.live(source=None), self.live(source="2026-12-14"),
                    self.live(observed="2026-12-14 12:59:59"),
                    self.live(mode="historical_backfill"), self.live(mode="legacy_inventory"),
                    self.live(sealed="2026-12-14 13:30:29"), self.live(sealed="2026-12-14 13:32:03")):
            self.assertEqual(self.project(key)["opinion_stock_news"], [self.article])
        self.assertEqual(self.project(self.live(), self.live(summary="revision"))["opinion_stock_news"],
                         [self.article])

    def test_no_title_match_wrong_stock_identity_or_overwrite(self):
        self.pit["news_refs"] = [dict(self.ref, stock_code="sz.000001"), dict(self.ref, item_id="8")]
        self.assertEqual(self.project(self.live())["opinion_stock_news"], [self.article])

    def test_revised_publication_time_is_a_conflict_but_repeated_crawl_is_not(self):
        original = self.live()
        repeated = self.live(crawl_time="2026-12-14 13:03:00", rank_no=5)
        revised = self.live(source="2026-12-14 13:00:01")
        proof = self.project(original, repeated)["opinion_stock_news"][0]
        self.assertEqual(proof["source_time"], SOURCE)
        self.assertEqual(self.project(original, revised)["opinion_stock_news"], [self.article])

    def test_visible_weak_clock_revision_vetoes_original_but_never_supplies_a_clock(self):
        original = self.live()
        for source in (None, "2026-12-14", "2026-12-14 13:00"):
            with self.subTest(source=source):
                revised = self.live(source=source, summary="correction", published_at=OBSERVED)
                self.assertEqual(self.project(original, revised)["opinion_stock_news"], [self.article])
                self.assertEqual(self.project(revised)["opinion_stock_news"], [self.article])

    def test_unseen_or_future_revisions_do_not_veto_the_visible_version(self):
        original = self.live()
        for changes in (dict(source="2026-12-15"), dict(source="2026-12-14 13:40:00"),
                        dict(source=None, observed="2026-12-14 13:35:00"),
                        dict(source=None, sealed="2026-12-14 13:35:00"),
                        dict(source=None, mode="historical_backfill")):
            with self.subTest(changes=changes):
                revised = self.live(summary="correction", **changes)
                proof = self.project(original, revised)["opinion_stock_news"][0]
                self.assertEqual(proof["news_archive_sha256"], original)

    def test_weak_revision_conflict_is_local_to_its_provider(self):
        original = self.live()
        payload = dict(title="测试", source_id="other", url=self.ref["url"], item_id="9",
                       raw=dict(self.vendor))
        with patch("app.data_ingestion.news_history.local_now", return_value=SEALED):
            key = capture_news([payload, dict(payload, raw=dict(self.vendor, pubDate=None))],
                               provider="newsnow.other", archive=self.news, observed_at=OBSERVED)["sha256"]
        proof = self.project(original, key)["opinion_stock_news"][0]
        self.assertEqual(proof["news_archive_sha256"], original)

    def test_do_not_attach_a_path_from_a_different_terminal_batch(self):
        self.row["realtime_batch_id"] = "another"
        self.assertNotIn("minute_rows", self.project())

    def test_effective_clock_without_raw_vendor_publication_is_not_evidence(self):
        payload = dict(title="测试", source_id="cls", item_id="9", url=self.ref["url"], published_at=SOURCE)
        with patch("app.data_ingestion.news_history.local_now", return_value=SEALED):
            key = capture_news([payload], provider="newsnow.cls", archive=self.news, observed_at=OBSERVED)["sha256"]
        self.assertEqual(self.project(key)["opinion_stock_news"], [self.article])

    def test_old_envelopes_never_reconstructed(self):
        with self.assertRaisesRegex(ValueError, "PIT"):
            project_inputs(self.inputs, self.seal(legacy=True), news_archive=self.news, news_keys=[])

    def test_capture_preserves_original_read_view_hash_and_checks_sidecar(self):
        rows = [self.row]
        audit = SimpleNamespace(strategy_id="a_share_sentiment_v06", decision_as_of=DECISION, source_manifest_ids=[1])
        service = archiving_materializer(archive=self.inputs)
        with patch("app.stock_selection.sentiment_snapshot_materializer.MySQLSentimentSnapshotInputRepository."
                   "_register_selection_read_view", return_value=SimpleNamespace(payload_hash=digest(rows))):
            service.input_repository._register_selection_read_view(None, audit, rows, replay_evidence=self.pit)
        receipt = service.evidence_archive_events[-1]["pit_sha256"]
        self.assertEqual(receipt, digest({"inputs": digest(rows), "pit_v1": self.pit}))
        data = self.inputs.load("inputs", digest(rows))
        self.assertEqual(data["pit_v1"], self.pit)
        self.assertEqual(data["rows"], rows)
        path = self.inputs._path("inputs", digest(rows))
        raw = json.loads(gzip.decompress(path.read_bytes()))
        raw["pit_v1"]["minute_rows"] = []
        path.write_bytes(gzip.compress(json.dumps(raw).encode()))
        with self.assertRaisesRegex(ValueError, "envelope"):
            self.inputs.load("inputs", digest(rows))

    def test_oversize_pit_does_not_displace_frozen_rows_or_weaken_quota(self):
        rows = [self.row]
        audit = SimpleNamespace(strategy_id="a_share_sentiment_v06", decision_as_of=DECISION, source_manifest_ids=[1])
        service = archiving_materializer(archive=self.inputs)
        with patch("app.stock_selection.sentiment_snapshot_materializer.MySQLSentimentSnapshotInputRepository."
                   "_register_selection_read_view", return_value=SimpleNamespace(payload_hash=digest(rows))), patch(
                       "app.backtest.sentiment_evidence.MAX_RAW_BYTES", 4096):
            service.input_repository._register_selection_read_view(
                None, audit, rows, replay_evidence={"padding": "a" * 4096}
            )
        self.assertEqual([e["status"] for e in service.evidence_archive_events], ["warning", "sealed"])
        original = self.inputs.load("inputs", digest(rows))
        self.assertNotIn("pit_v1", original)
        self.assertEqual(original["rows"], rows)

    def test_reuse_queries_no_extra_sql_and_no_change_to_scoring_payload(self):
        def collect(pit):
            cursor = FakeCursor(fetchall_values=[
                [dict(id=1, payload_version=2, as_of_datetime=AS_OF, sector_name="测试板块", sector_type="theme")],
                [], [dict(snapshot_id=1, code=CODE)],
                [dict(self.ref, scope_type="stock", pit_raw=json.dumps(self.vendor))], [],
                [dict(self.minutes[0])] if pit is not None else [
                    {k: v for k, v in self.minutes[0].items() if k != "created_at"}
                ],
            ])
            repo = SelectionRepository(connection_factory=connection_factory(cursor), replay_evidence=pit)
            sectors, _ = repo.load_market_opinion_rows(requested_as_of=str(DECISION),
                                                       latest_candidate_trade_date=None, decision_as_of=DECISION)
            minute_data = repo.load_sentiment_v06_intraday_rows(codes=[CODE], decision_as_of=DECISION, window_minutes=45)
            self.assertEqual(len(cursor.executed), 6)
            self.assertNotIn("created_at", minute_data[0])
            self.assertEqual("raw.raw_json" in cursor.executed[3][0], pit is not None)
            self.assertEqual("source, created_at" in cursor.executed[-1][0], pit is not None)
            return sectors, minute_data

        pit = {}
        self.assertEqual(collect(None), collect(pit))
        self.assertEqual(pit["news_refs"], [self.ref])
        self.assertEqual(pit["minute_rows"], self.minutes[:1])


    def test_no_cross_sector_rank_or_revised_content_binding(self):
        key = self.live()
        for change in (dict(sector_name="其他"), dict(rank_no=2), dict(sector_type="industry"),
                       dict(as_of_datetime=SEALED), dict(raw_updated_at=SOURCE), dict(ref_created_at=SOURCE),
                       dict(vendor_sha256=digest(dict(self.vendor, hidden_field="revision")))):
            with self.subTest(change=change):
                self.pit["news_refs"] = [dict(self.ref, **change)]
                with patch.object(self, "inputs", EvidenceArchive(self.inputs.directory/next(iter(change)))):
                    self.assertEqual(self.project(key)["opinion_stock_news"], [self.article])

    def test_wrong_vendor_id_title_link_code_and_weak_clocks_are_not_proof(self):
        for change in (dict(id="8"), dict(title="错"), dict(url="https://example.invalid/wrong"),
                       dict(pubDate="2026-12-14 13:00"), dict(pubDate="20261214")):
            vendor = dict(self.vendor, **change)
            with self.subTest(change=change), patch.object(self, "vendor", vendor), patch.object(
                self, "inputs", EvidenceArchive(self.inputs.directory/digest(vendor))
            ):
                self.ref["vendor_sha256"] = digest(vendor)
                self.assertEqual(self.project(self.live(source=vendor["pubDate"]))["opinion_stock_news"], [self.article])
        self.ref["vendor_sha256"] = digest(self.vendor)
        self.assertEqual(self.project(self.live(code="sz.000001"))["opinion_stock_news"], [self.article])

    def test_no_projection_without_external_receipt_or_with_resealed_tampering(self):
        key = self.seal()
        for bad in (None, "0"*64):
            with self.assertRaisesRegex(ValueError, "unverified PIT"):
                project_inputs(self.inputs, key, news_archive=self.news, news_keys=[], expected_pit_sha256=bad)
        path = self.inputs._path("inputs", key)
        value = self.inputs.load("inputs", key)
        value["pit_v1"]["minute_rows"][0]["amount"] += 1
        value["_archive_content_sha256"] = digest(value)
        path.write_bytes(gzip.compress(json.dumps(value).encode()))
        with self.assertRaisesRegex(ValueError, "unverified PIT"):
            self.project()

    def test_partial_duplicate_or_inconsistent_path_withheld_as_a_unit(self):
        for index, change in enumerate((dict(created_at=None), dict(created_at=str(DECISION)),
                                        dict(received_at=SOURCE), dict(quote_minute=self.minutes[0]["quote_minute"]),
                                        dict(source="another"), dict(is_stale=1), dict(freshness_seconds=185),
                                        dict(batch_id=None), dict(code="sz.000001"), dict(latest_price=100))):
            with self.subTest(change=change), patch.object(
                self, "inputs", EvidenceArchive(self.inputs.directory/str(index))
            ):
                self.pit["minute_rows"] = [self.minutes[0], dict(self.minutes[1], **change), self.minutes[2]]
                self.assertNotIn("minute_rows", self.project())

    def test_reused_legacy_envelope_never_gets_a_pit_receipt(self):
        self.seal(legacy=True)
        audit = SimpleNamespace(strategy_id="a_share_sentiment_v06", decision_as_of=DECISION, source_manifest_ids=[1])
        service = archiving_materializer(archive=self.inputs)
        with patch("app.stock_selection.sentiment_snapshot_materializer.MySQLSentimentSnapshotInputRepository."
                   "_register_selection_read_view", return_value=SimpleNamespace(payload_hash=digest([self.row]))):
            service.input_repository._register_selection_read_view(None, audit, [self.row], replay_evidence=self.pit)
        self.assertEqual([e["status"] for e in service.evidence_archive_events], ["warning", "sealed"])
        self.assertNotIn("pit_sha256", service.evidence_archive_events[-1])

    def test_reused_pit_from_another_source_set_never_gets_a_new_receipt(self):
        self.inputs.put("inputs", dict(rows=[self.row], decision_as_of=str(DECISION),
                                       source_manifest_ids=[2], pit_v1=self.pit))
        audit = SimpleNamespace(strategy_id="a_share_sentiment_v06", decision_as_of=DECISION, source_manifest_ids=[1])
        service = archiving_materializer(archive=self.inputs)
        with patch("app.stock_selection.sentiment_snapshot_materializer.MySQLSentimentSnapshotInputRepository."
                   "_register_selection_read_view", return_value=SimpleNamespace(payload_hash=digest([self.row]))):
            service.input_repository._register_selection_read_view(None, audit, [self.row], replay_evidence=self.pit)
        self.assertEqual([e["status"] for e in service.evidence_archive_events], ["warning", "sealed"])
        self.assertNotIn("pit_sha256", service.evidence_archive_events[-1])

    def test_preexisting_weak_clocks_and_wrong_link_do_not_pass(self):
        self.article["source_url"] = "https://example.invalid/other"
        self.assertEqual(self.project(self.live())["opinion_stock_news"], [self.article])
        self.article.update(source_time=SOURCE, received_at=AS_OF, received_at_source="snapshot_upper_bound")
        with self.assertRaisesRegex(ValueError, "pre-filled news"):
            self.project(self.live())
