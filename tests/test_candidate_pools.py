import json
import os
import unittest
from copy import deepcopy
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from app.shared.strategy_loader import StrategyLoader
from app.stock_selection.candidate_pools import STRATEGY, VERSION, digest, project
from app.stock_selection.projection_store import current_extension, load_projection, write_projection
from app.stock_selection.selector import StockSelector
from app.stock_selection.sentiment_snapshot_materializer import SentimentSnapshotMaterializationService
from app.stock_selection.signal_contract import project_visibility, recorded_selection
from app.stock_selection.signal_events import scope_key, publish_events
from app.stock_selection.sentiment_snapshot import SentimentCandidateSnapshotRepository, SnapshotNotPublishableError
from tests.test_input_evidence_quality import candidate, datasets, D
from tests.test_sentiment_snapshot import (
    RecordingCursor, RecordingFactory, RecordingCache, building_manifest, stored_candidate,
)


def scored(code, score, **overrides):
    row = dict(candidate(), code=code, final_score=score, score=score, hard_gate_pass=True,
               market_regime="risk_on", candidate_lane="direct_catalyst", evidence_ids=["id:" + code],
               industry="industry:" + code, opinion_sector_name="theme:" + code)
    row.update(overrides)
    return row


def manifest(n):
    return dict(snapshot_id="s1", strategy_id=STRATEGY, strategy_version="0.5.1",
                strategy_config_hash="c" * 64, decision_as_of=D,
                metadata_json={"input_read_view_hash": "h" * 64, "expected_entity_count": n})


class ResearchPoolTests(unittest.TestCase):
    def setUp(self):
        self.strategy = StrategyLoader().load_strategy(STRATEGY)
        self.watched = [scored(code, score, watch_gate_reasons=["excessive_intraday_amplitude"])
                        for code, score in zip("ABC", (84, 81, 79))]
        self.good = scored("D", 74)
        self.four = self.watched + [self.good]

    def build(self, rows, rejects=()):
        result = project(self.strategy, rows, decision=D, datasets=datasets(),
                         receipts={"quote": True, "moneyflow": True}, hard_summary={
            "before": len(rows) + len(rejects), "after": len(rows), "rejections": rejects})
        for stage in result["summary"].values():
            if isinstance(stage, dict) and "input" in stage:
                self.assertEqual(stage["input"], stage["passed"] + sum(stage["first_rejection"].values())
                                 + sum(stage["unknown"].values()))
        return result

    def test_pre_cut_original_unchanged_even_for_observation_overflow(self):
        original = deepcopy(self.four)
        old = self.strategy.select(self.four)
        self.assertEqual([(x["code"], x["score"], x["signal_grade"]) for x in old],
                         [("A", 84, "watch"), ("B", 81, "watch"), ("C", 79, "watch")])
        view = self.build(self.four)
        self.assertEqual([(r["code"], r["score_rank"], r["pool"]) for r in view["rows"]][-1],
                         ("D", 4, "conditional"))
        self.assertEqual(self.strategy.select(self.four), old)
        self.assertEqual(self.four, original)
        self.assertEqual(view, self.build(self.four[::-1]))

    @patch.dict(os.environ, RESEARCH_PROJECTION_ENABLED="true", RESEARCH_TAPE_ENABLED="true")
    def test_real_selector_hooks_before_frozen_select(self):
        selector = StockSelector(STRATEGY, repository=MagicMock())
        selector.research_inputs = D, datasets()
        selector.research_receipts = {"quote": True, "moneyflow": True}
        ctx = {"sentiment_v05_filter_summary": {"before": 4, "after": 4, "rejections": []}}
        with patch.object(selector.strategy, "prepare_context", return_value=ctx), \
             patch.object(selector.strategy, "compute_factors", return_value=[]), \
             patch.object(selector.strategy, "score", return_value=self.four), \
             patch("app.stock_selection.selector.build_selection_trade_plan", return_value=None):
            result = selector.run({"candidates": self.four})
        self.assertEqual([r["code"] for r in result], list("ABC"))
        expected = self.build(self.four)
        expected["summary"]["conditional_outside_original"] = 1
        for row, rank in zip(expected["rows"], [1, 2, 3, None]):
            row["original_rank"] = rank
        self.assertEqual(selector.research_projection, expected)
        self.assertEqual(selector.research_targets, list("ABCD"))

    @patch.dict(os.environ, RESEARCH_PROJECTION_ENABLED="true", RESEARCH_PROVIDER_RECEIPTS_ENABLED="true")
    @patch("app.data_ingestion.providers.receipts.verified_publication", side_effect=[True, False])
    def test_receipts_on_original_view_and_after_close_exclusion(self, proof):
        capture = SentimentSnapshotMaterializationService._capture_projection
        audit = SimpleNamespace(clock_mode="intraday", decision_as_of=D)
        selector = SimpleNamespace(strategy_id=STRATEGY)
        batches = datasets() + [SimpleNamespace(dataset_name="stock_basic", metadata={
            "all_active_entity_count": 6, "excluded_entity_count": 2})]
        capture(selector, audit, batches, MagicMock())
        self.assertEqual([call.kwargs["batch_id"] for call in proof.call_args_list], ["q", "f"])
        for receipts in (None, selector.research_receipts):
            result = project(self.strategy, self.four, decision=D, datasets=batches, receipts=receipts,
                             hard_summary={"before": 4, "after": 4, "rejections": []})
            self.assertEqual(result["summary"]["all_active"], 6)
            self.assertEqual(result["summary"]["moneyflow_grades"], {"A": 4})
            self.assertEqual(result["summary"]["pool_counts"]["conditional"], 0)
            self.assertIn("moneyflow_receipt_unverified", result["rows"][-1]["reasons"])
        other = SimpleNamespace(strategy_id=STRATEGY)
        audit.decision_as_of = D.replace(hour=15, minute=2)
        capture(other, audit, batches, MagicMock())
        self.assertFalse(hasattr(other, "research_inputs"))

    def test_real_raw_news_ids_are_not_canonical_and_expiry_is_binding(self):
        news = dict(raw_id=72, published_at=D, effective_until=D + timedelta(seconds=100))
        theme = scored("T", 78, evidence_ids=[], candidate_lane="theme_leader", opinion_sector_top_news=[news])
        direct = dict(self.good, evidence_ids=[], opinion_stock_news=[news])
        first, next_row = self.build([direct, theme])["rows"]
        self.assertEqual((first["pool"], first["evidence_ids"], first["event_ids"]), ("conditional", ["raw:72"], []))
        self.assertEqual(first["valid_until"], news["effective_until"].isoformat())
        self.assertEqual(next_row["reason"], "event_cap")
        for bad in ([], [dict(news, effective_until=D)], [dict(news, published_at=D+timedelta(seconds=1))]):
            self.assertEqual(self.build([dict(theme, opinion_sector_top_news=bad)])["rows"][0]["pool"], "pending")

    def test_unknowns_not_zero_pending_prioritized_and_quotas_hard(self):
        rows = [scored(str(i), 88, watch_gate_reasons=["watch"]) for i in range(8)]
        rows.extend(scored("h" + str(i), 67.99) for i in range(12))
        result = self.build(rows + [dict(self.good, realtime_mf_quote_time=None), scored("x", None)],
                            [{"reasons": ["st_stock", "suspended"]}, {"reasons": ["lifecycle_unknown"]}])
        self.assertEqual(result["summary"]["pool_counts"], {"conditional": 0, "pending": 5, "hot": 10})
        row = next(r for r in result["rows"] if r["code"] == "D")
        self.assertEqual((row["pool_rank"], row["reason"]), (1, "original_pass_unconfirmed"))
        self.assertEqual(result["summary"]["scoring"]["unknown"], {"score_missing": 1})
        self.assertEqual(result["summary"]["hard_filters"]["unknown"], {"lifecycle_unknown": 1})
        self.assertEqual(result["summary"]["hard_reasons_nonexclusive"]["suspended"], 1)

    def test_caps_and_veto_do_not_refill(self):
        rows = [scored(c, 89, opinion_sector_name="shared", event_ids=["e"]) for c in "ABC"]
        rows += [scored("E", 80, event_ids=["e"]), self.good, scored("F", 73, hard_gate_pass=False)]
        out = self.build(rows)
        self.assertEqual([r["code"] for r in out["rows"] if r["pool"]], ["A", "D"])
        self.assertEqual(out["summary"]["display"]["first_rejection"], {"theme_cap": 2, "event_cap": 1})
        for regime, count in (("cautious", 1), ("risk_on", 2), ("unknown", 0), ("defensive", 0)):
            group = [scored(c, 74, industry="shared", market_regime=regime) for c in "ABCD"]
            self.assertEqual(self.build(group)["summary"]["pool_counts"]["conditional"], count)
        self.assertFalse(any(r["pool"] for r in self.build([scored("A", 59.99)])["rows"]))

    def test_order_and_dedup_conflicting_lanes_do_not_bypass_veto(self):
        mix = self.four + [dict(self.good, candidate_lane="theme_leader")]
        self.assertEqual(self.build(mix), self.build(mix[::-1]))
        self.assertEqual(len(self.build(mix)["rows"]), 4)
        mix[-1]["hard_gate_reasons"] = ["adverse"]
        self.assertIsNone(self.build(mix)["rows"][-1]["pool"])

    def test_expiry_rechecks_market_clocks_and_preserves_result(self):
        rec = self.build([self.good])["rows"][0]
        original = {"results": [], "candidate_pools": {"conditional": [rec]},
                    "data_freshness": dict(status="fresh", coverage_ratio=1, decision_clock_mode="intraday",
                                           decision_as_of=D, published_at=D)}
        def read(seconds):
            return project_visibility(original, D + timedelta(seconds=seconds))["candidate_pools"]["conditional"][0]
        self.assertEqual(read(0)["signal_state"], "research_met")
        self.assertEqual(read(1)["signal_state"], "evidence_missing")
        self.assertEqual(read(300)["signal_state"], "expired")
        for event, state in (("superseded", "ended"), ("invalidated", "invalidated"), ("unknown", "evidence_missing")):
            rec["signal_event"] = event
            self.assertEqual(read(0)["signal_state"], state)
        self.assertNotIn("signal_state", rec)
        with self.assertRaisesRegex(ValueError, "研究分池"):
            recorded_selection(None, run_id="r", strategy_id=STRATEGY, version="0.5.1", submitted=rec)

    def test_publication_rechecks_deadline_after_writing_sidecar(self):
        record = dict(building_manifest(), strategy_version="0.5.1", strategy_config_hash="a" * 64)
        record["metadata_json"] = json.dumps(dict(json.loads(record["metadata_json"]),
            research_components=["projection"], research_trigger="scheduled:10:59",
            input_read_view_hash="v" * 64, expected_entity_count=4, covered_entity_count=4))
        view = self.build(self.four)
        record["decision_as_of"] = D
        cur = RecordingCursor(fetchone_results=[record, {}], fetchall_results=[[stored_candidate()]])
        cache = RecordingCache()
        end = D + timedelta(seconds=15)
        repo = SentimentCandidateSnapshotRepository(RecordingFactory(cur), cache, publication_deadline=end)
        with patch("app.stock_selection.sentiment_snapshot._local_now_naive", side_effect=[D, end]), \
             patch("app.stock_selection.projection_store.publish_events"), \
             self.assertRaisesRegex(SnapshotNotPublishableError, "deadline"):
            repo.publish_snapshot(record["snapshot_id"], projection=view)
        self.assertTrue(any("INSERT INTO research_projection_manifest" in sql for sql, _ in cur.execute_calls))
        self.assertFalse(any("SET status='ready'" in sql for sql, _ in cur.execute_calls))
        self.assertFalse(cache.set_calls)

    def test_persist_read_tamper_missing_and_atomicity(self):
        cursor = RecordingCursor()
        m = manifest(4)
        with patch("app.stock_selection.projection_store.publish_events"):
            write_projection(cursor, m, self.build(self.four), D, trigger="manual")
        _, values = cursor.execute_calls[-1]
        self.assertEqual(values[:2], ("s1", VERSION))
        stored = dict(zip(("input_view_hash", "projection_hash", "row_count", "summary_json"), values[2:]))
        rows = [{"payload_json": x[-1]} for x in cursor.executemany_calls[0][1]]
        def read(data):
            return load_projection(RecordingCursor(fetchone_results=[stored], fetchall_results=[data]), m)
        self.assertEqual(read(rows)["candidate_pools"]["conditional"][0]["code"], "D")
        self.assertEqual(read(rows[:-1])["projection_status"], "incomplete")
        self.assertEqual(read(rows[::-1])["projection_status"], "incomplete")
        m["metadata_json"]["input_read_view_hash"] = "y" * 64
        self.assertEqual(read(rows)["projection_status"], "incomplete")
        self.assertEqual(load_projection(RecordingCursor(fetchone_results=[None]), m),
                         {"projection_status": "not_recorded"})
        record = building_manifest()
        record["metadata_json"] = dict(json.loads(record["metadata_json"]), research_components=["projection"])
        cur = RecordingCursor(fetchone_results=[record, {}], fetchall_results=[[stored_candidate()]])
        cache = RecordingCache()
        repo = SentimentCandidateSnapshotRepository(RecordingFactory(cur), cache)
        with self.assertRaises(SnapshotNotPublishableError):
            repo.publish_snapshot(record["snapshot_id"])
        self.assertFalse(cache.set_calls)
        self.assertFalse(any("SET status='ready'" in sql for sql, _ in cur.execute_calls))

    def test_scope_and_late_publication_never_overwrite_newer_head(self):
        key = dict(method="v", code="D", owner="site", trigger="manual", epoch="new")
        for field in key:
            self.assertNotEqual(scope_key(**key), scope_key(**dict(key, **{field: "other"})))
        for at, advances in ((D, False), (D - timedelta(seconds=1), True)):
            cursor = RecordingCursor(fetchall_results=[[
                dict(scope_key=scope_key(**key), decision_at=at, signal_id="prior")]])
            publish_events(cursor, [dict(pool="pending", code="D", signal_id="next")],
                           decision=D, published=D, method="v", trigger="manual", epoch="new")
            events = cursor.executemany_calls[1][1]
            self.assertEqual(events[-1][1], "superseded")
            self.assertEqual(events[-1][0], "prior" if advances else "next")
            self.assertEqual(len(cursor.executemany_calls), 3 if advances else 2)

    @patch("app.stock_selection.projection_store.mysql_read_conn")
    def test_disabled_old_worker_result_is_hidden_and_unavailable_fails_closed(self, conn):
        payload = {"candidate_pools": {"pending": [{"signal_id": digest("x")}]},
                   "results": [], "projection_status": "complete"}
        with patch.dict(os.environ, RESEARCH_PROJECTION_ENABLED="false"):
            self.assertEqual(current_extension(payload), {"results": []})
        conn.assert_not_called()
        conn.side_effect = RuntimeError
        with patch.dict(os.environ, RESEARCH_PROJECTION_ENABLED="true"):
            self.assertEqual(current_extension(payload)["candidate_pools"]["pending"][0]["signal_event"], "unknown")
