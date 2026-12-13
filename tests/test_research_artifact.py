from copy import deepcopy
import json
import unittest
from unittest.mock import Mock

from app.research.artifact import build_research_artifact, input_hash
from app.research.validation import evaluate_event_gate


DECISION = "2026-12-14 11:00:00"
CODE = "sh.600001"


def fixture():
    ctx = dict(code=CODE, run_id="run-1", snapshot_id="batch-1", strategy_id="a_share_sentiment_v06",
               strategy_version="0.6.0", decision_as_of=DECISION, generated_at="2026-12-14 11:00:01")
    proof = dict(evidence_id="n1", canonical_event_id="event", event_revision=1,
                 original_publisher="wire A", credibility_score=.8, is_primary_source=True,
                 source_time="2026-12-14T02:55:00Z", received_at="2026-12-14 10:55:01")
    event = dict(canonical_event_id="event", event_revision=1, content_role="original_catalyst",
                 direction="positive", evidence=[proof], effective_until="2026-12-15 15:00:00")
    relation = dict(code=CODE, canonical_event_id="event", event_revision=1, relation_type="direct_business",
                    relation_status="confirmed", evidence_id="n1", evidence_excerpt="签订合同")
    metrics = dict(realtime_mf_net=0, realtime_mf_source_unit="元", realtime_mf_quote_time="2026-12-14 10:59:00",
                   realtime_mf_received_at="2026-12-14 10:59:01", realtime_quote_time="2026-12-14 10:59:00",
                   realtime_received_at="2026-12-14 10:59:02", realtime_pct_chg=4, realtime_amount=50_000_000,
                   median_amount_20=80_000_000, theme_current_breadth_ratio=.5, theme_current_coverage_ratio=1)
    path = dict(data_status="complete", event_available_at="2026-12-14 10:55:01",
                pre_event_quote_time="2026-12-14 10:54:00", last_quote_time="2026-12-14 10:59:00",
                last_received_at="2026-12-14 10:59:02",
                event_response_pct=3, vwap_deviation_pct=0)
    return dict(code=CODE, score=77, rank_no=2, signal_grade="watch",
                explain=dict(canonical_events=[event], event_relations=[relation],
                             raw_metrics=metrics, intraday_path=path)), ctx


class ResearchEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.signal, self.ctx = fixture()
        self.data = self.signal["explain"]
        self.event = self.data["canonical_events"][0]
        self.proof = self.event["evidence"][0]
        self.relation = self.data["event_relations"][0]

    def gate(self):
        return evaluate_event_gate(self.data, decision_as_of=DECISION, code=CODE)

    def test_cannot_mix_neutral_announcement_and_weak_positive_event(self):
        self.proof.update(is_primary_source=False, credibility_score=.1)
        self.data["canonical_events"].append(dict(self.event, canonical_event_id="other", direction="neutral",
            evidence=[dict(self.proof, canonical_event_id="other", evidence_id="n2", is_primary_source=True)]))
        self.data["event_relations"].append(dict(self.relation, canonical_event_id="other", evidence_id="n2"))
        self.assertFalse(self.gate()["passed"])

    def test_no_stock_revision_or_evidence_leakage(self):
        self.assertEqual(self.gate()["status"], "pass")
        for patch in ({"code": "sz.000001"}, {"event_revision": 2}, {"evidence_id": "foreign"},
                      {"valid_until": DECISION}, {"evidence_excerpt": ""}, {"relation_type": "theme_mapping"}):
            self.data["event_relations"] = [dict(self.relation, **patch)]
            self.assertNotEqual(self.gate()["status"], "pass")

    def test_reposts_and_market_reaction_cannot_count_as_second_confirmation(self):
        self.proof["is_primary_source"] = False
        other = dict(self.proof, evidence_id="n2", original_publisher="wire B")
        self.event["evidence"].append(other)
        self.assertTrue(self.gate()["passed"])
        for patch in ({"original_publisher": "WIRE a "}, {"repost_of_evidence_id": "n1"},
                      {"content_role": "market_reaction"}, {"direction": "neutral"}, {"event_revision": 2}):
            self.event["evidence"][1] = dict(other, **patch)
            self.assertFalse(self.gate()["passed"])

    def test_revisions_have_no_lookahead_and_terminal_latest_cannot_resurrect_original(self):
        later = dict(self.proof, evidence_id="later", event_revision=2, received_at="2026-12-14 11:02:00")
        self.data["canonical_events"].append(dict(self.event, event_revision=2, is_terminal=True, evidence=[later]))
        self.assertEqual(self.gate()["event_revision"], 1)
        later["received_at"] = DECISION
        self.assertEqual(self.gate()["event_revision"], 2)
        self.assertEqual(self.gate()["status"], "fail")

    def test_same_source_article_cannot_be_counted_twice_across_wire_brands(self):
        self.proof.update(is_primary_source=False, original_news_id="same")
        self.event["evidence"].append(dict(self.proof, evidence_id="n2", original_publisher="wire B"))
        self.assertFalse(self.gate()["passed"])
        self.assertIn("duplicate_origin", self.gate()["event_checks"][0]["diagnostics"])

    def test_reused_evidence_id_and_wrong_fact_hash_fail_closed(self):
        self.event["revision_hash"] = "fact_a"
        self.proof["revision_hash"] = "fact_b"
        self.assertFalse(self.gate()["passed"])
        self.event["evidence"].append(dict(self.proof, revision_hash="fact_a"))
        self.assertIn("n1", self.gate()["disputed_evidence_ids"])
        self.assertNotEqual(self.gate()["status"], "pass")

    def test_cross_event_veto_requires_visible_stock_risk(self):
        neg = dict(self.proof, evidence_id="risk-1", canonical_event_id="risk")
        self.data["canonical_events"].append(dict(self.event, canonical_event_id="risk",
            direction="negative", content_role="risk_event", evidence=[neg]))
        self.data["event_relations"].append(dict(self.relation, canonical_event_id="risk",
            relation_type="adverse_direct", evidence_id="risk-1"))
        self.assertEqual(self.gate()["adverse_event_ids"], ["risk"])
        self.assertFalse(self.gate()["passed"])
        neg["received_at"] = "2026-12-14 11:00:01"
        self.assertTrue(self.gate()["passed"])
        self.assertNotIn("risk-1", json.dumps(self.gate()))

    def test_unknown_clock_or_provenance_is_not_confirmation(self):
        for field in ("source_time", "received_at", "event_revision", "original_publisher"):
            self.event["evidence"] = [dict(self.proof, **{field: None})]
            self.assertIsNone(self.gate()["passed"])

    def test_no_mutation_and_every_claim_is_linked(self):
        before = deepcopy(self.signal)
        record = build_research_artifact(self.signal, self.ctx)
        self.assertEqual(before, self.signal)
        self.assertEqual(record["input_hash"], input_hash(before))
        self.assertEqual(record["data_quality"]["status"], "complete")
        self.assertEqual(record["event_gate"]["first_visible_at"], "2026-12-14T10:55:01")
        self.assertTrue(record["observation_only"])
        self.assertTrue(record["invalidation_conditions"])
        self.assertNotIn("score", record)
        self.assertEqual(record, json.loads(json.dumps(record, allow_nan=False)))
        self.assertEqual(record, build_research_artifact(self.signal, self.ctx))
        for claim in record["claims"]:
            self.assertTrue(claim["evidence_ids"])
            self.assertTrue(set(claim["evidence_ids"]) <= set(record["evidence_ids"]))

    def test_zero_is_not_missing_and_unverified_moneyflow_is_not_a_fact(self):
        def check():
            result = build_research_artifact(self.signal, self.ctx)
            return next(c for c in result["checks"] if c["field"] == "realtime_mf_net")
        self.assertEqual(check()["current_value"], 0)
        self.assertEqual(check()["status"], "fail")
        self.data["raw_metrics"]["realtime_mf_net"] = None
        self.assertEqual(check()["status"], "missing")
        self.data["raw_metrics"].update(realtime_mf_net=20, realtime_mf_received_at="2026-12-14 11:00:01")
        self.assertEqual(check()["status"], "missing")
        self.data["raw_metrics"].update(realtime_mf_received_at=DECISION, realtime_mf_time_quality="collection_only")
        self.assertEqual(check()["status"], "missing")

    def test_cannot_borrow_another_event_price_response_or_stock_identity(self):
        path = self.data["intraday_path"]
        for field in ("event_available_at", "last_received_at", "pre_event_quote_time"):
            self.data["intraday_path"] = dict(path, **{field: "2026-12-14 11:02:00"})
            record = build_research_artifact(self.signal, self.ctx)
            self.assertIn("event_response_pct", record["data_quality"]["missing_blocks"])
        self.data["raw_metrics"]["code"] = "sz.000001"
        with self.assertRaises(ValueError):
            build_research_artifact(self.signal, self.ctx)

    def test_legacy_limited_and_mismatches_rejected(self):
        result = build_research_artifact({"code": CODE}, {**self.ctx, "decision_as_of": None, "snapshot_id": None})
        self.assertEqual(result["data_quality"]["status"], "missing")
        self.assertEqual(result["claims"], [])
        for bad in ({"code": "sz.000001"}, {"input_hash": "wrong"}, {"generated_at": "2026-12-14 10:59:00"}):
            with self.assertRaises(ValueError):
                build_research_artifact(self.signal, {**self.ctx, **bad})

    def test_real_v06_explain_survives_materialization_and_published_result_projection(self):
        from app.stock_selection.selector import StockSelector
        from app.stock_selection.sentiment_snapshot import (
            PublishedSentimentSnapshot, SentimentCandidateSnapshotRepository, _candidate_explain_payload,
        )
        from app.stock_selection.sentiment_snapshot_materializer import SentimentSnapshotMaterializationService
        from app.strategies.service import StrategyService
        from tests.test_a_share_sentiment_v06 import direct_candidate

        item = direct_candidate()
        selector = StockSelector("a_share_sentiment_v06")
        ledger = selector._persistent_v06_bundle([{
            "canonical_event_id": "event", "event_revision": 1, "revision_hash": "fact-1",
            "code": CODE, "direction": "positive", "content_role": "original_catalyst",
            "source_time": "2026-09-11 10:45:00", "received_at": "2026-09-11 10:46:00",
            "available_at": "2026-09-11 10:46:00", "effective_until": "2026-09-15 15:00:00",
            "evidence_id": "n1", "relation_id": "r", "relation_evidence_id": "n1",
            "relation_status": "confirmed_primary", "relation_type": "direct_business",
            "relation_evidence_excerpt": "sensitive-excerpt", "relation_score": 100,
            "title": "sensitive-title", "source_url": "https://example.invalid",
            "original_news_id": "https://example.invalid/secret",
            "original_publisher": "exchange", "is_primary_source": 1, "credibility_score": 1,
            "impact_score": 100, "facts_json": {"persistence_score": 100, "driver_horizon": "staged"},
        }])
        item.update(sentiment_v06_events=ledger["events"], sentiment_v06_relations=ledger["relations"],
                    direct_event_ids=["event"], evidence_ids=["n1"])
        selected = selector.run({"candidates": [item]})
        candidate, = SentimentSnapshotMaterializationService._snapshot_candidates(
            selected, [], strategy_id=selector.strategy_id)
        candidate["explain_json"] = json.dumps(_candidate_explain_payload(candidate))
        decoded = SentimentCandidateSnapshotRepository._decode_candidate(candidate)
        repository = Mock()
        repository.latest_complete_snapshot.return_value = PublishedSentimentSnapshot(
            {"snapshot_id": "batch-1", "decision_as_of": item["decision_as_of"]}, (decoded,))
        result = StrategyService(sentiment_snapshot_repository=repository)._published_sentiment_result(
            strategy_meta=selector.strategy_meta, serialized_meta={}, limit=1, score_threshold=None,
            run_id="run-1", input_snapshot_id="batch-1")
        signal, = result["results"]
        record = build_research_artifact(signal, {**self.ctx, "decision_as_of": item["decision_as_of"]})
        self.assertEqual(signal["score"], selected[0]["score"])
        self.assertTrue(record["event_gate"]["passed"], record["event_gate"])
        self.assertEqual(record["thesis"]["evidence_ids"], ["n1"])
        self.assertNotIn("sensitive-", json.dumps(record))
        self.assertNotIn("example.invalid", json.dumps(record))
