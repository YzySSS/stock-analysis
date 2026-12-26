from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from app.backtest.r4_inputs import _industry_snapshots, _ledger_diagnostics
from app.backtest.sentiment_replay import digest
from app.data_ingestion.providers.adapters.local import FLOW, SPOT
from app.stock_selection.input_quality import input_gate, moneyflow_grade
from app.stock_selection.repository import SelectionRepository
from app.stock_selection.selector import StockSelector
from app.stock_selection.sentiment_snapshot import (
    SentimentCandidateSnapshotRepository, _candidate_explain_payload,
)
from app.stock_selection.sentiment_snapshot_materializer import SentimentSnapshotMaterializationService
from app.strategies.active.sentiment_shadow import full_theme_breadth
from tests.test_selection_repository import FakeCursor, connection_factory
from tests.test_sentiment_snapshot_materializer import source_batch


D = datetime(2026, 12, 22, 11)
Q = D - timedelta(seconds=180)
C = D - timedelta(seconds=60)
R = D - timedelta(seconds=30)
CODE = "sh.600000"


def candidate():
    return dict(
        code=CODE, decision_as_of=D, decision_clock_mode="intraday", market_coverage_ratio=.98,
        required_data_complete=True, realtime_batch_id="q", realtime_price=10, realtime_pct_chg=1,
        realtime_quote_time=Q, realtime_received_at=R, realtime_trade_date=D.date(),
        realtime_mf_source="verified_test_feed", realtime_mf_batch_id="f", realtime_mf_net=0,
        realtime_mf_amount=10000, realtime_mf_source_unit="元", realtime_mf_collection_time=C,
        realtime_mf_quote_time=Q, realtime_mf_received_at=R, realtime_mf_trade_date=D.date(),
    )


def datasets():
    return [
        source_batch("stock_realtime_snapshot", 1, source_time=Q, received_at=R,
                     metadata={"providers": SPOT, "provider_batch_ids": "q", "source_time_min": Q}),
        source_batch("stock_realtime_moneyflow_snapshot", 2, source_time=Q, received_at=R,
                     metadata={"providers": "verified_test_feed", "provider_batch_ids": "f", "source_time_min": Q,
                               "provider_time_verified": True}),
    ]


class InputQualityTests(TestCase):
    def test_grades_and_legacy_clock_not_promoted(self):
        self.assertEqual(moneyflow_grade(candidate(), D), "A")
        legacy = dict(candidate(), realtime_mf_quote_time=None, realtime_mf_source=FLOW)
        self.assertEqual(moneyflow_grade(legacy, D), "B")
        self.assertEqual(moneyflow_grade(dict(legacy, realtime_mf_collection_time=D-timedelta(minutes=21)), D), "D")
        daily = dict(daily_moneyflow_data_available=True, net_mf_amount=0, trade_date="2026-12-21")
        self.assertEqual(moneyflow_grade(daily, D), "C")
        self.assertEqual(moneyflow_grade(dict(daily, trade_date="2026-12-22"), D), "D")
        self.assertEqual(moneyflow_grade({}, D), "D")
        for changes in (
            dict(realtime_mf_quote_time=Q-timedelta(microseconds=1)),
            dict(realtime_mf_quote_time=D), dict(realtime_mf_quote_time=C),
            dict(realtime_mf_received_at=D+timedelta(seconds=1)),
            dict(realtime_mf_provider_time_verified=False), dict(realtime_mf_source=FLOW),
            dict(realtime_mf_source_unit="万元"), dict(realtime_mf_amount=0),
            dict(realtime_mf_net=float("nan")), dict(realtime_mf_batch_id=""),
        ):
            with self.subTest(changes=changes):
                self.assertEqual(moneyflow_grade(dict(candidate(), **changes), D), "D")

    def test_matching_manifest_required_no_score_change_and_json_roundtrip(self):
        with patch("app.stock_selection.sentiment_snapshot_materializer.attach_turtle_research_shadow", return_value={}):
            rows = SentimentSnapshotMaterializationService._snapshot_candidates(
                [dict(code=CODE, score=76, signal_grade="watch")], [],
                strategy_id="a_share_sentiment_v05", audited_inputs=[candidate()],
                audit=SimpleNamespace(datasets=datasets(), decision_as_of=D),
            )
        self.assertEqual(rows[0]["score"], 76)
        row = SentimentCandidateSnapshotRepository._decode_candidate(
            {"explain_json": _candidate_explain_payload(rows[0])}
        )
        quality = row["input_quality"]
        self.assertTrue(quality["strict_market_confirmed"])
        self.assertEqual(quality["quote_time"], Q.isoformat())
        self.assertEqual(quality["moneyflow_source_time"], Q.isoformat())
        for changes in (
            dict(realtime_mf_batch_id="x"), dict(realtime_batch_id="other"),
            dict(realtime_quote_time=Q-timedelta(microseconds=1)),
            dict(market_coverage_ratio=.9799), dict(decision_clock_mode="postclose"),
            dict(realtime_mf_quote_time=None, realtime_mf_source=FLOW),
        ):
            gate = input_gate(dict(candidate(), **changes), D, datasets=datasets())
            self.assertTrue(gate["reasons"])
            self.assertFalse(gate["strict_market_confirmed"])
        self.assertFalse(input_gate(candidate(), D)["strict_market_confirmed"])
        mixed = datasets()
        mixed[1].metadata["source_time_min"] = Q - timedelta(seconds=1)
        self.assertFalse(input_gate(candidate(), D, datasets=mixed)["strict_market_confirmed"])

    def test_untruncated_industry_only_and_provider_switch(self):
        a = dict(candidate(), industry="银行", opinion_sector_name="银行", opinion_sector_type="industry")
        b = dict(a, code="sz.000001", opinion_sector_type=None, realtime_pct_chg=-1)
        envelope = dict(source_manifest_ids=[1], rows=[a, b])
        scope = dict(available_at=Q, manifest_id=1, source="stock_basic", expected_count=2,
                     universe_hash=digest([a["code"], b["code"]]), eligible_code_prefixes=["sh.", "sz."])
        pit = {"industry_scope": scope}
        groups = _industry_snapshots(envelope, pit, D)
        self.assertEqual(full_theme_breadth(dict(a, theme_snapshot=groups["银行"]), D), .5)
        b["realtime_batch_id"] = "other"
        groups = _industry_snapshots(envelope, pit, D)
        self.assertIsNone(full_theme_breadth(dict(a, theme_snapshot=groups["银行"]), D))
        a["opinion_sector_type"] = "theme"
        self.assertEqual(_industry_snapshots(envelope, pit, D), {})
        a["opinion_sector_type"] = "industry"
        self.assertEqual(_industry_snapshots(dict(envelope, rows=[a]), pit, D), {})
        normal, backup = {"source": SPOT}, {"source": "bridge_test"}
        self.assertTrue(StockSelector._same_minute_provider([normal], SPOT))
        self.assertFalse(StockSelector._same_minute_provider([normal, backup], SPOT))
        self.assertFalse(StockSelector._same_minute_provider([normal], backup["source"]))
        self.assertFalse(StockSelector._same_minute_provider([{}], None))

    def test_ledger_visibility_requires_exact_revision_evidence_and_relation(self):
        common = dict(canonical_event_id="event", event_revision=1, code=CODE)
        evidence = dict(common, evidence_id="proof", raw_id=12, raw_payload_hash="hash", revision_hash="rev")
        relation = dict(common, valid_from=Q, relation_id="link", evidence_id="proof")
        item = dict(code=CODE, sentiment_v06_relations=[relation], sentiment_v06_events=[{"evidence": [evidence]}])
        data = dict(evidence, relation_evidence_id="proof", valid_from=Q, relation_id="link",
                    relation_recorded_at=C, evidence_recorded_at=C, revision_recorded_at=Q, relation_updated_at=R)
        cursor = FakeCursor(fetchall_values=[[dict(data)]])
        pit = {}
        repo = SelectionRepository(connection_factory=connection_factory(cursor), replay_evidence=pit)
        rows = repo.load_sentiment_v06_event_rows(codes=[CODE], decision_as_of=D)
        self.assertNotIn("relation_recorded_at", rows[0])
        self.assertTrue(_ledger_diagnostics(item, pit["ledger_refs"], D)["complete"])
        for changes in (dict(revision_hash="other"), dict(valid_from=R), dict(relation_updated_at=D),
                        dict(evidence_id="other"), dict(code="sz.000001"), dict(valid_until=R)):
            self.assertFalse(_ledger_diagnostics(item, [dict(data, **changes)], D)["complete"])
