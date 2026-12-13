from __future__ import annotations

from contextlib import contextmanager
from datetime import timedelta
from unittest import TestCase
from unittest.mock import Mock, patch

from app.stock_selection.paired_candidate_rows import PairedCandidateRows
from app.stock_selection.selector import StockSelector
from app.stock_selection.sentiment_snapshot_materializer import SentimentSnapshotMaterializationService
from tests.test_sentiment_snapshot_materializer import (
    DECISION, FakeInputRepository, FakeSelector, FakeSnapshotRepository, input_audit,
)


class PairedInputsTests(TestCase):
    def test_stable_shadow_selector_pair_issues_identical_raw_sql_parameters(self):
        base = Mock()
        base.load_candidate_rows.return_value = []
        shared = PairedCandidateRows(base, DECISION)
        with patch.object(StockSelector, "_attach_market_opinion_context", return_value={}) as enrich:
            for strategy in ("a_share_sentiment", "a_share_sentiment_v05"):
                selector = StockSelector(strategy, {"decision_as_of": DECISION}, repository=shared)
                selector.load_candidates_from_mysql(market_board="all", decision_as_of=DECISION)
                shared.next_leg()
        base.load_candidate_rows.assert_called_once()
        self.assertTrue(shared.reused)
        self.assertEqual(enrich.call_count, 2)

    def test_only_identical_parameters_in_same_view_can_share_rows(self):
        params = {"decision_as_of": DECISION, "candidate_limit": None, "market_board": "all",
                  "expected_realtime_batch_ids": ["batch-a"], "use_pit_fundamental": False}
        for changes in (
            {"decision_as_of": DECISION + timedelta(microseconds=1)},
            {"decision_as_of": None}, {"candidate_limit": 5}, {"market_board": "bse"},
            {"expected_realtime_batch_ids": ["batch-b"]}, {"use_pit_fundamental": True},
            {"use_pit_fundamental": 0}, {"new_flag": True},
        ):
            with self.subTest(changes=changes):
                base = Mock()
                base.load_candidate_rows.side_effect = [[{"code": "old"}], [{"code": "new"}]]
                shared = PairedCandidateRows(base, DECISION)
                shared.load_candidate_rows(**params)
                shared.next_leg()
                result = shared.load_candidate_rows(**{**params, **changes})
                self.assertEqual(result, [{"code": "new"}])
                self.assertEqual(base.load_candidate_rows.call_count, 2)
                self.assertFalse(shared.reused)

    def test_mutated_batch_list_cannot_change_the_handoff_key(self):
        base = Mock()
        base.load_candidate_rows.return_value = []
        batches = ["batch-a"]
        shared = PairedCandidateRows(base, DECISION)
        shared.load_candidate_rows(decision_as_of=DECISION, expected_realtime_batch_ids=batches)
        batches[0] = "batch-b"
        shared.next_leg()
        shared.load_candidate_rows(decision_as_of=DECISION, expected_realtime_batch_ids=batches)
        self.assertEqual(base.load_candidate_rows.call_count, 2)

    def test_clear_prevents_reuse_even_after_an_interrupted_first_leg(self):
        base = Mock()
        base.load_candidate_rows.return_value = []
        shared = PairedCandidateRows(base, DECISION)
        shared.load_candidate_rows(decision_as_of=DECISION)
        shared.clear()
        shared.load_candidate_rows(decision_as_of=DECISION)
        self.assertEqual(base.load_candidate_rows.call_count, 2)

    def _pair(self, enabled: bool):
        audit = input_audit()
        base = Mock()

        def raw(**params):
            return [{"code": f"sh.{600000 + index}", "name": f"stock-{index}", "flags": ["original"]}
                    for index in range(audit.expected_entity_count)]

        base.load_candidate_rows.side_effect = raw

        class Inputs(FakeInputRepository):
            @contextmanager
            def open_consistent_inputs(self, **kwargs):
                with super().open_consistent_inputs(**kwargs) as prepared:
                    prepared.selection_repository = base
                    yield prepared

        seen = []

        def selector_factory(strategy_id, overrides, repository):
            selector = FakeSelector([], [])

            def load(**kwargs):
                rows = repository.load_candidate_rows(**kwargs)
                seen.append((strategy_id, rows[0]["name"], list(rows[0]["flags"])))
                rows[0]["name"] = strategy_id
                rows[0]["flags"].append(strategy_id)
                return {"candidates": rows}

            selector.load_candidates_from_mysql = load
            return selector

        inputs = Inputs(audit, [])
        service = SentimentSnapshotMaterializationService(
            input_repository=inputs, snapshot_repository=FakeSnapshotRepository(),
            selector_factory=selector_factory, local_clock_mode=lambda: "postclose",
        )
        with patch.dict("os.environ", SENTIMENT_PAIR_SHARED_INPUTS=str(enabled)):
            result = service.materialize_dual()
        self.assertEqual(result["status"], "success")
        self.assertEqual(result["candidate_sql_reused"], enabled)
        self.assertEqual(base.load_candidate_rows.call_count, 1 if enabled else 2)
        self.assertEqual(inputs.commit_count, 1)
        self.assertEqual(seen, [("a_share_sentiment", "stock-0", ["original"]),
                                ("a_share_sentiment_v05", "stock-0", ["original"])])
        return result["dual_input_hash"]

    def test_pair_uses_one_query_isolates_mutation_and_preserves_hash(self):
        self.assertEqual(self._pair(True), self._pair(False))
