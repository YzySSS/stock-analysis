from __future__ import annotations

import unittest
from datetime import date, datetime
from unittest.mock import MagicMock, patch

from app.stock_selection.factor_evaluation_v2 import (
    StrategyFactorEvaluationRepository,
    VISIBLE_PROTOCOL_ID,
    version_adjusted_path_evaluation,
    benjamini_hochberg,
    evaluate_factor_records,
    mature_horizon_cutoffs,
    maturity_state,
    missing_factor_rows,
    pearson,
    spearman,
)


class StrategyFactorEvaluationV2Test(unittest.TestCase):
    def _refresh(self, published, *, cutoff=datetime(2026, 12, 15, 16)):
        market_days = [date(2026, 12, day) for day in (10, 11, 14, 15)]
        manifest = dict(id=42, trade_date=market_days[0],
                        decision_as_of=datetime(2026, 12, 11, 11), published_at=published)
        read = MagicMock()
        cursor = read.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchall.side_effect = [
            [{"trade_date": day} for day in market_days], [manifest], [{"id": 9}], []
        ]
        repo = StrategyFactorEvaluationRepository(read_connection_factory=read)
        with patch.object(repo, "_build_outcomes_for_horizon", return_value=[]) as build:
            repo.refresh_outcomes(horizons=[1], observed_through=cutoff)
        return build

    def test_daily_label_starts_after_decision_and_publication_not_feature_date(self):
        for publication, expected in [
            (datetime(2026, 12, 11, 11, 2), date(2026, 12, 14)),
            (datetime(2026, 12, 14, 10), date(2026, 12, 15)),
        ]:
            build = self._refresh(publication)
            self.assertEqual(build.call_args.kwargs["entry_date"], expected)
            self.assertEqual(build.call_args.kwargs["exit_date"], expected)
            self.assertEqual(build.call_args.kwargs["manifest"]["trade_date"], date(2026, 12, 10))

    def test_daily_label_requires_provable_visibility_and_completed_market_day(self):
        self._refresh(None).assert_not_called()
        self._refresh(datetime(2026, 12, 11, 10)).assert_not_called()
        self._refresh(datetime(2026, 12, 11, 11, 2),
                      cutoff=datetime(2026, 12, 14, 14, 59)).assert_not_called()

    def test_visible_labels_get_separate_ids_and_do_not_double_charge(self):
        def payload():
            return {"evaluations": [{"evaluation_id": "signal", "details_json": {}}],
                    "groups": [{"evaluation_id": "signal", "average_return_pct": .75,
                                "cost_adjusted_return_pct": .5}]}
        old, current = payload(), payload()
        version_adjusted_path_evaluation(old)
        version_adjusted_path_evaluation(current, visible_open=True)
        self.assertNotEqual(old["evaluations"][0]["evaluation_id"],
                            current["evaluations"][0]["evaluation_id"])
        self.assertEqual(current["evaluations"][0]["protocol_id"], VISIBLE_PROTOCOL_ID)
        self.assertEqual(current["groups"][0]["cost_adjusted_return_pct"], .75)

    def test_mature_horizon_cutoffs_use_market_day_offsets(self) -> None:
        market_dates = [date(2026, 7, day) for day in range(21, 27)]

        self.assertEqual(
            mature_horizon_cutoffs(market_dates, [1, 3, 5, 10]),
            [
                (1, date(2026, 7, 25)),
                (3, date(2026, 7, 23)),
                (5, date(2026, 7, 21)),
            ],
        )

    def test_missing_factor_rows_excludes_materialized_horizon_only(self) -> None:
        factor_rows = [{"id": 10}, {"id": 11}, {"id": 12}]
        existing = {(10, 1), (11, 3)}

        self.assertEqual(
            missing_factor_rows(factor_rows, existing, 1),
            [{"id": 11}, {"id": 12}],
        )
        self.assertEqual(
            missing_factor_rows(factor_rows, existing, 3),
            [{"id": 10}, {"id": 12}],
        )

    def test_correlation_helpers(self) -> None:
        self.assertAlmostEqual(pearson([1, 2, 3], [2, 4, 6]), 1.0)
        self.assertAlmostEqual(spearman([10, 20, 30], [3, 2, 1]), -1.0)

    def test_maturity_needs_time_rows_and_market_states(self) -> None:
        self.assertEqual(
            maturity_state(observation_days=60, valid_rows=2000, market_states=1),
            "provisional",
        )
        self.assertEqual(
            maturity_state(observation_days=60, valid_rows=2000, market_states=2),
            "research_candidate",
        )

    def test_selected_only_history_never_emits_cross_sectional_ic(self) -> None:
        rows = []
        for day in range(1, 4):
            for index in range(100):
                rows.append(
                    {
                        "trade_date": f"2026-07-{day:02d}",
                        "forward_return_pct": index / 100,
                        "factor_json": {"factor_a": index},
                        "contribution_json": {"factor_a": index / 10},
                        "score": index,
                        "market_state": "risk_on",
                    }
                )

        result = evaluate_factor_records(
            rows,
            strategy_id="example",
            strategy_version="1",
            scope_name="selected_top_k",
            horizon_days=5,
            factor_keys=["factor_a"],
        )

        evaluation = result["evaluations"][0]
        self.assertIsNone(evaluation["rank_ic_mean"])
        self.assertIsNone(evaluation["pearson_ic_mean"])
        self.assertEqual(evaluation["maturity_state"], "data_only")
        self.assertEqual(result["groups"], [])
        self.assertEqual(result["ablations"], [])

    def test_full_pool_emits_monotonic_groups(self) -> None:
        rows = []
        for day in range(1, 11):
            for index in range(100):
                rows.append(
                    {
                        "trade_date": f"2026-06-{day:02d}",
                        "forward_return_pct": index / 10,
                        "factor_json": {"factor_a": index},
                        "contribution_json": {"factor_a": index / 10},
                        "score": index,
                        "market_state": "risk_on",
                    }
                )

        result = evaluate_factor_records(
            rows,
            strategy_id="example",
            strategy_version="1",
            scope_name="eligible_pool",
            horizon_days=5,
            factor_keys=["factor_a"],
        )

        evaluation = result["evaluations"][0]
        self.assertAlmostEqual(evaluation["rank_ic_mean"], 1.0)
        self.assertAlmostEqual(evaluation["monotonicity_score"], 1.0)
        self.assertEqual(evaluation["group_count"], 5)

    def test_benjamini_hochberg_is_monotone(self) -> None:
        adjusted = benjamini_hochberg({"a": 0.01, "b": 0.04, "c": 0.03})
        self.assertLessEqual(adjusted["a"], adjusted["c"])
        self.assertLessEqual(adjusted["c"], adjusted["b"])


if __name__ == "__main__":
    unittest.main()
