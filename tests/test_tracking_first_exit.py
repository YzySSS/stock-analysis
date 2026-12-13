from __future__ import annotations

import json
import unittest
from datetime import date, datetime

from app.error_learning.tracker import SelectionResultTracker


PLAN = {"entry_price": 100, "stop_loss": {"price": 95},
        "take_profit": [{"price": 106}, {"price": 110}]}


def bar(day, low, high, **overrides):
    return {"trade_date": f"2026-05-{day:02d}", "low": low, "high": high,
            "open": 100, "volume": 1000, **overrides}


class TrackingFirstExitTests(unittest.TestCase):
    def evaluate(self, *days, **kwargs):
        return SelectionResultTracker()._evaluate_trade_plan(
            PLAN, entry_price=100, period_max_high=111, period_min_low=94,
            current_price=94, daily_exit_path=json.dumps(days),
            selection_date=date(2026, 5, 11), **kwargs,
        )

    def test_earliest_exit_only_even_when_daily_aggregate_is_unordered(self):
        win = self.evaluate(bar(12, 99, 107))
        self.assertEqual(win["completion_return_pct"], 6)
        self.assertEqual(self.evaluate(bar(13, 94, 107), bar(12, 99, 107)), win)
        self.assertEqual(self.evaluate(bar(12, 99, 107), bar(13, 99, 111)), win)
        self.assertEqual(self.evaluate(bar(12, 99, 111))["completion_return_pct"], 6)
        loss = self.evaluate(bar(13, 99, 107), bar(12, 94, 104))
        self.assertEqual(loss["completion_return_pct"], -5)
        self.assertEqual(loss["completion_trade_date"], "2026-05-12")
        self.assertTrue(loss["is_simulated"])

    def test_t_plus_one_suspension_volume_and_gap(self):
        result = self.evaluate(bar(11, 99, 107), bar(12, 99, 107, volume=0),
                               bar(13, 99, 107, is_suspended=True),
                               bar(14, 90, 98, open=92))
        self.assertEqual(result["completion_trade_date"], "2026-05-14")
        self.assertEqual(result["completion_return_pct"], -8)
        self.assertFalse(self.evaluate(bar(12, 99, 107, volume=None))["completed"])
        self.assertFalse(self.evaluate(bar(12, 99, 107),
                                       observed_through=datetime(2026, 5, 12, 11))["completed"])

    def test_blocked_stop_carries_to_first_observable_open(self):
        blocked = bar(12, 90, 90, open=90)
        self.assertFalse(self.evaluate(blocked)["completed"])
        result = self.evaluate(blocked, bar(13, 85, 95, open=89))
        self.assertTrue(result["delayed_after_block"])
        self.assertEqual(result["completion_return_pct"], -11)

    def test_unknown_order_is_not_a_known_loss(self):
        ambiguous = self.evaluate(bar(12, 94, 107), bar(13, 99, 109))
        self.assertTrue(ambiguous["uncertain"])
        self.assertFalse(ambiguous["completed"])
        self.assertEqual(ambiguous["return_bounds_pct"], [-5, 6])
        self.assertIsNone(ambiguous["completion_return_pct"])
        self.assertFalse(self.evaluate()["completed"])

    def test_saved_terminal_result_takes_precedence_and_does_not_replace_live_price(self):
        terminal = self.evaluate(bar(12, 99, 107))
        row = dict(code="sh.600001", name="test", selection_date="2026-05-11",
                   selection_datetime="2026-05-11 11:00:00", latest_trade_date="2026-05-13",
                   current_price=94, daily_current_price=94, trade_day_count=2,
                   selected_open_price=100, daily_exit_path=[bar(12, 94, 100)],
                   metadata_json={"trade_plan": PLAN, "trade_plan_status": terminal})
        record = SelectionResultTracker()._build_record_from_selection_result(row)
        self.assertEqual(record.trade_plan_status["completion_return_pct"], 6)
        self.assertTrue(record.trade_plan_status["immutable_reused"])
        self.assertEqual(record.price_change_pct, -6)
        self.assertEqual(record.current_price, 94)
        self.assertEqual(record.review_status, "completed")
