from __future__ import annotations

import unittest
from dataclasses import replace
from datetime import date, datetime

from app.backtest.research_ledger import Opportunity, replay_ledger, stress_ledger


D1, D2, D3, D4 = SESSIONS = [date(2026, 12, day) for day in (8, 9, 10, 11)]
BUY = Opportunity(
    event_id="a1", signal_id="a", code="A", side="buy",
    at=datetime(2026, 12, 8, 11, 1), price=10, shares=200,
    executable=True, lot=100, decision_at=datetime(2026, 12, 8, 11),
    visible_at=datetime(2026, 12, 8, 11, 0, 20),
    valid_until=datetime(2026, 12, 8, 11, 5), sector="x", theme="y", stop=9,
)
SELL = replace(BUY, event_id="a2", side="sell", at=datetime(2026, 12, 9, 10), price=11)
SECOND = replace(BUY, event_id="b1", signal_id="b", code="B", theme="z")


class LedgerTests(unittest.TestCase):
    def replay(self, events, **overrides):
        return replay_ledger(**{
            "sessions": SESSIONS, "initial_cash": 10000, "events": events,
            "close_marks": {d: {"A": 10, "B": 20} for d in SESSIONS}, **overrides,
        })

    def test_partial_exits_are_not_completed_until_final_lot(self):
        partial = replace(SELL, shares=100)
        last = replace(SELL, event_id="a3", at=datetime(2026, 12, 10, 10), price=9.5)
        result = self.replay([BUY, partial, last])
        self.assertEqual(result["daily"][1]["holdings"], {"A": 100})
        self.assertEqual(result["daily"][1]["realized_gross"], 100)
        self.assertEqual(result["daily"][2]["holdings"], {})
        self.assertEqual(result["daily"][0]["daily_return_pct"], -.025)
        self.assertEqual(result["daily"][-1]["daily_return_pct"], 0)
        self.assertEqual(result["round_trip_assumption_pct"], .25)
        self.assertEqual(result["closed_count"], 1)
        self.assertEqual(result["closed_win_rate_pct"], 100)
        self.assertEqual(result["closed_net"], {"a": 44.93})
        self.assertEqual(result["daily"][-1]["nav"], 10044.93)
        for row in result["daily"]:
            self.assertAlmostEqual(row["nav"], 10000 + row["realized_gross"] +
                                   row["unrealized_gross"] - row["fees_to_date"], places=2)
        open_only = self.replay([BUY, partial])
        self.assertEqual(open_only["closed_count"], 0)
        self.assertIsNone(open_only["closed_win_rate_pct"])

    def test_shared_cash_no_leverage_lot_rounding_and_sector_cap(self):
        result = self.replay([BUY, SECOND], slots=2, initial_cash=4100)
        self.assertEqual(result["daily"][0]["cash"], 95)
        self.assertEqual(result["daily"][0]["holdings"], {"A": 200, "B": 200})
        result = self.replay([BUY, SECOND], slots=2, initial_cash=3999)
        self.assertEqual(result["daily"][0]["holdings"], {"A": 100, "B": 100})
        other = replace(SECOND, event_id="c1", signal_id="c", code="C", theme="w")
        result = self.replay([BUY, SECOND, other])
        self.assertEqual(result["events"][-1]["reason"], "concentration_limit")
        result = self.replay([BUY, replace(SECOND, theme="y")])
        self.assertEqual(result["events"][-1]["reason"], "concentration_limit")

    def test_t_plus_one_locked_limit_and_explicit_delayed_exit(self):
        early = replace(SELL, event_id="a1b", at=datetime(2026, 12, 8, 14))
        blocked = replace(SELL, executable=False, blocked_reason="locked_limit_down")
        retry = replace(SELL, event_id="a3", at=datetime(2026, 12, 10, 9, 30), price=7.5)
        result = self.replay([BUY, early, blocked, retry])
        self.assertEqual([e["reason"] for e in result["events"]],
                         ["filled", "t_plus_one", "locked_limit_down", "filled"])
        self.assertEqual(result["daily"][1]["holdings"], {"A": 200})
        self.assertEqual(result["daily"][2]["realized_gross"], -500)
        self.assertEqual(result["closed_win_rate_pct"], 0)
        self.assertEqual(result["max_drawdown_pct"], -5.0438)

    def test_repeat_events_idempotence_and_immutable_close(self):
        base = self.replay([BUY, SELL])
        self.assertEqual(base, self.replay([SELL, BUY, SELL, BUY]))
        with self.assertRaisesRegex(ValueError, "conflict"):
            self.replay([BUY, SELL, replace(SELL, price=50)])
        with self.assertRaisesRegex(ValueError, "signal_id"):
            self.replay([BUY, replace(SELL, code="B")])
        later = replace(SELL, event_id="a3", at=datetime(2026, 12, 10, 10), price=50)
        result = self.replay([BUY, SELL, later])
        self.assertEqual(base["daily"], result["daily"])
        self.assertEqual(result["events"][-1]["reason"], "terminal_signal")

    def test_missing_marks_do_not_fake_zero_or_allow_prior_nav_sizing(self):
        another = replace(SECOND, at=datetime(2026, 12, 9, 11, 1),
                          decision_at=datetime(2026, 12, 9, 11),
                          visible_at=datetime(2026, 12, 9, 11),
                          valid_until=datetime(2026, 12, 9, 11, 5))
        result = self.replay([BUY, another], close_marks={D2: {"A": 10}})
        self.assertIsNone(result["daily"][0]["nav"])
        self.assertEqual(result["events"][-1]["reason"], "missing_previous_nav")
        self.assertIsNone(result["max_drawdown_pct"])
        self.assertIsNone(result["total_return_pct"])
        self.assertEqual(self.replay([])["total_return_pct"], 0)

    def test_budget_uses_locked_spec_and_actual_cash_not_nominal_capital(self):
        result = self.replay([BUY], allocation="risk_budget", initial_cash=10000)
        self.assertEqual(result["events"][0]["filled_shares"], 0)
        result = self.replay([replace(BUY, shares=5000)], allocation="risk_budget",
                             initial_cash=100000)
        self.assertEqual(result["events"][0]["filled_shares"], 300)
        self.assertIn("risk_spec_hash", result)

    def test_visibility_and_stress_variants_not_mixed_with_actual_fees(self):
        late = replace(BUY, visible_at=datetime(2026, 12, 8, 11, 2))
        self.assertEqual(self.replay([late])["events"][0]["reason"], "outside_entry_window")
        with self.assertRaisesRegex(ValueError, "corporate actions"):
            self.replay([BUY], corporate_actions=["split"])
        with self.assertRaisesRegex(ValueError, "broker"):
            self.replay([BUY], fee_model="broker")
        scenarios = stress_ledger(sessions=SESSIONS, events=[BUY, SELL], initial_cash=10000,
                                  close_marks={D1: {"A": 10}})
        self.assertLess(scenarios["cost_2x"]["total_return_pct"],
                        scenarios["cost_1.5x"]["total_return_pct"])
        self.assertEqual(scenarios["delay_60s"]["closed_count"], 0)
        for n in (1, 3, 5):
            self.assertEqual(scenarios[f"without_top_{n}"]["total_return_pct"], 0)
            self.assertEqual(scenarios[f"without_top_{n}"]["excluded_winners"], ["a"])
