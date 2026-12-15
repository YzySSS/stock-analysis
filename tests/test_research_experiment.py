from __future__ import annotations

import copy
import io
import json
import unittest
from unittest.mock import patch

from app.backtest.research_experiment import PROTOCOL, run_experiment
from app.data_ingestion.providers.adapters.local import FLOW
from app.data_ingestion.providers.contracts import fingerprint
from app.strategies.active.sentiment_shadow import SentimentShadow
from scripts.run_sentiment_experiment import main
from tests.test_a_share_sentiment_v06 import direct_candidate, minute_rows


CODE = "sh.600001"
D1, D2, D3, D4 = DAYS = ["2026-09-11", "2026-09-14", "2026-09-15", "2026-09-16"]


def candidate():
    item = direct_candidate()
    event = item["sentiment_v06_events"][0]
    event["evidence"][0].update(
        original_publisher="exchange", is_primary_source=True, event_revision=1,
        source_time=D1 + " 10:45:40", first_seen_at=D1 + " 10:46:00", received_at=D1 + " 10:46:00")
    item["sentiment_v06_relations"][0].update(
        code=CODE, event_revision=1, evidence_id=event["evidence"][0]["evidence_id"],
        valid_from=D1 + " 10:46:00")
    item.update(signal_id="s", input_set_id="set", lot=100, opinion_sector_name="robotics",
                opinion_sector_score=95, opinion_stock_score=88, opinion_match_type="direct_news_match",
                opinion_stock_recognition_score=90, opinion_stock_news=[
                    dict(event["evidence"][0], direction="positive", timeliness_score=100,
                         signed_score=95, source_id="exchange")],
                close=10., amount=400000000, decision_data_version="set", freshness_status="fresh",
                realtime_batch_id="batch-59", realtime_mf_batch_id="flow",
                realtime_mf_source="synthetic_verified_flow",
                realtime_mf_provider_observed_at=item["realtime_mf_quote_time"],
                minute_rows=minute_rows([10., 10.2, 10.4]),
                exit_plan={"stop": 10., "target": 11., "atr": .25},
                theme_snapshot=dict(name="robotics", member_codes=[CODE, "sz.000001"], member_count=2,
                                    universe_hash=fingerprint([CODE, "sz.000001"]),
                                    available_at=D1 + " 10:59:10", truncated=False,
                                    quotes=[dict(code=code, batch_id="batch-59", pct_chg=change,
                                                 quote_time=D1 + " 10:59", received_at=D1 + " 10:59:05")
                                            for code, change in ((CODE, 4.), ("sz.000001", -1.))]))
    return item


def quote(at, price, side="buy"):
    return dict(code=CODE, event_id=at, at=at, received_at=at, side=side, price=price,
                shares=10000, executable=True)


def experiment():
    run = dict(group="11:00", registered_at=D1 + " 09:00", run_id="r", input_set_id="set",
               source_manifest_ids={"realtime_batch_id": "batch-59", "realtime_mf_batch_id": "flow"},
               decision_at=D1 + " 11:00", published_at=D1 + " 11:00:04", visible_at=D1 + " 11:00:08",
               candidates=[candidate()])
    tape = dict(confirmations=[dict(code=CODE, minute_end=D1 + " 11:01", received_at=D1 + " 11:01:05",
                                    close=10.4, vwap=10.35, flow_intensity_pct=2.,
                                    return_pct=.1, sector_return_pct=0, batch_id="next", complete=True)],
                quotes=[quote(D1 + " 11:00:59", 8), quote(D1 + " 11:01", 10.4),
                        quote(D1 + " 11:01:06", 10.5), quote(D1 + " 11:02:06", 10.6),
                        quote(D2 + " 09:30", 9, "sell"), quote(D3 + " 15:00", 11, "sell"),
                        quote(D4 + " 09:30", 12, "sell")])
    return dict(protocol=PROTOCOL, sessions=DAYS, initial_cash=100000,
                observed_through=D4 + " 16:00", runs=[run], tapes={"s": tape},
                close_marks=[dict(code=CODE, trade_date=d, close=p, received_at=d + " 15:01")
                             for d, p in zip(DAYS, [10.5, 9, 11, 12])])


class ExperimentTests(unittest.TestCase):
    def evaluate(self, item):
        return SentimentShadow().evaluate(item, decision_as_of=D1 + " 11:00")

    def test_rebuild_price_and_evidence_before_same_event(self):
        item = candidate()
        item["intraday_path"]["pre_event_price"] = 100
        result = self.evaluate(item)
        self.assertTrue(result["eligible"], result)
        self.assertIsNone(result["trade_instruction"])
        self.assertEqual(result["path"]["pre_event_price"], 10.2)
        self.assertEqual(result["theme_breadth"], .5)
        item["minute_rows"][1]["received_at"] = D1 + " 10:47"
        self.assertFalse(self.evaluate(item)["eligible"])

    def test_no_cross_event_evidence_or_borrowed_negative_fund_clock(self):
        item = candidate()
        item["sentiment_v06_relations"][0]["event_revision"] = 2
        self.assertFalse(self.evaluate(item)["eligible"])
        for key, value in (("realtime_mf_net", -100), ("realtime_mf_quote_time", None),
                           ("realtime_received_at", D1 + " 11:01"), ("adverse_event_ids", ["risk"])):
            self.assertFalse(self.evaluate(dict(candidate(), **{key: value}))["eligible"])

    def test_replay_groups_cost_stress_and_completion(self):
        raw = experiment()
        before = copy.deepcopy(raw)
        result = run_experiment(raw)
        self.assertEqual(raw, before)
        self.assertEqual(result["methodology_version"], "event-shadow-pit-v2")
        self.assertEqual(result["version"], "0.1.1")
        self.assertEqual(result["groups"]["manual"]["run_count"], 0)
        arms = result["groups"]["11:00"]["arms"]
        self.assertTrue({"0.4.4", "0.5.1", "0.6.0"} <= arms.keys())
        for arm, expected in (("B_event", 10.4), ("C_confirmed", 10.5), ("D_breadth", 10.5)):
            report = arms[arm]
            fills = [e for e in report["ledger"]["events"] if e["filled_shares"]]
            self.assertEqual([e["price"] for e in fills], [expected, 11])
            self.assertEqual(report["observation_up_rate_pct"], 100)
            self.assertEqual(report["rule_completion_rate_pct"], 100)
            self.assertLess(report["max_drawdown_pct"], 0)
            for name in ("cost_1.5x", "cost_2x", "delay_60s", "without_theme:robotics",
                         "without_top_1", "without_top_3", "without_top_5"):
                self.assertLess(report["stress"][name]["total_return_pct"], report["total_return_pct"])
        self.assertLess(arms["F_risk"]["ledger"]["daily"][0]["holdings"][CODE],
                        arms["D_breadth"]["ledger"]["daily"][0]["holdings"][CODE])

    def test_no_confirmation_no_breadth_and_no_automatic_backfill(self):
        raw = experiment()
        raw["runs"][0]["candidates"][0]["theme_snapshot"]["truncated"] = True
        raw["tapes"]["s"]["confirmations"][0]["flow_intensity_pct"] = 1.
        arms = run_experiment(raw)["groups"]["11:00"]["arms"]
        self.assertEqual(arms["D_breadth"]["signal_count"], 0)
        self.assertEqual(arms["C_confirmed"]["unfilled_count"], 1)
        self.assertIsNone(arms["C_confirmed"]["closed_net_win_rate_pct"])
        self.assertEqual(arms["B_event"]["filled_count"], 1)

    def test_late_visibility_and_late_exit(self):
        raw = experiment()
        raw["runs"][0].update(visible_at=D1 + " 11:02:02", group="manual")
        raw["tapes"]["s"]["quotes"][-2]["limit_down_untradable"] = True
        report = run_experiment(raw)["groups"]["manual"]["arms"]["C_confirmed"]
        self.assertEqual(report["ledger"]["daily"][2]["holdings"][CODE], 3100)
        self.assertEqual(report["ledger"]["events"][-1]["price"], 12)

    def test_exit_pairing_excludes_pre_entry_extrema_and_preserves_first_trigger(self):
        raw = experiment()
        tape = raw["tapes"]["s"]
        tape["exit_windows"] = [
            dict(code=CODE, start_at=D1 + " 09:30", end_at=D1 + " 15:00",
                 received_at=D1 + " 15:01", low=2, high=20),
            dict(code=CODE, start_at=D1 + " 11:04", end_at=D1 + " 11:05",
                 received_at=D1 + " 11:05:01", low=9.9, high=10.6),
            dict(code=CODE, start_at=D1 + " 11:05", end_at=D1 + " 11:06",
                 received_at=D1 + " 11:06:01", low=10.1, high=11.2),
        ]
        tape["quotes"].append(quote(D1 + " 11:06", 10.1, "sell"))
        pair = run_experiment(raw)["groups"]["11:00"]["E_exits"]["pairs"]["s"]
        self.assertEqual(pair["original_plan"]["trigger"], "stop")
        self.assertEqual(pair["original_plan"]["exits"][0]["reason"], "t_plus_one")
        self.assertEqual(pair["original_plan"]["exits"][1]["price"], 9.)
        self.assertLess(pair["volatility_2atr"]["net"], 0)
        self.assertGreater(pair["horizon_3d"]["net"], 0)
        tape["exit_windows"][1]["high"] = 12.
        pair = run_experiment(raw)["groups"]["11:00"]["E_exits"]["pairs"]["s"]
        self.assertEqual(pair["original_plan"]["trigger"], "uncertain_trigger_order")
        self.assertIsNone(pair["original_plan"]["net"])

    def test_cautious_market_reduces_risk_without_increasing_leverage(self):
        raw = experiment()
        raw["runs"][0]["candidates"][0]["market_state"] = "cautious"
        arms = run_experiment(raw)["groups"]["11:00"]["arms"]
        self.assertLess(arms["F_market"]["ledger"]["daily"][0]["holdings"][CODE],
                        arms["F_risk"]["ledger"]["daily"][0]["holdings"][CODE])

    def test_controls_and_shadow_share_input_not_future_tape(self):
        raw = experiment()
        before = run_experiment(raw)["groups"]["11:00"]["runs"][0]
        for version in ("0.4.4", "0.5.1", "0.6.0"):
            self.assertEqual(before["picks"][version], ["s"], version)
        raw["tapes"]["s"]["quotes"] = []
        after = run_experiment(raw)["groups"]["11:00"]["runs"][0]
        self.assertEqual(before, after)
        raw["runs"][0]["candidates"][0]["realtime_mf_received_at"] = D1 + " 11:01"
        denied = run_experiment(raw)["groups"]["11:00"]["runs"][0]
        self.assertEqual(denied["common_count"], 0)
        self.assertFalse(any(denied["picks"].values()))

    def test_common_firewall_rejects_unverifiable_money_and_late_facts(self):
        for change in ({"realtime_mf_source": FLOW}, {"realtime_mf_provider_observed_at": None},
                       {"realtime_mf_provider_observed_at": D1 + " 10:59:01"},
                       {"realtime_mf_net": None}, {"realtime_mf_amount": 0},
                       {"realtime_mf_source_unit": "万元"}, {"minute_rows": []},
                       {"market_theme_fund_flow": {"quote_time": D1 + " 11:01",
                                                   "received_at": D1 + " 11:01:30"}},
                       {"event_evidence_source": "snapshot_bridge_only"}):
            raw = experiment()
            raw["runs"][0]["candidates"][0].update(change)
            with self.subTest(change=change):
                denied = run_experiment(raw)["groups"]["11:00"]["runs"][0]
                self.assertEqual(denied["common_count"], 0)
                self.assertFalse(any(denied["picks"].values()))
        item = candidate()
        item["realtime_mf_net"] = 0
        self.assertNotIn("incomplete_moneyflow", self.evaluate(item)["reasons"])
        for field in ("first_seen_at", "received_at", "available_at"):
            raw = experiment()
            raw["runs"][0]["candidates"][0]["sentiment_v06_events"][0][field] = D1 + " 11:00:00.000001"
            with self.subTest(field=field):
                denied = run_experiment(raw)["groups"]["11:00"]["runs"][0]
                self.assertEqual(denied["common_count"], 0)
                self.assertFalse(any(denied["picks"].values()))

    def test_repository_clock_contract_without_relabeling_collection_as_observation(self):
        item = candidate()
        del item["realtime_mf_provider_observed_at"]
        self.assertFalse(self.evaluate(item)["common_input_eligible"])
        item["realtime_mf_collection_time"] = item["realtime_mf_quote_time"]
        self.assertFalse(self.evaluate(item)["common_input_eligible"])
        item["realtime_mf_collection_time"] = D1 + " 10:59:03"
        self.assertTrue(self.evaluate(item)["common_input_eligible"])
        item["realtime_mf_source"] = FLOW
        self.assertFalse(self.evaluate(item)["common_input_eligible"])

    def test_snapshot_upper_bound_and_partial_event_never_reach_controls(self):
        for change in ({"received_at_source": "snapshot_upper_bound"}, {"first_seen_at": None},
                       {"collection_channel": "newsnow"},
                       {"available_at": D1 + " 11:00:00.000001"}):
            raw = experiment()
            raw["runs"][0]["candidates"][0]["sentiment_v06_events"][0]["evidence"][0].update(change)
            self.assertEqual(run_experiment(raw)["groups"]["11:00"]["runs"][0]["common_count"], 0)
        item = candidate()
        del item["sentiment_v06_events"][0]["evidence"][0]["first_seen_at"]
        self.assertFalse(self.evaluate(item)["common_input_eligible"])
        item = candidate()
        item["sentiment_v06_events"][0]["available_evidence_count"] = 2
        self.assertFalse(self.evaluate(item)["common_input_eligible"])
        item = candidate()
        item["minute_rows"].append(item["minute_rows"][-1])
        self.assertFalse(self.evaluate(item)["common_input_eligible"])

    def test_event_response_waits_for_revision_visibility(self):
        item = candidate()
        item["sentiment_v06_events"][0]["available_at"] = D1 + " 10:59:30"
        result = self.evaluate(item)
        self.assertFalse(result["eligible"])
        self.assertEqual(result["path"]["data_status"], "quote_mismatch_or_no_event_response")

    def test_stock_link_after_last_quote_is_not_confirmed_by_earlier_prices(self):
        raw = experiment()
        item = raw["runs"][0]["candidates"][0]
        item["sentiment_v06_relations"][0].update(valid_from=D1 + " 10:59:30", received_at=D1 + " 10:59:30")
        result = self.evaluate(item)
        self.assertFalse(result["eligible"])
        self.assertEqual(result["first_visible_at"], D1 + "T10:59:30")
        self.assertEqual(result["path"]["data_status"], "quote_mismatch_or_no_event_response")
        report = run_experiment(raw)["groups"]["11:00"]["runs"][0]
        self.assertEqual(report["common_count"], 0)
        self.assertFalse(any(report["picks"].values()))

    def test_partial_membership_or_stale_member_never_qualifies(self):
        item = candidate()
        item["theme_snapshot"]["universe_hash"] = "unverified"
        self.assertIsNone(self.evaluate(item)["theme_breadth"])
        item = candidate()
        item["theme_snapshot"]["quotes"][1]["is_stale"] = 1
        self.assertIsNone(self.evaluate(item)["theme_breadth"])

    def test_no_early_close_or_mixed_snapshot(self):
        raw = experiment()
        with self.assertRaisesRegex(ValueError, "completed"):
            run_experiment(dict(raw, observed_through=D4 + " 11:00"))
        raw["runs"][0]["candidates"][0]["realtime_batch_id"] = "other"
        with self.assertRaisesRegex(ValueError, "batch"):
            run_experiment(raw)

    def test_reject_reposted_or_late_relation_and_incomplete_benchmark(self):
        item = candidate()
        item["sentiment_v06_events"][0]["evidence"][0]["repost_of_evidence_id"] = "other"
        self.assertFalse(self.evaluate(item)["eligible"])
        item = candidate()
        item["sentiment_v06_relations"][0]["received_at"] = D1 + " 11:02"
        self.assertFalse(self.evaluate(item)["eligible"])
        raw = experiment()
        raw["close_marks"].extend(dict(code="000300.SH", close=p, trade_date=d, received_at=d + " 15:05")
                                  for d, p in zip(DAYS, [100, 105, 112, 110]))
        context = run_experiment(raw)["benchmark_context"]
        self.assertEqual(context["000300.SH"]["return_pct"], 10.)
        self.assertIsNone(context["000852.SH"]["return_pct"])

    def test_cli_empty_run_keeps_denominator(self):
        raw = experiment()
        raw["runs"][0]["candidates"] = []
        raw["tapes"] = {}
        with patch("sys.stdin", io.StringIO(json.dumps(raw))), patch("sys.stdout", io.StringIO()) as out:
            main(["--input", "-"])
        report = json.loads(out.getvalue())["groups"]["11:00"]["arms"]["B_event"]
        self.assertEqual(report["no_pick_runs"], 1)
        self.assertIsNone(report["closed_net_win_rate_pct"])
        self.assertEqual(report["end_of_day_flat_pct"], 100)

    def test_untagged_fixed_minute_is_manual_and_fixed_runs_cannot_be_backfilled(self):
        raw = experiment()
        original = raw["runs"][0]
        del original["group"]
        for group in ("11:00", "13:30", "14:30"):
            at = D1 + " " + group
            raw["runs"].append(dict(original, run_id=group, group=group, candidates=[],
                                    decision_at=at, published_at=at, visible_at=at))
        result = run_experiment(raw)
        self.assertEqual(result["holdout_audit"]["status"], "not_requested")
        self.assertEqual([g["run_count"] for g in result["groups"].values()], [1] * 4)
        self.assertEqual(result["groups"]["manual"]["arms"]["B_event"]["filled_count"], 1)
        for bad in (None, D1 + " 14:30", D1 + " 14:31"):
            raw["runs"][-1]["registered_at"] = bad
            with self.assertRaisesRegex(ValueError, "registration"):
                run_experiment(raw)
        raw["runs"][-1].update(registered_at=D1 + " 09:00", group="13:30")
        with self.assertRaisesRegex(ValueError, "group"):
            run_experiment(raw)

    def test_explicit_holdout_blocks_cross_group_events_and_delayed_exits(self):
        raw = experiment()
        raw["holdout"] = {"start_date": D4, "embargo_sessions": 2}
        later = json.loads(json.dumps(raw["runs"][0]).replace(D1, D4))
        later.update(run_id="other", group="manual", input_set_id="other")
        item = later["candidates"][0]
        item.update(signal_id="later", input_set_id="other")
        item["sentiment_v06_events"][0]["effective_until"] = D4 + " 15:00"
        raw["runs"].append(later)
        audit = run_experiment(raw)["holdout_audit"]
        self.assertEqual(audit["status"], "blocked")
        self.assertEqual(audit["repeated_event_ids"], ["e" * 64])
        self.assertEqual(audit["run_counts"]["manual"]["holdout"], 1)
        later["candidates"] = [json.loads(json.dumps(item).replace("e"*64, "f"*64))]
        self.assertEqual(run_experiment(raw)["holdout_audit"]["status"], "isolated")
        raw["tapes"]["s"]["quotes"][-2]["limit_down_untradable"] = True
        self.assertEqual(run_experiment(raw)["holdout_audit"]["crossing_signal_ids"], ["s"])
        raw["holdout"]["embargo_sessions"] = 1
        with self.assertRaisesRegex(ValueError, "embargo"):
            run_experiment(raw)
