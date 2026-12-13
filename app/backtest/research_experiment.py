"""Offline, prospective event-study replay. No SQL, external data, AI or orders.

Only completed exchange sessions belong in sessions. Each decision run contains
one input_set_id and common pre-scoring candidates. Its decision snapshot must
not contain execution tapes. The separate tapes mapping is keyed by signal_id;
entry and exit opportunities describe observed fills, not daily price ranges.
An absence of opportunities never implies execution. All times are Shanghai.
Omitting run.group means manual, even at a fixed minute. Fixed runs require a
prior registered_at clock. An optional holdout={start_date, embargo_sessions}
audits isolation only: the pooled comparison is never an out-of-sample result.
"""
from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import date, datetime, time, timedelta

from app.backtest.research_ledger import FEE_MODEL, Opportunity, replay_ledger, stress_ledger
from app.research.validation import clock, number
from app.shared.strategy_loader import StrategyLoader
from app.strategies.active.sentiment_shadow import (
    STRATEGY_ID, VERSION, SentimentShadow, input_blocks, price_path, trading_time,
)


PROTOCOL = "event-shadow-experiment-v1"
GROUPS = ("11:00", "13:30", "14:30", "manual")
CONTROLS = {"a_share_sentiment": "0.4.4", "a_share_sentiment_v05": "0.5.1",
            "a_share_sentiment_v06": "0.6.0"}
ARMS = (*CONTROLS.values(), "B_event", "C_confirmed", "D_breadth", "F_risk", "F_market")


def _digest(raw):
    return hashlib.sha256(json.dumps(raw, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()).hexdigest()


def _time(value):
    stamp = clock(value)
    if not stamp:
        raise ValueError("missing or invalid timestamp")
    return stamp


def _pct(n, d):
    return round(n * 100 / d, 6) if d else None


def _marks(rows, sessions, cutoff):
    marks = defaultdict(dict)
    for row in rows:
        day = date.fromisoformat(row["trade_date"])
        # A late mark cannot be used to size a position in the next session.
        limit = min(cutoff, datetime.combine(day, time.max))
        if day not in sessions or not datetime.combine(day, time(15)) <= _time(row["received_at"]) <= limit:
            continue
        price = number(row["close"])
        if price is None or price <= 0 or marks[day].setdefault(row["code"], price) != price:
            raise ValueError("invalid or conflicting close mark")
    return marks


def _validate_run(run, sessions, cutoff):
    at, published, visible = map(_time, (run["decision_at"], run["published_at"], run["visible_at"]))
    if (at.date() not in sessions or not trading_time(at) or not at <= published <= visible <= cutoff
            or run["group"] not in GROUPS or (run["group"] != "manual"
            and at.time() != time.fromisoformat(run["group"]))):
        raise ValueError("invalid group, decision or visibility")
    if run["group"] != "manual" and (clock(run.get("registered_at")) or datetime.max) >= at:
        raise ValueError("fixed group requires prior registration")
    if not run.get("input_set_id") or not run.get("run_id") or not run.get("source_manifest_ids"):
        raise ValueError("missing frozen input identity")
    codes = set()
    for item in run["candidates"]:
        if not item.get("code") or item["code"] in codes or not item.get("signal_id"):
            raise ValueError("expected one candidate per code and signal")
        codes.add(item["code"])
        for field in ("realtime_batch_id", "realtime_mf_batch_id"):
            if not run["source_manifest_ids"].get(field) or item.get(field) != run["source_manifest_ids"][field]:
                raise ValueError("mixed or missing source batch")
        if item.get("input_set_id") != run["input_set_id"]:
            raise ValueError("mixed input set")
    return at, visible


def _control_inputs(item, decision):
    # Keep the historical scorer intact, but forbid look-ahead in a paired comparison.
    events = []
    for event in item.get("sentiment_v06_events") or []:
        evidence = [e for e in event.get("evidence", []) if clock(e.get("source_time"))
                    and clock(e.get("received_at")) and clock(e["source_time"]) <= clock(e["received_at"]) <= decision
                    and all(clock(e.get(f)) and clock(e[f]) <= decision
                            for f in ("first_seen_at", "available_at", "published_at") if f in e)]
        if evidence and all(_time(event[k]) <= decision for k in ("available_at", "first_seen_at")
                            if event.get(k)):
            events.append(dict(event, evidence=evidence, available_evidence_count=len(evidence)))
    visible = min((clock(e["received_at"]) for event in events for e in event["evidence"]), default=None)
    relations = [r for r in item.get("sentiment_v06_relations", [])
                 if all(_time(r[k]) <= decision for k in ("valid_from", "received_at") if r.get(k))
                 and (not r.get("valid_until") or decision < _time(r["valid_until"]))]
    return dict(item, sentiment_v06_events=events, canonical_events=[], events=[], event_evidence=[],
                sentiment_v06_relations=relations, event_relations=[], relations=[],
                intraday_path=price_path(item, decision, visible))


def _compare(run, decision, scorers, shadow):
    inputs, diagnostics = [], {}
    for item in run["candidates"]:
        result = shadow.evaluate(item, decision_as_of=decision)
        diagnostics[item["signal_id"]] = result
        if not input_blocks(item, decision):
            inputs.append(_control_inputs(item, decision))
    picks = {key: [] for key in ARMS}
    native = {}
    for version, scorer in scorers.items():
        context = scorer.prepare_context({"candidates": inputs})
        selected = scorer.select(scorer.score(scorer.compute_factors(context)))
        native[version] = []
        for row in selected:
            eligible = (version == "0.4.4" or (version == "0.5.1" and row.get("signal_grade") == "tradable")
                        or (version == "0.6.0" and row.get("entry_eligibility") == "conditions_met"))
            native[version].append(dict(signal_id=row["signal_id"], score=row["score"], eligible=eligible,
                                        grade=row.get("signal_grade"), entry=row.get("entry_eligibility")))
            if eligible:
                picks[version].append(row["signal_id"])
                if version == "0.6.0":
                    diagnostics[row["signal_id"]]["control_valid_until"] = row["valid_until"]

    ordered = sorted((sid for sid, d in diagnostics.items() if d["eligible"]),
                     key=lambda sid: (-diagnostics[sid]["score"], diagnostics[sid]["code"]))
    # Never refill a failed confirmation with hindsight. D is a prospective
    # re-ranking using the complete constituent set at decision time.
    picks["B_event"] = picks["C_confirmed"] = ordered[:3]
    facts = set()
    for sid in ordered:
        diag = diagnostics[sid]
        if (diag["theme_breadth"] is None or diag["theme_breadth"] < .5
                or diag["event_id"] in facts):
            continue
        facts.add(diag["event_id"])
        picks["D_breadth"].append(sid)
        if len(facts) == 3:
            break
    picks["F_risk"] = picks["F_market"] = picks["D_breadth"]
    return dict(run_id=run["run_id"], input_set_id=run["input_set_id"], input_hash=_digest(run),
                group=run["group"], registered_at=run.get("registered_at"),
                decision_at=decision.isoformat(), candidate_count=len(diagnostics),
                common_count=len(inputs), controls=native, shadow=diagnostics, picks=picks)


def _confirmed_at(rows, item, start, end):
    """A completed minute must itself be observable before the next fill."""
    accepted = []
    for row in rows:
        at, received = clock(row.get("minute_end")), clock(row.get("received_at"))
        if (not at or not received or not start < at <= received <= end or not trading_time(at)
                or at.second or at.microsecond or row.get("complete") is not True
                or row.get("code") != item["code"] or not row.get("batch_id")):
            continue
        close, vwap, flow, stock, sector = (number(row.get(f)) for f in
            ("close", "vwap", "flow_intensity_pct", "return_pct", "sector_return_pct"))
        if (None not in (close, vwap, flow, stock, sector) and close >= vwap > 0
                and flow >= float(item["realtime_mf_net"]) / float(item["realtime_mf_amount"]) * 100
                and stock > sector):
            accepted.append(received)
    return min(accepted, default=None)


def _opportunities(arm, signal, tape, sessions, cutoff, *, include_early_sells=False):
    item, diag, decision, visible = signal
    sid = item["signal_id"]
    end = decision + timedelta(minutes=5)
    if arm == "0.6.0":
        end = min(end, _time(diag["control_valid_until"]))
    if arm not in CONTROLS.values():
        end = min(end, _time(diag["valid_until"]))
    if arm not in (*CONTROLS.values(), "B_event"):
        confirmed = _confirmed_at(tape.get("confirmations", []), item, decision, end)
        if not confirmed:
            return [], "no_confirmation"
        # Never execute on the very quote that created the confirmation.
        visible = max(visible, confirmed + timedelta(microseconds=1))
    strict = arm in ("D_breadth", "F_risk", "F_market")
    target = sessions.index(decision.date()) + 2
    opportunities = []
    for row in tape.get("quotes", []):
        at, received = _time(row["at"]), _time(row["received_at"])
        if (row["code"] != item["code"] or at > received or row["side"] not in ("buy", "sell")
                or not row["event_id"] or type(row["executable"]) is not bool):
            raise ValueError("invalid execution tape")
        if received > cutoff or at.date() not in sessions or received.date() != at.date():
            continue
        if row["side"] == "buy":
            if not trading_time(at) or received > end or at.date() != decision.date():
                continue
        elif not include_early_sells and (target >= len(sessions) or at < datetime.combine(sessions[target], time(15))):
            continue
        plan = item.get("exit_plan") or {}
        blocked = row.get("blocked_reason")
        if row.get("is_suspended") or row.get("limit_up_untradable" if row["side"] == "buy" else "limit_down_untradable"):
            blocked = "suspended_or_locked"
        opportunities.append(Opportunity(
            event_id=row["event_id"], signal_id=sid, code=item["code"], side=row["side"],
            at=at, price=row.get("price"), shares=row["shares"], executable=row["executable"],
            lot=item["lot"], blocked_reason=blocked, decision_at=decision, visible_at=visible, valid_until=end,
            sector=item["industry"], theme=item["opinion_sector_name"], stop=plan.get("stop"),
            additional_themes=tuple(item.get("sentiment_v06_concentration_themes") or []) if strict else (),
            catalyst_id=diag.get("event_id") if strict else None,
            allocation_scale=.5 if arm == "F_market" and diag.get("regime") == "cautious" else 1,
        ))
    return opportunities, None if opportunities else "missing_tape"


def _exit_trigger(policy, buy, tape, signal, sessions, cutoff):
    """Trigger clocks are not fill clocks. Only ordered, post-entry windows count."""
    index = sessions.index(buy.at.date()) + (1 if policy == "time_2d" else 2)
    due = datetime.combine(sessions[index], time(15)) if index < len(sessions) else None
    if policy in {"original_plan", "volatility_2atr"}:
        plan = signal[0].get("exit_plan") or {}
        stop, target, atr = (number(plan.get(k)) for k in ("stop", "target", "atr"))
        if policy == "volatility_2atr":
            stop, target = (buy.price - 2 * atr if atr and atr > 0 else None), None
        if (not stop or not 0 < stop < buy.price or (policy == "original_plan"
                and (not target or target <= buy.price))):
            return "invalid_exit_plan", None
        windows = sorted(tape.get("exit_windows", []), key=lambda x: _time(x["start_at"]))
        previous = None
        for row in windows:
            start, end, received = map(_time, (row["start_at"], row["end_at"], row["received_at"]))
            if (start < buy.at or received > cutoff or (due and received >= due)
                    or start.date() not in sessions):
                continue
            low, high = number(row.get("low")), number(row.get("high"))
            if (row["code"] != buy.code or not start < end <= received or end.date() != start.date()
                    or not low or not high or not 0 < low <= high or (previous and start < previous)
                    or (end - start > timedelta(minutes=1) and end.time() < time(15))):
                raise ValueError("invalid or overlapping exit windows")
            previous = end
            hit_stop, hit_target = low <= stop, target is not None and high >= target
            if hit_stop and hit_target:
                return "uncertain_trigger_order", None
            if hit_stop or hit_target:
                return "stop" if hit_stop else "target", received
        if not previous:
            return "missing_exit_windows", None
    return ("horizon", due) if due else ("pending_horizon", None)


def _paired_exits(ledger, signals, tapes, book, cutoff):
    """E uses D's actual entry lots. Independent counterfactuals, not pooled NAV."""
    comparisons = {}
    for fill in ledger["events"]:
        if not fill["filled_shares"] or fill["side"] != "buy":
            continue
        sid = fill["signal_id"]
        tape = tapes[sid]
        opportunities, _ = _opportunities("D_breadth", signals[sid], tape, book["sessions"], cutoff,
                                          include_early_sells=True)
        original = next(e for e in opportunities if e.event_id == fill["event_id"])
        buy = replace(original, shares=fill["filled_shares"])
        comparisons[sid] = {"price": buy.price, "shares": buy.shares, "at": buy.at.isoformat()}
        for rule in ("horizon_3d", "original_plan", "time_2d", "volatility_2atr"):
            reason, trigger = _exit_trigger(rule, buy, tape, signals[sid], book["sessions"], cutoff)
            result = dict(trigger=reason, triggered_at=trigger.isoformat() if trigger else None,
                          closed=False, net=None, exits=[])
            if trigger is not None:
                sells = [e for e in opportunities if e.side == "sell" and
                         (e.at >= trigger if reason == "horizon" else e.at > trigger)]
                # Fund only this lot, even if D's earlier profits enabled greater size.
                capital = max(float(book["initial_cash"]), float(buy.price) * buy.shares * 1.01)
                isolated = replay_ledger(**dict(book, initial_cash=capital), slots=1, events=[buy, *sells])
                if isolated["events"][0]["filled_shares"] != buy.shares:
                    raise ArithmeticError("fixed entry mismatch")
                result.update(closed=bool(isolated["closed_count"]), net=isolated["closed_net"].get(sid),
                              exits=[e for e in isolated["events"][1:] if e["reason"] != "terminal_signal"])
            comparisons[sid][rule] = result
    return dict(basis="D_breadth_fixed_fills_not_pooled_nav", pairs=comparisons)


def _metrics(result):
    daily = result["daily"]
    closed = list(result["closed_net"].values())
    filled = [e for e in result["events"] if e["filled_shares"]]
    gains, losses = [x for x in closed if x > 0], [-x for x in closed if x < 0]
    return dict(total_return_pct=result["total_return_pct"], max_drawdown_pct=result["max_drawdown_pct"],
                closed_net_win_rate_pct=result["closed_win_rate_pct"], closed_count=result["closed_count"],
                closed_net_expectancy=round(sum(closed) / len(closed), 2) if closed else None,
                payoff_ratio=round(sum(gains) / len(gains) / (sum(losses) / len(losses)), 6)
                if gains and losses else None,
                worst_day_pct=min(d["daily_return_pct"] for d in daily) if result["complete_path"] else None,
                mean_invested_pct=round(sum(d["market_value"] / d["nav"] for d in daily) * 100 / len(daily), 6)
                if result["complete_path"] else None,
                end_of_day_flat_pct=_pct(sum(not d["holdings"] for d in daily), len(daily)),
                gross_turnover_on_initial_pct=_pct(sum(e["filled_shares"] * e["price"] for e in filled),
                                                    result["initial_cash"]),
                filled_count=sum(e["side"] == "buy" for e in filled),
                blocked_attempts=dict(Counter(e["reason"] for e in result["events"] if not e["filled_shares"])))


def _arm_report(arm, reports, signals, tapes, book, cutoff):
    sessions, marks = book["sessions"], book["close_marks"]
    selected = [sid for report in reports for sid in report["picks"][arm]]
    events, skipped, observations = [], {}, []
    for sid in selected:
        opportunities, reason = _opportunities(arm, signals[sid], tapes.get(sid, {}), sessions, cutoff)
        if reason:
            skipped[sid] = reason
        events.extend(opportunities)
        item, _, at, _ = signals[sid]
        target = sessions.index(at.date()) + 2
        if target < len(sessions):
            close = marks.get(sessions[target], {}).get(item["code"])
            if close is not None:
                observations.append(close > float(item["realtime_price"]))
    params = dict(book, events=events, allocation="risk_budget" if arm.startswith("F_") else "equal_weight")
    results = stress_ledger(**params)
    base = results.pop("base")
    stress = {key: dict(_metrics(value), excluded_winners=value.get("excluded_winners"))
              for key, value in results.items()}
    for theme in sorted({t for e in events for t in (e.theme, *e.additional_themes)}):
        removed = {e.signal_id for e in events if theme in (e.theme, *e.additional_themes)}
        filtered = [e for e in events if e.signal_id not in removed]
        stress["without_theme:" + theme] = _metrics(replay_ledger(**dict(params, events=filtered)))
    metrics = _metrics(base)
    filled = metrics["filled_count"]
    return dict(metrics, signal_count=len(selected), unfilled_count=len(selected) - filled,
                entry_fill_rate_pct=_pct(filled, len(selected)),
                observation_count=len(observations), observation_up_rate_pct=_pct(sum(observations), len(observations)),
                rule_completion_rate_pct=_pct(base["closed_count"], filled),
                no_pick_runs=sum(not r["picks"][arm] for r in reports),
                skipped=skipped, ledger=base, stress=stress)


def _holdout_audit(spec, sessions, groups):
    """Audit explicit split across *all* clocks. Never optimize the cutoff on outcomes."""
    if spec is None:
        return {"status": "not_requested"}
    start, gap = date.fromisoformat(spec["start_date"]), spec["embargo_sessions"]
    if start not in sessions or type(gap) is not int or gap < 2 or sessions.index(start) <= gap:
        raise ValueError("holdout requires a session and at least two embargo sessions after development")
    boundary = sessions[sessions.index(start) - gap]
    counts = {}
    days, facts = defaultdict(set), defaultdict(set)
    overlap, missing_events = set(), set()
    for name, group in groups.items():
        counts[name] = dict(development=0, embargo=0, holdout=0)
        training = set()
        for run in group.get("runs", []):
            day = _time(run["decision_at"]).date()
            block = "holdout" if day >= start else "embargo" if day >= boundary else "development"
            counts[name][block] += 1
            days[block].add(day)
            if block == "development":
                training.update(run["shadow"])
            for sid, result in run["shadow"].items():
                ids = {x["canonical_event_id"] for x in result["event_gate"]["event_checks"]}
                if not ids:
                    missing_events.add(sid)
                facts[block].update(ids)
        # A delayed exit or a position still locked at the cutoff crosses the gap.
        for arm in group["arms"].values():
            ledger = arm["ledger"]
            for event in ledger["events"]:
                sid = event["signal_id"]
                if event["filled_shares"] and sid in training and (
                        sid not in ledger["closed_net"] or _time(event["at"]).date() >= start):
                    overlap.add(sid)
    repeated = (facts["development"] | facts["embargo"]) & facts["holdout"]
    complete = bool(days["development"] and days["holdout"] and facts["development"] and facts["holdout"])
    status = "blocked" if repeated or overlap else "incomplete" if missing_events or not complete else "isolated"
    return dict(status=status, start_date=start.isoformat(), embargo_sessions=gap,
                run_counts=counts, session_counts={k: len(days[k]) for k in ("development", "embargo", "holdout")},
                repeated_event_ids=sorted(repeated), crossing_signal_ids=sorted(overlap),
                missing_event_signal_ids=sorted(missing_events), scope="split_audit_only_not_holdout_performance")


def run_experiment(bundle: dict) -> dict:
    """Replay paired controls and predeclared arms with isolated equal starting capital."""
    if bundle["protocol"] != PROTOCOL:
        raise ValueError("unknown experiment protocol")
    cutoff = _time(bundle["observed_through"])
    sessions = [date.fromisoformat(day) for day in bundle["sessions"]]
    if (not sessions or sessions != sorted(set(sessions))
            or datetime.combine(sessions[-1], time(15)) > cutoff):
        raise ValueError("expected completed sessions only")
    marks = _marks(bundle["close_marks"], sessions, cutoff)
    book = dict(sessions=sessions, close_marks=marks, initial_cash=bundle["initial_cash"],
                corporate_actions=bundle.get("corporate_actions", []), fee_model=bundle.get("fee_model", FEE_MODEL))
    loader = StrategyLoader()
    scorers = {}
    for name, version in CONTROLS.items():
        if loader.get_strategy_meta(name)["version"] != version:
            raise ValueError("frozen control version mismatch")
        scorers[version] = loader.load_strategy(name)
    shadow = SentimentShadow(scorers["0.6.0"])
    grouped, signals, seen_runs, fixed = defaultdict(list), {}, set(), set()
    for raw in bundle["runs"]:
        run = {"group": "manual", **raw}
        decision, visible = _validate_run(run, sessions, cutoff)
        if run["run_id"] in seen_runs or (run["group"] != "manual" and decision in fixed):
            raise ValueError("duplicate decision")
        seen_runs.add(run["run_id"])
        if run["group"] != "manual":
            fixed.add(decision)
        report = _compare(run, decision, scorers, shadow)
        grouped[run["group"]].append(report)
        for item in run["candidates"]:
            sid = item["signal_id"]
            if sid in signals:
                raise ValueError("duplicate signal_id")
            signals[sid] = item, report["shadow"][sid], decision, visible
    if not seen_runs or set(bundle["tapes"]) - signals.keys():
        raise ValueError("empty runs or orphan tape")
    benchmarks = {}
    for code in ("000300.SH", "000905.SH", "000852.SH"):
        prices = [marks.get(day, {}).get(code) for day in sessions]
        benchmarks[code] = dict(
            basis="first_close_to_last_close_no_cost",
            mark_count=sum(p is not None for p in prices),
            return_pct=_pct(prices[-1] - prices[0], prices[0]) if len(prices) > 1 and all(prices) else None,
        )
    groups = {}
    for group in GROUPS:
        reports = sorted(grouped[group], key=lambda x: (x["decision_at"], x["run_id"]))
        if not reports:
            groups[group] = {"run_count": 0, "arms": {}}
            continue
        arms = {arm: _arm_report(arm, reports, signals, bundle["tapes"], book, cutoff) for arm in ARMS}
        groups[group] = dict(run_count=len(reports), runs=reports, arms=arms,
                             E_exits=_paired_exits(arms["D_breadth"]["ledger"], signals, bundle["tapes"], book, cutoff),
                             common_candidate_rate_pct=_pct(sum(r["common_count"] for r in reports),
                                                            sum(r["candidate_count"] for r in reports)))
    return dict(protocol=PROTOCOL, research_only=True, automatic_promotion=False,
                strategy_id=STRATEGY_ID, version=VERSION, experiment_id=_digest(bundle),
                observed_through=cutoff.isoformat(), config_hashes={k: _digest(v.config) for k, v in scorers.items()},
                controls="frozen_scorers_common_recall_not_native_live_runs",
                benchmark_context=benchmarks, groups=groups,
                holdout_audit=_holdout_audit(bundle.get("holdout"), sessions, groups))
