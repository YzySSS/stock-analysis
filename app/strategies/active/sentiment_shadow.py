"""Offline R4. Reuse the frozen 0.6 scorer, never register or enable this study."""
from __future__ import annotations

from datetime import datetime, time, timedelta

from app.research.validation import clock, evaluate_event_gate, number
from app.shared.strategy_loader import StrategyLoader
from app.stock_selection.sentiment_v06_intraday import summarize_intraday_path


STRATEGY_ID = "a_share_sentiment_event_shadow"
VERSION = "0.1.0"


def trading_time(at: datetime) -> bool:
    return time(9, 30) <= at.time() <= time(11, 30) or time(13) <= at.time() < time(14, 57)


def input_blocks(item: dict, decision: datetime) -> list[str]:
    """A common data firewall, applied before *any* arm sees the candidate."""
    reasons = []
    if (clock(item.get("decision_as_of")) != decision or item.get("decision_clock_mode") != "intraday"
            or decision.weekday() >= 5 or not trading_time(decision)):
        reasons.append("decision_clock")
    for field in ("market_coverage_ratio", "realtime_market_coverage_ratio"):
        if not .98 <= (number(item.get(field)) or 0) <= 1:
            reasons.append(field)
    for prefix in ("realtime", "realtime_mf"):
        stamp = clock(item.get(prefix + "_quote_time"))
        received = clock(item.get(prefix + "_received_at"))
        if (not stamp or not received or not decision - timedelta(seconds=180) <= stamp <= received <= decision
                or not trading_time(stamp) or item.get(prefix + "_trade_date") != str(decision.date())
                or not item.get(prefix + "_batch_id")):
            reasons.append(prefix + "_clock_or_batch")
    if item.get("required_data_complete") is not True or item.get("lifecycle_known") is not True:
        reasons.append("unknown_data_or_lifecycle")
    if any(item.get(key) not in (0, False) for key in ("is_st", "is_suspended", "is_delisting", "is_limit_up")):
        reasons.append("security_state")
    if not item.get("industry") or not item.get("opinion_sector_name"):
        reasons.append("missing_concentration_keys")
    if (number(item.get("realtime_price")) or 0) <= 0:
        reasons.append("missing_price")
    if any(item.get(k) for k in ("is_stale", "realtime_mf_is_stale", "realtime_is_stale")):
        reasons.append("stale")
    if item.get("freshness_status") not in (None, "fresh", "current", "ready"):
        reasons.append("unconfirmed_freshness")
    if (item.get("after_decision_fields") or item.get("eligible_at_decision") is False
            or any(not clock(item[key]) or clock(item[key]) > decision for key in
                   ("opinion_as_of_datetime", "available_at", "features_received_at") if key in item)):
        reasons.append("after_decision")
    for news in item.get("opinion_stock_news") or item.get("event_evidence") or []:
        source, received = clock(news.get("source_time")), clock(news.get("received_at"))
        if (not source or not received or not source <= received <= decision
                or any(not clock(news[key]) or clock(news[key]) > decision for key in
                       ("published_at", "first_seen_at", "available_at") if key in news)):
            reasons.append("news_clock")
            break
    return reasons


def price_path(item: dict, decision: datetime, first_visible: datetime | None) -> dict:
    """Rebuild from observed minutes; do not trust imported path summaries."""
    rows = {}
    for raw in item.get("minute_rows") or []:
        at, received = clock(raw.get("quote_time")), clock(raw.get("received_at"))
        if (not at or not received or not decision - timedelta(minutes=45) <= at <= received <= decision
                or not trading_time(at) or raw.get("code") != item["code"] or raw.get("is_stale")
                or (number(raw.get("latest_price")) or 0) <= 0
                or not raw.get("source") or not raw.get("batch_id")
                or raw.get("trade_date") != str(decision.date())):
            continue
        # A late backfill does not establish the price known just before the event.
        if first_visible and at < first_visible <= received:
            continue
        if rows.setdefault(at, raw) != raw:
            return {"data_status": "conflicting_minute"}
    points = [rows[t] for t in sorted(rows)]
    if not points:
        return {"data_status": "missing_minutes"}
    if (max(rows) != clock(item.get("realtime_quote_time"))
            or clock(points[-1]["received_at"]) != clock(item.get("realtime_received_at"))
            or points[-1]["batch_id"] != item.get("realtime_batch_id")
            or number(points[-1].get("latest_price")) != number(item.get("realtime_price"))
            or (first_visible and first_visible > max(rows))):
        return {"data_status": "quote_mismatch_or_no_event_response"}
    for key in ("volume", "amount"):
        values = [number(row.get(key)) for row in points]
        if any(x is None or x < 0 for x in values) or values != sorted(values):
            return {"data_status": "invalid_cumulative_" + key}
    return summarize_intraday_path(points, decision_as_of=decision, event_available_at=first_visible)


def full_theme_breadth(item: dict, decision: datetime) -> float | None:
    """Use the frozen constituent set, never the candidate top-N as denominator."""
    theme = item.get("theme_snapshot") or {}
    codes = theme.get("member_codes") or []
    if (theme.get("name") != item.get("opinion_sector_name") or item["code"] not in codes
            or len(set(codes)) != len(codes) or theme.get("truncated") is not False
            or theme.get("member_count") != len(codes) or not theme.get("universe_hash")
            or not clock(theme.get("available_at")) or clock(theme["available_at"]) > decision):
        return None
    changes = {}
    for row in theme.get("quotes") or []:
        at, received = clock(row.get("quote_time")), clock(row.get("received_at"))
        change = number(row.get("pct_chg"))
        if (not at or not received or not decision - timedelta(seconds=180) <= at <= received <= decision
                or row.get("batch_id") != item.get("realtime_batch_id") or change is None
                or row.get("code") in changes):
            return None
        changes[row.get("code")] = change
    if set(changes) != set(codes) or changes[item["code"]] != number(item.get("realtime_pct_chg")):
        return None
    return sum(v > 0 for v in changes.values()) / len(codes)


class SentimentShadow:
    """One stock + one fact revision per score. Only the best eligible event wins."""

    def __init__(self, scorer=None):
        self.scorer = scorer or StrategyLoader().load_strategy("a_share_sentiment_v06")

    def evaluate(self, item: dict, *, decision_as_of) -> dict:
        decision = clock(decision_as_of)
        if not decision:
            raise ValueError("invalid decision_as_of")
        gate = evaluate_event_gate(item, decision_as_of=decision)
        result = dict(strategy_id=STRATEGY_ID, strategy_version=VERSION, code=item["code"],
                      validation_status="shadow_only", signal_grade="watch", research_only=True,
                      trade_instruction=None, eligible=False, score=None, event_gate=gate,
                      reasons=input_blocks(item, decision), event_trials=[])
        if gate["passed"] is not True:
            result["reasons"].append("adverse_veto" if gate["adverse_event_ids"] else "event_" + gate["status"])
        if result["reasons"]:
            return result
        for trial in gate["event_checks"]:
            if not trial["risk"] and trial["status"] == "pass":
                result["event_trials"].append(self._score_event(item, decision, trial))
        best = min(result["event_trials"], key=lambda x: (not x["eligible"], -(x["score"] or 0), x["event_id"]))
        return {**result, **best, "theme_breadth": full_theme_breadth(item, decision)}

    def _score_event(self, item, decision, trial):
        fact, revision = trial["canonical_event_id"], trial["event_revision"]
        ids = trial["evidence_ids"]
        candidates = [e for e in self.scorer._events(item)
                      if e.get("canonical_event_id") == fact and e.get("event_revision") == revision
                      and e.get("code", item["code"]) == item["code"]]
        if not candidates or any(e != candidates[0] for e in candidates):
            return dict(event_id=fact, event_revision=revision, eligible=False, score=None,
                        reasons=["ambiguous_event_revision"])
        event = candidates[0]
        accepted = {e["id"]: e for e in trial["evidence"]}
        evidence = [e for e in event["evidence"] if e.get("evidence_id") in ids
                    and e.get("event_revision") == revision and clock(e.get("received_at"))
                    and clock(e["received_at"]) == clock(accepted[e["evidence_id"]]["received_at"])
                    and clock(e.get("source_time")) == clock(accepted[e["evidence_id"]]["source_time"])
                    and not e.get("after_decision_fields") and e.get("eligible_at_decision") is not False
                    and all(not e.get(k) or (clock(e[k]) or datetime.max) <= decision
                            for k in ("published_at", "first_seen_at", "available_at"))]
        relations = [r for r in self.scorer._relations(item)
                     if r.get("canonical_event_id") == fact and r.get("event_revision") == revision
                     and r.get("code") == item["code"] and r.get("relation_type") == "direct_business"
                     and r.get("evidence_id") in ids and r.get("evidence_excerpt")
                     and not r.get("is_adverse_veto")
                     and ("received_at" not in r or (clock(r["received_at"]) or datetime.max) <= decision)
                     and ("valid_from" not in r or (clock(r["valid_from"]) or datetime.max) <= decision)
                     and ("valid_until" not in r or (clock(r["valid_until"]) or datetime.min) > decision)]
        path = price_path(item, decision, clock(trial["first_visible_at"]))
        # Suppress the implicit theme lane; company evidence cannot borrow its factors.
        single = dict(item, sentiment_v06_events=[dict(event, evidence=evidence)],
                      sentiment_v06_relations=relations, direct_event_ids=[fact], evidence_ids=ids,
                      candidate_lanes=["direct_catalyst"], opinion_sector_name=None, intraday_path=path,
                      event_relations=[], relations=[])
        context = self.scorer.prepare_context({"candidates": [single]})
        rows = self.scorer.score(self.scorer.compute_factors(context))
        info = dict(event_id=fact, event_revision=revision, evidence_ids=ids, path=path,
                    first_visible_at=trial["first_visible_at"])
        if not rows:
            reasons = context["sentiment_v06_filter_summary"]["rejections"][0]["reasons"]
            return dict(info, score=None, eligible=False, reasons=reasons)
        row = rows[0]
        reasons = list(row["entry_block_reasons"])
        if row["missing_factor_keys"]:
            reasons.append("incomplete_factors")
        if not evidence or not relations:
            reasons.append("missing_bound_evidence")
        if item.get("high_confidence_negative_event"):
            reasons.append("adverse_veto")
        return dict(info, score=row["final_score"], eligible=not reasons, reasons=reasons,
                    breakdown=row["factor_contributions"], valid_until=row["valid_until"],
                    regime=row["market_regime"], gates=row["entry_gate_results"])
