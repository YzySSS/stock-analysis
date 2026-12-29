"""Pure, additive v0.5.1 projection. Never mutates the frozen strategy or its result."""
from __future__ import annotations

import hashlib
import json
import os
from collections import Counter
from datetime import datetime, time, timedelta

from app.research.validation import clock, number
from app.stock_selection.input_quality import input_gate

VERSION = "p5-v1"
STRATEGY = "a_share_sentiment_v05"
CAPS = {"conditional": 3, "pending": 5, "hot": 10}


def enabled(name="PROJECTION"):
    return os.getenv(f"RESEARCH_{name}_ENABLED", "").strip().lower() in ("true", "1", "yes", "on")


def canonical(data):
    return json.dumps(data, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False,
                      separators=(",", ":"))


def digest(data):
    return hashlib.sha256(canonical(data).encode()).hexdigest()


def _stage(total, passed, rejected=(), unknown=()):
    first, missing = Counter(rejected), Counter(unknown)
    if total != passed + sum(first.values()) + sum(missing.values()):
        raise ValueError("research projection denominator mismatch")
    return {"input": total, "passed": passed, "first_rejection": dict(first),
            "unknown": dict(missing)}


def _hard_filters(summary, scored_count):
    refused, missing, all_reasons = [], [], Counter()
    for entry in summary["rejections"]:
        reasons = sorted(set(entry["reasons"]))
        all_reasons.update(reasons)
        first = reasons[0]
        target = missing if first.endswith(("_unknown", "_missing", "_incomplete")) else refused
        target.append(first)
    return {
        "universe": summary["before"],
        "hard_filters": _stage(summary["before"], summary["after"], refused, missing),
        "hard_reasons_nonexclusive": dict(all_reasons),
        "global_rules": _stage(summary["after"], scored_count,
                               ["global_live_rule_removed"] * (summary["after"] - scored_count)),
    }


def _score(row):
    return number(row.get("final_score", row.get("score")))


def _order(row):
    score = _score(row)
    return (score is None, -score if score is not None else 0, row["code"],
            row.get("candidate_lane") != "direct_catalyst", str(row.get("market_theme") or ""))


def _primary(scored):
    by_code = {}
    veto = set()
    for row in scored:
        code = row["code"]
        if not code:
            raise ValueError("missing projection code")
        if not row.get("hard_gate_pass") or row.get("hard_gate_reasons"):
            veto.add(code)
        if code not in by_code or _order(row) < _order(by_code[code]):
            by_code[code] = row
        elif _order(row) == _order(by_code[code]):
            by_code[code] = min(row, by_code[code], key=canonical)
    return sorted(by_code.values(), key=_order), veto


def _deadline(decision):
    t = decision.time()
    if time(9, 30) <= t < time(11, 30):
        end = time(11, 30)
    elif time(13) <= t < time(14, 57):
        end = time(14, 57)
    else:
        return None
    return min(decision + timedelta(minutes=5), datetime.combine(decision.date(), end)).isoformat()


def _evidence(strategy, item, decision, deadline):
    direct = strategy._candidate_lane(item) == "direct_catalyst"
    news = strategy._news(item) if direct else [
        row for row in item.get("opinion_sector_top_news") or [] if isinstance(row, dict)]
    ids = {str(x) for x in item.get("evidence_ids") or [] if x}
    events = {str(x) for x in item.get("event_ids") or item.get("direct_event_ids") or [] if x}
    blocks = []
    # A news row ID is traceability, not proof of credibility or canonical clustering.
    for row in news:
        if row.get("raw_id"):
            ids.add("raw:" + str(row["raw_id"]))
        if row.get("canonical_event_id"):
            events.add(str(row["canonical_event_id"]))
        for field in ("published_at", "available_at", "first_seen_at"):
            if field in row and (not clock(row[field]) or clock(row[field]) > decision):
                blocks.append("event_time_unknown")
        until = clock(row.get("effective_until"))
        if until and until > decision:
            deadline = min(deadline, until.isoformat()) if deadline else None
        elif "effective_until" in row or row.get("raw_id"):
            blocks.append("event_expired_or_unknown")
    if not ids or (not direct and not news):
        blocks.append("event_evidence_unknown")
    return sorted(ids), sorted(events), deadline, blocks


def project(strategy, scored, *, decision, datasets, hard_summary, receipts=None):
    """Project all scored rows. Only verified rows may consume conditional capacity."""
    ordered, veto = _primary(scored)
    summary = _hard_filters(hard_summary, len(scored))
    stock = next((batch.metadata for batch in datasets if batch.dataset_name == "stock_basic"), {})
    summary["all_active"] = stock.get("all_active_entity_count")
    summary["excluded_by_scope"] = stock.get("excluded_entity_count")
    if summary["all_active"] is not None and summary["excluded_by_scope"] is not None:
        if summary["all_active"] != summary["universe"] + summary["excluded_by_scope"]:
            raise ValueError("research market scope mismatch")
    summary["verified_receipts"] = {name: (receipts or {}).get(name) is True
                                    for name in ("quote", "moneyflow")}
    summary["unique"] = _stage(len(scored), len(ordered), ["duplicate_lane"] * (len(scored) - len(ordered)))
    cfg = strategy.config["grading"]
    cap = min(CAPS["conditional"], int(strategy.config.get("max_picks", 3)))
    theme_limit = min(1, int(cfg["max_tradable_per_theme"]))
    industry_limit = min(2, int(cfg["max_tradable_per_industry"]))
    counts, themes, industries, events = Counter(), Counter(), Counter(), Counter()
    rows, rejected, unknown, overflow, missing_quality = [], [], [], [], []
    deadline = _deadline(decision)
    for rank, item in enumerate(ordered, 1):
        score = _score(item)
        theme = str(item.get("opinion_sector_name") or item.get("market_theme") or "").strip()
        industry = str(item.get("industry") or item.get("industry_name") or "").strip()
        evidence, event_ids, expiry, news_blocks = _evidence(strategy, item, decision, deadline)
        clusters = [("event", x) for x in event_ids] + [("source", x) for x in evidence]
        regime = strategy._market_regime(item)
        grade, reason = strategy._grade(item) if score is not None else ("rejected", "score_missing")
        if item["code"] in veto:
            grade, reason = "rejected", "hard_gate_failed"
        quality = input_gate(item, decision, datasets=datasets)
        for source, verified in summary["verified_receipts"].items():
            if not verified:
                quality["reasons"].append(source + "_receipt_unverified")
                quality["strict_market_confirmed"] = False
        reasons = list(item.get("watch_gate_reasons") or [])
        pool = None
        if grade == "rejected":
            (unknown if reason == "score_missing" else rejected).append(reason)
            reasons.extend(item.get("hard_gate_reasons") or [])
        else:
            blocks = list(quality["reasons"])
            if not industry or not theme:
                blocks.append("concentration_unknown")
            if not deadline:
                blocks.append("outside_session")
            blocks.extend(news_blocks)
            if blocks:
                missing_quality.append(blocks[0])
            reasons.extend(blocks)
            if grade == "tradable" and not blocks:
                limit = min(cap, int(cfg[regime + "_max_tradable"]), 1 if regime == "cautious" else 3)
                if counts["conditional"] >= limit:
                    reason = "market_cap"
                elif themes[theme] >= theme_limit:
                    reason = "theme_cap"
                elif industries[industry] >= industry_limit:
                    reason = "industry_cap"
                elif any(events[e] for e in clusters):
                    reason = "event_cap"
                else:
                    pool = "conditional"
                    themes[theme] += 1
                    industries[industry] += 1
                    events.update(clusters)
            elif grade == "tradable":
                pool, reason = "pending", "original_pass_unconfirmed"
            elif reason == "watch_gate_active" and regime != "defensive":
                pool = "pending"
            else:
                pool = "hot"
            if pool == "hot" and counts[pool] >= CAPS[pool]:
                reason, pool = pool + "_display_cap", None
            if pool:
                counts[pool] += 1
            else:
                overflow.append(reason)
        rows.append({
            "code": item["code"], "name": item.get("name"), "industry": industry,
            "theme": theme, "event_ids": event_ids, "evidence_ids": evidence,
            "candidate_lane": item.get("candidate_lane"), "market_regime": regime,
            "score": score, "score_rank": rank, "base_grade": grade,
            "pool": pool, "pool_rank": counts[pool] if pool else None,
            "reason": reason, "reasons": list(dict.fromkeys([reason, *reasons])),
            "input_quality": quality, "decision_as_of": decision.isoformat(),
            "valid_until": expiry, "observation_only": True,
            "realtime_price": number(item.get("realtime_price")),
            "realtime_quote_time": quality["quote_time"],
            "realtime_trade_date": item.get("realtime_trade_date"),
            "quote_received_at": item.get("realtime_received_at"),
            "moneyflow_received_at": item.get("realtime_mf_received_at"),
            "score_breakdown": item.get("factor_contributions", {}),
        })
    # Within pending, prioritize original passes missing evidence. Never fill
    # the next pool with overflow, or renumber the original score ranking.
    pending = sorted((r for r in rows if r["pool"] == "pending"),
                     key=lambda r: (r["base_grade"] != "tradable", r["score_rank"]))
    for position, row in enumerate(pending, 1):
        if position > CAPS["pending"]:
            counts["pending"] -= 1
            overflow.append("pending_display_cap")
            row.update(pool=None, pool_rank=None)
            row["reasons"].append("pending_display_cap")
        else:
            row["pool_rank"] = position
    eligible = len(rows) - len(rejected) - len(unknown)
    summary.update(moneyflow_grades=dict(Counter(r["input_quality"]["moneyflow_grade"] for r in rows)),
                   scoring=_stage(len(rows), eligible, rejected, unknown),
                   quality=_stage(eligible, eligible - len(missing_quality), unknown=missing_quality),
                   display=_stage(eligible, sum(counts.values()), overflow),
                   pool_counts={pool: counts[pool] for pool in CAPS})
    return {"rows": rows, "summary": summary}
