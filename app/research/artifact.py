"""Deterministic, non-executable review of an immutable result item."""
from __future__ import annotations

from datetime import datetime
import hashlib
import json

from .validation import check, clock, evaluate_event_gate, number


PROTOCOL_VERSION = "sentiment-research-v1"


def _serialize(value):
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError("expected a serialized signal")


def input_hash(signal: dict) -> str:
    canonical = json.dumps(signal, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                           allow_nan=False, default=_serialize)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _dynamic_available(fields, prefix, at):
    source = clock(fields.get(prefix + "_quote_time"))
    received = clock(fields.get(prefix + "_received_at"))
    return bool(at and source and received and source <= received <= at
                and (at - source).total_seconds() <= 180
                and not fields.get(prefix + "_is_stale")
                and fields.get(prefix + "_time_quality", "provider") in ("provider", "provider_clock"))


def _market_checks(fields, at, identity, event_gate):
    live = _dynamic_available(fields, "realtime", at)
    same_clock = live and _dynamic_available(fields, "realtime_mf", at)
    cny = str(fields.get("realtime_mf_source_unit", "")).strip().lower() in ("元", "人民币元", "cny", "yuan", "rmb")
    path = fields.get("intraday_path") or {}
    event_at = clock(event_gate.get("first_visible_at"))
    before = clock(path.get("pre_event_quote_time"))
    latest = clock(path.get("last_quote_time"))
    received = clock(path.get("last_received_at"))
    verified_path = bool(live and path.get("data_status") == "complete"
                         and before and event_at and latest and received
                         and before < event_at <= latest <= received <= at
                         and latest == clock(fields.get("realtime_quote_time"))
                         and clock(path.get("event_available_at")) == event_at
                         and event_gate["passed"] is True)
    values = {**fields, "event_response_pct": path.get("event_response_pct"),
              "vwap_deviation_pct": path.get("vwap_deviation_pct")}
    measures = (
        ("realtime_mf_net", "CNY", ">", 0, same_clock and cny, "fund_clock_or_unit_missing"),
        ("realtime_pct_chg", "percentage_points", "<=", 7, live, "quote_clock_missing"),
        ("event_response_pct", "percentage_points", "<=", 7, verified_path, "event_window_unverified"),
        ("vwap_deviation_pct", "percentage_points", ">=", -.5, verified_path, "event_window_unverified"),
        ("realtime_amount", "CNY", ">=", 50_000_000, live, "quote_clock_missing"),
        ("median_amount_20", "CNY", ">=", 80_000_000, at is not None, "decision_clock_missing"),
        ("theme_current_breadth_ratio", "ratio", ">=", .5,
         live and fields.get("theme_current_coverage_ratio") == 1, "theme_incomplete"),
    )
    checks, evidence = [], []
    for key, unit, op, bound, known, reason in measures:
        value = number(values.get(key)) if known else None
        ident = f"input:{identity}:{key}"
        ids = [ident] if value is not None else []
        if ids:
            evidence.append({"id": ident, "source": "frozen_signal", "field": key,
                             "value": value, "unit": unit, "as_of": at.isoformat()})
        passed = None
        if value is not None:
            passed = {">": value > bound, ">=": value >= bound, "<=": value <= bound}[op]
        checks.append(check(key, value, {"op": op, "value": bound}, passed, unit=unit, at=at,
                            evidence_ids=ids, reason=None if known else reason))
    return checks, evidence


def build_research_artifact(signal: dict, context: dict) -> dict:
    """No current clock or mutable stores. The worker supplies both reviewed
    decision time and review creation time; never infer one from the other.
    """
    if not isinstance(signal, dict) or not isinstance(context, dict):
        raise ValueError("expected a stock and its run context")
    explain = signal.get("explain") or {}
    fields = {**(explain.get("raw_metrics") or {}), **(signal.get("strategy_raw_metrics") or {}),
              **explain, **signal}
    identity = {key: context.get(key) for key in ("code", "run_id", "strategy_id", "strategy_version", "snapshot_id")}
    if not all(identity[key] for key in ("code", "run_id", "strategy_id", "strategy_version")):
        raise ValueError("incomplete review identity")
    at, generated = clock(context.get("decision_as_of")), clock(context.get("generated_at"))
    if not generated or (at and generated < at):
        raise ValueError("invalid review creation time")
    if context.get("protocol_version", PROTOCOL_VERSION) != PROTOCOL_VERSION:
        raise ValueError("unsupported research protocol")
    for source in (signal, explain, explain.get("raw_metrics") or {}, signal.get("strategy_raw_metrics") or {}):
        for key, value in {**identity, "input_snapshot_id": identity["snapshot_id"]}.items():
            if source.get(key) is not None and source[key] != value:
                raise ValueError("signal identity mismatch")
        if at and source.get("decision_as_of") and clock(source["decision_as_of"]) != at:
            raise ValueError("signal time mismatch")
    digest = input_hash(signal)
    if context.get("input_hash") is not None and context["input_hash"] != digest:
        raise ValueError("signal fingerprint mismatch")
    as_of = at.isoformat() if at else None
    signal_id = input_hash({**identity, "as_of": as_of})
    record_id = input_hash({"signal_id": signal_id, "input_hash": digest, "protocol_version": PROTOCOL_VERSION})
    event_gate = evaluate_event_gate(fields, code=identity["code"], decision_as_of=at)
    market_checks, inputs = _market_checks(fields, at, digest, event_gate)
    articles = [row for event in event_gate["event_checks"] for row in event["evidence"]]
    evidence = articles + inputs
    checks = event_gate["checks"] + market_checks
    missing = [row["field"] for row in checks if row["status"] == "missing"]
    if not at:
        missing.append("decision_as_of")
    if not identity["snapshot_id"]:
        missing.append("snapshot_id")
    if not articles:
        missing.append("canonical_news")
    if event_gate["disputed_evidence_ids"]:
        missing.append("conflicting_evidence")
    failed = [row["field"] for row in checks if row["status"] == "fail"]
    claims = [{"field": row["field"], "status": row["status"], "evidence_ids": row["evidence_ids"]}
              for row in checks if row["evidence_ids"] and row["status"] != "missing"]
    counterpoints = [row for row in claims if row["status"] == "fail"]
    risks = ["t_plus_one_overnight", "portfolio_overlap_not_evaluated"]
    risks.extend(failed)
    # Review prompts are fixed predicates on subsequent observations, never
    # instructions parsed from article text, advice or an external response.
    invalidations = [
        {"id": "fund_reversal", "metric": "realtime_mf_net", "op": "<", "threshold": 0,
         "unit": "CNY", "when": "next_verified_window"},
        {"id": "event_withdrawn", "metric": "is_terminal", "op": "==", "threshold": True,
         "canonical_event_id": event_gate["canonical_event_id"], "when": "next_visible_revision"},
    ]
    return {
        **identity, "artifact_id": record_id, "signal_id": signal_id, "protocol_version": PROTOCOL_VERSION,
        "generated_at": generated.isoformat(), "as_of": as_of, "input_hash": digest,
        "origin": "local_rules", "model": None, "prompt_hash": None, "observation_only": True,
        "thesis": {"event_status": event_gate["status"], "canonical_event_id": event_gate["canonical_event_id"],
                   "event_revision": event_gate["event_revision"], "evidence_ids": event_gate["evidence_ids"]},
        "claims": claims, "event_gate": event_gate, "checks": checks, "counterpoints": counterpoints,
        "risks": risks, "invalidation_conditions": invalidations,
        "next_actions": ["recheck_event_revision", "review_next_complete_window", "audit_concentration"],
        "evidence": evidence, "evidence_ids": [row["id"] for row in evidence],
        "data_quality": {"status": "missing" if not evidence else "limited" if missing else "complete",
                         "missing_blocks": missing, "failed_checks": failed,
                         "method": "supplied_signal_only", "timezone": "Asia/Shanghai"},
    }
