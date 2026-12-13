"""Point-in-time checks for a single supplied stock. No model or provider calls."""
from __future__ import annotations

import math
from datetime import datetime
from typing import Any

from app.data_ingestion.market_opinion_events import ACTIONABLE_CONTENT_ROLES, CONFIRMED_RELATION_STATES
from app.shared.market_clock import to_shanghai_wall_clock


def clock(value: Any) -> datetime | None:
    """The ledger stores Shanghai wall time. A calendar date alone is not a clock."""
    try:
        if isinstance(value, datetime):
            return to_shanghai_wall_clock(value)
        if isinstance(value, str) and len(value) >= 16 and value[10] in "T ":
            return to_shanghai_wall_clock(datetime.fromisoformat(value.replace("Z", "+00:00")))
    except (ValueError, OverflowError):
        pass
    return None


def number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
        return parsed if math.isfinite(parsed) else None
    except (TypeError, ValueError, OverflowError):
        return None


def check(field, value, threshold, passed, *, unit, at, evidence_ids=(), reason=None):
    status = "missing" if passed is None else "pass" if passed else "fail"
    return {"field": field, "current_value": value, "threshold": threshold, "unit": unit,
            "as_of": at.isoformat() if at else None, "status": status, "passed": passed,
            "reason": None if passed else reason or f"{field}_{status}",
            "evidence_ids": sorted(set(evidence_ids))}


def _id(value):
    return value.strip() if isinstance(value, str) else ""


def _revision(row):
    value = row.get("event_revision")
    return value if type(value) is int and value > 0 else None


def _rows(values):
    return [row for row in values if isinstance(row, dict)] if isinstance(values, list) else []


def _visible(row, at):
    source, received = clock(row.get("source_time")), clock(row.get("received_at"))
    if not at or not source or not received or not source <= received <= at:
        return None
    if row.get("eligible_at_decision") is False or row.get("after_decision_fields"):
        return None
    stamps = [received]
    for field in ("published_at", "first_seen_at", "available_at"):
        if row.get(field) is not None:
            value = clock(row[field])
            if value is None or value > at:
                return None
            stamps.append(value)
    return max(stamps)


def _active(row, at, start, end):
    if not at:
        return None
    for key in (start, end):
        if row.get(key) is None:
            continue
        stamp = clock(row[key])
        if not stamp:
            return None
        if (key == start and stamp > at) or (key == end and stamp <= at):
            return False
    return True


def _evaluate_one(event, relations, code, at, disputed):
    event_id, revision = _id(event.get("canonical_event_id")), _revision(event)
    role, direction = event.get("content_role"), event.get("direction")
    is_risk = role == "risk_event"
    evidence = {}
    revisions = {_id(event["revision_hash"])} if event.get("revision_hash") else set()
    duplicates = set()
    rejected = set()
    for row in _rows(event.get("evidence")):
        key = _id(row.get("evidence_id"))
        if not key or key in disputed or not revision or _revision(row) != revision:
            continue
        if row.get("canonical_event_id", event_id) != event_id or row.get("code", code) != code:
            continue
        visible = _visible(row, at)
        if not visible or _active(row, at, "available_at", "effective_until") is not True:
            continue
        if row.get("direction", direction) != direction or row.get("content_role", role) != role:
            rejected.add("unrelated_evidence")
            continue
        if row.get("repost_of_evidence_id"):
            rejected.add("repost")
            continue
        publisher = _id(row.get("source_family") or row.get("original_publisher")
                        or row.get("publisher_key") or row.get("source_id"))
        if not publisher:
            rejected.add("unknown_origin")
            continue
        if row.get("revision_hash"):
            revisions.add(_id(row["revision_hash"]))
        evidence[key] = {
            "id": key, "canonical_event_id": event_id, "event_revision": revision,
            "source": publisher.casefold(), "primary": row.get("is_primary_source") is True,
            "credibility": number(row.get("credibility_score")), "visible_at": visible.isoformat(),
            "source_time": clock(row["source_time"]).isoformat(),
            "received_at": clock(row["received_at"]).isoformat(),
            "original_news_id": _id(row.get("original_news_id")) or None,
        }

    ids = sorted(evidence)
    sources, originals = set(), set()
    # Count a publisher family only once, even through multiple wire feeds.
    # Multiple distributors of a single known source article are not distinct.
    for key in ids:
        row = evidence[key]
        if row["credibility"] is None or not .62 <= row["credibility"] <= 1:
            continue
        if row["original_news_id"] in originals or row["source"] in sources:
            duplicates.add(key)
            continue
        sources.add(row["source"])
        if row["original_news_id"]:
            originals.add(row["original_news_id"])
    # Some collectors use an article URL as their upstream ID. It is needed
    # only for duplicate detection; never include that field in the report.
    for row in evidence.values():
        row.pop("original_news_id")
    primary = any(row["primary"] for row in evidence.values())
    verified = (primary or len(sources) >= 2) if ids else None
    bound = [row for row in relations if row.get("canonical_event_id") == event_id
             and _revision(row) == revision and row.get("code") == code
             and _active(row, at, "valid_from", "valid_until") is True
             and _id(row.get("evidence_id")) in evidence and _id(row.get("evidence_excerpt"))]
    relation_ids = sorted({
        _id(row["evidence_id"]) for row in bound
        if row.get("relation_status") in CONFIRMED_RELATION_STATES
        and (row.get("relation_type") == "adverse_direct" or row.get("is_adverse_veto") is True
             if is_risk else row.get("relation_type") == "direct_business" and not row.get("is_adverse_veto"))
    })
    topic_ok = None
    if role and direction:
        topic_ok = direction == "negative" if is_risk else role in ACTIONABLE_CONTENT_ROLES and direction == "positive"
    active = _active(event, at, "available_at", "effective_until")
    if event.get("is_terminal"):
        active = False
    elif not is_risk and event.get("effective_until") is None:
        active = None
    checks = [
        check("content_role", [role, direction], "negative_risk" if is_risk else "positive_catalyst",
              topic_ok if ids else None, unit="category", at=at, evidence_ids=ids),
        check("event_revision", revision, "one_fact_version", len(revisions) <= 1 if ids else None,
              unit="revision", at=at, evidence_ids=ids),
        check("event_active", str(event["effective_until"]) if event.get("effective_until") else None,
              "not_terminal_and_not_expired",
              active if ids else None, unit="Asia/Shanghai", at=at, evidence_ids=ids),
        check("independent_sources", {"primary": primary, "credible": len(sources)} if ids else None,
              "primary or two origins >=0.62", verified, unit="origins", at=at, evidence_ids=ids),
        check("business_relation", bool(relation_ids) if bound else None,
              "adverse_direct" if is_risk else "direct_business", bool(relation_ids) if bound else None,
              unit="same_stock_event_revision", at=at,
              evidence_ids=relation_ids or [_id(row["evidence_id"]) for row in bound]),
    ]
    states = {item["status"] for item in checks}
    status = "fail" if "fail" in states else "missing" if "missing" in states else "pass"
    return {"canonical_event_id": event_id, "event_revision": revision, "risk": is_risk,
            "status": status, "checks": checks, "evidence_ids": ids,
            "evidence": [evidence[key] for key in ids],
            "diagnostics": sorted(rejected | ({"duplicate_origin"} if duplicates else set())),
            "first_visible_at": min((row["visible_at"] for row in evidence.values()), default=None)}


def evaluate_event_gate(signal: dict, *, decision_as_of, code: str | None = None) -> dict:
    """Check each latest revision independently. Neither aggregate flags nor a
    second event can supply missing proof for a positive event.
    """
    at = clock(decision_as_of)
    code = code or signal.get("code")
    if not _id(code) or signal.get("code", code) != code:
        raise ValueError("stock identity mismatch")
    events = _rows(signal.get("sentiment_v06_events") or signal.get("canonical_events") or signal.get("events"))
    relations = _rows(signal.get("sentiment_v06_relations") or signal.get("event_relations") or signal.get("relations"))
    latest, seen, disputed = {}, {}, set()
    for event in events:
        name = _id(event.get("canonical_event_id"))
        if not name or event.get("code", code) != code:
            continue
        revision = _revision(event)
        if not revision:
            continue
        # A revision first visible after decision must not suppress the last
        # known revision. Unknown times cannot themselves supply confirmation.
        known = _rows(event.get("evidence"))
        if not any(_visible(row, at) and _revision(row) == revision for row in known):
            continue
        for row in known:
            key = _id(row.get("evidence_id"))
            if _revision(row) != revision or not _visible(row, at):
                continue
            if seen.setdefault(key, (name, row)) != (name, row):
                disputed.add(key)
        if name not in latest or revision > _revision(latest[name]):
            latest[name] = event
        elif revision == _revision(latest[name]) and event != latest[name]:
            # Conflicting projections of the same revision cannot corroborate each other.
            disputed.update(_id(r.get("evidence_id")) for r in _rows(latest[name].get("evidence")) + known)

    evaluated = [_evaluate_one(latest[name], relations, code, at, disputed) for name in sorted(latest)]
    adverse = {item["canonical_event_id"] for item in evaluated if item["risk"] and item["status"] == "pass"}
    declared = signal.get("adverse_event_ids")
    if isinstance(declared, list):
        adverse.update(_id(value) for value in declared if _id(value))
    veto = bool(adverse or signal.get("adverse_event_veto"))
    positives = [item for item in evaluated if not item["risk"]]
    best = next((item for item in positives if item["status"] == "pass"), None)
    selected = best or next(iter(positives), {})
    status = "fail" if veto else selected.get("status", "missing")
    veto_ids = [key for item in evaluated if item["canonical_event_id"] in adverse for key in item["evidence_ids"]]
    examined = [key for item in evaluated for key in item["evidence_ids"]]
    checks = selected.get("checks", []) + [
        check("adverse_veto", sorted(adverse), "none", not veto if examined or veto else None,
              unit="events", at=at, evidence_ids=veto_ids if veto else examined),
    ]
    if not selected:
        checks.append(check("event_evidence", None, "visible_positive_event", None, unit="events", at=at))
    return {
        "status": status, "passed": {"pass": True, "fail": False, "missing": None}[status],
        "canonical_event_id": selected.get("canonical_event_id"), "event_revision": selected.get("event_revision"),
        "first_visible_at": selected.get("first_visible_at"), "evidence_ids": selected.get("evidence_ids", []),
        "adverse_event_ids": sorted(adverse), "checks": checks, "event_checks": evaluated,
        "disputed_evidence_ids": sorted(disputed),
    }
