"""Validate one isolated provider response against an independently frozen universe."""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime, time
from typing import Any, Callable, Iterable, Mapping

from pydantic import ValidationError

from app.shared.market_clock import to_shanghai_wall_clock
from .contracts import Batch, DailyBar, News, Quote, Session, SourceQuery, fingerprint
from .registry import resolve


def failure_reason(exc: Exception) -> str:
    """Stable, redacted error codes. Never include URLs, credentials or source bodies."""
    status = getattr(getattr(exc, "response", None), "status_code", None)
    if isinstance(exc, TimeoutError) or "timeout" in type(exc).__name__.lower():
        return "timeout"
    if isinstance(exc, PermissionError) or status in (401, 403):
        return "permission_denied"
    if status == 429:
        return "rate_limited"
    return "source_unavailable"


def _clock_error(query: SourceQuery, received: datetime) -> str | None:
    if received > query.decision_at:
        return "late_receipt"
    if query.dataset in ("quote", "moneyflow"):
        day = query.decision_at.date()
        sessions = {s.cal_date: s.is_open for s in query.sessions}
        if day not in sessions:
            return "missing_calendar"
        if not sessions[day]:
            return "closed_session"
        if received.date() != day:
            return "wrong_session"
        if time(11, 30) < query.decision_at.time() < time(13):
            return "lunch_recess"
    if query.dataset == "daily":
        try:
            query.reference_day()
        except ValueError:
            return "missing_calendar"
    return None


def _guard(row, query: SourceQuery, received: datetime, reference: date | None) -> str | None:
    if isinstance(row, Session):
        return None
    if row.code not in query.universe:
        return "outside_universe"
    if row.source_time and row.source_time > received:
        return "future_source_time"
    if isinstance(row, DailyBar):
        if row.trade_date != reference:
            return "wrong_session"
    elif isinstance(row, Quote):
        if row.trade_date != query.decision_at.date():
            return "wrong_session"
        clock = row.source_time.time()
        if not (time(9, 15) <= clock <= time(11, 30) or time(13) <= clock <= time(15, 5)):
            return "outside_trading_session"
        if (query.decision_at - row.source_time).total_seconds() > 180:
            return "stale_quote"
    return None


def normalize_batch(
    query: SourceQuery,
    provider: str,
    batch_id: str,
    records: Iterable[Mapping[str, Any]],
    received_at: datetime,
) -> Batch:
    source = resolve(provider, query.dataset)
    received = to_shanghai_wall_clock(received_at)
    reason = _clock_error(query, received)
    reference = query.reference_day() if source.dataset == "daily" and not reason else None
    rows, rejected = {}, Counter()
    count = 0
    for raw in records:
        count += 1
        if reason:
            rejected[reason] += 1
            continue
        if not isinstance(raw, Mapping):
            rejected["invalid_payload"] += 1
            continue
        if raw.get("batch_id", batch_id) != batch_id or raw.get("provider", provider) != provider:
            rejected["wrong_batch"] += 1
            continue
        try:
            row = source.adapter(raw, received)
        except ValidationError:
            rejected["invalid_fields"] += 1
            continue
        except (TypeError, ValueError, ArithmeticError) as exc:
            known = {"invalid_code", "invalid_source_time", "invalid_unit", "invalid_volume",
                     "invalid_number", "invalid_date", "invalid_session"}
            rejected[str(exc) if str(exc) in known else "invalid_fields"] += 1
            continue
        issue = _guard(row, query, received, reference)
        if issue:
            rejected[issue] += 1
            continue
        if isinstance(row, Session):
            key = row.cal_date
        elif isinstance(row, News):
            key = (row.code, row.url)
        else:
            key = row.code
        if key in rows:
            rejected["duplicate"] += 1
            continue
        rows[key] = row

    valid = tuple(rows[key] for key in sorted(rows))
    expected = len(query.universe)
    if source.dataset == "calendar":
        expected = len(query.sessions)
        wanted = {s.cal_date for s in query.sessions}
        covered = len(wanted.intersection(rows))
        if not wanted or set(rows) != wanted or (max(wanted) - min(wanted)).days + 1 != expected:
            reason = reason or "incomplete_calendar"
        elif any(rows[s.cal_date].is_open != s.is_open for s in query.sessions):
            reason = reason or "conflicting_calendar"
    else:
        covered = len({r.code for r in valid})
    coverage = covered / expected if expected else 0.0
    if not count:
        reason = "empty"
    elif rejected["duplicate"] or rejected["wrong_batch"]:
        reason = "duplicate" if rejected["duplicate"] else "wrong_batch"
    elif not valid or (source.dataset != "news" and coverage < 0.98):
        reason = reason or "incomplete"
    elif source.clock == "collection_only":
        reason = "unverified_source_time"
    # News is an event feed, not an assertion that every stock has a story.
    status = "accepted" if not reason else ("diagnostic" if reason == "unverified_source_time" else "rejected")
    clocks = [r.source_time for r in valid if not isinstance(r, Session) and r.source_time]
    units = {"time": "Asia/Shanghai"}
    if source.dataset in ("daily", "quote", "moneyflow"):
        units.update(amount="CNY", price="CNY")
    if source.dataset in ("daily", "quote"):
        units["volume"] = "shares"
    if source.dataset in ("quote", "moneyflow"):
        units["percent"] = "pp"
    return Batch(
        provider=provider, dataset=query.dataset, batch_id=batch_id, universe_id=query.universe_id,
        source_time=max(clocks, default=None), received_at=received, decision_at=query.decision_at,
        time_quality=source.clock, units=units,
        adjustment="unadjusted" if source.dataset in ("quote", "daily") else "not_applicable",
        covered=covered, expected=expected, coverage=coverage, status=status, reason=reason,
        rejected=dict(rejected), rows=valid,
        payload_hash=fingerprint([r.model_dump(mode="json") for r in valid]),
    )


def execute(
    query: SourceQuery,
    providers: tuple[tuple[str, str], ...],
    fetch: Callable[[str], tuple[Iterable[Mapping[str, Any]], datetime]],
) -> tuple[Batch | None, list[dict[str, Any]]]:
    """Try whole responses in order. fetch is a worker-owned transport, not user input."""
    if (not providers or any(not batch.strip() or len(batch) > 128 for _, batch in providers)
            or len({batch for _, batch in providers}) != len(providers)):
        raise ValueError("empty_or_reused_batch")
    for provider, _ in providers:
        resolve(provider, query.dataset)
    audit = []
    for provider, batch_id in providers:
        try:
            records, received_at = fetch(provider)
        except Exception as exc:
            audit.append({"provider": provider, "batch_id": batch_id, "status": "failed",
                          "reason": failure_reason(exc)})
            continue
        batch = normalize_batch(query, provider, batch_id, records, received_at)
        audit.append(batch.summary())
        if batch.status == "accepted":
            return batch, audit
    return None, audit
