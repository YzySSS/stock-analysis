"""Read-only market evidence for newly published results, independent of frozen scoring."""
from __future__ import annotations

from datetime import date, time, timedelta

from app.data_ingestion.providers.adapters.local import FLOW
from app.research.validation import clock, number
from app.stock_selection.source_windows import COLLECTION_TTL_MINUTES, QUOTE_TTL_SECONDS


_TTL = timedelta(seconds=QUOTE_TTL_SECONDS)


def _session(stamp):
    if not stamp or stamp.weekday() >= 5:
        return None
    if time(9, 30) <= stamp.time() <= time(11, 30):
        return stamp.date(), "am"
    if time(13) <= stamp.time() < time(14, 57):
        return stamp.date(), "pm"
    return None


def moneyflow_grade(item, decision):
    """A: provider-confirmed; B: collection clock only; C: daily; D: missing/invalid.

    The SQL alias *_quote_time is exclusively provider_observed_at. An invalid
    intraday row must not be silently rehabilitated by a valid daily fallback.
    """
    decision = clock(decision)
    if not decision:
        return "D"
    if all(item.get("realtime_mf_" + key) is None for key in (
        "batch_id", "quote_time", "collection_time", "net", "amount", "received_at",
    )):
        try:
            daily_date = date.fromisoformat(str(item.get("trade_date")))
        except ValueError:
            return "D"
        if (item.get("daily_moneyflow_data_available") is True
                and number(item.get("net_mf_amount")) is not None
                and daily_date < decision.date()):
            return "C"
        return "D"
    collected = clock(item.get("realtime_mf_collection_time"))
    observed = clock(item.get("realtime_mf_quote_time"))
    received = clock(item.get("realtime_mf_received_at"))
    provider = str(item.get("realtime_mf_source") or "").strip().casefold()
    if (not collected or not received or not decision - timedelta(minutes=COLLECTION_TTL_MINUTES)
            <= collected <= received <= decision or collected.date() != decision.date()
            or str(item.get("realtime_mf_trade_date")) != str(decision.date())
            or not str(item.get("realtime_mf_batch_id") or "").strip()
            or provider in {"", "unknown"} or item.get("realtime_mf_is_stale")
            or number(item.get("realtime_mf_net")) is None
            or (number(item.get("realtime_mf_amount")) or 0) <= 0
            or str(item.get("realtime_mf_source_unit") or "").strip().casefold()
            not in {"元", "人民币元", "yuan", "cny", "rmb"}):
        return "D"
    if item.get("realtime_mf_quote_time") is None:
        return "B" if (not item.get("realtime_mf_provider_time_verified")
                       and not item.get("realtime_mf_provider_observed_at")) else "D"
    if (not observed or not decision - _TTL <= observed <= received
            or collected < decision - _TTL or collected == observed
            or not _session(decision) or _session(decision) != _session(observed)
            or provider in {FLOW, "ths", "collection_only"}
            or item.get("realtime_mf_provider_time_verified", True) is not True
            or clock(item.get("realtime_mf_provider_observed_at", observed)) != observed):
        return "D"
    return "A"


def input_gate(item, decision, *, datasets=()):
    """Require both audited provider batches; publication alone is not a live signal."""
    decision = clock(decision)
    quote = clock(item.get("realtime_quote_time"))
    received = clock(item.get("realtime_received_at"))
    flow = clock(item.get("realtime_mf_quote_time"))
    grade = moneyflow_grade(item, decision)
    quote_fresh = bool(
        _session(decision) and _session(quote) == _session(decision)
        and received and decision - _TTL <= quote <= received <= decision
        and str(item.get("realtime_trade_date")) == str(decision.date())
        and not item.get("realtime_is_stale") and (number(item.get("realtime_price")) or 0) > 0
        and str(item.get("realtime_batch_id") or "").strip()
    )
    reasons = []
    if not quote_fresh:
        reasons.append("quote_missing_stale_or_outside_session")
    if grade != "A":
        reasons.append("moneyflow_grade_" + grade)
    if not .98 <= (number(item.get("market_coverage_ratio")) or 0) <= 1:
        reasons.append("insufficient_market_coverage")
    if item.get("required_data_complete") is not True or item.get("decision_clock_mode") != "intraday":
        reasons.append("intraday_inputs_incomplete")
    for table, field in (("stock_realtime_snapshot", "realtime"),
                         ("stock_realtime_moneyflow_snapshot", "realtime_mf")):
        batches = [batch for batch in datasets if batch.dataset_name == table]
        batch = batches[0] if len(batches) == 1 else None
        oldest = clock(batch.metadata.get("source_time_min")) if batch else None
        newest = clock(batch.source_time) if batch else None
        last_receipt = clock(batch.received_at) if batch else None
        stamp = flow if field == "realtime_mf" else quote
        if (not batch or not batch.lineage_ready or not .98 <= batch.coverage_ratio <= 1
                or not decision or not oldest or not newest or not last_receipt or not stamp
                or not decision - _TTL <= oldest <= stamp <= newest <= last_receipt <= decision
                or not batch.metadata.get("providers") or "," in batch.provider
                or not batch.metadata.get("provider_batch_ids")
                or batch.metadata["provider_batch_ids"] != item.get(field + "_batch_id")
                or (field == "realtime" and "realtime_source" in item
                    and item["realtime_source"] != batch.provider)
                or (field == "realtime_mf" and (
                    batch.metadata.get("provider_time_verified") is not True
                    or batch.provider != item.get("realtime_mf_source")))):
            reasons.append(field + "_batch_unverified")
    return {
        "quote_time": quote.isoformat() if quote else None,
        "moneyflow_source_time": flow.isoformat() if flow else None,
        "quote_batch_id": item.get("realtime_batch_id"),
        "moneyflow_batch_id": item.get("realtime_mf_batch_id"),
        "moneyflow_grade": grade,
        "quote_fresh": quote_fresh,
        "strict_market_confirmed": not reasons,
        "reasons": reasons,
    }
