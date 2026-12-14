"""Read-only adapter for proven legacy v1 snapshots. Never edit archived rows."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta
import json

from app.research.artifact import input_hash
from app.research.validation import clock
from app.stock_selection.sentiment_snapshot import SentimentCandidateSnapshotRepository
from app.strategies.service import StrategyService


def _require(condition):
    if not condition:
        raise ValueError("signal time mismatch: missing or contradictory clock evidence")


def _check_copies(record, decision, *, context_decision=None):
    """Check even redundant explanatory copies; never use one to override another."""
    if isinstance(record, list):
        for child in record:
            _check_copies(child, decision, context_decision=context_decision)
    elif isinstance(record, dict):
        for key, value in record.items():
            if key in ("decision_as_of", "decision_time", "requested_as_of") and value is not None:
                _require(value == decision)
            elif key in ("fundamental_context", "financial_data_context") and context_decision:
                _check_copies(value, context_decision)
            else:
                _check_copies(value, decision, context_decision=context_decision)


def review_view(source, result, signal):
    """Keep exact results intact. Only reconstruct v1 from several exact witnesses."""
    requested = source.get("data_freshness") or {}
    recorded = result.get("data_freshness") or {}
    decision = recorded.get("decision_as_of") or requested.get("decision_as_of") or signal.get("decision_as_of")
    times = [requested.get("decision_as_of"), recorded.get("decision_as_of"), signal.get("decision_as_of")]
    _require("clock_proof" not in signal)
    for key in ("published_at", "trade_date", "decision_clock_mode"):
        if requested.get(key) is not None and recorded.get(key) is not None:
            _require(requested[key] == recorded[key])
    if all(t is None or t == decision for t in times):
        _check_copies(signal, decision)
        snapshot_id = result.get("input_snapshot_id") or ""
        if snapshot_id.startswith("sentiment-"):
            stamp = clock(decision)
            _require(stamp and all(times) and str(stamp) == decision)
            _require(snapshot_id.startswith(f"sentiment-{source['strategy_id']}-{stamp:%Y%m%dT%H%M%S%f}-"))
            _require(source.get("input_snapshot_id") == signal.get("snapshot_id") == snapshot_id)
        for record in (requested, recorded):
            _check_copies(record, decision)
            if record.get("published_at") is not None:
                published = clock(record["published_at"])
                _require(clock(decision) and published and clock(decision) <= published)
        return decision, signal
    _require(source.get("strategy_id") == "a_share_sentiment" and source.get("strategy_version") == "0.4.4")
    _require(all(times) and result.get("input_snapshot_id") and signal.get("snapshot_id") == result["input_snapshot_id"])
    snapshot = SentimentCandidateSnapshotRepository().latest_complete_snapshot(
        snapshot_id=result["input_snapshot_id"], strategy_id=source["strategy_id"],
        strategy_version=source["strategy_version"])
    _require(snapshot is not None)
    try:
        return _recover(source, result, signal, snapshot)
    except (KeyError, TypeError, AttributeError, OverflowError) as exc:
        raise ValueError("incomplete clock evidence") from exc


def _recover(source, result, signal, snapshot):
    manifest = snapshot.manifest
    meta = manifest["metadata_json"]
    _require("clock_v1" not in meta)
    audit = meta["input_audit"]
    requested = source["data_freshness"]
    recorded = result["data_freshness"]
    exact = audit["decision_as_of"]
    stamp = datetime.fromisoformat(exact)
    _require(stamp.tzinfo is None and stamp.microsecond and str(stamp) == exact == requested["decision_as_of"])
    _require(meta["materializer_version"] == "sentiment-snapshot-mat-v1" and audit["passed"] is True)
    _require((manifest["status"], manifest["quality_status"]) == ("ready", "passed"))
    _require(all(audit[k] == source[k] == manifest[k] for k in ("strategy_id", "strategy_version")))
    _require(str(manifest["trade_date"]) == audit["reference_trade_date"] == requested["trade_date"])
    _require("trade_date" not in recorded or recorded["trade_date"] == requested["trade_date"])
    _require(requested.get("published_at") is None and str(manifest["published_at"]) == recorded["published_at"])
    _require(source["input_snapshot_id"] == result["input_snapshot_id"])
    _require(stamp < manifest["published_at"] and manifest["decision_as_of"] == manifest["generated_at"])
    # Reproduce the two known serializers only AFTER independent full-precision
    # identity checks. Neither seconds field is used to infer an instant.
    digest = input_hash(dict(strategy_id=manifest["strategy_id"], strategy_version=manifest["strategy_version"],
                             decision_as_of=exact, read_view_batch_id=meta["input_read_view_batch_id"],
                             strategy_config_hash=manifest["strategy_config_hash"],
                             implementation_hash=manifest["implementation_hash"], output_hash=meta["output_hash"]))
    expected_id = f"sentiment-{manifest['strategy_id']}-{stamp:%Y%m%dT%H%M%S%f}-{digest[:12]}"
    _require(manifest["snapshot_id"] == expected_id == result["input_snapshot_id"] == signal["snapshot_id"])
    _check_copies(requested, exact)
    _check_copies(recorded, recorded["decision_as_of"])
    _check_copies(signal, signal["decision_as_of"], context_decision=exact)
    original, micros = exact.split(".")
    _require(signal["decision_as_of"] + "." + micros == exact)
    sql_stamp = datetime.fromisoformat(original) + timedelta(seconds=int(stamp.microsecond >= 500000))
    _require(sql_stamp == manifest["decision_as_of"] and recorded["decision_as_of"] == str(sql_stamp))
    matches = [row for row in snapshot.candidates if row["code"] == signal["code"] and row["is_selected"]]
    _require(len(matches) == 1 and matches[0]["row_hash"])
    row = StrategyService.normalize_selection_contract(matches[0], validation_status=signal["validation_status"])
    # Match the stored row after the same serialization as the original run.
    _require(json.loads(json.dumps(row, default=str)) == {k: signal[k] for k in row})
    for alias, key in (("explain", "explain_json"), ("trade_plan", "trade_plan_json"), ("factors", "factor_json")):
        _require(signal[alias] == signal[key])
    metrics = signal["explain"]["raw_metrics"]
    _require(metrics["decision_as_of"] == signal["decision_as_of"])
    for key in ("financial_data_context", "fundamental_context"):
        _require(metrics[key]["decision_as_of"] == exact)
    # Both aliases were matched to the stored plan. A quote cutoff is a
    # different fact: only lift the known decision fallback, never a quote.
    shadow = signal["trade_plan"]["research_shadow"]
    _require(shadow["decision_time"] == original)
    cutoff = metrics.get("data_cutoff") or metrics.get("selected_price_quote_time")
    _require(shadow["data_cutoff"] == (cutoff or original))
    view = deepcopy(signal)
    view["decision_as_of"] = exact
    for key in ("explain", "explain_json"):
        view[key]["raw_metrics"]["decision_as_of"] = exact
    for key in ("trade_plan", "trade_plan_json"):
        plan = view[key]["research_shadow"]
        plan["decision_time"] = exact
        if not cutoff:
            plan["data_cutoff"] = exact
    _check_copies(view, exact)
    view["clock_proof"] = {
        "method": "legacy_mat_v1_exact_v1", "original_input_hash": input_hash(signal),
        "snapshot_digest": digest, "audit_hash": input_hash(audit),
        "original_signal_clock": signal["decision_as_of"], "original_result_clock": recorded["decision_as_of"],
        "published_at_seconds": recorded["published_at"], "decision_as_of": exact,
    }
    return exact, view
