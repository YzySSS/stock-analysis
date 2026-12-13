from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any, Optional
import uuid
from datetime import datetime
from zoneinfo import ZoneInfo

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from app.error_learning.tracker import SelectionResultTracker
from app.shared.cache import get_cache_backend
from app.tracking.deep_review import DeepReviewJobService
from app.tracking.repository import TRACKING_STATS_MAX_AGE_DAYS, TrackingRepository

router = APIRouter(tags=["tracking"])
_TRACKING_REPOSITORY = TrackingRepository()
_DEEP_REVIEW_SERVICE = DeepReviewJobService()


_TRACKING_SUMMARY_CACHE_TTL_SECONDS = 60.0
_TRACKING_SUMMARY_CACHE_PREFIX = "tracking:summary:v4"
_TRACKING_SUMMARY_CACHE_GENERATION_KEY = f"{_TRACKING_SUMMARY_CACHE_PREFIX}:generation"


def _tracking_summary_cache_key(
    *,
    run_id: Optional[str],
    strategy_id: Optional[str],
    selection_date: Optional[str],
    instrument_type: str,
    latest_only: bool,
) -> str:
    backend = get_cache_backend()
    generation = backend.get(_TRACKING_SUMMARY_CACHE_GENERATION_KEY) or "base"
    serialized_scope = json.dumps(
        {
            "run_id": run_id,
            "strategy_id": strategy_id,
            "selection_date": selection_date,
            "instrument_type": instrument_type,
            "latest_only": latest_only,
            "market_revision": backend.get("display:v1:revision:market"),
            "tracking_revision": backend.get("display:v1:revision:tracking"),
            "day": datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat(),
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    digest = hashlib.sha256(serialized_scope.encode("utf-8")).hexdigest()
    return f"{_TRACKING_SUMMARY_CACHE_PREFIX}:{generation}:{digest}"


def _get_cached_tracking_summary(key: str) -> dict[str, Any] | None:
    from app.display_cache.service import projection_cache_usable
    cached = get_cache_backend().get(key)
    return cached if isinstance(cached, dict) and projection_cache_usable() else None


def _cache_tracking_summary(key: str, payload: dict[str, Any]) -> None:
    from app.display_cache.service import projection_cache_usable
    if projection_cache_usable():
        get_cache_backend().set(key, payload, ttl_seconds=_TRACKING_SUMMARY_CACHE_TTL_SECONDS)


def _invalidate_tracking_summary_cache() -> None:
    from app.display_cache.service import invalidate
    invalidate('tracking')
    # Generation invalidation is O(1), works for memory and Redis backends, and
    # avoids a broad cache clear that could evict unrelated API data.
    get_cache_backend().set(
        _TRACKING_SUMMARY_CACHE_GENERATION_KEY,
        uuid.uuid4().hex,
        ttl_seconds=24 * 60 * 60,
    )


class TrackingStatsToggleRequest(BaseModel):
    include_in_stats: bool


class TrackingDeepReviewRequest(BaseModel):
    strategy_id: Optional[str] = None
    selection_date: Optional[str] = None
    run_id: Optional[str] = None
    instrument_type: str = "stock"
    max_items: int = 80


def _load_env_file() -> None:
    env_path = Path(__file__).resolve().parents[3] / ".env"
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        raw = line.strip()
        if not raw or raw.startswith("#") or "=" not in raw:
            continue
        key, value = raw.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def _build_tracking_summary(items: list[dict]) -> dict:
    """Price observations and simulated plan completions are not account fills."""
    pct_values = [item.get("price_change_pct") for item in items if item.get("price_change_pct") is not None]
    avg_return = round(sum(pct_values) / len(pct_values), 2) if pct_values else None
    completed = [item for item in items if item.get("review_status") == "completed"]
    completed_returns = []
    for item in completed:
        status = item.get("trade_plan_status") or {}
        # For legacy completed records the frozen return lives on the row.
        value = status.get("completion_return_pct", item.get("price_change_pct"))
        if value is not None:
            completed_returns.append(value)
    completed_wins = sum(value > 0 for value in completed_returns)
    win_count = len([value for value in pct_values if value > 0])
    flat_count = len([value for value in pct_values if value == 0])
    loss_count = len([value for value in pct_values if value < 0])
    win_rate = round((win_count / len(pct_values)) * 100, 2) if pct_values else None
    max_gain = max((item.get("max_gain_pct") for item in items if item.get("max_gain_pct") is not None), default=None)
    max_drawdown = min((item.get("max_drawdown_pct") for item in items if item.get("max_drawdown_pct") is not None), default=None)
    tracking_count = len([item for item in items if item.get("review_status") == "tracking"])
    best_item = max(
        (item for item in items if item.get("price_change_pct") is not None),
        key=lambda item: item.get("price_change_pct") or 0,
        default=None,
    )
    worst_item = min(
        (item for item in items if item.get("price_change_pct") is not None),
        key=lambda item: item.get("price_change_pct") or 0,
        default=None,
    )
    return {
        "count": len(items),
        "tracking_count": tracking_count,
        "pending_count": sum(item.get("review_status") == "pending" for item in items),
        "observation_return_count": len(pct_values),
        "observation_up_rate_pct": win_rate,
        "completed_count": len(completed),
        "completed_return_count": len(completed_returns),
        "completed_win_count": completed_wins,
        "completed_win_rate_pct": round(completed_wins * 100 / len(completed_returns), 2) if completed_returns else None,
        "completed_return_basis": "simulated_plan_before_costs",
        "worst_individual_drawdown_pct": max_drawdown,
        "avg_return_pct": avg_return,
        "benchmark_status": "unavailable",
        "benchmark_return_pct": None,
        "excess_return_pct": None,
        # Legacy observation aliases. Neither field represents portfolio P&L.
        "win_rate_pct": win_rate,
        "win_count": win_count,
        "loss_count": loss_count,
        "flat_count": flat_count,
        "max_gain_pct": max_gain,
        "max_drawdown_pct": max_drawdown,
        "best_item": {
            "code": best_item.get("code"),
            "name": best_item.get("name"),
            "price_change_pct": best_item.get("price_change_pct"),
        } if best_item else None,
        "worst_item": {
            "code": worst_item.get("code"),
            "name": worst_item.get("name"),
            "price_change_pct": worst_item.get("price_change_pct"),
        } if worst_item else None,
    }


def _stats_items(items: list[dict]) -> list[dict]:
    return [
        item
        for item in items
        if item.get("include_in_stats", True) and not item.get("stats_window_expired", False)
    ]


def _list_tracking_runs(
    instrument_type: str,
    strategy_id: Optional[str] = None,
    selection_date: Optional[str] = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    return _TRACKING_REPOSITORY.list_runs(
        instrument_type=instrument_type,
        strategy_id=strategy_id,
        selection_date=selection_date,
        limit=limit,
    )


def _count_tracking_items(
    instrument_type: str,
    strategy_id: Optional[str] = None,
    selection_date: Optional[str] = None,
    run_id: Optional[str] = None,
    latest_only: bool = False,
    include_in_stats_only: bool = False,
) -> int:
    return _TRACKING_REPOSITORY.count_items(
        instrument_type=instrument_type,
        strategy_id=strategy_id,
        selection_date=selection_date,
        run_id=run_id,
        latest_only=latest_only,
        include_in_stats_only=include_in_stats_only,
    )
def _build_strategy_summaries(items: list[dict]) -> list[dict]:
    grouped: dict[str, list[dict]] = {}
    for item in items:
        key = str(item.get("strategy_id") or "")
        grouped.setdefault(key, []).append(item)

    summaries: list[dict] = []
    for key, group_items in grouped.items():
        strategy_summary = _build_tracking_summary(group_items)
        strategy_summary.update(
            {
                "strategy_id": key,
                "strategy_display_name": group_items[0].get("strategy_display_name") or key,
                "strategy_versions": sorted(
                    {
                        str(item.get("strategy_version"))
                        for item in group_items
                        if item.get("strategy_version")
                    }
                ),
                "selection_dates": sorted({item.get("selection_date") for item in group_items if item.get("selection_date")}, reverse=True),
            }
        )
        summaries.append(strategy_summary)

    summaries.sort(key=lambda item: item.get("strategy_display_name") or item.get("strategy_id") or "")
    return summaries


def _compact_trade_plan(plan: dict[str, Any] | None) -> dict[str, Any] | None:
    if not plan:
        return None
    entry_zone = plan.get("entry_zone") or {}
    stop_loss = plan.get("stop_loss") or {}
    take_profit = plan.get("take_profit") or []
    first_take_profit = take_profit[0] if take_profit else {}
    shadow = plan.get("research_shadow")
    compact_shadow = None
    if isinstance(shadow, dict):
        shadow_entry = shadow.get("entry") or {}
        shadow_risk = shadow.get("risk") or {}
        shadow_exits = shadow.get("exits") or {}
        compact_shadow = {
            "version": shadow.get("version"),
            "spec_hash": shadow.get("spec_hash"),
            "status": shadow.get("status"),
            "state": shadow.get("state"),
            "state_label": shadow.get("state_label"),
            "state_reason": shadow.get("state_reason"),
            "n20": shadow.get("n20"),
            "entry": {
                "setup": shadow_entry.get("setup"),
                "trigger": shadow_entry.get("trigger"),
                "zone_low": shadow_entry.get("zone_low"),
                "zone_high": shadow_entry.get("zone_high"),
            }
            if shadow_entry
            else None,
            "risk": {
                "initial_stop": shadow_risk.get("initial_stop"),
                "unit_shares": shadow_risk.get("unit_shares"),
                "shares_per_reference_equity": shadow_risk.get(
                    "shares_per_reference_equity"
                ),
            },
            "add_levels": list(shadow.get("add_levels") or [])[:1],
            "exits": {
                "trend_exit": shadow_exits.get("trend_exit"),
                "time_exit_trade_days": shadow_exits.get(
                    "time_exit_trade_days"
                ),
                "time_exit_minimum_progress_n": shadow_exits.get(
                    "time_exit_minimum_progress_n"
                ),
                "optional_partial_take_profit": shadow_exits.get(
                    "optional_partial_take_profit"
                ),
            }
            if shadow_exits
            else None,
            "warnings": list(shadow.get("warnings") or [])[:2],
        }
    return {
        "entry_price": plan.get("entry_price"),
        "entry_zone": {
            "low": entry_zone.get("low"),
            "high": entry_zone.get("high"),
        },
        "stop_loss": {"price": stop_loss.get("price")},
        "take_profit": [{"price": first_take_profit.get("price")}],
        "research_shadow": compact_shadow,
    }


def _compact_tracking_item(item: dict[str, Any]) -> dict[str, Any]:
    status = item.get("trade_plan_status") or {}
    sentiment_context = item.get("sentiment_context") or {}
    compact_sentiment_context = None
    compact_context_keys = (
        "trade_grade_state",
        "trade_grade_label",
        "primary_lane",
        "candidate_lanes",
        "entry_eligibility",
        "entry_block_reasons",
        "decision_as_of",
        "valid_until",
        "factor_schema_version",
        "evaluation_method_version",
        "validation_status",
        "research_only",
    )
    if any(sentiment_context.get(key) not in (None, "", [], {}) for key in compact_context_keys):
        compact_sentiment_context = {
            "trade_grade_state": sentiment_context.get("trade_grade_state"),
            "trade_grade_label": sentiment_context.get("trade_grade_label"),
            "primary_lane": sentiment_context.get("primary_lane"),
            "candidate_lanes": list(sentiment_context.get("candidate_lanes") or []),
            "entry_eligibility": sentiment_context.get("entry_eligibility"),
            "entry_block_reasons": list(
                sentiment_context.get("entry_block_reasons") or []
            )[:4],
            "decision_as_of": sentiment_context.get("decision_as_of"),
            "valid_until": sentiment_context.get("valid_until"),
            "factor_schema_version": sentiment_context.get(
                "factor_schema_version"
            ),
            "evaluation_method_version": sentiment_context.get(
                "evaluation_method_version"
            ),
            "validation_status": sentiment_context.get("validation_status"),
            "research_only": sentiment_context.get("research_only"),
        }
    compact = {
        "code": item.get("code"),
        "name": item.get("name"),
        "rank_no": item.get("rank_no"),
        "score": item.get("score"),
        "strategy_id": item.get("strategy_id"),
        "strategy_version": item.get("strategy_version"),
        "strategy_display_name": item.get("strategy_display_name"),
        "selection_date": item.get("selection_date"),
        "selection_datetime": item.get("selection_datetime"),
        "selected_open_price": item.get("selected_open_price"),
        "selected_close_price": item.get("selected_close_price"),
        "current_price": item.get("current_price"),
        "price_change_pct": item.get("price_change_pct"),
        "realtime_quote_time": item.get("realtime_quote_time"),
        "tracking_days": item.get("tracking_days"),
        "max_gain_pct": item.get("max_gain_pct"),
        "max_drawdown_pct": item.get("max_drawdown_pct"),
        "review_status": item.get("review_status"),
        "include_in_stats": item.get("include_in_stats", True),
        "stats_window_expired": item.get("stats_window_expired", False),
        "stats_age_days": item.get("stats_age_days"),
        "stats_exclusion_reason": item.get("stats_exclusion_reason"),
        "trade_plan": _compact_trade_plan(item.get("trade_plan")),
        "trade_plan_status": {
            "status": status.get("status"),
            "status_label": status.get("status_label"),
            "completed": status.get("completed"),
            **{key: status[key] for key in (
                "completion_trade_date", "completion_reason", "completion_return_pct",
                "methodology_version", "is_simulated", "uncertain", "return_bounds_pct",
            ) if key in status},
        }
        if status
        else None,
    }
    if compact_sentiment_context:
        compact["sentiment_context"] = compact_sentiment_context
    return compact


def _full_tracking_summary(*, tracker, total, run_id, strategy_id, selection_date,
                           instrument_type, latest_only) -> dict:
    scope = dict(run_id=run_id, strategy_id=strategy_id, selection_date=selection_date,
                 instrument_type=instrument_type, latest_only=latest_only)
    cache_key = _tracking_summary_cache_key(**scope)
    cached = _get_cached_tracking_summary(cache_key)
    if cached is not None and cached.get('_total') == total:
        return cached
    records = tracker.build_latest_selection_snapshot(
        limit=max(total, 1), offset=0, include_in_stats_only=True, **scope) if total else []
    items = tracker.to_dict_list(records)
    result = {'_total': total, '_revision': cache_key,
        'filtered_summary': {**_build_tracking_summary(items), 'total_count': total,
                             'excluded_count': total - len(items)},
        'strategy_summaries': _build_strategy_summaries(items)}
    # If a concurrent source/membership commit changed the revision, do not
    # publish this build as current. A future request independently recomputes.
    if cache_key == _tracking_summary_cache_key(**scope):
        _cache_tracking_summary(cache_key, result)
    return result


def _default_tracking_projection(*, read_through: bool = False) -> dict | None:
    """Split page requests may hit the warm result but never build all rows."""
    from app.display_cache.service import entry, get
    if read_through:
        payload = get("tracking")
    else:
        cached = entry("tracking")
        if not cached:
            return None
        payload = cached["payload"]
    # Reject pre-upgrade projections and results built for another generation.
    revision = _tracking_summary_cache_key(
        run_id=None, strategy_id=None, selection_date=None, instrument_type="stock", latest_only=False,
    )
    if payload.get("summary_revision") == revision and payload.get("filtered_summary") is not None:
        return payload
    return None


@router.get('/tracking/summary')
def get_tracking_summary(
    run_id: Optional[str] = Query(default=None),
    strategy_id: Optional[str] = Query(default=None),
    selection_date: Optional[str] = Query(default=None),
    instrument_type: str = Query(default='stock'),
    latest_only: bool = Query(default=False),
) -> dict:
    scope = dict(run_id=run_id, strategy_id=strategy_id, selection_date=selection_date,
                 instrument_type=instrument_type, latest_only=latest_only)
    if (run_id is None and strategy_id is None and selection_date is None
            and instrument_type == "stock" and not latest_only):
        payload = _default_tracking_projection()
        if payload is not None:
            return {"filtered_summary": payload["filtered_summary"],
                    "strategy_summaries": payload["strategy_summaries"],
                    "revision": payload["summary_revision"]}
    total = _count_tracking_items(**scope)
    result = _full_tracking_summary(tracker=SelectionResultTracker(repository=_TRACKING_REPOSITORY),
                                    total=total, **scope)
    return {**{key: result[key] for key in ('filtered_summary', 'strategy_summaries')},
            'revision': result['_revision']}


def _tracking_payload(
    *,
    run_id: Optional[str] = None,
    strategy_id: Optional[str] = None,
    selection_date: Optional[str] = None,
    limit: int = 20,
    offset: int = 0,
    instrument_type: str = "stock",
    latest_only: bool = False,
    compact: bool = False,
    include_runs: bool = True,
    include_summary: bool = True,
) -> dict:
    tracker = SelectionResultTracker(repository=_TRACKING_REPOSITORY)
    # GET endpoints are strictly read-only. Statistical expiry is already
    # enforced by the repository's time-window predicate and record metadata;
    # any optional flag materialization belongs in a maintenance task, not in
    # a page request.
    auto_excluded_count = 0
    resolved_run_id = run_id
    total = _count_tracking_items(
        instrument_type=instrument_type,
        strategy_id=strategy_id,
        selection_date=selection_date,
        run_id=resolved_run_id,
        latest_only=latest_only,
    )
    page_records = tracker.build_latest_selection_snapshot(
        limit=limit,
        instrument_type=instrument_type,
        run_id=resolved_run_id,
        strategy_id=strategy_id,
        selection_date=selection_date,
        offset=offset,
        latest_only=latest_only,
    ) if total else []
    items = tracker.to_dict_list(page_records)

    cached_summary = _full_tracking_summary(
        tracker=tracker, total=total, run_id=resolved_run_id,
        strategy_id=strategy_id, selection_date=selection_date,
        instrument_type=instrument_type, latest_only=latest_only,
    ) if include_summary else None

    page_stats_items = _stats_items(items)
    response_items = [_compact_tracking_item(item) for item in items] if compact else items
    payload = {
        "run_id": resolved_run_id,
        "strategy_id": strategy_id,
        "selection_date": selection_date,
        "summary": _build_tracking_summary(page_stats_items),
        "filtered_summary": cached_summary["filtered_summary"] if cached_summary else None,
        "strategy_summaries": cached_summary["strategy_summaries"] if cached_summary else [],
        "items": response_items,
        "stats_retention": {
            "max_age_days": TRACKING_STATS_MAX_AGE_DAYS,
            "basis": "selection_datetime",
            "version_scope": "all_versions",
            "auto_excluded_count": auto_excluded_count,
        },
        "pagination": {
            "total": total,
            "limit": limit,
            "offset": offset,
            "has_more": offset + len(items) < total,
        },
    }
    payload["summary_revision"] = (
        cached_summary["_revision"] if cached_summary else _tracking_summary_cache_key(
            run_id=resolved_run_id, strategy_id=strategy_id, selection_date=selection_date,
            instrument_type=instrument_type, latest_only=latest_only,
        )
    )
    if include_runs:
        payload["available_runs"] = _list_tracking_runs(instrument_type=instrument_type, strategy_id=strategy_id)
    return payload


def _set_tracking_include_in_stats(
    *,
    code: str,
    selection_date: str,
    strategy_id: str,
    instrument_type: str,
    include_in_stats: bool,
) -> int:
    return _TRACKING_REPOSITORY.set_include_in_stats(
        code=code,
        selection_date=selection_date,
        strategy_id=strategy_id,
        instrument_type=instrument_type,
        include_in_stats=include_in_stats,
    )


def _compact_review_item(item: dict[str, Any]) -> dict[str, Any]:
    factor_scores = item.get("factor_scores") or {}
    sentiment_context = item.get("sentiment_context") or {}
    return {
        "code": item.get("code"),
        "name": item.get("name"),
        "strategy_id": item.get("strategy_id"),
        "strategy_version": item.get("strategy_version"),
        "strategy_display_name": item.get("strategy_display_name"),
        "selection_date": item.get("selection_date"),
        "selection_datetime": item.get("selection_datetime"),
        "score": item.get("score"),
        "rank_no": item.get("rank_no"),
        "selected_price": item.get("selected_open_price") or item.get("selected_close_price"),
        "current_price": item.get("current_price"),
        "price_change_pct": item.get("price_change_pct"),
        "max_gain_pct": item.get("max_gain_pct"),
        "max_drawdown_pct": item.get("max_drawdown_pct"),
        "tracking_days": item.get("tracking_days"),
        "review_status": item.get("review_status"),
        "include_in_stats": item.get("include_in_stats", True),
        "stats_window_expired": item.get("stats_window_expired", False),
        "stats_age_days": item.get("stats_age_days"),
        "stats_exclusion_reason": item.get("stats_exclusion_reason"),
        "realtime_pct_chg": item.get("realtime_pct_chg"),
        "realtime_quote_time": item.get("realtime_quote_time"),
        "trade_signal": {
            "state": sentiment_context.get("trade_signal_state") or factor_scores.get("trade_signal_state"),
            "label": sentiment_context.get("trade_signal_label") or factor_scores.get("trade_signal_label"),
            "reason": sentiment_context.get("trade_signal_reason") or factor_scores.get("trade_signal_reason"),
        },
        "sentiment": {
            "sector_name": sentiment_context.get("sector_name"),
            "sector_type": sentiment_context.get("sector_type"),
            "as_of": sentiment_context.get("as_of"),
            "match_reason": sentiment_context.get("opinion_match_reason"),
            "source_credibility": sentiment_context.get("source_credibility_level"),
            "deepseek": sentiment_context.get("deepseek"),
        },
        "price_preference": {
            "label": factor_scores.get("price_preference_label"),
            "delta": factor_scores.get("price_preference_delta_applied") or factor_scores.get("price_preference_delta"),
            "reason": factor_scores.get("price_preference_reason"),
        },
        "reasons": item.get("reason_summary") or [],
        "risks": item.get("risk_summary") or [],
    }


def _render_review_prompt(template: str, *, filters: dict[str, Any], summary: dict[str, Any], items: list[dict[str, Any]], model: str) -> str:
    replacements = {
        "{{filters}}": json.dumps(filters, ensure_ascii=False, indent=2, default=str),
        "{{summary}}": json.dumps(summary, ensure_ascii=False, indent=2, default=str),
        "{{items}}": json.dumps(items, ensure_ascii=False, indent=2, default=str),
        "{{model}}": model,
    }
    prompt = template
    for key, value in replacements.items():
        prompt = prompt.replace(key, value)
    return prompt


@router.get("/tracking/deep-review/status")
def get_tracking_deep_review_status() -> dict:
    _load_env_file()
    api_key = os.getenv("DEEPSEEK_API_KEY") or os.getenv("OPENAI_API_KEY")
    model = os.getenv("DEEPSEEK_REVIEW_MODEL") or os.getenv("DEEPSEEK_MODEL") or "deepseek-chat"
    return {
        "available": bool(api_key),
        "model": model if api_key else None,
        "message": None if api_key else "未配置 DEEPSEEK_API_KEY 或 OPENAI_API_KEY",
    }


@router.get("/tracking/latest")
def get_latest_tracking(
    limit: int = Query(default=10, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    instrument_type: str = Query(default="stock"),
    strategy_id: Optional[str] = Query(default=None),
    selection_date: Optional[str] = Query(default=None),
    compact: bool = Query(default=False),
    include_runs: bool = Query(default=True),
    include_summary: bool = Query(default=True),
) -> dict:
    return _tracking_payload(
        strategy_id=strategy_id,
        selection_date=selection_date,
        limit=limit,
        offset=offset,
        instrument_type=instrument_type,
        latest_only=True,
        compact=compact,
        include_runs=include_runs,
        include_summary=include_summary,
    )


@router.get("/tracking")
def get_tracking_by_run(
    run_id: Optional[str] = Query(default=None),
    strategy_id: Optional[str] = Query(default=None),
    selection_date: Optional[str] = Query(default=None),
    limit: int = Query(default=10, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    instrument_type: str = Query(default="stock"),
    compact: bool = Query(default=False),
    include_runs: bool = Query(default=True),
    include_summary: bool = Query(default=True),
) -> dict:
    if (run_id is None and strategy_id is None and selection_date is None
            and limit == 10 and offset == 0 and instrument_type == 'stock'
            and compact and not include_runs):
        payload = _default_tracking_projection(read_through=include_summary)
        if payload is not None:
            return payload if include_summary else {**payload, "filtered_summary": None, "strategy_summaries": []}
    return _tracking_payload(
        run_id=run_id,
        strategy_id=strategy_id,
        selection_date=selection_date,
        limit=limit,
        offset=offset,
        instrument_type=instrument_type,
        compact=compact,
        include_runs=include_runs,
        include_summary=include_summary,
    )


@router.delete("/tracking/item")
def delete_tracking_item(
    code: str = Query(...),
    selection_date: str = Query(...),
    strategy_id: str = Query(...),
    instrument_type: str = Query(default="stock"),
) -> dict:
    matched_count = _TRACKING_REPOSITORY.delete_item(
        code=code,
        selection_date=selection_date,
        strategy_id=strategy_id,
        instrument_type=instrument_type,
    )
    if matched_count <= 0:
        raise HTTPException(status_code=404, detail="未找到可删除的复盘记录")

    _invalidate_tracking_summary_cache()

    return {
        "code": code,
        "selection_date": selection_date,
        "strategy_id": strategy_id,
        "instrument_type": instrument_type,
        "deleted_count": matched_count,
    }


@router.patch("/tracking/item/stats")
def update_tracking_item_stats(
    payload: TrackingStatsToggleRequest,
    code: str = Query(...),
    selection_date: str = Query(...),
    strategy_id: str = Query(...),
    instrument_type: str = Query(default="stock"),
) -> dict:
    if payload.include_in_stats and _TRACKING_REPOSITORY.is_stats_window_expired(
        code=code,
        selection_date=selection_date,
        strategy_id=strategy_id,
        instrument_type=instrument_type,
        max_age_days=TRACKING_STATS_MAX_AGE_DAYS,
    ):
        raise HTTPException(
            status_code=409,
            detail=f"该记录已超过 {TRACKING_STATS_MAX_AGE_DAYS} 个自然日统计窗口，不能重新纳入统计",
        )
    matched_count = _set_tracking_include_in_stats(
        code=code,
        selection_date=selection_date,
        strategy_id=strategy_id,
        instrument_type=instrument_type,
        include_in_stats=payload.include_in_stats,
    )
    if matched_count <= 0:
        raise HTTPException(status_code=404, detail="未找到可更新的复盘记录")
    _invalidate_tracking_summary_cache()
    return {
        "code": code,
        "selection_date": selection_date,
        "strategy_id": strategy_id,
        "instrument_type": instrument_type,
        "include_in_stats": payload.include_in_stats,
        "updated_count": matched_count,
    }


@router.post("/tracking/deep-review", status_code=202)
def run_tracking_deep_review(
    payload: TrackingDeepReviewRequest,
) -> dict:
    max_items = max(1, min(int(payload.max_items or 80), 200))
    data = _tracking_payload(
        run_id=payload.run_id,
        strategy_id=payload.strategy_id,
        selection_date=payload.selection_date,
        limit=max_items,
        offset=0,
        instrument_type=payload.instrument_type or "stock",
        include_runs=False,
    )
    items = _stats_items(data.get("items") or [])
    if not items:
        raise HTTPException(status_code=400, detail="当前筛选条件下没有可复盘的股票")

    compact_items = [_compact_review_item(item) for item in items[:max_items]]
    summary = data.get("filtered_summary") or data.get("summary") or _build_tracking_summary(items)
    filters = {
        "strategy_id": payload.strategy_id or "全部策略",
        "selection_date": payload.selection_date or "全部日期",
        "run_id": payload.run_id,
        "instrument_type": payload.instrument_type,
        "item_count": len(compact_items),
    }
    _load_env_file()
    model = os.getenv("DEEPSEEK_REVIEW_MODEL") or os.getenv("DEEPSEEK_MODEL") or "deepseek-chat"
    template_path = Path(__file__).resolve().parents[2] / "prompts" / "tracking_deep_review_prompt.md"
    template = template_path.read_text(encoding="utf-8")
    prompt = _render_review_prompt(
        template,
        filters=filters,
        summary=summary,
        items=compact_items,
        model=model,
    )
    strategy_versions = {
        str(item.get("strategy_version"))
        for item in compact_items
        if item.get("strategy_version")
    }
    strategy_version = strategy_versions.pop() if len(strategy_versions) == 1 else "mixed"
    request_payload = {
        "prompt": prompt,
        "item_count": len(compact_items),
        "prompt_template": str(template_path),
        "filters": filters,
    }
    job = _DEEP_REVIEW_SERVICE.create_job(
        selection_run_id=payload.run_id,
        strategy_id=payload.strategy_id or "mixed",
        strategy_version=strategy_version,
        model=model,
        request_payload=request_payload,
    )
    return {
        **job,
        "item_count": len(compact_items),
        "status_url": f"/api/tracking/deep-review/{job['review_job_id']}",
    }


@router.get("/tracking/deep-review/{review_job_id}")
def get_tracking_deep_review_job(review_job_id: str) -> dict:
    job = _DEEP_REVIEW_SERVICE.get_job(review_job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="未找到详细复盘任务")
    return job


@router.get("/tracking/filters")
def get_tracking_filters(
    instrument_type: str = Query(default="stock"),
    strategy_id: Optional[str] = Query(default=None),
    include_runs: bool = True,
) -> dict:
    if instrument_type == 'stock' and strategy_id is None:
        from app.display_cache.service import get
        payload = get('tracking-filters')
    else:
        payload = _build_tracking_filters(instrument_type, strategy_id)
    if include_runs:
        return payload
    return {key: value for key, value in payload.items() if key != 'available_runs'}


def _build_tracking_filters(instrument_type: str, strategy_id: Optional[str]) -> dict:
    runs = _list_tracking_runs(instrument_type=instrument_type, strategy_id=strategy_id, limit=200)
    seen_dates = []
    seen = set()
    for item in runs:
        value = str(item.get("trade_date") or "")
        if value and value not in seen:
            seen.add(value)
            seen_dates.append(value)

    strategy_rows = _TRACKING_REPOSITORY.list_strategy_options(instrument_type)

    strategy_options = [
        {
            "strategy_id": str(row.get("strategy_id") or ""),
            "strategy_display_name": str(row.get("strategy_display_name") or row.get("strategy_id") or ""),
            "strategy_versions": [
                version
                for version in str(row.get("strategy_versions") or "").split(",")
                if version
            ],
            "item_count": int(row.get("item_count") or 0),
        }
        for row in strategy_rows
        if row.get("strategy_id")
    ]
    return {
        "strategy_id": strategy_id,
        "selection_dates": seen_dates,
        "strategy_options": strategy_options,
        "available_runs": runs,
    }
