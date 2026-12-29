"""Pure projections for reading and saving a recorded selection, never a quote refresh."""
from __future__ import annotations

import json
import math
from datetime import date, datetime, time, timedelta

from app.shared.market_clock import SHANGHAI_TZ, to_shanghai_wall_clock
from app.stock_selection.source_windows import QUOTE_TTL_SECONDS


def _time(value) -> datetime | None:
    if not value:
        return None
    try:
        return to_shanghai_wall_clock(datetime.fromisoformat(str(value)))
    except (ValueError, OverflowError):
        return None


def _market_status(item, freshness, decision, now, state):
    """Separate evidence available at decision from what can still be confirmed now."""
    quality = item.get("input_quality") or (item.get("explain") or {}).get("input_quality") or {}
    if not isinstance(quality, dict):
        quality = {}
    quote = _time(quality.get("quote_time"))
    flow = _time(quality.get("moneyflow_source_time"))
    reasons = list(quality.get("reasons") or [])
    if state != "within_window":
        reasons.append("window_" + state)
    if not (time(9, 30) <= now.time() <= time(11, 30) or time(13) <= now.time() < time(14, 57)):
        reasons.append("outside_continuous_session")
    if (freshness.get("decision_clock_mode") != "intraday"
            or freshness.get("status") not in ("fresh", "ready", "current")):
        reasons.append("not_intraday")
    try:
        covered = .98 <= float(freshness.get("coverage_ratio")) <= 1
    except (TypeError, ValueError):
        covered = False
    if not covered:
        reasons.append("coverage_unverified")
    if (quality.get("moneyflow_grade") != "A" or quality.get("strict_market_confirmed") is not True
            or not quality.get("quote_batch_id") or not quality.get("moneyflow_batch_id")):
        reasons.append("market_evidence_unverified")
    for label, stamp in (("quote", quote), ("moneyflow", flow)):
        if (not decision or not stamp or not stamp <= decision <= now
                or not now.date() == stamp.date() == decision.date()
                or (now - stamp).total_seconds() > QUOTE_TTL_SECONDS):
            reasons.append(label + "_unavailable_or_stale")
    return {
        "input_quality": quality,
        "market_inputs_current": not reasons,
        "market_input_blocks": list(dict.fromkeys(reasons)),
        "quote_age_seconds": int((now - quote).total_seconds()) if quote and quote <= now else None,
        "moneyflow_age_seconds": int((now - flow).total_seconds()) if flow and flow <= now else None,
    }


def _signal_state(item):
    event = item.get("signal_event")
    if event in ("superseded", "ended"):
        return "ended"
    if event == "invalidated" or item.get("entry_eligibility") == "invalid":
        return "invalidated"
    if item["window_status"] in ("expired", "stale"):
        return "expired"
    if (not item["market_inputs_current"] or event == "unknown"
            or item.get("reason") == "original_pass_unconfirmed"):
        return "evidence_missing"
    if item.get("pool") == "conditional" or item.get("entry_eligibility") == "conditions_met":
        return "research_met"
    return "waiting"


def project_visibility(result: dict, now: datetime | None = None) -> dict:
    """Add read-time facts without changing the recorded decision or its grade."""
    now = to_shanghai_wall_clock(now or datetime.now(SHANGHAI_TZ))
    freshness = dict(result.get("data_freshness") or {})
    decision = _time(freshness.get("decision_as_of"))
    published = _time(freshness.get("published_at"))
    freshness["checked_at"] = now.isoformat()
    freshness["decision_age_seconds"] = int((now - decision).total_seconds()) if decision else None
    def visible(original):
        item = dict(original)
        deadline = _time(item.get("valid_until"))
        if not decision or not published or not decision <= published <= now:
            state = "unknown"
        elif freshness.get("status") in ("stale", "unknown", "failed"):
            state = "stale"
        elif not deadline:
            state = "unknown"
        elif now >= deadline:
            state = "expired"
        elif now + timedelta(seconds=60) >= deadline:
            state = "insufficient_time"
        else:
            state = "within_window"
        item["window_status"] = state
        item.update(_market_status(item, freshness, decision, now, state))
        # Use exactly the save path's time/price rules. Do not present the
        # previous close as today's decision reference when the quote is missing.
        try:
            price = _pin_price({**item, "decision_as_of": decision or item.get("decision_as_of")}, freshness)
            item["decision_price"] = {k: price[k] for k in (
                "selected_price", "selected_price_type", "selected_price_trade_date", "selected_price_quote_time"
            )}
        except (TypeError, ValueError, OverflowError):
            item["decision_price"] = None
            item["market_inputs_current"] = False
            item["market_input_blocks"].append("invalid_decision_price")
        item["remaining_seconds"] = max(0, int((deadline - now).total_seconds())) if deadline else None
        # Historical scores and "conditions_met" describe the original research decision only.
        item["current_signal_grade"] = "watch"
        item["observation_only"] = True
        item["signal_state"] = _signal_state(item)
        # The browser must also expire at the *older source's* TTL,
        # not just at the end of the nominal five-minute research window.
        if deadline and deadline > now:
            transitions = [deadline]
            if item["market_inputs_current"]:
                transitions.extend(_time(item["input_quality"][key]) + timedelta(seconds=QUOTE_TTL_SECONDS)
                                   for key in ("quote_time", "moneyflow_source_time"))
                transitions.append(deadline - timedelta(seconds=60))
            item["recheck_ms"] = max(1, int((min(transitions) - now).total_seconds() * 1000))
        return item

    items = [visible(row) for row in result.get("results") or []]
    if "candidate_pools" in result:
        result = {**result, "candidate_pools": {
            key: [visible(row) for row in rows] for key, rows in result["candidate_pools"].items()
        }}
    freshness["market_inputs_current_count"] = sum(x["market_inputs_current"] for x in items)
    return {**result, "results": items, "data_freshness": freshness}


def _object(value) -> dict:
    if isinstance(value, (bytes, str)):
        value = json.loads(value)
    if not isinstance(value, dict):
        raise ValueError("选股任务缺少可核对的原始输入或结果")
    return value


def recorded_selection(row: dict | None, *, run_id: str, strategy_id: str, version: str,
                       submitted: dict, snapshot_id: str | None = None) -> tuple[dict, float | None]:
    """Use only identity from the client; load evidence, prices and score from the run."""
    if any(key in submitted for key in ("pool", "pool_rank", "signal_id", "projection_version")):
        raise ValueError("研究分池不能通过原选股结果入口保存")
    if not row or row.get("status") != "success" or row.get("run_id") != run_id:
        raise ValueError("只能保存已成功的原始选股任务")
    request = _object(row.get("request_json"))
    result = _object(row.get("result_json"))
    original = result.get("input_snapshot_id")
    if original != request.get("input_snapshot_id"):
        raise ValueError("任务输入与结果快照不符")
    strategy = result.get("strategy") or {}
    if (strategy.get("version") or request.get("strategy_version")) != version:
        raise ValueError("策略版本不一致，旧版本结果只读")
    if result.get("run_id") != run_id or row.get("strategy_id") != strategy_id:
        raise ValueError("选股任务身份不符")
    matches = [x for x in result.get("results") or [] if x.get("code") == submitted.get("code")]
    if not submitted.get("code") or len(matches) != 1:
        raise ValueError("股票不在本次选股结果中或记录不唯一")
    item = dict(matches[0])
    for source in (request, result, item, submitted):
        for key, expected in (("strategy_id", strategy_id), ("strategy_version", version),
                              ("snapshot_id", original), ("input_snapshot_id", original),
                              ("run_id", run_id)):
            if source.get(key) is not None and source[key] != expected:
                raise ValueError(f"选股记录 {key} 不匹配")
    if snapshot_id is not None and snapshot_id != original:
        raise ValueError("选股快照不匹配")
    freshness = {**(request.get("data_freshness") or {}), **(result.get("data_freshness") or {})}
    item.update(run_id=run_id, strategy_id=strategy_id, strategy_version=version,
                input_snapshot_id=original, decision_as_of=freshness.get("decision_as_of") or item.get("decision_as_of"))
    return _pin_price(item, freshness), result.get("score_threshold", row.get("score_threshold"))


def _pin_price(item: dict, freshness: dict) -> dict:
    """Never infer a missing price/day from the wall clock at the time of save."""
    raw = {**((item.get("explain") or {}).get("raw_metrics") or {}),
           **(item.get("strategy_raw_metrics") or {}), **(item.get("factor_scores") or {})}
    values = {**raw, **{key: value for key, value in item.items() if value is not None}}
    decision = _time(item.get("decision_as_of"))
    mode = (freshness.get("decision_clock_mode") or values.get("decision_clock_mode")
            or values.get("selection_clock_mode"))
    if not mode and decision:
        from app.stock_selection.selector import StockSelector
        mode = StockSelector._selection_clock_mode(decision)
    realtime = values.get("selected_price_type") == "realtime" or (
        values.get("selected_price_source") == "stock_realtime_snapshot")
    # Earlier snapshots stored yesterday's close at the top level and the
    # intraday quote inside raw_metrics. Keep the 09:35 writer's recorded quote.
    use_quote = realtime or (mode not in ("postclose", "preopen") and
                             values.get("realtime_price") is not None)
    if use_quote:
        price = values.get("selected_price") if realtime else values.get("realtime_price")
        day = (values.get("selected_price_trade_date") if realtime else None) or values.get("realtime_trade_date")
        timestamp = (values.get("selected_price_quote_time") if realtime else None) or values.get("realtime_quote_time")
        quote = _time(timestamp)
        if not quote or (decision and quote > decision) or (day and str(day)[:10] != str(quote.date())):
            raise ValueError("原始分时价格缺少有效报价时间")
        day = quote.date()
    else:
        if mode == "intraday":
            raise ValueError("盘中记录缺少有效分时价格")
        price = values.get("selected_price", values.get("close"))
        day = values.get("selected_price_trade_date") or values.get("trade_date") or freshness.get("trade_date")
        timestamp = None
    if day is None or price is None or not math.isfinite(float(price)) or float(price) <= 0:
        raise ValueError("原始信号缺少有效参考价或交易日")
    day = date.fromisoformat(str(day)[:10])
    if decision and (day > decision.date() or (use_quote and day != decision.date())):
        raise ValueError("原始参考价与决策日期不符")
    return {**item, "trade_date": str(day), "selected_price": price,
            "decision_clock_mode": mode or ("intraday" if use_quote else "unknown"),
            "selected_price_type": "realtime" if use_quote else "daily_close",
            "selected_price_source": "stock_realtime_snapshot" if use_quote else "daily_kline",
            "selected_price_trade_date": str(day), "selected_price_quote_time": timestamp}
