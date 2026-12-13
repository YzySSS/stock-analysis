"""Offline, long-only stock research, not brokerage records or an order router.

Inputs are a frozen exchange calendar, explicit simulated execution opportunities
and as-of close marks. Supply another event (with its own price) for a retry:
blocked or delayed orders are never filled automatically at an old price.
Corporate actions, financing, deposits and withdrawals require a different
accounting contract. The 25 bp round-trip assumption already includes slippage.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Mapping, Sequence

from app.shared.market_clock import to_shanghai_wall_clock
from app.stock_selection.turtle_trade_plan import (
    load_turtle_trade_plan_spec,
    turtle_trade_plan_spec_hash,
)


METHOD = "funded_research_ledger_v1"
FEE_MODEL = "assumed_25bp_round_trip_including_slippage_v1"
ZERO = Decimal("0")
CENT = Decimal("0.01")


def _positive(value: object) -> Decimal:
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("numeric amount required") from exc
    if not number.is_finite() or number <= 0:
        raise ValueError("positive finite amount required")
    return number


def _money(value: Decimal) -> Decimal:
    return value.quantize(CENT, rounding=ROUND_HALF_UP)


def _pct(ratio: Decimal) -> float:
    return float(round(ratio * 100, 6))


@dataclass(frozen=True)
class Opportunity:
    """One hypothetical fill at a known price. shares is the available size.

    The upstream execution model must affirm executability and supply the
    correct minimum lot for this instrument. A blocked sell leaves the position
    untouched. The same signal can have multiple exits but only one buy.
    """

    event_id: str
    signal_id: str
    code: str
    side: str
    at: datetime
    price: float | None
    shares: int
    executable: bool
    lot: int
    blocked_reason: str | None = None
    decision_at: datetime | None = None
    visible_at: datetime | None = None
    valid_until: datetime | None = None
    sector: str = ""
    theme: str = ""
    stop: float | None = None
    additional_themes: tuple[str, ...] = ()
    catalyst_id: str | None = None
    allocation_scale: float = 1


@dataclass
class _Position:
    buy: Opportunity
    shares: int
    price: Decimal
    risk_per_share: Decimal
    fees: Decimal
    gross_realized: Decimal = ZERO


def _events_by_session(events: Sequence[Opportunity], sessions: Sequence[date]):
    seen: dict[str, Opportunity] = {}
    instruments = {}
    calendar = set(sessions)
    grouped = defaultdict(list)
    for e in events:
        if (not e.event_id or not e.signal_id or not e.code or e.side not in {"buy", "sell"}
                or type(e.shares) is not int or e.shares <= 0
                or type(e.lot) is not int or e.lot <= 0 or type(e.executable) is not bool):
            raise ValueError("invalid simulated opportunity")
        if e.event_id in seen:
            if seen[e.event_id] != e:
                raise ValueError("event_id conflict; historical events cannot be edited")
            continue
        seen[e.event_id] = e
        instrument = (e.code, e.lot)
        if instruments.setdefault(e.signal_id, instrument) != instrument:
            raise ValueError("signal_id reused across instruments or lot sizes")
        at = to_shanghai_wall_clock(e.at)
        if at.date() not in calendar:
            raise ValueError("opportunity outside supplied trading calendar")
        grouped[at.date()].append((at, e))
    for values in grouped.values():
        values.sort(key=lambda pair: (pair[0], pair[1].event_id))
    return grouped


def _buy_size(
    e: Opportunity, price: Decimal, cash: Decimal, equity: Decimal,
    positions: Mapping[str, _Position], fee_rate: Decimal, spec: dict,
    slots: int, allocation: str,
) -> tuple[int, Decimal]:
    # Sizing uses previous completed NAV, capped by actual free cash now.
    scale = _positive(e.allocation_scale)
    if scale > 1:
        raise ValueError("allocation_scale cannot increase leverage")
    budget = min(cash, equity / slots * scale)
    max_shares = min(e.shares, int(budget / (price * (1 + fee_rate))))
    risk = ZERO
    if allocation == "risk_budget":
        if e.stop is None or _positive(e.stop) >= price:
            return 0, ZERO
        risk = price - _positive(e.stop) + 2 * price * fee_rate
        limits = spec["risk"]
        unit = min(_positive(limits["risk_per_unit_equity"]),
                   _positive(limits["hard_max_risk_per_unit_equity"]))
        total_heat = sum(p.risk_per_share * p.shares for p in positions.values())
        sector_heat = sum(p.risk_per_share * p.shares for p in positions.values()
                          if p.buy.sector == e.sector)
        cap = spec["portfolio"]
        available = min(
            equity * unit * scale,
            equity * _positive(cap["maximum_portfolio_heat"]) - total_heat,
            equity * _positive(cap["maximum_single_sector_heat"]) - sector_heat,
        )
        max_shares = min(max_shares, int(max(ZERO, available) / risk))
    return max_shares // e.lot * e.lot, risk


def replay_ledger(
    *,
    sessions: Sequence[date],
    events: Sequence[Opportunity],
    close_marks: Mapping[date, Mapping[str, float | None]],
    initial_cash: float = 100000,
    allocation: str = "equal_weight",
    slots: int = 3,
    cost_multiplier: float = 1,
    extra_delay_seconds: int = 0,
    corporate_actions: Sequence[object] = (),
    fee_model: str = FEE_MODEL,
) -> dict:
    """Replay frozen opportunities in Shanghai time. End-of-day marks only.

    No short selling, implicit price carry, averaging down or automatic re-entry.
    Missing marks invalidate the drawdown path; a missing previous NAV prevents
    new buys until complete marks resume. Sells remain possible.
    """
    if (not sessions or list(sessions) != sorted(set(sessions))
            or any(type(d) is not date or d.weekday() >= 5 for d in sessions)):
        raise ValueError("expected ordered unique exchange sessions")
    if corporate_actions or fee_model != FEE_MODEL:
        raise ValueError("corporate actions and actual broker fees are unsupported")
    if (allocation not in {"equal_weight", "risk_budget"} or type(slots) is not int
            or slots < 1 or type(extra_delay_seconds) is not int or extra_delay_seconds < 0):
        raise ValueError("invalid allocation or delay")
    fee_rate = Decimal("0.00125") * _positive(cost_multiplier)
    if fee_rate >= 1:
        raise ValueError("invalid cost stress")
    capital = cash = peak = previous = _money(_positive(initial_cash))
    if not capital:
        raise ValueError("capital below one cent")
    grouped = _events_by_session(events, sessions)
    spec = load_turtle_trade_plan_spec()
    positions: dict[str, _Position] = {}
    closed: dict[str, Decimal] = {}
    realized = fees = worst = ZERO
    decisions, daily = [], []
    complete_path = True

    for day in sessions:
        for at, e in grouped[day]:
            key = e.signal_id
            event = dict(event_id=e.event_id, signal_id=key, code=e.code, side=e.side,
                         at=at.isoformat(), requested_shares=e.shares, filled_shares=0, fee=0.0)
            decisions.append(event)
            p = positions.get(key)
            if key in closed:
                event["reason"] = "terminal_signal"
                continue
            if not e.executable or e.blocked_reason:
                event["reason"] = e.blocked_reason or "not_executable"
                continue
            if e.price is None:
                event["reason"] = "missing_execution_price"
                continue
            price = _positive(e.price)
            if price != _money(price):
                raise ValueError("only cent-priced shares supported")
            if not (time(9, 30) <= at.time() <= time(11, 30)
                    or time(13) <= at.time() <= time(15)):
                event["reason"] = "outside_session"
                continue
            if e.side == "buy":
                if not all((e.decision_at, e.visible_at, e.valid_until, e.sector, e.theme)):
                    event["reason"] = "missing_signal_context"
                    continue
                decision, visible, expiry = map(
                    to_shanghai_wall_clock, (e.decision_at, e.visible_at, e.valid_until))
                earliest = max(decision + timedelta(seconds=60), visible)
                earliest += timedelta(seconds=extra_delay_seconds)
                if visible < decision or not earliest <= at <= expiry:
                    event["reason"] = "outside_entry_window"
                    continue
                if p or any(x.buy.code == e.code for x in positions.values()):
                    event["reason"] = "duplicate_exposure"
                    continue
                themes = {e.theme, *e.additional_themes}
                if (len(positions) >= slots
                        or any(themes.intersection((x.buy.theme, *x.buy.additional_themes))
                               for x in positions.values())
                        or (e.catalyst_id and any(x.buy.catalyst_id == e.catalyst_id for x in positions.values()))
                        or sum(x.buy.sector == e.sector for x in positions.values()) >= 2):
                    event["reason"] = "concentration_limit"
                    continue
                if previous is None:
                    event["reason"] = "missing_previous_nav"
                    continue
                shares, risk = _buy_size(e, price, cash, previous, positions, fee_rate,
                                         spec, slots, allocation)
                if not shares:
                    event["reason"] = "insufficient_cash_or_risk_budget"
                    continue
                fee = _money(shares * price * fee_rate)
                cash -= shares * price + fee
                positions[key] = _Position(e, shares, price, risk, fee)
            else:
                if p is None or p.buy.code != e.code or p.buy.lot != e.lot:
                    event["reason"] = "no_matching_position"
                    continue
                if day <= to_shanghai_wall_clock(p.buy.at).date():
                    event["reason"] = "t_plus_one"
                    continue
                shares = min(p.shares, e.shares // e.lot * e.lot)
                if not shares:
                    event["reason"] = "insufficient_lot"
                    continue
                fee = _money(shares * price * fee_rate)
                cash += shares * price - fee
                gross = shares * (price - p.price)
                realized += gross
                p.gross_realized += gross
                p.fees += fee
                p.shares -= shares
                if not p.shares:
                    closed[key] = p.gross_realized - p.fees
                    del positions[key]
            if cash < 0:
                raise ArithmeticError("negative replay cash")
            fees += fee
            event.update(reason="filled", filled_shares=shares, fee=float(fee),
                         price=float(price), cash=float(cash))

        marks = close_marks.get(day, {})
        holdings = {p.buy.code: p.shares for p in positions.values()}
        missing = sorted(code for code in holdings if marks.get(code) is None)
        nav = value = unrealized = drawdown = None
        if missing:
            complete_path = False
        else:
            value = _money(sum((n * _positive(marks[c]) for c, n in holdings.items()), ZERO))
            unrealized = value - sum(p.shares * p.price for p in positions.values())
            nav = cash + value
            if nav != capital + realized + unrealized - fees:
                raise ArithmeticError("NAV reconciliation failed")
            if complete_path:
                peak = max(peak, nav)
                drawdown = nav / peak - 1
                worst = min(worst, drawdown)
        daily.append(dict(
            trade_date=day.isoformat(), cash=float(cash), holdings=holdings, missing_marks=missing,
            market_value=float(value) if value is not None else None,
            realized_gross=float(realized), fees_to_date=float(fees),
            unrealized_gross=float(unrealized) if unrealized is not None else None,
            nav=float(nav) if nav is not None else None,
            daily_return_pct=_pct(nav / previous - 1)
            if nav is not None and previous is not None and previous > 0 else None,
            drawdown_pct=_pct(drawdown) if drawdown is not None else None,
        ))
        previous = nav
    return dict(
        methodology=METHOD, fee_model=FEE_MODEL, research_only=True,
        round_trip_assumption_pct=_pct(2 * fee_rate), cost_includes_slippage=True,
        initial_cash=float(capital), allocation=allocation, slots=slots,
        risk_spec_hash=turtle_trade_plan_spec_hash() if allocation == "risk_budget" else None,
        cost_multiplier=float(cost_multiplier), extra_delay_seconds=extra_delay_seconds,
        daily=daily, events=decisions, closed_net={k: float(v) for k, v in closed.items()},
        closed_count=len(closed), open_count=len(positions), complete_path=complete_path,
        closed_win_rate_pct=_pct(Decimal(sum(x > 0 for x in closed.values())) / len(closed))
        if closed else None,
        total_return_pct=_pct(previous / capital - 1) if previous is not None else None,
        max_drawdown_pct=_pct(worst) if complete_path else None,
    )


def stress_ledger(**kwargs) -> dict:
    """Isolated reruns; removed winners are an ex-post sensitivity test only."""
    if {"cost_multiplier", "extra_delay_seconds"} & kwargs.keys():
        raise ValueError("stress comparison requires base cost and delay")
    base = replay_ledger(**kwargs)
    winners = sorted((k for k, net in base["closed_net"].items() if net > 0),
                     key=lambda k: (-base["closed_net"][k], k))
    scenarios = {"base": base, "delay_60s": replay_ledger(**kwargs, extra_delay_seconds=60)}
    for multiple in (1.5, 2):
        scenarios[f"cost_{multiple}x"] = replay_ledger(**kwargs, cost_multiplier=multiple)
    for n in (1, 3, 5):
        excluded = winners[:n]
        events = [e for e in kwargs["events"] if e.signal_id not in excluded]
        result = replay_ledger(**{**kwargs, "events": events})
        scenarios[f"without_top_{n}"] = {**result, "excluded_winners": excluded}
    return scenarios
