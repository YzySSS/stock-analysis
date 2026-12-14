"""THS 即时 only. Resolve read_html's lost leading zeros before any writer."""
from __future__ import annotations

import math
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from numbers import Integral
from typing import Any, Callable, Iterable, Mapping
from unicodedata import normalize

from app.stock_selection.source_windows import COLLECTION_TTL_MINUTES

from ..units import stock_code
from .local import FLOW, Raw

ActiveStocks = Mapping[str, tuple[str, str | None]]  # stock_basic.code -> (market, name)


@dataclass
class PreparedFlow:
    records: list[Raw]
    rows: list[Any]
    audit: dict[str, Any]


def _name(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    # E.g. 万 科Ａ / 万科A. No truncation, suffix removal or fuzzy matching.
    compact = "".join(normalize("NFKC", value).split())
    return "" if compact.lower() in {"none", "nan", "<na>", "-", "--"} else compact


def _symbol(value: Any) -> tuple[str, str, bool]:
    # Only the SDK's integer column has been observed losing 000/001/002/003
    # prefixes. Do not infer from short strings, booleans or floats.
    if isinstance(value, Integral) and not isinstance(value, bool):
        number = int(value)
        if 1 <= number <= 3999:
            source = f"{number:06d}"
            return stock_code(source), source, True
        if not 100000 <= number <= 999999:
            raise ValueError("invalid_code")
    elif not isinstance(value, str):
        raise ValueError("invalid_code")
    source = str(value).strip()
    return stock_code(source), source, False


def check_flow_clock(request: datetime, received: datetime) -> None:
    # The selection window starts at the stored (whole-second) quote_time.
    if (request > received or request.date() != received.date()
            or received - request.replace(microsecond=0) > timedelta(minutes=COLLECTION_TTL_MINUTES)):
        raise ValueError("invalid moneyflow collector clock")


def check_flow_batch(rows: list, batch_id: str) -> None:
    """Reject mixed or malformed writer payloads before opening a transaction."""
    if not rows or not batch_id.strip() or len(batch_id) > 64:
        raise ValueError("empty or invalid moneyflow batch; previous snapshot retained")
    if len({row.code for row in rows}) != len(rows):
        raise ValueError("duplicate moneyflow code; previous snapshot retained")
    first = rows[0]
    request = datetime.fromisoformat(first.quote_time)
    check_flow_clock(request, first.received_at)
    expected = (request.date().isoformat(), request.strftime("%Y-%m-%d %H:%M:%S"),
                request.strftime("%Y-%m-%d %H:%M:00"), first.received_at, None)
    if any((r.trade_date, r.quote_time, r.quote_minute, r.received_at, r.provider_observed_at) != expected
           for r in rows):
        raise ValueError("mixed or invalid moneyflow clock; previous snapshot retained")


# Retain the original float multiplication, never the old substring search.
_NUMBER = re.compile(r"([+-]?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?)\s*(万元?|亿元?|元|%)?")
_YUAN = {"": 1, "元": 1, "万": 10_000, "万元": 10_000, "亿": 100_000_000, "亿元": 100_000_000}


def _legacy_number(value: Any, *, percent: bool = False) -> float | None:
    text = str(value).strip()
    if text.lower() in {"", "-", "--", "none", "nan", "<na>"}:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        number = float(value)
    else:
        match = _NUMBER.fullmatch(text)
        if not match:
            raise ValueError("invalid_number")
        digits, suffix = match.groups()
        if suffix and (suffix == "%") != percent:
            raise ValueError("invalid_unit")
        number = float(digits.replace(",", "")) * (1 if percent else _YUAN[suffix or ""])
    if not math.isfinite(number):
        raise ValueError("invalid_number")
    return number


def legacy_row(code: str, raw: Raw, request: datetime, received: datetime, storage_type: type):
    """Independent THS legacy conversion and writer projection; no standard adapter."""
    name = str(raw.get("股票简称")).strip()
    return storage_type(
        code=code, source_code=raw["股票代码"], name=None if name.lower() in {"", "none", "nan", "<na>"} else name[:64],
        trade_date=request.date().isoformat(), quote_time=request.strftime("%Y-%m-%d %H:%M:%S"),
        quote_minute=request.strftime("%Y-%m-%d %H:%M:00"), received_at=received, provider_observed_at=None,
        latest_price=_legacy_number(raw.get("最新价")), pct_chg=_legacy_number(raw.get("涨跌幅"), percent=True),
        turnover_rate=_legacy_number(raw.get("换手率"), percent=True),
        inflow_amount=_legacy_number(raw.get("流入资金")), outflow_amount=_legacy_number(raw.get("流出资金")),
        net_amount=_legacy_number(raw.get("净额")), amount=_legacy_number(raw.get("成交额")),
    )


def _fits_storage(row: Any) -> bool:
    # Same mandatory fields and DECIMAL(20,2) / DECIMAL(12,4) bounds on both paths.
    funds = (row.inflow_amount, row.outflow_amount, row.net_amount, row.amount)
    quotes = (row.latest_price, row.pct_chg, row.turnover_rate)
    return (row.net_amount is not None and row.amount is not None and row.amount >= 0
            and all(v is None or abs(v) < 10**18 for v in funds)
            and all(v is None or abs(v) < 10**8 - 0.00005 for v in quotes)
            and all(v is None or v >= 0 for v in (row.inflow_amount, row.outflow_amount)))


_SCALES = {key: Decimal("0.01") for key in ("inflow_amount", "outflow_amount", "net_amount", "amount")}
_SCALES.update({key: Decimal("0.0001") for key in ("latest_price", "pct_chg", "turnover_rate")})


def flow_differences(legacy, standard) -> list[str]:
    """Compare all writer fields, ignoring only sub-column float noise."""
    changed = []
    for key, old in vars(legacy).items():
        new = getattr(standard, key)
        if old == new:
            continue
        if key in _SCALES and old is not None and new is not None:
            scale = _SCALES[key]
            if Decimal(str(old)).quantize(scale, ROUND_HALF_UP) == Decimal(str(new)).quantize(scale, ROUND_HALF_UP):
                continue
        changed.append(key)
    return changed


def prepare_flow(records: Iterable[Raw], active: ActiveStocks, batch_id: str,
                 convert: Callable[[str, Raw], Any]) -> PreparedFlow:
    if not active:
        raise ValueError("empty active stock reference")
    names = Counter(_name(name) for _, name in active.values())
    groups = defaultdict(list)
    rejected = Counter()
    raw_prefix = Counter()
    total = 0
    for raw in records:
        total += 1
        if not isinstance(raw, Mapping):
            rejected["invalid_payload"] += 1
            continue
        if raw.get("batch_id", batch_id) != batch_id or raw.get("provider", FLOW) != FLOW:
            rejected["wrong_batch"] += 1
            continue
        try:
            code, source, short = _symbol(raw.get("股票代码"))
        except ValueError:
            rejected["invalid_code"] += 1
            continue
        raw_prefix[code[:5]] += 1
        groups[code].append(({**raw, "股票代码": source}, short))

    output = PreparedFlow([], [], {})
    covered, recovered = Counter(), Counter()
    duplicate_codes = conflicts = 0
    for code, group in groups.items():
        duplicate_codes += int(len(group) > 1)
        if code not in active:
            rejected["outside_universe"] += len(group)
            continue
        market, name = active[code]
        if market != code[:2]:
            rejected["market_mismatch"] += len(group)
            continue
        # A bad alias in a group must not let another copy win by page order.
        reference = _name(name)
        if any(short and (market != "sz" or not reference or names[reference] != 1
                          or _name(raw.get("股票简称")) != reference) for raw, short in group):
            rejected["unverified_name"] += len(group)
            continue
        try:
            rows = [convert(code, raw) for raw, _ in group]
            if not all(_fits_storage(row) for row in rows):
                raise ValueError("invalid_fields")
        except (ValueError, TypeError, ArithmeticError):
            rejected["invalid_fields"] += len(group)
            continue
        if any(row != rows[0] for row in rows[1:]):
            rejected["conflict"] += len(group)
            conflicts += 1
            continue
        if len(group) > 1:
            rejected["identical_duplicate"] += len(group) - 1
        output.records.append(group[0][0])
        output.rows.append(rows[0])
        covered[code[:5]] += 1
        if all(short for _, short in group):
            recovered[code[:5]] += 1

    expected = Counter(code[:5] for code in active)
    sh_sz = [key for key in expected if key.startswith(("sh.", "sz."))]
    target = sum(expected[key] for key in sh_sz)
    actual = sum(covered[key] for key in sh_sz)
    output.audit = {
        "raw_rows": total, "expected": len(active), "covered": len(output.rows),
        "missing": len(active) - len(output.rows), "coverage": len(output.rows) / len(active),
        "recovered": sum(recovered.values()), "duplicate_codes": duplicate_codes,
        "conflict_codes": conflicts, "rejected_rows": dict(rejected),
        "sh_sz": {"expected": target, "covered": actual, "missing": target - actual,
                  "coverage": actual / target if target else None},
        "prefixes": {
            key: {"raw": raw_prefix[key], "discarded": raw_prefix[key] - covered[key],
                  "expected": expected[key], "covered": covered[key],
                  "missing": expected[key] - covered[key], "recovered": recovered[key]}
            for key in sorted(expected.keys() | raw_prefix.keys())
        },
    }
    return output
