"""Strict A-share conversions. Null is distinct from a reported zero."""
from __future__ import annotations

import re
from datetime import datetime, time
from decimal import Decimal, InvalidOperation
from math import isfinite
from typing import Any

from app.shared.market_clock import to_shanghai_wall_clock


_SYMBOL = re.compile(r"(?:(sh|sz|bj)\.?)?([0-9]{6})(?:\.(sh|sz|bj))?")
_EXCHANGES = {"sh": ("60", "68", "90"), "sz": ("00", "30", "20"), "bj": ("43", "83", "87", "88", "92")}


def stock_code(value: Any, *, suffix: bool = False) -> str:
    match = _SYMBOL.fullmatch(str(value).strip().lower())
    if not match:
        raise ValueError("invalid_code")
    prefix, digits, ending = match.groups()
    market = next((ex for ex, starts in _EXCHANGES.items() if digits.startswith(starts)), None)
    if not market or (prefix and ending) or (prefix or ending or market) != market:
        raise ValueError("invalid_code")
    return f"{digits}.{market.upper()}" if suffix else f"{market}.{digits}"


def timestamp(value: Any, *, day_from: datetime | None = None) -> datetime:
    """Naive provider clocks use Shanghai time. A date alone is not an instant."""
    raw = str(value).strip()
    try:
        if day_from is not None and re.fullmatch(r"\d{1,2}:\d{2}(?::\d{2})?", raw):
            return datetime.combine(day_from.date(), time.fromisoformat(raw.zfill(8 if raw.count(":") == 2 else 5)))
        if not re.match(r"^\d{4}-\d\d-\d\d[ T]\d\d:\d\d", raw):
            raise ValueError
        return to_shanghai_wall_clock(datetime.fromisoformat(raw.replace("Z", "+00:00")))
    except (ValueError, OverflowError):
        raise ValueError("invalid_source_time") from None


# Multipliers to yuan, shares and percentage points. No magnitude guessing.
_FACTORS = {
    "money": {"CNY": 1, "kCNY": 1_000, "wanCNY": 10_000, "yiCNY": 100_000_000},
    "volume": {"shares": 1, "lots": 100},
    "percent": {"ratio": 100, "pp": 1},
}
_SUFFIX = {"万元": "wanCNY", "万": "wanCNY", "亿元": "yiCNY", "亿": "yiCNY", "元": "CNY", "%": "pp"}


def convert(value: Any, unit: str, target: str, *, allow_suffix: bool = False) -> float | None:
    text = str(value).strip()
    if text.lower() in {"", "--", "-", "none", "nan", "<na>"}:
        return None
    if allow_suffix:
        for label, name in _SUFFIX.items():
            if text.endswith(label):
                unit = name
                text = text[:-len(label)].strip()
                break
    factors = next((values for values in _FACTORS.values() if unit in values and target in values), None)
    if not factors:
        raise ValueError("invalid_unit")
    if "," in text:
        if not re.fullmatch(r"[+-]?\d{1,3}(,\d{3})+(\.\d+)?", text):
            raise ValueError("invalid_number")
        text = text.replace(",", "")
    try:
        result = float(Decimal(text) * factors[unit] / factors[target])
    except (InvalidOperation, OverflowError):
        raise ValueError("invalid_number") from None
    if not isfinite(result):
        raise ValueError("invalid_number")
    return result
