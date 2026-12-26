"""Optional trusted local feed. Never dispatch URLs, plugins or per-symbol fallback.

The producer publishes an entire, licensed unadjusted snapshot by atomic rename.
An explicit producer receipt prevents re-reading an older file as new data.
"""
from __future__ import annotations

import hashlib
import json
import re
import stat
from datetime import datetime, time, timedelta
from pathlib import Path

from .contracts import Quote, fingerprint
from .units import stock_code

MAX_BYTES = 8_000_000
PROFILE = {
    "contract": "cn-full-quote-v1", "price": "CNY", "amount": "CNY",
    "volume": "shares", "change": "pp", "adjustment": "unadjusted",
    "counter": "session_cumulative",
}


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_key")
        result[key] = value
    return result


def _clock(raw):
    if not isinstance(raw, str) or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+08:00", raw):
        raise ValueError("invalid_time")
    return datetime.fromisoformat(raw).replace(tzinfo=None)


def envelope(raw, provider, now, ttl, profile, *, extra=()):
    data = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
    if not isinstance(data, dict) or set(data) != profile.keys() | set(extra) | {
        "provider", "batch_id", "received_at", "rows", "count",
    }:
        raise ValueError("invalid_envelope")
    if any(data[k] != v for k, v in profile.items()) or data["provider"] != provider:
        raise ValueError("invalid_profile")
    batch = data["batch_id"]
    if not isinstance(batch, str) or not re.fullmatch(r"[A-Za-z0-9._:-]{1,96}", batch):
        raise ValueError("invalid_batch")
    receipt = _clock(data["received_at"])
    if receipt.date() != now.date() or not timedelta(0) <= now - receipt <= timedelta(seconds=ttl):
        raise ValueError("invalid_receipt")
    rows = data["rows"]
    if (not isinstance(rows, list) or not 1 <= len(rows) <= 8000 or type(data["count"]) is not int
            or data["count"] != len(rows)):
        raise ValueError("invalid_count")
    return data, receipt


def _decode(raw, provider, now, ttl):
    data, receipt = envelope(raw, provider, now, ttl, PROFILE)
    batch = data["batch_id"]
    rows = data["rows"]
    observed = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("invalid_row")
        code = stock_code(row["code"])
        if code != row["code"] or code in observed:
            raise ValueError("invalid_or_duplicate_code")
        clock = _clock(row.pop("source_time"))
        if (clock.date() != receipt.date() or clock > receipt or (now - clock).total_seconds() > ttl
                or not (time(9, 15) <= clock.time() <= time(11, 30) or time(13) <= clock.time() <= time(15, 5))):
            raise ValueError("invalid_source_time")
        item = Quote(**row, source_time=clock, source_code=code, trade_date=clock.date())
        if (None in (item.low_price, item.high_price, item.open_price)
                or not 0 < item.low_price <= min(item.open_price, item.latest_price)
                or max(item.open_price, item.latest_price) > item.high_price
                or len(item.name or "") > 64 or item.volume >= 2**63 or item.amount >= 10**18
                or any(abs(v) >= 10**8 - .00005 for v in (
                    item.latest_price, item.pre_close, item.pct_chg, item.change_amount or 0,
                    item.high_price or 0, item.low_price or 0, item.open_price or 0,
                    item.bid_price or 0, item.ask_price or 0,
                )) or abs((item.latest_price / item.pre_close - 1) * 100 - item.pct_chg) > .02):
            raise ValueError("invalid_values")
        observed[code] = item
    # Prefix scopes all live stock snapshots (excluding portfolio ETFs). Do
    # not reuse the acquisition run ID as the upstream batch identity.
    batch_id = "realtime_snapshot_bridge_" + fingerprint([provider, str(receipt.date()), batch])[:32]
    audit = {
        "provider": "bridge_" + provider, "batch_id": batch_id, "routing": "fallback",
        "received_at": receipt.isoformat(), "payload_hash": hashlib.sha256(raw).hexdigest(),
        "source_time_min": min(r.source_time for r in observed.values()).isoformat(),
        "source_time_max": max(r.source_time for r in observed.values()).isoformat(),
    }
    return list(observed.values()), receipt, audit


def read_batch(filename, provider):
    path = Path(filename)
    if (not re.fullmatch(r"[a-z][a-z0-9_]{1,23}", provider) or not path.is_absolute()
            or path.drive.startswith("\\\\") or not stat.S_ISREG(path.lstat().st_mode)):
        raise ValueError("invalid_bridge")
    with path.open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("bridge_too_large")
    return raw


def load_quotes(filename, provider, *, now, ttl):
    try:
        return _decode(read_batch(filename, provider), provider, now, ttl)
    except (OSError, TypeError, ValueError, KeyError, OverflowError, RecursionError):
        # Validation exceptions may otherwise contain file paths or raw records.
        raise ValueError("invalid or unavailable fallback quote batch") from None
