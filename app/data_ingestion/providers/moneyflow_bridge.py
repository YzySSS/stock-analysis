"""Strict, opt-in trusted full-market moneyflow feed; never used for THS."""
from __future__ import annotations

import hashlib
import re
from datetime import datetime, timedelta, time
from decimal import Decimal

from app.stock_selection.source_windows import QUOTE_TTL_SECONDS
from .adapters.ths import _fits_storage
from .contracts import Moneyflow, fingerprint
from .quote_bridge import _clock, envelope, read_batch
from .units import stock_code

PROFILE = {
    "contract": "cn-full-moneyflow-v1", "price": "CNY", "amount": "CNY",
    "change": "pp", "counter": "session_cumulative", "net": "inflow_minus_outflow",
}


def _validate(item):
    if (not _fits_storage(item) or len(item.name or "") > 64 or item.amount <= 0
            or item.inflow_amount is None or item.outflow_amount is None
            or item.inflow_amount > item.amount or item.outflow_amount > item.amount
            or (item.latest_price is not None and item.latest_price <= 0)
            or (item.turnover_rate is not None and item.turnover_rate < 0)):
        raise ValueError("invalid_fields")
    incoming, outgoing, net, total = (Decimal(str(v)) for v in (
        item.inflow_amount, item.outflow_amount, item.net_amount, item.amount,
    ))
    if (any(v.as_tuple().exponent < -2 for v in (incoming, outgoing, net, total))
            or incoming - outgoing != net or incoming + outgoing > total):
        raise ValueError("inconsistent_flow")


def _decode(raw, provider, now, storage_type):
    if provider in {"unknown", "ths", "collection_only", "akshare", "legacy", "test"}:
        raise ValueError("unverified_provider")
    data, received = envelope(raw, provider, now, QUOTE_TTL_SECONDS, PROFILE, extra=("collected_at",))
    collected = _clock(data["collected_at"])
    if not now - timedelta(seconds=QUOTE_TTL_SECONDS) <= collected <= received:
        raise ValueError("invalid_collection")
    rows = {}
    for raw_row in data["rows"]:
        if not isinstance(raw_row, dict):
            raise ValueError("invalid_row")
        code = stock_code(raw_row["code"])
        if code != raw_row["code"] or code in rows:
            raise ValueError("invalid_or_duplicate_code")
        observed = _clock(raw_row.pop("provider_observed_at"))
        if (observed == collected or observed > received or observed.date() != received.date()
                or (now - observed).total_seconds() > QUOTE_TTL_SECONDS
                or not (time(9, 25) <= observed.time() <= time(11, 30) or time(13) <= observed.time() <= time(15, 5))):
            raise ValueError("invalid_observation")
        item = Moneyflow(**raw_row, source_code=code, source_time=observed, trade_date=received.date())
        _validate(item)
        rows[code] = storage_type(
            **item.model_dump(exclude={"trade_date", "source_time"}),
            trade_date=received.date().isoformat(), quote_time=str(collected),
            quote_minute=str(collected.replace(second=0)),
            received_at=received, provider_observed_at=observed,
        )
    source = "licensed_" + provider
    batch_id = "verified_flow_" + fingerprint([source, str(received.date()), data["batch_id"]])[:40]
    audit = {
        "provider": source, "batch_id": batch_id, "routing": "authorized_file",
        "payload_hash": hashlib.sha256(raw).hexdigest(),
        "collection_time": collected.isoformat(), "received_at": received.isoformat(),
        "source_time_min": min(r.provider_observed_at for r in rows.values()).isoformat(),
        "source_time": max(r.provider_observed_at for r in rows.values()).isoformat(),
    }
    return list(rows.values()), audit


def load_moneyflow(filename, provider, *, now, storage_type):
    try:
        return _decode(read_batch(filename, provider), provider, now, storage_type)
    except (OSError, TypeError, ValueError, KeyError, OverflowError, RecursionError):
        raise ValueError("invalid or unavailable authorized moneyflow batch") from None


def check_verified(rows, batch_id, source):
    if (not re.fullmatch("licensed_[a-z][a-z0-9_]{1,23}", source)
            or not re.fullmatch("verified_flow_[0-9a-f]{40}", batch_id)
            or not rows or len({r.code for r in rows}) != len(rows)):
        raise ValueError("invalid authorized moneyflow batch")
    collected = datetime.fromisoformat(rows[0].quote_time)
    received = rows[0].received_at
    if not received - timedelta(seconds=QUOTE_TTL_SECONDS) <= collected <= received:
        raise ValueError("invalid authorized collection")
    for row in rows:
        observed = row.provider_observed_at
        if (not observed or observed == collected or observed.date() != received.date()
                or not received - timedelta(seconds=QUOTE_TTL_SECONDS) <= observed <= received
                or row.trade_date != received.date().isoformat() or row.received_at != received
                or row.quote_time != str(collected) or row.quote_minute != str(collected.replace(second=0))):
            raise ValueError("mixed or invalid authorized moneyflow clocks")
        _validate(row)
