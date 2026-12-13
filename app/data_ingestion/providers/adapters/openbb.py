"""Offline OBBject comparison only. Never dispatch a provider named by an archive.

This is a deliberately narrow local interchange profile, not the OpenBB SDK.
A separate, trusted manifest supplies the transport hash and units that the
export itself does not prove. The normalized comparison cannot publish rows.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime
from typing import Any, Literal

from pydantic import Field

from ..contracts import Model, SourceQuery
from ..units import convert, stock_code, timestamp
from .local import shares


class Archive(Model):
    protocol: Literal["obbject-cn-comparison-v1"]
    upstream_commit: str = Field(pattern=r"^[0-9a-f]{40}$")
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    provider: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")
    snapshot_id: str | None
    received_at: datetime | None
    count: int = Field(gt=0, le=10000)
    currency: Literal["CNY"]
    volume_unit: Literal["shares", "lots"]
    change_unit: Literal["ratio", "pp"]
    adjustment: Literal["unadjusted"]


class ComparisonRow(Model):
    code: str
    last_price: float = Field(gt=0)
    source_time: datetime | None
    change_pp: float
    volume: int = Field(ge=0)


class Comparison(Model):
    archive: Archive
    usage: Literal["comparison_only", "post_hoc"]
    reasons: tuple[str, ...]
    rows: tuple[ComparisonRow, ...]


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_json_key")
        result[key] = value
    return result


def _invalid_constant(_: str):
    raise ValueError("invalid_json_number")


def load_obbject(
    payload: bytes, manifest: Archive, *, query: SourceQuery, snapshot_id: str,
) -> Comparison:
    """Read an EquityQuote export. No URLs, credentials, file paths or SDK imports."""
    if query.dataset != "quote" or not snapshot_id.strip():
        raise ValueError("invalid_comparison_context")
    if len(payload) > 8_000_000 or hashlib.sha256(payload).hexdigest() != manifest.sha256:
        raise ValueError("invalid_archive_fingerprint")
    raw = json.loads(payload.decode("utf-8"), object_pairs_hook=_unique, parse_constant=_invalid_constant)
    if not isinstance(raw, dict) or raw.get("provider") != manifest.provider:
        raise ValueError("unexpected_provider")
    if set(raw) - {"results", "warnings", "provider", "extra", "chart"}:
        raise ValueError("unknown_envelope_fields")
    records = raw.get("results")
    if not isinstance(records, list) or len(records) != manifest.count:
        raise ValueError("truncated_archive")
    reasons: set[str] = set()
    received = timestamp(manifest.received_at) if manifest.received_at else None
    if manifest.snapshot_id != snapshot_id:
        reasons.add("other_snapshot")
    if received is None or received > query.decision_at:
        reasons.add("unproven_receipt")
    if raw.get("warnings"):
        reasons.add("upstream_warning")
    if not any(s.cal_date == query.decision_at.date() and s.is_open for s in query.sessions):
        reasons.add("unverified_session")
    rows = {}
    for item in records:
        if not isinstance(item, dict):
            raise ValueError("invalid_quote")
        known = {"symbol", "last_price", "last_timestamp", "change_percent", "volume", "currency"}
        if set(item) - known:
            reasons.add("unsupported_fields")
        if item.get("currency", "CNY") != manifest.currency:
            raise ValueError("currency_mismatch")
        code = stock_code(item.get("symbol"))
        if code in rows or code not in query.universe:
            raise ValueError("unexpected_or_duplicate_symbol")
        source_time = timestamp(item["last_timestamp"]) if item.get("last_timestamp") else None
        if source_time is None or received is None or source_time > received:
            reasons.add("unproven_source_time")
        elif (source_time.date() != query.decision_at.date()
              or (query.decision_at - source_time).total_seconds() > 180):
            reasons.add("stale_quote")
        rows[code] = ComparisonRow(
            code=code, last_price=convert(item.get("last_price"), "CNY", "CNY"),
            source_time=source_time,
            change_pp=convert(item.get("change_percent"), manifest.change_unit, "pp"),
            volume=shares(item.get("volume"), manifest.volume_unit),
        )
    if len(rows) / len(query.universe) < 0.98:
        reasons.add("incomplete")
    return Comparison(
        archive=manifest, usage="post_hoc" if reasons else "comparison_only",
        reasons=tuple(sorted(reasons)), rows=tuple(rows[code] for code in sorted(rows)),
    )
