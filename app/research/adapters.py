"""Strict, offline projections of untrusted *data*, not third-party runtimes.

DSA: api/v1/schemas/research_artifact.py, research-artifact-v1, MIT.
TradingAgents: v1.0.2 (647ae8b), docs/usage.md, Apache-2.0. Only the final
turn.completed and its sources are documented. This local JSONL profile
requires a redacted terminal projection with indexed source IDs; a full
unverified CLI transcript is not accepted as a compatible report.

Callers supply an independent checksum and a locally trusted artifact, never
identity/permissions taken from the imported document. No network, file
access, model calls, execution instructions or state mutation.
"""
from __future__ import annotations

import hashlib
import json
import re
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from .artifact import PROTOCOL_VERSION, input_hash
from .validation import clock, number


class _Record(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False,
                              str_strip_whitespace=True, str_max_length=8192)


class _Subject(_Record):
    stock_code: str
    stock_name: str | None = None
    market: str | None = None
    entity_ref: str | None = None


class _Thesis(_Record):
    direction: Literal["bullish", "bearish", "neutral", "unknown"] = "unknown"
    summary: str = Field(min_length=1)
    confidence: float | None = Field(None, ge=0, le=1)
    score: int | None = None
    horizon: str | None = None
    action: Literal["buy", "add", "hold", "reduce", "sell", "watch", "avoid", "alert"] | None = None
    action_label: str | None = None
    reasons: list[str] = Field(default_factory=list)
    risks: list[str] = Field(default_factory=list)


class _Reference(_Record):
    id: str = Field(min_length=1)
    as_of: str | None = None


Quality = Literal["good", "usable", "limited", "poor", "unknown"]


class _Evidence(_Reference):
    source_type: str = Field(min_length=1)
    title: str = Field(min_length=1)
    summary: str | None = None
    source: str | None = None
    freshness: Literal["fresh", "stale", "unknown"] = "unknown"
    quality_level: Quality = "unknown"
    url: str | None = None
    metadata: dict = Field(default_factory=dict)


class _Invalidation(_Record):
    id: str = Field(min_length=1)
    category: Literal["price", "volume", "evidence", "market", "time", "data_quality", "manual"]
    description: str = Field(min_length=1)
    trigger: str | None = None
    severity: Literal["watch", "warning", "critical"] = "warning"
    metric: str | None = None
    threshold: str | None = None
    due_at: str | None = None
    metadata: dict = Field(default_factory=dict)


class _NextAction(_Record):
    action: str = Field(min_length=1)
    label: str = Field(min_length=1)
    reason: str | None = None
    due_at: str | None = None
    metadata: dict = Field(default_factory=dict)


class _Quality(_Record):
    level: Quality = "unknown"
    overall_score: int | None = Field(None, ge=0, le=100)
    source_count: int = Field(0, ge=0)
    stale_count: int = Field(0, ge=0)
    missing_blocks: list[str] = Field(default_factory=list)
    limitations: list[str] = Field(default_factory=list)


class _Dsa(_Record):
    schema_version: Literal["research-artifact-v1"]
    artifact_id: str = Field(min_length=1)
    source_report_id: int | None = None
    source_query_id: str | None = None
    created_at: str | None = None
    subject: _Subject
    thesis: _Thesis
    evidence: list[_Evidence] = Field(min_length=1, max_length=256)
    invalidation_conditions: list[_Invalidation] = Field(min_length=1, max_length=128)
    next_actions: list[_NextAction] = Field(default_factory=list)
    data_quality: _Quality = Field(default_factory=_Quality)
    metadata: dict = Field(default_factory=dict)


class _Started(_Record):
    type: Literal["turn.started"]


class _Completed(_Record):
    type: Literal["turn.completed"]
    sources: list[_Reference] = Field(min_length=1, max_length=256)
    answer: str = Field(min_length=1)


def _no_duplicates(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def _load(raw: bytes, expected_sha256: str):
    if not isinstance(raw, bytes) or not 0 < len(raw) <= 1_048_576:
        raise ValueError("expected bounded UTF-8 bytes")
    if hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError("external payload checksum mismatch")
    try:
        return raw.decode("utf-8")
    except UnicodeError:
        raise ValueError("invalid external payload encoding") from None


def _reject_nonfinite(_):
    raise ValueError("invalid constant")


def _parse(text, schema):
    # Never include untrusted input, URLs, instructions or credential-like
    # tokens in exception messages emitted to a calling worker.
    try:
        obj = json.loads(text, object_pairs_hook=_no_duplicates, parse_constant=_reject_nonfinite)
        return schema.model_validate(obj)
    except (ValueError, RecursionError, OverflowError):
        raise ValueError("external report schema or JSON invalid") from None


def _bind(local, code, refs, created_at, origin, digest):
    if local.get("protocol_version") != PROTOCOL_VERSION or local.get("origin") != "local_rules":
        raise ValueError("expected local research artifact")
    expected = local["code"]
    if not re.fullmatch(r"(sh|sz|bj)\.[0-9]{6}", expected) or code not in {expected, expected[3:]}:
        raise ValueError("external stock identity mismatch")
    by_id = {item["id"]: item for item in local["evidence"]}
    ids = [ref.id for ref in refs]
    if len(set(ids)) != len(ids) or not set(ids) <= by_id.keys():
        raise ValueError("unknown or duplicate external evidence")
    produced = clock(created_at)
    if created_at is not None and not produced:
        raise ValueError("invalid report generation time")
    for ref in refs:
        stamp = clock(ref.as_of)
        if ref.as_of is None:
            continue
        original = by_id[ref.id]
        permitted = {clock(original.get(field)) for field in ("source_time", "as_of", "visible_at")}
        if not stamp or stamp not in permitted or (produced and stamp > produced):
            raise ValueError("unverified external evidence clock")
    # A checksum proves file integrity, not when a model learned a fact.
    # Even a claimed matching input hash never promotes external content.
    return {
        "artifact_id": input_hash({"origin": origin, "source_sha256": digest, "local_id": local["artifact_id"]}),
        "local_artifact_id": local["artifact_id"], "signal_id": local["signal_id"],
        "code": expected, "origin": origin, "source_sha256": digest, "evidence_ids": ids,
        "generated_at": produced.isoformat() if produced else None, "scope": "post_decision_supplement",
        "observation_only": True, "status": "requires_review", "trusted_for_selection": False,
    }


def import_dsa_artifact(raw: bytes, *, expected_sha256: str, local: dict) -> dict:
    """Import only the isolated structured_report object, not an entire API response."""
    report = _parse(_load(raw, expected_sha256), _Dsa)
    if report.subject.market and report.subject.market.lower() not in {"cn", "a", "a_share", "china"}:
        raise ValueError("unsupported market")
    if len({item.id for item in report.invalidation_conditions}) != len(report.invalidation_conditions):
        raise ValueError("duplicate invalidation")
    for item in [*report.invalidation_conditions, *report.next_actions]:
        if item.due_at is not None and not clock(item.due_at):
            raise ValueError("invalid due time")
    envelope = _bind(local, report.subject.stock_code, report.evidence, report.created_at,
                     "dsa", expected_sha256)
    for item in report.evidence:
        original = next(row for row in local["evidence"] if row["id"] == item.id)
        if original.get("source") == "frozen_signal":
            if (item.metadata.get("unit") != original["unit"]
                    or number(item.metadata.get("value")) != original["value"]):
                raise ValueError("measurement or unit mismatch")
    return {
        **envelope, "protocol_version": report.schema_version, "source_artifact_id": report.artifact_id,
        "source_report_id": report.source_report_id, "source_query_id": report.source_query_id,
        "untrusted_text": {"summary": report.thesis.summary, "risks": report.thesis.risks,
                           "reasons": report.thesis.reasons,
                           "invalidations": [item.description for item in report.invalidation_conditions]},
        "data_quality": report.data_quality.model_dump(),
    }


def import_tradingagents_jsonl(raw: bytes, *, expected_sha256: str, local: dict, stock_code: str,
                              cli_version: str, exit_code: int, generated_at: str | None = None) -> dict:
    """Import a redacted single-turn v1.0.2 capture. The CLI exit code, symbol
    and version are obtained independently from the offline capture manifest.
    """
    if cli_version != "1.0.2" or type(exit_code) is not int or exit_code != 0:
        raise ValueError("unsupported or incomplete external review")
    lines = _load(raw, expected_sha256).splitlines()
    if len(lines) not in (1, 2):
        raise ValueError("expected a single redacted turn")
    if len(lines) == 2:
        _parse(lines[0], _Started)
    completed = _parse(lines[-1], _Completed)
    citation_keys = re.findall(r"\[([0-9]+)\]", completed.answer)
    if any(len(key) > 3 for key in citation_keys):
        raise ValueError("invalid indexed citation")
    citations = {int(key) for key in citation_keys}
    if not citations or not citations <= set(range(1, len(completed.sources) + 1)):
        raise ValueError("missing or invalid indexed citation")
    envelope = _bind(local, stock_code, completed.sources, generated_at, "tradingagents", expected_sha256)
    return {**envelope, "protocol_version": "tradingagents-1.0.2-redacted-v1",
            "untrusted_text": {"answer": completed.answer},
            "cited_evidence_ids": [completed.sources[i - 1].id for i in sorted(citations)]}
