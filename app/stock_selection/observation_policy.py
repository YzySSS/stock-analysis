"""Observation identity and clock policy. No DB settings or runtime services required."""
from __future__ import annotations

import hashlib
import re
import subprocess
from dataclasses import dataclass, replace
from datetime import date, time as dt_time, timedelta
from typing import Any

from app.shared.strategy_loader import StrategyLoader


PREREGISTERED_INTRADAY_EXEMPTION = (
    "separate_preregistered_intraday_protocol_not_activated"
)
AUTOMATIC_OBSERVATION_MODE = "paired_first_n_trade_days"
SUPPORTED_OBSERVATION_ENGINE = "sentiment_snapshot_pair"


def _time_text(value: Any) -> str:
    if isinstance(value, timedelta):
        seconds = int(value.total_seconds())
        return (
            f"{seconds // 3600:02d}:"
            f"{(seconds % 3600) // 60:02d}:"
            f"{seconds % 60:02d}"
        )
    if isinstance(value, dt_time):
        return value.strftime("%H:%M:%S")
    text = str(value or "").strip()
    return f"{text}:00" if len(text) == 5 else text


def _compact_id(prefix: str, material: str, *, max_length: int = 96) -> str:
    slug = re.sub(r"[^a-zA-Z0-9_]+", "_", material).strip("_").lower()
    candidate = f"{prefix}_{slug}"
    if len(candidate) <= max_length:
        return candidate
    digest = hashlib.sha256(material.encode("utf-8")).hexdigest()[:12]
    return f"{candidate[: max_length - len(digest) - 1]}_{digest}"


@dataclass(frozen=True)
class AutomaticObservationPolicy:
    baseline_strategy_id: str
    candidate_strategy_id: str
    baseline_strategy_version: str
    candidate_strategy_version: str
    baseline_immutable_tag: str
    candidate_immutable_tag: str
    start_on: date
    target_trade_days: int
    execution_time: str
    timezone: str
    entry_rule: str
    horizons: tuple[int, ...]
    benchmark_codes: tuple[str, ...]
    max_picks: int
    minimum_realtime_coverage: float
    engine: str
    campaign_epoch: str = ''

    @property
    def campaign_id(self) -> str:
        return _compact_id(
            "autoobs",
            (
                f"{self.candidate_strategy_id}_{self.candidate_strategy_version}_"
                f"{self.start_on.isoformat()}_{self.execution_time}_"
                f"{self.target_trade_days}d{('_' + self.campaign_epoch) if self.campaign_epoch else ''}"
            ),
        )

    def protocol_id(self, role: str, strategy_id: str, strategy_version: str) -> str:
        return _compact_id(
            "autofwd",
            (
                f"{self.campaign_id}_{role}_{strategy_id}_"
                f"{strategy_version}"
            ),
        )

    def observation_id(self, role: str, strategy_id: str, signal_date: date) -> str:
        return _compact_id(
            "autoobs",
            (
                f"{self.campaign_id}_{signal_date.strftime('%Y%m%d')}_"
                f"{role}_{strategy_id}"
            ),
        )


def discover_automatic_observation_policies(
    loader: StrategyLoader,
    *,
    today: date,
) -> list[AutomaticObservationPolicy]:
    registry = loader.registry
    defaults = dict(registry.get("automatic_observation_defaults") or {})
    if not defaults.get("enabled", False):
        return []
    if str(defaults.get("mode") or "") != AUTOMATIC_OBSERVATION_MODE:
        raise ValueError("unsupported automatic observation mode")

    baseline_strategy_id = str(defaults.get("baseline_strategy_id") or "").strip()
    if not baseline_strategy_id:
        raise ValueError("automatic observation baseline_strategy_id is required")
    baseline_meta = loader.get_strategy_meta(baseline_strategy_id)
    baseline_tag = str(baseline_meta.get("immutable_tag") or "").strip()
    if not baseline_tag:
        raise ValueError(f"baseline strategy {baseline_strategy_id} has no immutable_tag")

    policies: list[AutomaticObservationPolicy] = []
    for raw_meta in registry.get("strategies", []):
        meta = dict(raw_meta or {})
        strategy_id = str(meta.get("id") or "").strip()
        if not strategy_id or strategy_id == baseline_strategy_id:
            continue
        if str(meta.get("mode") or "") != "shadow_only":
            continue
        override = dict(meta.get("automatic_observation") or {})
        if override.get("enabled", True) is False:
            if (
                override.get("exemption") == PREREGISTERED_INTRADAY_EXEMPTION
                and str((meta.get("capability") or {}).get("evidence_status") or "")
                == "protocol_preregistered_not_started"
            ):
                continue
            raise ValueError(
                f"shadow strategy {strategy_id} cannot opt out of the "
                "mandatory automatic observation policy"
            )
        engine = str(override.get("engine") or defaults.get("engine") or "")
        if engine != SUPPORTED_OBSERVATION_ENGINE:
            raise ValueError(
                f"strategy {strategy_id} requires unsupported observation engine {engine}"
            )
        immutable_tag = str(meta.get("immutable_tag") or "").strip()
        if not immutable_tag:
            raise ValueError(f"shadow strategy {strategy_id} has no immutable_tag")
        start_value = override.get("start_on")
        start_on = (
            date.fromisoformat(str(start_value)[:10])
            if start_value
            else today
        )
        target_trade_days = int(
            override.get("target_trade_days")
            or defaults.get("target_trade_days")
            or 5
        )
        execution_time = _time_text(
            override.get("execution_time")
            or defaults.get("execution_time")
            or "09:25:00"
        )
        minimum_target_trade_days = int(defaults.get("target_trade_days") or 5)
        if (
            target_trade_days < minimum_target_trade_days
            or execution_time != "09:25:00"
        ):
            raise ValueError(
                f"strategy {strategy_id} must use at least the standard "
                f"{minimum_target_trade_days}-day 09:25 observation policy"
            )
        entry_rule = str(
            override.get("entry_rule")
            or defaults.get("entry_rule")
            or "same_day_open"
        )
        if entry_rule != "same_day_open":
            raise ValueError("09:25 automatic observation must use same_day_open")
        policies.append(
            AutomaticObservationPolicy(
                baseline_strategy_id=baseline_strategy_id,
                candidate_strategy_id=strategy_id,
                baseline_strategy_version=str(baseline_meta.get("version") or ""),
                candidate_strategy_version=str(meta.get("version") or ""),
                baseline_immutable_tag=baseline_tag,
                candidate_immutable_tag=immutable_tag,
                start_on=start_on,
                target_trade_days=target_trade_days,
                execution_time=execution_time,
                timezone=str(
                    override.get("timezone")
                    or defaults.get("timezone")
                    or "Asia/Shanghai"
                ),
                entry_rule=entry_rule,
                horizons=tuple(
                    int(value)
                    for value in (
                        override.get("horizons")
                        or defaults.get("horizons")
                        or (1, 3, 5, 20)
                    )
                ),
                benchmark_codes=tuple(
                    str(value)
                    for value in (
                        override.get("benchmark_codes")
                        or defaults.get("benchmark_codes")
                        or ("000300.SH", "000905.SH", "000852.SH")
                    )
                ),
                max_picks=int(
                    override.get("max_picks")
                    or defaults.get("max_picks")
                    or 3
                ),
                minimum_realtime_coverage=float(
                    override.get("minimum_realtime_coverage")
                    or defaults.get("minimum_realtime_coverage")
                    or 0.90
                ),
                engine=engine,
            )
        )
    continuous = defaults.get('continuous') or {}
    if continuous.get('enabled') and today >= date.fromisoformat(str(continuous['start_on'])):
        # Dated revisions keep previously issued campaign IDs reproducible.
        revisions = [continuous, *(continuous.get('revisions') or [])]
        effective = max((rev for rev in revisions if date.fromisoformat(str(rev['start_on'])) <= today),
                        key=lambda rev: date.fromisoformat(str(rev['start_on'])))
        policies = [replace(
            policy, start_on=date.fromisoformat(str(effective['start_on'])),
            target_trade_days=0, campaign_epoch=str(effective['epoch']),
        ) for policy in policies]
    return policies


def verify_policy_tags(policies, git_output) -> dict[str, Any]:
    dirty = git_output("status", "--porcelain", "--untracked-files=no")
    if dirty:
        raise RuntimeError(
            "automatic strategy observation requires a clean tracked worktree"
        )
    head = git_output("rev-parse", "HEAD")
    tags = sorted(
        {
            tag
            for policy in policies
            for tag in (
                policy.baseline_immutable_tag,
                policy.candidate_immutable_tag,
            )
        }
    )
    resolved = {}
    for tag in tags:
        tag_commit = git_output("rev-list", "-n", "1", tag)
        if not tag_commit:
            raise RuntimeError(f"immutable strategy tag not found: {tag}")
        try:
            git_output("merge-base", "--is-ancestor", tag_commit, head)
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(
                f"immutable strategy tag {tag} is not an ancestor of deployed HEAD"
            ) from exc
        resolved[tag] = tag_commit
    return {
        "head": head,
        "policies": policies,
        "tags": resolved,
    }
