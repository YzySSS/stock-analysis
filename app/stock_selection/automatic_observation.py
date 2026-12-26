from __future__ import annotations

import json
from datetime import date, datetime, time as dt_time
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from app.shared.db import mysql_conn
from app.shared.strategy_loader import StrategyLoader
from app.shared.research_identity import implementation_identity
from app.stock_selection.observation_policy import (
    AUTOMATIC_OBSERVATION_MODE,
    PREREGISTERED_INTRADAY_EXEMPTION,
    SUPPORTED_OBSERVATION_ENGINE,
    AutomaticObservationPolicy,
    _time_text,
    discover_automatic_observation_policies,
)
from app.stock_selection.sentiment_snapshot import MIN_COVERAGE_RATIO
from app.stock_selection.source_windows import quote_window_sql
from app.stock_selection.forward_observation import (
    ForwardObservationRepository,
    ForwardProtocolDriftError,
    ForwardProtocolSpec,
    strategy_config_hash,
)
from app.stock_selection.sentiment_snapshot_materializer import (
    SentimentSnapshotMaterializationService,
)
from app.strategies.service import StrategyService


AUTOMATIC_OBSERVATION_SOURCE = "automatic_observation"
OBSERVATION_DEADLINE = '09:29:00'


def observation_window(signal_date: date, now: datetime) -> bool:
    local = now.astimezone(ZoneInfo('Asia/Shanghai')) if now.tzinfo else now
    return local.date() == signal_date and dt_time(9, 25) <= local.time() < dt_time(9, 29)


def _json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        default=str,
        sort_keys=True,
        separators=(",", ":"),
    )


def _json_value(value: Any, fallback: Any) -> Any:
    if value is None:
        return fallback
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return fallback
    return fallback


class AutomaticObservationCampaignRepository:
    def __init__(self, connection_factory=None) -> None:
        self._connection_factory = connection_factory or mysql_conn

    def _connect(self, *, dict_cursor: bool = True):
        return self._connection_factory(dict_cursor=dict_cursor)

    def quote_readiness(
        self,
        *,
        signal_date: date,
        execution_time: str,
        minimum_coverage: float,
    ) -> dict[str, Any]:
        # The earlier campaign's wait threshold must never bypass the current
        # materializer's publication floor. NOW(6) is stable within a statement.
        minimum_coverage = max(minimum_coverage, MIN_COVERAGE_RATIO)
        window, _ = quote_window_sql(None)
        with self._connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT COUNT(*) AS expected_entities,
                           SUM(LEFT(code, 3) IN ('sh.', 'sz.')) AS expected_sh_sz
                    FROM stock_basic
                    WHERE instrument_type='stock'
                      AND COALESCE(is_delisted, 0)=0
                    """
                )
                universe = cursor.fetchone() or {}
                expected = int(universe.get("expected_entities") or 0)
                expected_sh_sz = int(universe.get("expected_sh_sz") or 0)
                cursor.execute(
                    f"""
                    SELECT COUNT(DISTINCT realtime.code) AS actual_entities,
                           COUNT(DISTINCT CASE WHEN LEFT(realtime.code, 3) IN ('sh.', 'sz.')
                                               THEN realtime.code END) AS actual_sh_sz,
                           MAX(realtime.batch_id) AS batch_id,
                           MAX(realtime.quote_time) AS latest_quote_time
                    FROM stock_realtime_snapshot realtime
                    INNER JOIN stock_basic sb ON sb.code=realtime.code
                    WHERE {window} AND realtime.trade_date=%s
                      AND realtime.quote_time >= %s
                      AND realtime.quote_time < %s
                      AND sb.instrument_type='stock'
                      AND COALESCE(sb.is_delisted, 0)=0
                    """,
                    (signal_date, f'{signal_date} {execution_time}',
                     f'{signal_date} {OBSERVATION_DEADLINE}'),
                )
                row = cursor.fetchone() or {}
        actual = int(row.get("actual_entities") or 0)
        actual_sh_sz = int(row.get("actual_sh_sz") or 0)
        coverage = round(actual / expected, 8) if expected else 0.0
        latest_quote_time = row.get("latest_quote_time")
        required_quote_time = datetime.fromisoformat(
            f"{signal_date.isoformat()}T{execution_time}"
        )
        ready = bool(
            row.get('batch_id') and latest_quote_time and 0 < actual <= expected
            and latest_quote_time >= required_quote_time
            and latest_quote_time < datetime.combine(signal_date, dt_time(9, 29))
            and actual / expected >= minimum_coverage
            and 0 < actual_sh_sz <= expected_sh_sz <= expected
            and actual_sh_sz <= actual
            and actual_sh_sz / expected_sh_sz >= minimum_coverage
        )
        return {
            "ready": ready,
            "batch_id": row.get('batch_id'),
            "signal_trade_date": signal_date.isoformat(),
            "required_quote_time": required_quote_time.isoformat(sep=" "),
            "latest_quote_time": (
                str(latest_quote_time) if latest_quote_time else None
            ),
            "expected_entities": expected,
            "actual_entities": actual,
            "expected_sh_sz": expected_sh_sz,
            "actual_sh_sz": actual_sh_sz,
            "coverage_sh_sz": round(actual_sh_sz / expected_sh_sz, 8) if expected_sh_sz else None,
            "coverage_ratio": coverage,
            "minimum_coverage": minimum_coverage,
        }

    def ensure_campaign(
        self,
        policy: AutomaticObservationPolicy,
        *,
        implementation_commit: str,
        protocol_ids: Mapping[str, str],
    ) -> dict[str, Any]:
        metadata = {
            "mode": AUTOMATIC_OBSERVATION_MODE if policy.target_trade_days else 'continuous_paired',
            "engine": policy.engine,
            "implementation_commit": implementation_commit,
            "manual_selection_table": "selection_result",
            "automatic_observation_tables": [
                "strategy_forward_observation",
                "strategy_forward_pick",
            ],
            "writes_selection_result": False,
            "implementation_identity": implementation_identity(),
            "clock_contract": 'opening_window_v2',
        }
        with self._connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT IGNORE INTO strategy_observation_campaign (
                        campaign_id, baseline_strategy_id, baseline_strategy_version,
                        candidate_strategy_id, candidate_strategy_version, status,
                        observation_source, execution_time, timezone, entry_rule,
                        target_trade_days, completed_trade_days, started_on,
                        protocol_ids_json, metadata_json
                    ) VALUES (
                        %s,%s,%s,%s,%s,'active',%s,%s,%s,%s,%s,0,%s,%s,%s
                    )
                    """,
                    (
                        policy.campaign_id,
                        policy.baseline_strategy_id,
                        policy.baseline_strategy_version,
                        policy.candidate_strategy_id,
                        policy.candidate_strategy_version,
                        AUTOMATIC_OBSERVATION_SOURCE,
                        policy.execution_time,
                        policy.timezone,
                        policy.entry_rule,
                        policy.target_trade_days,
                        policy.start_on,
                        _json(dict(protocol_ids)),
                        _json(metadata),
                    ),
                )
                cursor.execute(
                    """
                    SELECT *
                    FROM strategy_observation_campaign
                    WHERE campaign_id=%s
                    """,
                    (policy.campaign_id,),
                )
                row = cursor.fetchone() or {}
        if not row:
            raise RuntimeError(f"automatic observation campaign missing: {policy.campaign_id}")
        expected = {
            "baseline_strategy_id": policy.baseline_strategy_id,
            "baseline_strategy_version": policy.baseline_strategy_version,
            "candidate_strategy_id": policy.candidate_strategy_id,
            "candidate_strategy_version": policy.candidate_strategy_version,
            "observation_source": AUTOMATIC_OBSERVATION_SOURCE,
            "execution_time": policy.execution_time,
            "timezone": policy.timezone,
            "entry_rule": policy.entry_rule,
            "target_trade_days": policy.target_trade_days,
            "started_on": policy.start_on.isoformat(),
            "protocol_ids_json": dict(protocol_ids),
        }
        actual = {
            **row,
            "execution_time": _time_text(row.get("execution_time")),
            "started_on": str(row.get("started_on"))[:10],
            "protocol_ids_json": _json_value(row.get("protocol_ids_json"), {}),
        }
        changed = [
            key
            for key, value in expected.items()
            if actual.get(key) != value
        ]
        if changed:
            raise ForwardProtocolDriftError(
                f"automatic observation campaign drift: {', '.join(changed)}"
            )
        row["metadata_json"] = _json_value(row.get("metadata_json"), {})
        if (row['metadata_json'].get('implementation_identity') != metadata['implementation_identity']
                or row['metadata_json'].get('clock_contract') != 'opening_window_v2'):
            raise ForwardProtocolDriftError(
                'research implementation/clock drift: use a new campaign epoch; old evidence is retained'
            )
        row["protocol_ids_json"] = actual["protocol_ids_json"]
        return row

    def refresh_progress(self, campaign_id: str) -> dict[str, Any]:
        with self._connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT COUNT(*) AS completed_trade_days,
                           MAX(signal_trade_date) AS last_signal_trade_date
                    FROM (
                        SELECT signal_trade_date
                        FROM strategy_forward_observation
                        WHERE campaign_id=%s
                          AND observation_source=%s
                          AND status='success'
                        GROUP BY signal_trade_date
                        HAVING COUNT(DISTINCT protocol_id) >= 2
                    ) paired_days
                    """,
                    (campaign_id, AUTOMATIC_OBSERVATION_SOURCE),
                )
                progress = cursor.fetchone() or {}
                completed = int(progress.get("completed_trade_days") or 0)
                last_signal = progress.get("last_signal_trade_date")
                cursor.execute(
                    """
                    UPDATE strategy_observation_campaign
                    SET completed_trade_days=%s,
                        last_signal_trade_date=%s,
                        status=CASE
                            WHEN target_trade_days > 0 AND %s >= target_trade_days THEN 'completed'
                            ELSE 'active'
                        END,
                        completed_on=CASE
                            WHEN target_trade_days > 0 AND %s >= target_trade_days
                            THEN COALESCE(completed_on, %s)
                            ELSE NULL
                        END
                    WHERE campaign_id=%s
                    """,
                    (
                        completed,
                        last_signal,
                        completed,
                        completed,
                        last_signal,
                        campaign_id,
                    ),
                )
                cursor.execute(
                    """
                    SELECT *
                    FROM strategy_observation_campaign
                    WHERE campaign_id=%s
                    """,
                    (campaign_id,),
                )
                return cursor.fetchone() or {}

    def campaign_state(self, campaign_id: str) -> dict[str, Any]:
        with self._connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT campaign_id, status, completed_trade_days,
                           target_trade_days, last_signal_trade_date
                    FROM strategy_observation_campaign
                    WHERE campaign_id=%s
                    """,
                    (campaign_id,),
                )
                return cursor.fetchone() or {}


class AutomaticObservationCampaignService:
    def __init__(
        self,
        *,
        loader: StrategyLoader | None = None,
        campaign_repository: AutomaticObservationCampaignRepository | None = None,
        forward_repository: ForwardObservationRepository | None = None,
        materializer: SentimentSnapshotMaterializationService | None = None,
        strategy_service: StrategyService | None = None,
        clock=None,
    ) -> None:
        self.loader = loader or StrategyLoader()
        self.campaigns = (
            campaign_repository or AutomaticObservationCampaignRepository()
        )
        self.forward = forward_repository or ForwardObservationRepository()
        self.materializer = (
            materializer or SentimentSnapshotMaterializationService()
        )
        self.strategy_service = strategy_service or StrategyService()
        self.clock = clock or (lambda: datetime.now(ZoneInfo('Asia/Shanghai')))

    def policies(self, *, today: date) -> list[AutomaticObservationPolicy]:
        return discover_automatic_observation_policies(
            self.loader,
            today=today,
        )

    def quote_readiness(
        self,
        *,
        today: date,
        policies: list[AutomaticObservationPolicy],
    ) -> dict[str, Any]:
        if not policies:
            return {"ready": False, "reason": "no_automatic_observation_policy"}
        if not observation_window(today, self.clock()):
            return {'ready': False, 'reason': 'outside_observation_window'}
        minimum = max(policy.minimum_realtime_coverage for policy in policies)
        execution_times = {policy.execution_time for policy in policies}
        if len(execution_times) != 1:
            raise ValueError("automatic observation policies must share one execution time")
        return self.campaigns.quote_readiness(
            signal_date=today,
            execution_time=execution_times.pop(),
            minimum_coverage=minimum,
        )

    def policies_requiring_snapshot(
        self,
        *,
        today: date,
        policies: list[AutomaticObservationPolicy],
    ) -> list[AutomaticObservationPolicy]:
        pending: list[AutomaticObservationPolicy] = []
        for policy in policies:
            if today < policy.start_on:
                continue
            campaign = self.campaigns.campaign_state(policy.campaign_id)
            if str(campaign.get("status") or "") == "completed":
                continue
            if (
                str(campaign.get("last_signal_trade_date") or "")[:10]
                == today.isoformat()
            ):
                continue
            pending.append(policy)
        return pending

    def run(
        self,
        *,
        today: date,
        implementation_commit: str,
        readiness_batch_id: str | None = None,
    ) -> dict[str, Any]:
        policies = self.policies(today=today)
        results = []
        for policy in policies:
            results.append(
                self._run_policy(
                    policy,
                    today=today,
                    implementation_commit=implementation_commit,
                    readiness_batch_id=readiness_batch_id,
                )
            )
        return {
            "status": "partial_success" if any(r['status'] == 'missed_window' for r in results) else "success",
            "signal_trade_date": today.isoformat(),
            "campaign_count": len(results),
            "campaigns": results,
            "selection_result_written": False,
        }

    def prepare_campaigns(self, *, policies, implementation_commit):
        """Register expected work before waiting on quotes, including day-one failures."""
        for policy in policies:
            self.campaigns.ensure_campaign(
                policy, implementation_commit=implementation_commit,
                protocol_ids={role: policy.protocol_id(role, sid, version)
                              for role, sid, version in (
                                  ('baseline', policy.baseline_strategy_id, policy.baseline_strategy_version),
                                  ('candidate', policy.candidate_strategy_id, policy.candidate_strategy_version))},
            )

    def _run_policy(
        self,
        policy: AutomaticObservationPolicy,
        *,
        today: date,
        implementation_commit: str,
        readiness_batch_id: str | None = None,
    ) -> dict[str, Any]:
        protocol_ids = {
            "baseline": policy.protocol_id(
                "baseline",
                policy.baseline_strategy_id,
                policy.baseline_strategy_version,
            ),
            "candidate": policy.protocol_id(
                "candidate",
                policy.candidate_strategy_id,
                policy.candidate_strategy_version,
            ),
        }
        existing = self.campaigns.campaign_state(policy.campaign_id)
        if str(existing.get('status') or '') == 'completed':
            return self._campaign_payload(existing, status='completed')
        if str(existing.get('last_signal_trade_date') or '')[:10] == today.isoformat():
            return self._campaign_payload(existing, status='deduplicated')
        if today >= policy.start_on and not observation_window(today, self.clock()):
            return {'status': 'missed_window', 'campaign_id': policy.campaign_id,
                    'reason': 'outside_observation_window', 'selection_result_written': False}
        campaign = self.campaigns.ensure_campaign(
            policy,
            implementation_commit=implementation_commit,
            protocol_ids=protocol_ids,
        )
        campaign = self.campaigns.refresh_progress(policy.campaign_id)
        if str(campaign.get("status") or "") == "completed":
            return self._campaign_payload(campaign, status="completed")
        if today < policy.start_on:
            return {
                **self._campaign_payload(campaign, status="scheduled"),
                "start_on": policy.start_on.isoformat(),
            }
        if str(campaign.get("last_signal_trade_date") or "")[:10] == today.isoformat():
            return self._campaign_payload(campaign, status="deduplicated")

        materialized = self.materializer.materialize_pair(
            baseline_strategy_id=policy.baseline_strategy_id,
            candidate_strategy_id=policy.candidate_strategy_id,
            max_picks=policy.max_picks,
            readiness_batch_id=readiness_batch_id,
            observation_window=(datetime.combine(today, dt_time(9, 25)),
                                datetime.combine(today, dt_time(9, 29))),
        )
        if not observation_window(today, self.clock()):
            raise RuntimeError('observation deadline crossed; no opening signal recorded')
        if materialized.get("status") != "success":
            raise RuntimeError(
                f"paired materialization failed for {policy.campaign_id}"
            )
        paired_input_hash = str(materialized.get("dual_input_hash") or "")
        runs = dict(materialized.get("runs") or {})
        expected_ids = {
            policy.baseline_strategy_id,
            policy.candidate_strategy_id,
        }
        if set(runs) != expected_ids or not paired_input_hash:
            raise RuntimeError("paired materialization returned incomplete lineage")

        frozen_commit = str(
            (_json_value(campaign.get("metadata_json"), {}) or {}).get(
                "implementation_commit"
            )
            or implementation_commit
        )
        strategy_records = (
            (
                "baseline",
                policy.baseline_strategy_id,
                policy.baseline_strategy_version,
                policy.baseline_immutable_tag,
                False,
            ),
            (
                "candidate",
                policy.candidate_strategy_id,
                policy.candidate_strategy_version,
                policy.candidate_immutable_tag,
                True,
            ),
        )
        records = []
        for role, strategy_id, strategy_version, immutable_tag, allow_shadow in strategy_records:
            snapshot_run = dict(runs[strategy_id] or {})
            snapshot_id = str(snapshot_run.get("snapshot_id") or "")
            if (
                snapshot_run.get("snapshot_status") != "ready"
                or snapshot_run.get("quality_status") != "passed"
                or not snapshot_id
            ):
                raise RuntimeError(
                    f"strategy {strategy_id} did not publish a ready paired snapshot"
                )
            spec = self._protocol_spec(
                policy,
                role=role,
                strategy_id=strategy_id,
                strategy_version=strategy_version,
                immutable_tag=immutable_tag,
                implementation_commit=frozen_commit,
                protocol_id=protocol_ids[role],
            )
            self.forward.ensure_protocol(spec)
            observation_id = policy.observation_id(role, strategy_id, today)
            result = self.strategy_service.published_sentiment_observation_result(
                strategy_id=strategy_id,
                snapshot_id=snapshot_id,
                limit=policy.max_picks,
                run_id=observation_id,
                allow_shadow=allow_shadow,
            )
            result["automatic_observation"] = {
                "campaign_id": policy.campaign_id,
                "observation_source": AUTOMATIC_OBSERVATION_SOURCE,
                "paired_input_hash": paired_input_hash,
                "signal_trade_date": today.isoformat(),
                "execution_time": policy.execution_time,
                "entry_rule": policy.entry_rule,
                "writes_selection_result": False,
                "actual_deployment_commit": implementation_commit,
                "clock_contract": 'opening_window_v2',
            }
            records.append(
                {
                    "observation_id": observation_id,
                    "protocol_id": protocol_ids[role],
                    "campaign_id": policy.campaign_id,
                    "signal_trade_date": today,
                    "source_snapshot_id": snapshot_id,
                    "paired_input_hash": paired_input_hash,
                    "observation_source": AUTOMATIC_OBSERVATION_SOURCE,
                    "request": spec.request,
                    "result": result,
                }
            )

        if not observation_window(today, self.clock()):
            raise RuntimeError('observation deadline crossed before finalization; no opening signal recorded')
        observations = self.forward.finalize_paired_success(records)
        campaign = self.campaigns.refresh_progress(policy.campaign_id)
        return {
            **self._campaign_payload(campaign, status="recorded"),
            "paired_input_hash": paired_input_hash,
            "observations": [
                {
                    "observation_id": row.get("observation_id"),
                    "protocol_id": row.get("protocol_id"),
                    "source_snapshot_id": row.get("source_snapshot_id"),
                    "result_count": int(row.get("result_count") or 0),
                    "status": row.get("status"),
                }
                for row in observations
            ],
        }

    def _protocol_spec(
        self,
        policy: AutomaticObservationPolicy,
        *,
        role: str,
        strategy_id: str,
        strategy_version: str,
        immutable_tag: str,
        implementation_commit: str,
        protocol_id: str,
    ) -> ForwardProtocolSpec:
        meta = self.loader.get_strategy_meta(strategy_id)
        config = self.loader.load_config(strategy_id)
        threshold = float((config.get("selection") or {}).get("score_threshold") or 0)
        request = {
            "strategy_id": strategy_id,
            "strategy_version": strategy_version,
            "instrument_type": "stock",
            "max_picks": policy.max_picks,
            "score_threshold": threshold,
            "save": False,
            "run_source": AUTOMATIC_OBSERVATION_SOURCE,
            "campaign_id": policy.campaign_id,
            "paired_role": role,
            "continuous": policy.target_trade_days == 0,
            "writes_selection_result": False,
        }
        return ForwardProtocolSpec(
            protocol_id=protocol_id,
            strategy_id=strategy_id,
            strategy_version=strategy_version,
            protocol_version="automatic_open_0925_v2",
            execution_time=policy.execution_time,
            timezone=policy.timezone,
            entry_rule=policy.entry_rule,
            horizons=policy.horizons,
            benchmark_codes=policy.benchmark_codes,
            minimum_observation_days=policy.target_trade_days or 30,
            minimum_candidate_count=(policy.target_trade_days or 30) * policy.max_picks,
            immutable_tag=immutable_tag,
            implementation_commit=implementation_commit,
            strategy_config_hash=strategy_config_hash(meta, config),
            ai_policy=(
                "advisory_only_zero_applied_adjustment"
                if role == "candidate"
                else "local_core_snapshot"
            ),
            strategy_snapshot={
                "strategy_meta": meta,
                "strategy_config": config,
                "methodology": {
                    "signal_clock": "opening_window_09_25_to_09_29_asia_shanghai",
                    "latest_decision_exclusive": OBSERVATION_DEADLINE,
                    "entry_rule": policy.entry_rule,
                    "exit_rules": {
                        "1d": "signal_day_close",
                        "3d": "third_trading_day_close_including_entry_day",
                        "5d": "fifth_trading_day_close_including_entry_day",
                        "20d": "twentieth_trading_day_close_including_entry_day",
                    },
                    "sample_policy": (
                        f"retain_exactly_{policy.target_trade_days}_successful_"
                        "paired_trade_days_including_zero_pick_days"
                        if policy.target_trade_days else 'continuous_paired_trade_days_including_zero_pick_days'
                    ),
                    "manual_separation": (
                        "never_write_selection_result_or_manual_14_day_statistics"
                    ),
                },
            },
            request=request,
            started_on=policy.start_on.isoformat(),
            campaign_id=policy.campaign_id,
            observation_source=AUTOMATIC_OBSERVATION_SOURCE,
        )

    @staticmethod
    def _campaign_payload(
        campaign: Mapping[str, Any],
        *,
        status: str,
    ) -> dict[str, Any]:
        return {
            "status": status,
            "campaign_id": campaign.get("campaign_id"),
            "baseline_strategy_id": campaign.get("baseline_strategy_id"),
            "baseline_strategy_version": campaign.get("baseline_strategy_version"),
            "candidate_strategy_id": campaign.get("candidate_strategy_id"),
            "candidate_strategy_version": campaign.get("candidate_strategy_version"),
            "completed_trade_days": int(
                campaign.get("completed_trade_days") or 0
            ),
            "target_trade_days": int(campaign.get("target_trade_days") or 0),
            "campaign_status": campaign.get("status"),
            "last_signal_trade_date": (
                str(campaign.get("last_signal_trade_date"))[:10]
                if campaign.get("last_signal_trade_date")
                else None
            ),
            "selection_result_written": False,
        }
