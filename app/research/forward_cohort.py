"""Intraday v2 engineering cohort. No evaluation, broker actions or strategy calls.

The scheduled slot is a cutoff, not a replacement for the native decision time.
Only already published results may be sampled; later materializations never repair
an earlier missing receipt. Manual refreshes form an entirely separate population.
"""
from __future__ import annotations

import hashlib
import json
import logging
from collections import Counter
from datetime import date, datetime, time, timedelta
from pathlib import Path

from app.research.visibility import database_time, enabled, epoch_name
from app.shared.db import mysql_conn, mysql_read_conn
from app.shared.market_clock import to_shanghai_wall_clock
from app.shared.research_identity import implementation_identity
from app.shared.settings import _get_bool_env
from app.shared.strategy_loader import StrategyLoader
from app.stock_selection.sentiment_snapshot import (
    SentimentCandidateSnapshotRepository, SnapshotIntegrityError, _sha256,
)

logger = logging.getLogger(__name__)
ROOT = Path(__file__).resolve().parents[2]
SPEC = ROOT / "app/stock_selection/specs/sentiment_shadow_forward_v2.json"
SPEC_SHA256 = "ab6ac2d9f600f2698e6a6d03ed95a57f78979b16ad89398dbab6edcc4e7984bf"
V05 = "a_share_sentiment_v05"
PAIR = ("a_share_sentiment", V05)


def load_protocol() -> dict:
    raw = SPEC.read_bytes()
    if hashlib.sha256(raw).hexdigest() != SPEC_SHA256:
        raise RuntimeError("v2 protocol changed: use a new protocol and cohort")
    return json.loads(raw)


def runtime_identity() -> dict:
    """Bind versions, code, installed dependencies and non-secret collection switches."""
    from app.data_ingestion.providers.receipts import DATASETS, routing_hash

    spec = load_protocol()
    loader = StrategyLoader()
    configs = {}
    for arm, version in spec["inputs"]["arms"].items():
        if loader.get_strategy_meta(arm)["version"] != version:
            raise RuntimeError("strategy version drift")
        configs[arm] = _sha256(loader.load_config(arm))
    identity = {
        **implementation_identity(), "protocol_sha256": SPEC_SHA256, "configs": configs,
        "routes": {dataset: routing_hash(dataset) for dataset in DATASETS},
        "flags": {flag: _get_bool_env(flag, flag == "SENTIMENT_PAIR_SHARED_INPUTS")
                  for flag in ("SENTIMENT_PAIR_SHARED_INPUTS", "RESEARCH_PROJECTION_ENABLED",
                               "RESEARCH_PROVIDER_RECEIPTS_ENABLED", "RESEARCH_TAPE_ENABLED")},
    }
    return {**identity, "digest": _sha256(identity)}


def cohort_state(cursor, epoch: str, at: datetime, identity: dict) -> str | None:
    cursor.execute("SELECT * FROM research_forward_cohort WHERE epoch=%s", (epoch,))
    row = cursor.fetchone()
    if not row:
        return "not_registered"
    if row["protocol_sha256"] != SPEC_SHA256 or row["identity_sha256"] != identity["digest"]:
        return "identity_drift"
    if row["registered_at"].date() >= row["start_on"]:
        return "late_registration"
    if row["start_on"] > at.date() or row["registered_at"] >= at:
        return "before_start"
    return None


def register(start_on: date, *, apply: bool = False) -> dict:
    """Registration is separate from activation. Replays never mutate existing rows."""
    epoch, identity = epoch_name(), runtime_identity()
    with (mysql_conn if apply else mysql_read_conn)() as conn, conn.cursor() as cursor:
        now = database_time(cursor)
        cursor.execute("SELECT * FROM research_forward_cohort WHERE epoch=%s", (epoch,))
        existing = cursor.fetchone()
        if existing:
            if (existing["start_on"] != start_on or existing["identity_sha256"] != identity["digest"]
                    or existing["protocol_sha256"] != SPEC_SHA256):
                raise ValueError("immutable registration conflict: use a new epoch")
            state = "already_registered"
        elif start_on <= now.date():
            raise ValueError("must register before the first Shanghai calendar day")
        elif not apply:
            state = "would_register"
        else:
            cursor.execute("""
                INSERT INTO research_forward_cohort
                    (epoch, start_on, registered_at, protocol_sha256, identity_sha256, identity_json)
                VALUES (%s,%s,%s,%s,%s,%s)
            """, (epoch, start_on, now, SPEC_SHA256, identity["digest"], json.dumps(identity)))
            state = "registered"
    return {"state": state, "epoch": epoch, "start_on": start_on, "identity": identity,
            "enabled": enabled(), "strict_evaluation": False}


def calendar_state(cursor, day: date) -> str:
    from app.jobs.readiness import INDEPENDENT_CALENDAR_RECENT_DAYS as days

    cursor.execute("""
        SELECT COUNT(DISTINCT cal_date) AS n, MAX(IF(cal_date=%s,is_open,NULL)) AS is_open
        FROM etf_rotation_trade_calendar
        WHERE exchange_code='SSE' AND source='tushare.trade_cal'
          AND is_open IN (0,1) AND cal_date BETWEEN %s AND %s
    """, (day, day - timedelta(days=days - 1), day))
    row = cursor.fetchone() or {}
    if row.get("n") != days or row.get("is_open") not in (0, 1):
        return "calendar_missing"
    if row["is_open"]:
        return "open"
    return "weekend" if day.weekday() >= 5 else "holiday"


def _stamp(value) -> datetime:
    if isinstance(value, datetime):
        return to_shanghai_wall_clock(value)
    return to_shanghai_wall_clock(datetime.fromisoformat(str(value)))


def _inputs(manifest: dict, cutoff: datetime, spec: dict, evidence: dict) -> str | None:
    """Verify the exact input view and keep its immutable source timestamps."""
    meta = manifest["metadata_json"]
    audit = meta["input_audit"]
    decision = manifest["decision_as_of"]
    if (audit.get("passed") is not True or audit.get("quality_errors") or audit["clock_mode"] != "intraday"
            or manifest["freshness_status"] != "fresh" or meta["decision_clock_mode"] != "intraday"
            or audit["strategy_id"] != manifest["strategy_id"]
            or audit["strategy_version"] != manifest["strategy_version"]
            or not spec["minimum_intersection_coverage"] <= float(audit["coverage_ratio"]) <= 1
            or not spec["minimum_intersection_coverage"] <= float(manifest["coverage_ratio"]) <= 1):
        return "input_quality_gap"
    rows = audit["datasets"]
    if (not rows or not all(d["manifest_id"] and d["batch_id"] and d["provider"] for d in rows)
            or [d["manifest_id"] for d in rows] != manifest["source_manifest_ids_json"]
            or _sha256(sorted(d["batch_id"] for d in rows)) != manifest["source_batch_set_hash"]):
        return "batch_mismatch"
    sources = {d["dataset_name"]: d for d in rows}
    required = {"stock_basic", "daily_kline", "factor_input_daily", "stock_technical_feature_daily",
                "sector_opinion_daily", "stock_realtime_snapshot", "sentiment_selection_input"}
    if manifest["strategy_id"] != "a_share_sentiment":
        required.update(("stock_moneyflow_daily", "stock_chip_daily"))
    if not required <= {name for name, d in sources.items() if d.get("required") is True}:
        return "required_source_missing"
    view = sources["sentiment_selection_input"]
    if (len(rows) != len(sources) or len(rows) != len(set(manifest["source_manifest_ids_json"]))
            or rows[-1] is not view
            or not view.get("payload_hash") or not view.get("required")
            or view["batch_id"] != meta["input_read_view_batch_id"]
            or view["payload_hash"] != meta["input_read_view_hash"]
            or view["metadata"]["parent_manifest_ids"] != [
                d["manifest_id"] for d in rows if d is not view]):
        return "read_view_mismatch"
    evidence.update(
        input_set_id=view["batch_id"], input_view_hash=view["payload_hash"],
        source_batch_set_hash=manifest["source_batch_set_hash"],
        sources=[{key: d.get(key) for key in ("dataset_name", "manifest_id", "provider", "batch_id",
                                               "source_time", "received_at", "payload_hash")} for d in rows],
    )
    for source in rows:
        for clock in ("source_time", "received_at"):
            value = source.get(clock)
            if source["required"] and not value:
                return "source_clock_missing"
            if value and _stamp(value) > decision:
                return "future_source"
    quote = sources["stock_realtime_snapshot"]
    oldest = _stamp(quote["metadata"]["source_time_min"])
    if not (oldest <= _stamp(quote["source_time"]) <= _stamp(quote["received_at"]) <= decision):
        return "quote_clock_gap"
    if (cutoff - oldest).total_seconds() > spec["maximum_quote_age_seconds"]:
        return "quote_expired"
    evidence["quote_batch"] = quote["metadata"]["provider_batch_ids"]
    flow = sources.get("stock_realtime_moneyflow_snapshot") or {}
    flow_meta = flow.get("metadata") or {}
    evidence["moneyflow_batch"] = flow_meta.get("provider_batch_ids")
    evidence["quote_source_min"] = str(oldest)
    evidence["moneyflow_source_min"] = flow_meta.get("source_time_min")
    evidence["moneyflow_source_verified"] = flow_meta.get("provider_time_verified") is True
    if not isinstance(evidence["quote_batch"], str) or not evidence["quote_batch"] or "," in evidence["quote_batch"]:
        return "quote_batch_missing"
    return None


def _load_native(cursor, epoch, arm, cutoff, manual):
    params = [epoch, arm]
    if manual:
        clause = "v.manual_run_id=%s AND v.snapshot_id=%s"
        params.extend(manual)
    else:
        # Do not select by previous complete daily trade_date. Use the precise
        # post-commit receipt and the scheduled trigger, not an arbitrary rerun.
        clause = """v.manual_run_id IS NULL AND v.decision_at BETWEEN %s AND %s
                    AND v.visible_at<=%s AND LEFT(m.metadata_json->>'$.research_trigger',10)='scheduled:'"""
        params.extend([datetime.combine(cutoff.date(), time(9, 30) if cutoff.hour < 12 else time(13)),
                       cutoff, cutoff])
    cursor.execute(f"""
        SELECT m.*, v.decision_at AS original_decision, v.published_at AS original_publication,
               v.visible_at, v.identity_sha256, v.strategy_version AS observed_version,
               (SELECT COUNT(*) FROM sentiment_candidate_snapshot c
                WHERE c.snapshot_id=v.snapshot_id) AS actual_candidates
        FROM research_snapshot_visibility v
        INNER JOIN sentiment_candidate_snapshot_manifest m ON m.snapshot_id=v.snapshot_id
        WHERE v.epoch=%s AND v.strategy_id=%s AND {clause}
        ORDER BY v.decision_at DESC, v.published_at DESC, v.snapshot_id DESC LIMIT 1
    """, tuple(params))
    return cursor.fetchone()


def _projected(cursor, manifest, version, evidence):
    from app.stock_selection.projection_store import load_projection

    row = load_projection(cursor, manifest)
    if row["projection_status"] != "complete" or row["projection_version"] != version:
        return False
    evidence.update(projection_hash=row["projection_hash"], projected_count=row["projected_count"])
    # Freeze aggregate denominators at capture. The daily gap report must not
    # need today's "latest" snapshot or disclose symbols and evidence text.
    evidence["projection_summary"] = row["filter_summary"]
    return True


def _verify_receipts(cursor, decision, evidence):
    from app.data_ingestion.providers.receipts import verified_publication

    for dataset in ("quote", "moneyflow"):
        batch = evidence[dataset + "_batch"]
        has_clock = dataset == "quote" or evidence["moneyflow_source_verified"]
        evidence[dataset + "_receipt_verified"] = bool(
            has_clock and isinstance(batch, str) and batch and "," not in batch
            and verified_publication(cursor, dataset=dataset, batch_id=batch, decision_at=decision)
        )


def _sample(cursor, epoch, arm, clock, observed, spec, identity, record, manual):
    raw = _load_native(cursor, epoch, arm, clock, manual)
    if not raw:
        return "no_visible_snapshot"
    record["snapshot_id"] = raw["snapshot_id"]
    evidence = record["evidence"]
    m = SentimentCandidateSnapshotRepository._decode_manifest(raw)
    meta = m["metadata_json"]
    decision, published, visible = m["decision_as_of"], m["published_at"], m["visible_at"]
    cutoff = decision if manual else clock
    if (not meta.get("clock_v1") or m["original_decision"] != decision or m["original_publication"] != published
            or decision.date() != clock.date() or not decision <= published <= visible <= clock):
        return "clock_mismatch"
    if (m["identity_sha256"] != identity["digest"] or m["strategy_id"] != arm
            or m["strategy_version"] != record["strategy_version"] or m["observed_version"] != m["strategy_version"]
            or m["strategy_config_hash"] != identity["configs"][arm] or not m["implementation_hash"]):
        return "snapshot_identity_mismatch"
    if (m["status"] != "ready" or m["quality_status"] != "passed"
            or m["actual_candidates"] != m["candidate_count"]):
        return "incomplete_snapshot"
    if not (time(9, 30) <= decision.time() < time(11, 30) or time(13) <= decision.time() < time(14, 57)):
        return "outside_session"
    if manual:
        if meta.get("research_trigger") != "manual":
            return "trigger_mismatch"
    elif arm in PAIR:
        preparation = cutoff - timedelta(minutes=1)
        if (decision < preparation or meta.get("research_trigger") != preparation.strftime("scheduled:%H:%M")
                or not meta.get("paired_input_hash")):
            return "preparation_missing"
    elif not str(meta.get("research_trigger")).startswith("scheduled:"):
        return "trigger_mismatch"
    expiry = min(
        decision + timedelta(seconds=spec["windows"]["maximum_validity_seconds_from_original_decision"]),
        datetime.combine(decision.date(), time(11, 30) if decision.hour < 12 else time(14, 57)),
    )
    record.update(decision_at=decision, published_at=published, snapshot_visible_at=visible,
                  first_visible_at=observed if manual else visible, expires_at=expiry)
    evidence.update(trigger=meta["research_trigger"], output_hash=meta["output_hash"],
                    paired_input_hash=meta.get("paired_input_hash"), candidate_count=m["candidate_count"],
                    config_hash=m["strategy_config_hash"], implementation_hash=m["implementation_hash"])
    issue = _inputs(m, cutoff, spec["inputs"], evidence)
    if observed >= expiry:
        return "expired"
    if issue:
        return issue
    if arm == V05 and not _projected(cursor, m, spec["inputs"]["projection"], evidence):
        return "projection_incomplete"
    _verify_receipts(cursor, decision, evidence)
    return "captured" if m["candidate_count"] else "captured_empty"


def _capture(cursor, *, epoch, observed, scheduled, slot_key, identity, spec, arms, manual=None):
    clock = scheduled or observed
    day = clock.date()
    issue = cohort_state(cursor, epoch, clock, identity)
    calendar = calendar_state(cursor, day)
    if not issue and calendar != "open":
        issue = calendar
    if scheduled and observed >= scheduled + timedelta(seconds=spec["sampling_window_seconds"]):
        issue = issue or "missed_window"
    records = []
    for arm in arms:
        record = {
            "epoch": epoch, "observation_day": day, "slot_key": slot_key, "strategy_id": arm,
            "strategy_version": spec["inputs"]["arms"][arm],
            "scheduled_at": scheduled, "observed_at": observed, "run_id": manual[0] if manual else None,
            "snapshot_id": manual[1] if manual else None,
            "evidence": {"identity_sha256": identity["digest"], "protocol_sha256": SPEC_SHA256,
                         "calendar": calendar, "strict_evaluation": False,
                         "group": "manual" if manual else "fixed_asof"},
        }
        try:
            record["state"] = issue or _sample(cursor, epoch, arm, clock, observed, spec, identity, record, manual)
        except (KeyError, AttributeError, TypeError, ValueError, OverflowError, SnapshotIntegrityError):
            record["state"] = "invalid_snapshot_evidence"
        records.append(record)
    if not manual:
        a, b = [next(r for r in records if r["strategy_id"] == arm) for arm in PAIR]
        paired = bool(a["state"].startswith("captured") and b["state"].startswith("captured")
                      and a["decision_at"] == b["decision_at"]
                      and a["evidence"]["paired_input_hash"] == b["evidence"]["paired_input_hash"]
                      and a["evidence"]["quote_batch"] == b["evidence"]["quote_batch"]
                      and a["evidence"]["sources"][:-1] == b["evidence"]["sources"][:-1])
        for r in (a, b):
            r["evidence"]["same_native_pair"] = paired
            if r["state"].startswith("captured") and not paired:
                r["state"] = "pair_incomplete"
    return records


def _persist(cursor, record):
    keys = ("epoch", "observation_day", "slot_key", "strategy_id", "strategy_version", "scheduled_at",
            "observed_at", "run_id", "snapshot_id", "decision_at", "published_at", "snapshot_visible_at",
            "first_visible_at", "expires_at", "state")
    cursor.execute(f"""
        INSERT INTO research_forward_observation ({','.join(keys)},evidence_json)
        VALUES ({','.join(['%s'] * (len(keys) + 1))})
        ON DUPLICATE KEY UPDATE state=state
    """, tuple(record.get(k) for k in keys) + (json.dumps(record["evidence"], default=str),))
    cursor.execute("""
        SELECT state FROM research_forward_observation
        WHERE epoch=%s AND observation_day=%s AND slot_key=%s AND strategy_id=%s FOR UPDATE
    """, tuple(record[k] for k in keys[:4]))
    return cursor.fetchone()["state"]


def observe_slot(slot: str, *, apply: bool = False) -> dict:
    if not enabled():
        return {"state": "disabled"}
    epoch, spec = epoch_name(), load_protocol()
    if slot not in spec["fixed_slots"]:
        raise ValueError("unknown fixed research slot")
    identity = runtime_identity()
    with (mysql_conn if apply else mysql_read_conn)() as conn, conn.cursor() as cursor:
        now = database_time(cursor)
        scheduled = datetime.combine(now.date(), time.fromisoformat(slot))
        if now < scheduled:
            return {"state": "not_due", "scheduled_at": scheduled}
        records = _capture(cursor, epoch=epoch, observed=now, scheduled=scheduled,
                           slot_key=slot, identity=identity, spec=spec, arms=spec["inputs"]["arms"])
        if apply:
            finished = database_time(cursor)
            for r in records:
                if (finished >= scheduled + timedelta(seconds=spec["sampling_window_seconds"])
                        and r["state"].startswith("captured")):
                    r["state"] = "missed_window"
                r["evidence"]["computed_at"] = str(finished)
                r["state"] = _persist(cursor, r)
    counts = dict(Counter(r["state"] for r in records))
    return {"epoch": epoch, "scheduled_at": scheduled, "applied": apply,
            "state": "observed" if all(s.startswith("captured") for s in counts) else "gaps",
            "counts": counts, "arms": {r["strategy_id"]: r["state"] for r in records},
            "strict_evaluation": False}


def record_manual_observation(run_id: str, snapshot_id: str) -> None:
    """Invoked by the owning worker after success was committed, never on cached reads."""
    try:
        if not enabled():
            return
        epoch, spec = epoch_name(), load_protocol()
        with mysql_conn() as conn, conn.cursor() as cursor:
            cursor.execute("""
                SELECT strategy_id, request_json->>'$.strategy_version' AS strategy_version
                FROM selection_run WHERE run_id=%s AND status='success'
                  AND JSON_EXTRACT(request_json,'$.refresh_snapshot')=TRUE
                  AND request_json->>'$.input_snapshot_id'=%s
                  AND result_json->>'$.input_snapshot_id'=%s AND result_json->>'$.run_id'=%s
            """, (run_id, snapshot_id, snapshot_id, run_id))
            run = cursor.fetchone()
            if (not run or run["strategy_id"] not in spec["inputs"]["arms"]
                    or spec["inputs"]["arms"][run["strategy_id"]] != run["strategy_version"]):
                raise ValueError("manual observation ownership or version mismatch")
            now = database_time(cursor)
            records = _capture(cursor, epoch=epoch, observed=now, scheduled=None, slot_key="manual:" + run_id,
                               identity=runtime_identity(), spec=spec, arms=[run["strategy_id"]],
                               manual=(run_id, snapshot_id))
            _persist(cursor, records[0])
    except Exception as exc:
        logger.error("manual observation unavailable (%s)", type(exc).__name__)


def audit(day: date) -> dict:
    """Independent read-only denominator: the scheduler cannot hide a missed slot."""
    epoch, spec = epoch_name(), load_protocol()
    with mysql_read_conn() as conn, conn.cursor() as cursor:
        now = database_time(cursor)
        calendar = calendar_state(cursor, day)
        cursor.execute("SELECT * FROM research_forward_cohort WHERE epoch=%s", (epoch,))
        registration = cursor.fetchone()
        cursor.execute("""
            SELECT slot_key,strategy_id,state,scheduled_at,observed_at,decision_at,published_at,snapshot_visible_at,
                   first_visible_at,expires_at,run_id,evidence_json
            FROM research_forward_observation WHERE epoch=%s AND observation_day=%s
        """, (epoch, day))
        records = cursor.fetchall()
        # Submitted and completed are different denominators, especially when
        # workers recover after a crash. Never backfill missing observations.
        cursor.execute("""
            SELECT status,COUNT(*) AS n FROM selection_run
            WHERE created_at>=%s AND created_at<%s
              AND JSON_EXTRACT(request_json,'$.refresh_snapshot')=TRUE
              AND strategy_id IN ('a_share_sentiment','a_share_sentiment_v05','a_share_sentiment_v06')
            GROUP BY status
        """, (day, day + timedelta(days=1)))
        submitted = {r["status"]: r["n"] for r in cursor.fetchall()}
        cursor.execute("""
            SELECT COUNT(*) AS n, COUNT(o.run_id) AS matched FROM selection_run s
            LEFT JOIN research_forward_observation o ON o.run_id=s.run_id AND o.epoch=%s
            WHERE s.finished_at>=%s AND s.finished_at<%s AND s.status='success'
              AND JSON_EXTRACT(s.request_json,'$.refresh_snapshot')=TRUE
              AND s.strategy_id IN ('a_share_sentiment','a_share_sentiment_v05','a_share_sentiment_v06')
        """, (epoch, day, day + timedelta(days=1)))
        completed = cursor.fetchone()
    fixed = {(r["slot_key"], r["strategy_id"]): r for r in records if r["run_id"] is None}
    manual = Counter(r["state"] for r in records if r["run_id"] is not None)
    slots = []
    for slot in spec["fixed_slots"]:
        scheduled = datetime.combine(day, time.fromisoformat(slot))
        for arm in spec["inputs"]["arms"]:
            row = fixed.get((slot, arm))
            if registration and registration["start_on"] > day:
                state = "before_start"
            elif calendar != "open":
                state = calendar
            elif scheduled > now:
                state = "not_due"
            elif not registration:
                state = "not_registered"
            else:
                state = "not_started"
            if row:
                state = row["state"]
            sample = {"slot": slot, "arm": arm, "state": state, "recorded": bool(row)}
            if row:
                evidence = json.loads(row["evidence_json"])
                sample.update({k: row[k] for k in ("observed_at", "decision_at", "published_at", "snapshot_visible_at",
                                                    "first_visible_at", "expires_at")})
                sample.update({k: evidence.get(k) for k in ("quote_receipt_verified",
                                                            "moneyflow_receipt_verified", "same_native_pair",
                                                            "computed_at", "projection_summary")})
            slots.append(sample)
    due = [r for r in slots if r["state"] not in ("not_due", "before_start", "holiday", "weekend")]
    return {"epoch": epoch, "day": day, "calendar": calendar, "registered": bool(registration),
            "identity_sha256": registration["identity_sha256"] if registration else None,
            "protocol_sha256": SPEC_SHA256, "strict_evaluation": False, "fixed": slots,
            "fixed_due_arms": len(due), "fixed_recorded_arms": sum(r["recorded"] for r in due),
            "fixed_unaccounted_arms": sum(not r["recorded"] for r in due),
            "fixed_counts": dict(Counter(r["state"] for r in slots)),
            "manual_submitted_all_epochs_by_status": submitted,
            "manual_refresh_successes_all_epochs": completed["n"],
            "manual_successes_unmatched_in_epoch": completed["n"] - completed["matched"],
            "manual_this_epoch": dict(manual)}
