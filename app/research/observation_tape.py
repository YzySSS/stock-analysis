"""Post-decision evidence only. No data from this module may enter selection.

The only synchronous operation on the snapshot path is registration. Once per
session a durable worker seals one shared, append-only day/code slice for the
union of registered targets, including candidates never displayed or saved.
These are minute-sampled quotes, NOT complete OHLC, fills or a depth feed.
"""
from __future__ import annotations

import gzip
import hashlib
import io
import json
import logging
import zlib
from collections import Counter
from datetime import date, datetime, time, timedelta
from functools import lru_cache

from app.shared.db import mysql_conn, mysql_read_conn
from app.shared.market_clock import SHANGHAI_TZ, to_shanghai_wall_clock
from app.shared.settings import _get_bool_env

logger = logging.getLogger(__name__)
METHOD = "sampled_quote_v1"
SESSIONS = 1 + 8 + 5  # decision day, longest plan, delayed exits; never extrapolate
LOOKBACK_DAYS = 45
MAX_CODES = 400
MAX_DAY_BYTES = 16 * 1024 * 1024
MAX_SLICE_RAW = 1024 * 1024
CHUNK = 20
CLOSE = time(15, 5)
SEAL_AFTER = time(15, 8)  # last moneyflow slot is 15:05; allow its delivery window


def enabled():
    return _get_bool_env("RESEARCH_TAPE_ENABLED", False)


def _raw(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False, default=str).encode()


def _digest(value):
    return hashlib.sha256(_raw(value)).hexdigest()


def _decode(value):
    return json.loads(value) if isinstance(value, (str, bytes)) else value


def register_targets(cursor, *, snapshot_id: str, decision_at: datetime, codes: list[str]):
    """Run *inside* publication. Never infer targets from later saves or prices."""
    if not enabled():
        return
    decision = to_shanghai_wall_clock(decision_at)
    if not time(9, 15) <= decision.time() <= time(15):
        return
    unique = sorted(set(codes))
    if not snapshot_id or any(not c or len(c) > 16 for c in unique):
        raise ValueError("invalid observation tape registration")
    fingerprint = _digest(unique)
    cursor.execute("""
        INSERT INTO research_tape_target
          (snapshot_id,decision_at,registered_at,status,codes_json,codes_sha256)
        VALUES (%s,%s,NOW(6),
                CASE WHEN NOW(6) >= %s THEN 'ineligible_late'
                     WHEN NOW(6) < %s THEN 'invalid_clock' ELSE 'registered' END,%s,%s)
        ON DUPLICATE KEY UPDATE snapshot_id=snapshot_id
    """, (snapshot_id, decision, datetime.combine(decision.date(), CLOSE), decision,
          _raw(unique).decode(), fingerprint))
    cursor.execute("SELECT decision_at,codes_sha256 FROM research_tape_target WHERE snapshot_id=%s",
                   (snapshot_id,))
    row = cursor.fetchone()
    if isinstance(row, dict):
        row = row["decision_at"], row["codes_sha256"]
    if not row or tuple(row) != (decision, fingerprint):
        raise ValueError("observation tape registration conflict")


def _scope(cursor, day):
    """No weekday proxies. Require contiguous calendar evidence, including holidays."""
    start = day - timedelta(days=LOOKBACK_DAYS)
    cursor.execute("""
        SELECT cal_date,is_open FROM etf_rotation_trade_calendar
        WHERE exchange_code='SSE' AND source='tushare.trade_cal' AND cal_date BETWEEN %s AND %s
        ORDER BY cal_date
    """, (start, day))
    calendar = {r["cal_date"]: r["is_open"] for r in cursor.fetchall()}
    cursor.execute("""
        SELECT snapshot_id,decision_at,registered_at,status,codes_json,codes_sha256
        FROM research_tape_target WHERE decision_at >= %s AND decision_at < %s
        ORDER BY decision_at, snapshot_id
    """, (start, day + timedelta(days=1)))
    targets, union, issues = [], set(), Counter()
    if calendar.get(day) not in (0, 1):
        issues["calendar_missing"] += 1
    for row in cursor.fetchall():
        first = row["decision_at"].date()
        if row["status"] != "registered":
            if first == day:
                issues[row["status"]] += 1
            continue
        if calendar.get(day) == 0:
            if first == day:
                issues["closed_decision_date"] += 1
            continue
        flags = [calendar.get(first + timedelta(days=i)) for i in range((day - first).days + 1)]
        if flags.count(1) > SESSIONS:
            continue
        if flags[0] == 0:
            issues["closed_decision_date"] += 1
            continue
        if any(flag not in (0, 1) for flag in flags):
            # Preserve potentially required paths, but never count unverified
            # dates as known sessions or claim complete calendar coverage.
            issues["window_calendar_gap"] += 1
        codes = _decode(row["codes_json"])
        if not isinstance(codes, list) or _digest(codes) != row["codes_sha256"]:
            issues["target_hash_mismatch"] += 1
            continue
        targets.append([row["snapshot_id"], row["codes_sha256"], str(row["decision_at"]),
                        str(row["registered_at"]), flags])
        union.update(codes)
    # Independent denominator: never treat a missing target registration as
    # a successful empty selection. Scope to this day's opted-in publications.
    cursor.execute("""
        SELECT COUNT(*) AS missing FROM sentiment_candidate_snapshot_manifest m
        LEFT JOIN research_tape_target t ON t.snapshot_id=m.snapshot_id
        WHERE m.strategy_id IN ('a_share_sentiment','a_share_sentiment_v05','a_share_sentiment_v06')
          AND m.decision_as_of >= %s AND m.decision_as_of < %s AND m.status='ready'
          AND JSON_CONTAINS(m.metadata_json, '"tape"', '$.research_components')
          AND t.snapshot_id IS NULL
    """, (day, day + timedelta(days=1)))
    missing = int(cursor.fetchone()["missing"])
    if missing:
        issues["registration_missing"] = missing
    return sorted(union), {
        "method": METHOD, "day": str(day), "registrations": len(targets),
        "strict_evaluation": False,
        "target_sha256": _digest(targets), "expected": len(union),
        "open": calendar.get(day), "issues": dict(issues),
    }


def _read_batch(cursor, day, codes):
    """Only local dated tables, no current-snapshot joins and no market-wide scan."""
    result = {c: {"method": METHOD, "day": str(day), "code": c, "quotes": [],
                  "bars": [], "flows": [], "suspensions": [], "executable": None,
                  "limit_status": "unknown"} for c in codes}
    marks = ",".join(["%s"] * len(codes))
    for kind, columns, table, order in (
        ("quotes", "id,quote_minute,quote_time,received_at,batch_id,source,is_stale,"
         "latest_price,bid_price,ask_price,pre_close,volume,amount",
         "stock_realtime_intraday FORCE INDEX (idx_realtime_intraday_code_time)", "quote_minute"),
        ("flows", "id,quote_minute,quote_time,provider_observed_at,received_at,batch_id,"
         "source,source_unit,net_amount,amount", "stock_realtime_moneyflow_intraday", "quote_minute"),
        ("bars", "id,minute_time,open,high,low,close,volume,amount,source,created_at,updated_at",
         "stock_intraday_bar", "minute_time"),
        ("suspensions", "id,suspend_type,suspend_timing,source,source_sync_id,source_updated_at",
         "stock_suspension_daily", "id"),
    ):
        bounds = ""
        params = (day, *codes)
        if kind in ("quotes", "flows"):
            bounds = " AND quote_minute >= %s AND quote_minute < %s"
            params += (day, day + timedelta(days=1))
        else:
            # A retry after the next import must not seal tomorrow's revisions
            # as if present at the original post-close collection cutoff.
            bounds = " AND updated_at < %s"
            params += (datetime.combine(day, CLOSE),)
        cursor.execute(f"SELECT code,{columns} FROM {table} WHERE trade_date=%s "
                       f"AND code IN ({marks}){bounds} ORDER BY code,{order}", params)
        for record in cursor.fetchall():
            result[record["code"]][kind].append(record)
    return result


def _attach_receipts(item, receipts):
    for dataset, field, clock_key in (("quote", "quotes", "quote_time"),
                                      ("moneyflow", "flows", "provider_observed_at")):
        for row in item[field]:
            receipt = receipts[dataset].get(row["batch_id"])
            source = row[clock_key]
            if (receipt and source and row["source"] == receipt["provider"]
                    and row["received_at"] == receipt["received_at"]
                    and (dataset != "moneyflow" or row["quote_time"] == receipt["collected_at"])
                    and receipt["source_min"] <= source <= receipt["source_max"]):
                row["slot_at"] = receipt["slot_at"]
                row["published_at"] = receipt["published_at"]
                row["receipt_finished_at"] = receipt["finished_at"]


@lru_cache(maxsize=16)
def _flow_slots(day):
    from app.data_ingestion.providers.receipts import schedule

    return frozenset(slot for (slot, dataset), active in schedule(day, is_open=True).items()
                     if active and dataset == "moneyflow")


def _reasons(item):
    """Integrity/coverage of sampled quotes, not proof of tradability."""
    day = date.fromisoformat(item["day"])
    gaps, valid = set(), set()
    if not item["quotes"]:
        gaps.add("no_quotes")
    for q in item["quotes"]:
        quote, minute, receipt = q["quote_time"], q["quote_minute"], q["received_at"]
        if (not quote or not minute or not receipt or not q["batch_id"] or not q["source"]
                or not quote.date() == receipt.date() == day or receipt < quote
                or receipt - quote > timedelta(seconds=180) or q["is_stale"] != 0
                or minute != quote.replace(second=0, microsecond=0)):
            gaps.add("quote_lineage")
            continue
        if not (time(9, 30) <= minute.time() < time(11, 30)
                or time(13) <= minute.time() < time(14, 57)
                or minute.time() == time(15)):
            continue
        if not q.get("receipt_finished_at"):
            gaps.add("quote_publication_unverified")
        if any(q[k] is None or q[k] <= 0 for k in ("latest_price", "volume", "amount")):
            gaps.add("quote_fields")
            continue
        if (any(q[k] is None or q[k] <= 0 for k in ("bid_price", "ask_price"))
                or q["bid_price"] > q["ask_price"]):
            gaps.add("unverified_book")
        valid.add(minute)
    # Observe both continuous sessions; a pre-open or lunchtime quote never
    # makes up for a missing minute. Closing auction is separately identifiable.
    expected = {datetime.combine(day, t) + timedelta(minutes=i)
                for t, n in ((time(9, 30), 120), (time(13), 117)) for i in range(n)}
    if not expected.issubset(valid):
        gaps.add("minute_gap")
    if datetime.combine(day, time(15)) not in valid:
        gaps.add("closing_quote_missing")
    if not item["flows"]:
        gaps.add("no_flows")
    covered_slots = set()
    for f in item["flows"]:
        source, received = f["provider_observed_at"], f["received_at"]
        slot = f.get("slot_at")
        if (not source or not received or not f["batch_id"] or not f["source"]
                or not f.get("receipt_finished_at") or not f["quote_time"] or source == f["quote_time"]
                or not source.date() == received.date() == day or received < source
                or received - source > timedelta(seconds=180)):
            gaps.add("flow_clock_unverified")
        elif (slot and slot == f["quote_minute"] == f["quote_time"].replace(second=0, microsecond=0)
              and slot not in covered_slots):
            covered_slots.add(slot)
        else:
            gaps.add("flow_slot_gap")
        if (f["net_amount"] is None or f["amount"] is None or f["amount"] <= 0
                or str(f["source_unit"]).casefold() not in ("元", "人民币元", "yuan", "cny", "rmb")):
            gaps.add("flow_fields")
    expected_slots = _flow_slots(day)
    if not expected_slots or covered_slots != expected_slots:
        gaps.add("flow_slot_gap")
    return sorted(gaps)


def _make_slice(day, code, item, remaining, reason=None):
    if reason:
        return day, code, "incomplete", _raw([reason]).decode(), None, None
    raw = _raw(item)
    if len(raw) > MAX_SLICE_RAW:
        return _make_slice(day, code, None, 0, "byte_quota")
    reasons = _reasons(item)
    compressed = gzip.compress(raw, compresslevel=1, mtime=0)
    if len(compressed) > remaining:
        return _make_slice(day, code, None, 0, "byte_quota")
    return (day, code, "incomplete" if reasons else "sealed", _raw(reasons).decode(),
            compressed, hashlib.sha256(raw).hexdigest())


def decode_slice(row):
    """Read without looking up the original (possibly already retired) minute table."""
    with gzip.GzipFile(fileobj=io.BytesIO(row["payload_gzip"])) as stream:
        raw = stream.read(MAX_SLICE_RAW + 1)
    if len(raw) > MAX_SLICE_RAW or hashlib.sha256(raw).hexdigest() != row["payload_sha256"]:
        raise ValueError("observation tape checksum mismatch")
    obj = json.loads(raw)
    if (obj["code"], obj["day"], obj["method"]) != (row["code"], str(row["trade_date"]), METHOD):
        raise ValueError("observation tape membership mismatch")
    return obj


def _manifest(cursor, day):
    cursor.execute("SELECT status,summary_json,summary_sha256 FROM research_tape_day WHERE trade_date=%s",
                   (day,))
    row = cursor.fetchone()
    if not row:
        return None
    summary = _decode(row["summary_json"])
    if (_digest(summary) != row["summary_sha256"] or summary["day"] != str(day)
            or summary["status"] != row["status"] or summary["method"] != METHOD):
        raise ValueError("invalid tape manifest")
    return summary


def _insert(cursor, day, codes, scope, *, gap=None, owns_job=None):
    """One transaction for all slices and the manifest. Never overwrite a prior seal."""
    used, reasons, identities = 0, Counter(), []
    if codes and gap is None:
        from app.data_ingestion.providers.receipts import batch_verified_publications

        receipts = {d: batch_verified_publications(cursor, dataset=d, day=day)
                    for d in ("quote", "moneyflow")}
    for i in range(0, len(codes), CHUNK):
        if owns_job and not owns_job():
            raise RuntimeError("tape worker ownership lost")
        batch = codes[i:i+CHUNK]
        allowed = [] if gap else codes[i:min(i + CHUNK, MAX_CODES)]
        data = _read_batch(cursor, day, allowed) if allowed else {}
        values = []
        for code in batch:
            reason = gap or ("code_quota" if code not in data else None)
            if not reason:
                _attach_receipts(data[code], receipts)
            record = _make_slice(day, code, data.get(code), MAX_DAY_BYTES - used, reason)
            _, _, status, issues, payload, digest = record
            used += len(payload or b"")
            reasons.update(_decode(issues))
            identities.append([code, status, _decode(issues), digest])
            values.append((*record[:4], payload.hex() if payload else None, digest))
        cursor.executemany("""
            INSERT INTO research_tape_slice
            (trade_date,code,status,reasons_json,payload_gzip,payload_sha256)
            VALUES (%s,%s,%s,%s,UNHEX(%s),%s)
        """, values)
    if owns_job and not owns_job():
        raise RuntimeError("tape worker ownership lost")
    incomplete = sum(status != "sealed" for _, status, _, _ in identities)
    summary = {
        **scope, "status": "incomplete" if incomplete or scope["issues"] else (
            "sealed" if codes else "no_targets"),
        "incomplete": incomplete, "reasons": dict(reasons), "bytes": used,
        "captured": sum(bool(digest) for _, _, _, digest in identities),
        "slices_sha256": _digest(identities),
    }
    cursor.execute("""
        INSERT INTO research_tape_day (trade_date,status,summary_json,summary_sha256)
        VALUES (%s,%s,%s,%s)
    """, (day, summary["status"], _raw(summary).decode(), _digest(summary)))
    return summary


def _verify(cursor, day, codes, summary):
    cursor.execute("SELECT COUNT(*) AS n FROM research_tape_slice WHERE trade_date=%s", (day,))
    if cursor.fetchone()["n"] != len(codes):
        raise ValueError("unexpected tape slice count")
    identities = []
    for i in range(0, len(codes), CHUNK):
        part = codes[i:i+CHUNK]
        marks = ",".join(["%s"] * len(part))
        cursor.execute(f"SELECT * FROM research_tape_slice WHERE trade_date=%s "
                       f"AND code IN ({marks}) ORDER BY code", (day, *part))
        for row in cursor.fetchall():
            if row["payload_sha256"] is not None:
                decode_slice(row)
            elif row["status"] != "incomplete" or row["payload_gzip"] is not None:
                raise ValueError("invalid observation tape gap")
            identities.append([row["code"], row["status"], _decode(row["reasons_json"]),
                               row["payload_sha256"]])
    if [x[0] for x in identities] != codes or _digest(identities) != summary["slices_sha256"]:
        raise ValueError("observation tape slice manifest mismatch")


def audit_day(day):
    """Reconcile from registrations, not just successful workers. No writes."""
    with mysql_read_conn() as conn, conn.cursor() as cursor:
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        codes, scope = _scope(cursor, day)
        try:
            summary = _manifest(cursor, day)
            if summary is None:
                return {**scope, "status": "unsealed", "missing": len(codes)}
            if any(summary.get(k) != v for k, v in scope.items()):
                return {**scope, "status": "incomplete", "reason": "registration_or_calendar_drift"}
            _verify(cursor, day, codes, summary)
        except (ValueError, KeyError, TypeError, OSError, EOFError, zlib.error):
            return {**scope, "status": "incomplete", "reason": "integrity_error"}
    return {**summary, "integrity_verified": True}


def _after_close(day):
    if type(day) is not date or datetime.now(SHANGHAI_TZ).replace(tzinfo=None) < datetime.combine(day, SEAL_AFTER):
        raise ValueError("observation tape cannot seal before 15:08 Shanghai")


def enqueue_day(day):
    if not enabled():
        return {"status": "disabled"}
    _after_close(day)
    from app.jobs.durable_tasks import DurableTaskRepository, OBSERVATION_TAPE_JOB, build_task_spec

    return DurableTaskRepository().enqueue_spec(build_task_spec(
        OBSERVATION_TAPE_JOB, {"method": METHOD, "trade_date": day.isoformat()},
        related_entity_id=str(day), idempotency_value=f"{METHOD}:{day}",
    ))


def execute_tape(payload, *, owns_job):
    if not enabled():
        raise RuntimeError("observation tape disabled")
    if set(payload) != {"method", "trade_date"} or payload["method"] != METHOD:
        raise ValueError("invalid tape task")
    day = date.fromisoformat(payload["trade_date"])
    _after_close(day)
    with mysql_conn() as conn, conn.cursor() as cursor:
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        summary = _manifest(cursor, day)
        replay = summary is not None
        if summary is None:
            codes, scope = _scope(cursor, day)
            summary = _insert(cursor, day, codes, scope, owns_job=owns_job)
    if replay:
        summary = audit_day(day)
    # Alert after committing any missing-data/quota receipts. A recovered task
    # revalidates the old seal, never fills holes using changed source history.
    if summary["status"] == "incomplete":
        logger.warning("incomplete observation tape: %s", summary)
        raise RuntimeError(f"incomplete observation tape {day}; audit the daily manifest")
    return summary


def retention_check(day, *, grace):
    """Verify bounded day slices, never full-market raw history, before expiry."""
    if not enabled():
        return None
    with mysql_conn() as conn, conn.cursor() as cursor:
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        codes, scope = _scope(cursor, day)
        try:
            summary = _manifest(cursor, day)
            if summary is not None:
                if any(summary.get(k) != v for k, v in scope.items()):
                    raise ValueError("registration or calendar drift before expiry")
                _verify(cursor, day, codes, summary)
        except (ValueError, KeyError, TypeError, OSError, EOFError, zlib.error):
            if grace:
                return {"status": "pending", "reason": "integrity_error", "expected": len(codes)}
            summary = {"status": "incomplete", "reason": "integrity_error"}
        if summary is None:
            if not codes and not scope["issues"]:
                return None
            if grace:
                return {"status": "pending", "expected": len(codes)}
            summary = _insert(cursor, day, codes, scope, gap="retention_deadline")
    if summary["status"] == "incomplete":
        logger.warning("raw expiry with research gaps for %s: %s", day, summary)
        return summary
    return None
