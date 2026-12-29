"""Opt-in, append-only collector receipts. Never a publication or retry authority.

Times are naive Asia/Shanghai in MySQL. The cron wrapper samples the slot
*before* starting Python; a manual run cannot repair a missed slot. A provider
attempt is one whole-feed read, not one page. Transport counters stay separate.
"""
from __future__ import annotations

import json
import logging
import os
import re
from datetime import date, datetime, time, timedelta

from app.shared.db import mysql_conn, mysql_read_conn
from app.shared.market_clock import SHANGHAI_TZ, to_shanghai_wall_clock
from app.shared.task_log import TASK_RUN_METADATA_MARKER, _serialize_metadata
from .adapters.local import FLOW, SPOT
from .contracts import fingerprint
from .publication import CommitUnconfirmed, CoverageError


VERSION = "collector_cron_v1"
DATASETS = ("quote", "moneyflow", "news")
LOG = logging.getLogger(__name__)


def enabled():
    return os.getenv("RESEARCH_PROVIDER_RECEIPTS_ENABLED", "").strip().lower() in {"1", "true", "yes", "on"}


def now():
    return datetime.now(SHANGHAI_TZ).replace(tzinfo=None)


def routing_hash(dataset):
    """Do not persist credentials, feed filenames or vendor URLs."""
    if dataset == "news":
        from app.data_ingestion.newsnow_client import DEFAULT_NEWSNOW_BASE_URL, DEFAULT_NEWSNOW_SOURCES
        base_url = (os.getenv("NEWSNOW_BASE_URL") or DEFAULT_NEWSNOW_BASE_URL).rstrip("/")
        return fingerprint([DEFAULT_NEWSNOW_SOURCES, base_url])
    prefix = "REALTIME_QUOTE_FALLBACK" if dataset == "quote" else "REALTIME_MONEYFLOW"
    return fingerprint([
        os.getenv("PROVIDER_ROUTING_" + dataset.upper(), os.getenv("PROVIDER_ROUTING", "legacy")),
        os.getenv(prefix + "_PROVIDER", "").strip(), os.getenv(prefix + "_FILE", "").strip(),
        os.getenv("REALTIME_PAGE_RETRY_ENABLED", "false"),
    ])


def schedule(day: date, is_open: bool):
    """Freeze every cron trigger, not only tasks that eventually log success.

    The existing collectors' inclusive upper bound is HH:MM:00.000000.
    A cron invocation on that minute runs after the bound and is off-session.
    """
    if day.weekday() >= 5:
        return {}
    result = {}
    for minute in range(9 * 60, 16 * 60):
        t = time(*divmod(minute, 60))
        stamp = datetime.combine(day, t)
        result[stamp, "quote"] = is_open and (
            time(9, 15) <= t < time(11, 30) or time(13) <= t < time(15, 5))
        if minute % 5 == 0 or t in {time(10, 58), time(13, 28), time(14, 28)}:
            result[stamp, "moneyflow"] = is_open and (
                time(9, 25) <= t < time(11, 30) or time(13) <= t < time(15, 8))
        if minute % 15 == 0:
            result[stamp, "news"] = is_open
    return result


def schedule_hash(slots):
    return fingerprint([VERSION, [[t.isoformat(), d, bool(v)] for (t, d), v in sorted(slots.items())]])


def calendar_open(cursor, day):
    cursor.execute("""
        SELECT is_open FROM etf_rotation_trade_calendar
        WHERE exchange_code='SSE' AND source='tushare.trade_cal' AND cal_date=%s
    """, (day,))
    rows = cursor.fetchall()
    if len(rows) != 1 or rows[0]["is_open"] not in (0, 1):
        raise ValueError("missing_or_ambiguous_calendar")
    return bool(rows[0]["is_open"])


def read_plan(cursor, day):
    cursor.execute("""
        SELECT * FROM provider_schedule_slot WHERE slot_at >= %s AND slot_at < %s
        ORDER BY slot_at,dataset
    """, (day, day + timedelta(days=1)))
    return list(cursor.fetchall())


def register(day):
    if not enabled():
        return {"status": "disabled"}
    if day.weekday() >= 5:
        return {"status": "weekend"}
    with mysql_conn() as conn, conn.cursor() as cursor:
        is_open = calendar_open(cursor, day)
        plan = schedule(day, is_open)
        routes = {d: routing_hash(d) for d in DATASETS}
        digest = schedule_hash(plan)
        prior = read_plan(cursor, day)
        registered = now()
        if day != registered.date() or registered.time() >= time(9):
            raise ValueError("outside_registration_window")
        if prior:
            if ({(s["slot_at"], s["dataset"]): bool(s["eligible"]) for s in prior} != plan
                    or any(s["schedule_hash"] != digest or s["schedule_version"] != VERSION
                           or s["routing_hash"] != routes[s["dataset"]]
                           or bool(s["calendar_open"]) != is_open for s in prior)):
                raise ValueError("plan_drift")
        else:
            cursor.executemany("""
                INSERT INTO provider_schedule_slot
                  (slot_at,dataset,eligible,calendar_open,schedule_version,schedule_hash,routing_hash,registered_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            """, [(t, d, ok, is_open, VERSION, digest, routes[d], registered) for (t, d), ok in plan.items()])
            if now() >= datetime.combine(day, time(9)):
                raise ValueError("late_registration")
    return {"status": "matched" if prior else "registered", "day": str(day), "open": is_open,
            "triggers": len(plan), "eligible": sum(plan.values()), "schedule_hash": digest}


def _slot(value, started):
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}\+08:00", value):
        raise ValueError("invalid_slot")
    stamp = to_shanghai_wall_clock(datetime.fromisoformat(value))
    if stamp.date() != started.date() or stamp > started:
        raise ValueError("invalid_slot")
    return stamp


def _warn(exc):
    # Observability must not trigger a retry of a successful market write.
    LOG.warning("provider_receipt_incomplete:%s", type(exc).__name__)


def _identifier(value):
    return value if re.fullmatch(r"[A-Za-z0-9._:-]{1,80}", str(value or "")) else "unknown"


def _clock(value):
    return to_shanghai_wall_clock(datetime.fromisoformat(str(value)))


def _persist(values):
    with mysql_conn() as conn, conn.cursor() as cursor:
        cursor.execute("""
            INSERT INTO provider_attempt_receipt
              (slot_at,dataset,run_id,attempt_no,event_kind,attempt_id,retry_parent_id,routing_hash,
               provider,batch_id,started_at,finished_at,collected_at,received_at,source_min,source_max,
               published_at,outcome,evidence_json)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, values)


class Attempt:
    """Each attempt has immutable start and terminal rows. A crash leaves a start.

    DB failure is visible via the independent denominator and warning. Do not
    replay a commit on either journal or collector connection.
    """
    def __init__(self, dataset, run_id, provider, *, scheduled=True):
        self.active = False
        self.dataset, self.run_id = dataset, run_id
        self.done = False
        value = os.getenv("RESEARCH_PROVIDER_SLOT")
        if not (enabled() and scheduled and value):
            return
        try:
            self.slot = _slot(value, now())
            self.route = routing_hash(dataset)
            self.active = True
            self._start(provider, 1, None)
        except Exception as exc:
            self.active = False
            _warn(exc)

    def _start(self, provider, number, parent):
        self.number, self.parent = number, parent
        self.id = fingerprint([self.slot.isoformat(), self.dataset, self.run_id, number])
        self.started = now()
        self.provider = _identifier(provider)
        self.collected = self.received = self.source_min = self.source_max = self.batch = self.published = None
        self.done = False
        self.progress = {}
        self.info = {"stage": "startup", "requested": False}
        self._write("start", "started")

    def _write(self, kind, outcome):
        try:
            data = json.dumps(self.info, sort_keys=True, default=str, allow_nan=False)
            if len(data.encode()) > 16384:
                data = json.dumps({"incomplete": True, "digest": fingerprint(data)})
            _persist((self.slot, self.dataset, self.run_id, self.number, kind, self.id, self.parent,
                      self.route, self.provider, self.batch, self.started, now() if kind == "finish" else None,
                      self.collected, self.received, self.source_min, self.source_max, self.published, outcome, data))
        except Exception as exc:
            self.info["incomplete"] = True
            _warn(exc)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if not self.done:
            if exc is not None:
                self.failed(exc)
            else:
                self.finish("incomplete")

    def request(self, progress=None):
        if self.active:
            self.collected = now()
            self.progress = progress if progress is not None else {}
            self.info.update(stage="read", requested=True)
            self._write("request", "requested")
            # The committed request marker is intent, not acknowledgement.
            # Keep the collector read clock independent of this journal I/O.
            self.collected = now()

    def fallback(self, provider):
        if self.active:
            self._start(provider, self.number + 1, self.id)
            self.request()

    def publishing(self, rows, provider, batch_id):
        if not self.active:
            return
        self.provider, self.batch = _identifier(provider), _identifier(batch_id)
        self.info["stage"] = "publish"
        try:
            if rows:
                self.received = _clock(rows[0].received_at)
                if self.dataset == "moneyflow":
                    self.collected = _clock(rows[0].quote_time)
                    stamps = [r.provider_observed_at for r in rows]
                else:
                    stamps = [r.quote_time for r in rows]
                if all(stamps):
                    self.source_min, self.source_max = _clock(min(stamps)), _clock(max(stamps))
        except Exception as exc:
            self.info["incomplete"] = True
            _warn(exc)

    def committed(self, db_result):
        if self.active:
            self.published = now()
            # save_rows may reject individual stale/unpriced rows. Use the
            # post-filter clocks, not the extrema of the raw page response.
            if self.dataset == "quote" and db_result.get("earliest_quote_time"):
                self.source_min = _clock(db_result["earliest_quote_time"])
                self.source_max = _clock(db_result["latest_quote_time"])
            self.info.update(stage="committed", coverage=db_result.get("publication_audit"),
                             rows=db_result.get("published_rows"))

    def news_request(self, source):
        if self.active:
            self.info.setdefault("news_reads", []).append({
                "source": _identifier(source), "at": now().isoformat()})

    def news_response(self, source, rows):
        if self.active:
            self.received = now()
            try:
                self.info.setdefault("news", []).append({
                    "source": _identifier(source), "rows": len(rows), "received": self.received.isoformat()})
                claimed = [r.published_at for r in rows if r.published_at]
                if claimed:
                    self.source_min = min(self.source_min or claimed[0], min(claimed))
                    self.source_max = max(self.source_max or claimed[0], max(claimed))
            except Exception as exc:
                self.info["incomplete"] = True
                _warn(exc)

    def news_failure(self, source, error):
        if self.active:
            self.info.setdefault("news_failures", []).append(
                {"source": _identifier(source), "error": type(error).__name__, "at": now().isoformat()})

    def news_summary(self):
        if self.active:
            self.batch, self.published = self.run_id, now()
            self.info["stage"] = "committed"

    def failed(self, error):
        if not self.active or self.done:
            return
        self.info["error_type"] = type(error).__name__
        if isinstance(error, CommitUnconfirmed):
            outcome = "commit_unknown"
        elif isinstance(error, CoverageError):
            self.info["coverage"] = error.audit
            outcome = "coverage_rejected"
        elif self.published:
            outcome = "post_commit_error"
        else:
            outcome = "failed"
        self.finish(outcome)

    def finish(self, outcome, metadata=None):
        if not self.active or self.done:
            return
        self.done = True
        try:
            self.info["transport"] = {k: self.progress[k] for k in (
                "requests", "request_ms", "retry_count", "retry_page", "connection_retries",
                "failure_class", "failure_code", "elapsed_seconds", "normalize_seconds", "publish_seconds")
                if k in self.progress}
            if metadata is not None:
                logged = json.loads(_serialize_metadata(metadata))
                self.info.update(metadata_digest=fingerprint(logged),
                                 truncated=TASK_RUN_METADATA_MARKER in logged)
                if logged.get("run_id") != self.run_id:
                    self.info["incomplete"] = True
                if self.dataset == "news":
                    manifest = metadata.get("news_history_archive", {})
                    refs = manifest.get("receipts", [])
                    self.info.update(
                        news_manifest_digest=fingerprint(manifest),
                        news_batches=len(refs), news_warnings=manifest.get("warnings"),
                        news_sealed=bool(refs) and manifest.get("status") == "sealed"
                        and manifest.get("warnings") == 0 and len(refs) == manifest.get("batches")
                        and len({r["sha256"] for r in refs}) == len(refs)
                        and all(re.fullmatch("[a-f0-9]{64}", r["sha256"]) for r in refs)
                        and sum(r["rows"] for r in refs) == manifest.get("rows")
                        and logged.get("summary_published") is True,
                        failed_sources=metadata.get("failed_sources"),
                    )
            self._write("finish", outcome)
        except Exception as exc:
            _warn(exc)


def evidence(row):
    data = row["evidence_json"]
    return json.loads(data) if isinstance(data, str) else data


def verified_clock(row, cutoff):
    """Batch quality only; symbol, session and signal gates remain mandatory."""
    info = evidence(row)
    audit = info.get("coverage") or {}
    if (row["outcome"] != "published" or row["batch_id"] in (None, "", "unknown") or not row["published_at"]
            or not row["finished_at"]
            or not row["slot_at"] <= row["started_at"] <= row["published_at"] <= row["finished_at"]
            or (not row["retry_parent_id"] and row["started_at"] >= row["slot_at"] + timedelta(minutes=1))
            or info.get("incomplete") or info.get("truncated") is not False
            or not info.get("requested") or not info.get("metadata_digest")):
        return False
    if row["dataset"] == "news":
        return bool(info.get("news_sealed") and row["provider"] == "newsnow"
                    and row["received_at"] and row["collected_at"]
                    and row["collected_at"] <= row["received_at"] <= row["published_at"] <= cutoff)
    if (not row["source_min"] or not row["source_max"] or not row["received_at"]
            or not row["collected_at"] or audit.get("provider_time_verified") is not True
            or audit.get("phase") != "before_commit"):
        return False
    for key in ("all", "sh_sz", "sh", "sz"):
        item = audit.get(key) or {}
        total, n = item.get("expected"), item.get("covered")
        if not (type(total) is int and type(n) is int and total > 0 and .98 <= n / total <= 1):
            return False
    lower = cutoff - timedelta(seconds=180)
    if (row["source_min"].date() != cutoff.date() or not
            lower <= row["source_min"] <= row["source_max"] <= row["received_at"] <= row["published_at"] <= cutoff):
        return False
    if row["dataset"] == "moneyflow":
        return (row["provider"].startswith("licensed_") and row["provider"] != FLOW
                and lower <= row["collected_at"] <= row["received_at"]
                and row["collected_at"] not in (row["source_min"], row["source_max"]))
    return row["provider"] == SPOT or row["provider"].startswith("bridge_")


def _receipts(cursor, dataset, day, *, batch_id=None, cutoff=None):
    """Use only this read view. A rejected re-read of the same bridge file
    is not a second publication. An uncertain commit must remain ambiguous.
    """
    scope = "AND r.batch_id=%s AND r.finished_at <= %s" if batch_id else ""
    params = (dataset, day, day + timedelta(days=1))
    if batch_id:
        params += (batch_id, cutoff)
    cursor.execute(f"""
        SELECT r.* FROM provider_attempt_receipt r
        JOIN provider_schedule_slot s ON s.slot_at=r.slot_at AND s.dataset=r.dataset
            AND s.routing_hash=r.routing_hash AND s.eligible=1 AND s.calendar_open=1
            AND DATE(s.registered_at)=DATE(s.slot_at) AND TIME(s.registered_at)<'09:00:00'
        JOIN provider_attempt_receipt a ON a.attempt_id=r.attempt_id AND a.event_kind='start'
        JOIN provider_attempt_receipt q ON q.attempt_id=r.attempt_id AND q.event_kind='request'
        WHERE r.dataset=%s AND r.event_kind='finish' AND r.slot_at >= %s AND r.slot_at < %s
          AND r.batch_id IS NOT NULL {scope}
          AND (r.published_at IS NOT NULL OR r.outcome='commit_unknown')
          AND (r.retry_parent_id IS NULL OR EXISTS (
              SELECT 1 FROM provider_attempt_receipt f
              WHERE f.attempt_id=r.retry_parent_id AND f.event_kind='finish'
                AND f.outcome IN ('circuit_open','coverage_rejected','failed')
                AND f.run_id=r.run_id AND f.slot_at=r.slot_at AND f.dataset=r.dataset
                AND f.finished_at <= r.started_at AND f.started_at < TIMESTAMPADD(MINUTE,1,f.slot_at)))
        LIMIT {2 if batch_id else 1501}
    """, params)
    return cursor.fetchall()


def verified_publication(cursor, *, dataset, batch_id, decision_at):
    if dataset not in {"quote", "moneyflow"} or not batch_id or not decision_at:
        return False
    cutoff = _clock(decision_at)
    rows = _receipts(cursor, dataset, cutoff.date(), batch_id=batch_id, cutoff=cutoff)
    return (len(rows) == 1 and rows[0]["batch_id"] == batch_id
            and rows[0]["finished_at"] <= cutoff and verified_clock(rows[0], cutoff))


def batch_verified_publications(cursor, *, dataset, day):
    """One bounded journal read per tape day; no N+1 by minute or stock."""
    if dataset not in {"quote", "moneyflow"} or type(day) is not date:
        raise ValueError("invalid tape journal scope")
    rows = _receipts(cursor, dataset, day)
    if len(rows) > 1500:
        raise ValueError("unexpected tape journal volume")
    keys = ("provider", "slot_at", "collected_at", "finished_at", "source_min", "source_max",
            "received_at", "published_at")
    seen, result = set(), {}
    for row in rows:
        key = row["batch_id"]
        if key in seen:
            result.pop(key, None)
        elif row["finished_at"] and verified_clock(row, row["finished_at"]):
            result[key] = {k: row[k] for k in keys}
        seen.add(key)
    return result


def verify_news_tasks(tasks, decision_at):
    """In strict mode require both the immutable digest AND the original archive."""
    cutoff = _clock(decision_at)
    if not tasks or len(tasks) > 64 or len({t["run_id"] for t in tasks}) != len(tasks):
        raise ValueError("missing or ambiguous news scope")
    with mysql_read_conn() as conn, conn.cursor() as cursor:
        for task in tasks:
            cursor.execute("""
                SELECT r.* FROM provider_attempt_receipt r
                JOIN provider_schedule_slot s ON s.slot_at=r.slot_at AND s.dataset=r.dataset
                    AND s.routing_hash=r.routing_hash AND s.eligible=1 AND s.calendar_open=1
                    AND DATE(s.registered_at)=DATE(s.slot_at) AND TIME(s.registered_at)<'09:00:00'
                JOIN provider_attempt_receipt a ON a.attempt_id=r.attempt_id AND a.event_kind='start'
                JOIN provider_attempt_receipt q ON q.attempt_id=r.attempt_id AND q.event_kind='request'
                WHERE r.dataset='news' AND r.run_id=%s AND r.event_kind='finish'
                  AND r.finished_at<=%s LIMIT 2
            """, (task["run_id"], cutoff))
            rows = cursor.fetchall()
            if (len(rows) != 1 or rows[0]["run_id"] != task["run_id"]
                    or rows[0]["slot_at"].date() != cutoff.date() or not verified_clock(rows[0], cutoff)
                    or rows[0]["finished_at"] > cutoff
                    or evidence(rows[0]).get("metadata_digest") != fingerprint(task)
                    or evidence(rows[0]).get("news_manifest_digest") != fingerprint(task["news_history_archive"])):
                raise ValueError("independent news provider receipt incomplete")
