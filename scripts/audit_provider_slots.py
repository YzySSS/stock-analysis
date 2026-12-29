"""Freeze the day's provider cron plan before 09:00, or reconcile it read-only.

python -m scripts.audit_provider_slots --register
python -m scripts.audit_provider_slots --date YYYY-MM-DD [--details]
"""
from __future__ import annotations

import argparse
import json
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta

from app.data_ingestion.providers import receipts
from app.shared.db import mysql_read_conn


def _slot_result(slot, rows, at):
    """Account once per slot. Incomplete attempts never imply no request."""
    groups = defaultdict(dict)
    for row in rows:
        groups[row["attempt_id"]][row["event_kind"]] = row
    starts = [x["start"] for x in groups.values() if "start" in x]
    requests = [x["request"] for x in groups.values() if "request" in x]
    finishes = [x["finish"] for x in groups.values() if "finish" in x]
    published = [r for r in finishes if r["published_at"]]
    stamp = slot["slot_at"]
    item = {"slot": stamp.strftime("%H:%M"), "dataset": slot["dataset"], "eligible": bool(slot["eligible"]),
            "started": len(starts), "requested": len(requests), "published": len(published),
            "outcomes": [r["outcome"] for r in finishes], "verified": False,
            "late_starts": sum(r["started_at"] >= stamp + timedelta(minutes=1)
                               for r in starts if not r["retry_parent_id"]),
            "truncated": sum(receipts.evidence(r).get("truncated") is True for r in finishes)}
    details = []
    for row in finishes:
        info = receipts.evidence(row)
        coverage = info.get("coverage") or {}
        details.append({
            "attempt": row["attempt_id"][:12], "provider": row["provider"],
            "parent": (row["retry_parent_id"] or "")[:12] or None,
            "batch_digest": receipts.fingerprint(row["batch_id"])[:12] if row["batch_id"] else None,
            "outcome": row["outcome"], "stage": info.get("stage"),
            "transport": info.get("transport"), "error_type": info.get("error_type"),
            **{k: row[k] for k in ("started_at", "collected_at", "source_min", "source_max", "received_at",
                                  "published_at", "finished_at")},
            "coverage": {k: coverage.get(k) for k in ("all", "sh_sz", "sh", "sz", "bj")} if coverage else None,
            "provider_time_verified": coverage.get("provider_time_verified"),
            "news_sealed": info.get("news_sealed"), "news_warnings": info.get("news_warnings"),
            "news_failed_sources": info.get("failed_sources"),
            "news_source_reads": len(info.get("news_reads", [])),
        })
    item["attempts"] = details
    if stamp > at:
        status = "pending"
    elif not rows:
        status = "missing_start" if at >= stamp + timedelta(minutes=1) else "pending"
    elif any(r["routing_hash"] != slot["routing_hash"] for r in rows):
        status = "routing_drift"
    elif (len(groups) != len(starts) or len(groups) != len(finishes)
          or any(receipts.evidence(r).get("incomplete")
                 or receipts.evidence(r).get("requested") != ("request" in groups[r["attempt_id"]])
                 or r["finished_at"] < r["started_at"] or r["started_at"] < stamp
                 or r["finished_at"] > at or (r["retry_parent_id"] and r["retry_parent_id"] not in groups)
                 for r in finishes)):
        status = "incomplete"
    elif any(r["outcome"] == "commit_unknown" for r in finishes):
        status = "commit_unknown"
    elif len(published) > 1:
        status = "duplicate_publication"
    elif published:
        row, = published
        if item["late_starts"]:
            status = "late_start"
        elif receipts.verified_clock(row, row["published_at"]):
            item["verified"] = True
            status = "verified_at_publication"
        else:
            status = "published_unverified"
    else:
        status = finishes[-1]["outcome"]
    return dict(item, status=status)


def _quote_gaps(day, slots, at):
    """Gap between validated publications, including edges, never over lunch."""
    result = {}
    for name, start, end in (("am", time(9, 30), time(11, 30)), ("pm", time(13), time(14, 57))):
        left = datetime.combine(day, start)
        right = min(at, datetime.combine(day, end))
        if right <= left:
            result[name] = None
            continue
        stamps = sorted(r["published_at"] for s in slots if s["verified"] and s["dataset"] == "quote"
                        for r in s["attempts"] if r["published_at"] and left <= r["published_at"] <= right
                        and r["source_min"] >= left)
        result[name] = max((b - a).total_seconds() for a, b in zip([left] + stamps, stamps + [right]))
    return result


def _windows(day, slots, at):
    """Diagnostic witnesses as of each clock, not a decision or sufficient signal.

    Report the latest publication by the cutoff, even when unverified. Never
    backfill a gap using the next run or silently select an older good batch.
    """
    result = {}
    for target in (time(9, 25), time(11), time(13, 30), time(14, 30)):
        cutoff = datetime.combine(day, target)
        window = {}
        for dataset in receipts.DATASETS:
            if at < cutoff:
                window[dataset] = {"status": "pending"}
                continue
            candidates = [(r["published_at"], s, r) for s in slots
                          if s["eligible"] and s["dataset"] == dataset
                          for r in s["attempts"] if r["published_at"] and r["published_at"] <= cutoff]
            if not candidates:
                window[dataset] = {"status": "none_visible"}
                continue
            published, s, r = max(candidates, key=lambda x: x[0])
            age = (cutoff - r["source_min"]).total_seconds() if r["source_min"] else None
            if sum(p == published for p, _, _ in candidates) != 1:
                status = "ambiguous"
            elif r["finished_at"] > cutoff:
                status = "late_receipt"
            elif not s["verified"]:
                status = "unverified"
            elif dataset == "news":
                status = "manifest_recorded"
            elif age is None or not 0 <= age <= 180 or (
                    dataset == "moneyflow" and (cutoff - r["collected_at"]).total_seconds() > 180):
                status = "stale"
            else:
                status = "clock_verified"
            window[dataset] = {"status": status, "slot": s["slot"], "age_oldest_seconds": age,
                               "batch_digest": r["batch_digest"], "published_at": published,
                               "finished_at": r["finished_at"]}
        result[target.strftime("%H:%M")] = window
    return result


def reconcile(day, plan, journal, *, is_open, at, details=False):
    expected = receipts.schedule(day, is_open)
    digest = receipts.schedule_hash(expected)
    registered = {(s["slot_at"], s["dataset"]): s for s in plan}
    problems = []
    if not registered and expected:
        problems.append("missing_registration")
    if (len(plan) != len(expected) or set(registered) != set(expected)
            or any(s["schedule_version"] != receipts.VERSION or s["schedule_hash"] != digest
                   or bool(s["calendar_open"]) != is_open or s["registered_at"].date() != day
                   or s["registered_at"].time() >= time(9)
                   or bool(s["eligible"]) != expected.get(key)
                   for key, s in registered.items())):
        problems.append("invalid_or_changed_plan")
    grouped = defaultdict(list)
    for row in journal:
        grouped[row["slot_at"], row["dataset"]].append(row)
    if grouped.keys() - expected.keys():
        problems.append("unexpected_triggers")
    slots = []
    for (stamp, dataset), active in sorted(expected.items()):
        key = stamp, dataset
        row = registered.get(key) or {"slot_at": stamp, "dataset": dataset, "routing_hash": None}
        slot = _slot_result(dict(row, eligible=active), grouped[key], at)
        if problems:
            slot["verified"] = False
            if key not in registered:
                slot["status"] = "unregistered"
        slots.append(slot)
    report = {"status": "blocked" if problems else "measured", "problems": problems,
              "day": day, "as_of": at, "calendar_open": is_open, "version": receipts.VERSION,
              "schedule_hash": digest, "registered": len(registered), "planned": len(expected),
              "unexpected": len(grouped.keys() - expected.keys()), "datasets": {},
              "windows": _windows(day, slots, at) if is_open and not problems else None,
              "quote_gap_seconds": _quote_gaps(day, slots, at) if is_open and not problems else None}
    for dataset in receipts.DATASETS:
        all_slots = [s for s in slots if s["dataset"] == dataset]
        active = [s for s in all_slots if s["eligible"]]
        due = [s for s in active if s["status"] != "pending"]
        verified = sum(s["verified"] for s in due)
        report["datasets"][dataset] = {
            "routing_hashes": sorted({s["routing_hash"] for s in plan if s["dataset"] == dataset}),
            "triggers": len(all_slots), "eligible": len(active), "due": len(due),
            "off_session": dict(Counter(s["status"] for s in all_slots if not s["eligible"])),
            "started_slots": sum(bool(s["started"]) for s in due),
            "requested_slots": sum(bool(s["requested"]) for s in due),
            "provider_reads": sum(s["requested"] for s in due),
            "published_slots": sum(bool(s["published"]) for s in due),
            "verified_at_publication": verified,
            "verified_ratio": verified / len(due) if due and not problems else None,
            "truncated": sum(s["truncated"] for s in due),
            "states": dict(Counter(s["status"] for s in due)),
            "outcomes": dict(Counter(x for s in due for x in s["outcomes"])),
        }
    if details:
        report["slots"] = slots
    return report


def audit(day, *, details=False):
    with mysql_read_conn() as conn, conn.cursor() as cursor:
        is_open = receipts.calendar_open(cursor, day)
        plan = receipts.read_plan(cursor, day)
        cursor.execute("""
            SELECT * FROM provider_attempt_receipt WHERE slot_at >= %s AND slot_at < %s
            ORDER BY slot_at,dataset,started_at,attempt_no LIMIT 5001
        """, (day, day + timedelta(days=1)))
        rows = cursor.fetchall()
        if len(rows) > 5000:
            raise ValueError("unexpected_receipt_volume")
        return reconcile(day, plan, rows, is_open=is_open, at=receipts.now(), details=details)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--register", action="store_true", help="write the immutable plan before 09:00 Shanghai")
    modes.add_argument("--details", action="store_true", help="include sanitized per-slot clocks and coverage")
    args = parser.parse_args(argv)
    day = args.date or receipts.now().date()
    try:
        if args.register:
            report = receipts.register(day)
        elif args.date is None and not receipts.enabled():
            report = {"status": "disabled"}
        else:
            report = audit(day, details=args.details)
    except Exception as exc:
        report = {"status": "blocked", "error_type": type(exc).__name__}
        if isinstance(exc, ValueError) and str(exc) in {
            "missing_or_ambiguous_calendar", "outside_registration_window", "plan_drift",
            "late_registration", "unexpected_receipt_volume",
        }:
            report["reason"] = str(exc)
    print(json.dumps(report, sort_keys=True, default=str, allow_nan=False))
    return 2 if report["status"] == "blocked" else 0


if __name__ == "__main__":
    raise SystemExit(main())
