"""Read one 0.6 intraday task's independent receipts. No writes or provider calls."""
from __future__ import annotations

import argparse
import json
import re

from app.backtest.r4_inputs import project_inputs, projection_diagnostics
from app.backtest.sentiment_evidence import EvidenceArchive
from app.backtest.sentiment_replay import clock, decoded, validate_evidence
from app.data_ingestion.news_history import NewsHistoryArchive
from app.shared.db import mysql_read_conn


def _read_tasks(task_name, ids):
    if not 1 <= len(ids) <= 64 or any(not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", x) for x in ids):
        raise ValueError("invalid task scope")
    with mysql_read_conn() as conn, conn.cursor() as cursor:
        cursor.execute(f"""
            SELECT run_id, metadata_json FROM task_run_log
            WHERE task_name=%s AND run_id IN ({','.join(['%s'] * len(ids))})
              AND finished_at IS NOT NULL AND status IN ('success','partial_success')
            LIMIT 65
        """, (task_name, *ids))
        rows = cursor.fetchall()
    if len(rows) != len(ids) or {row["run_id"] for row in rows} != set(ids):
        raise ValueError("missing or ambiguous task receipts")
    result = []
    for row in rows:
        meta = decoded(row["metadata_json"], dict)
        if "_task_log_metadata" in meta or meta.get("run_id", row["run_id"]) != row["run_id"]:
            raise ValueError("incomplete task metadata")
        result.append(meta)
    return result


def inspect_run(run_id, *, require_provider_receipts=False):
    task, = _read_tasks("sentiment_candidate_snapshot_materialize", [run_id])
    receipts = task.get("evidence_archive") or {}
    if (task.get("strategy_id") != "a_share_sentiment_v06" or task.get("strategy_version") != "0.6.0"
            or task.get("clock_mode") != "intraday" or task.get("status") != "success"
            or receipts.get("status") != "sealed"):
        raise ValueError("not a complete intraday 0.6 receipt")
    inputs, = [e for e in receipts["events"] if e["stage"] == "inputs" and e["status"] == "sealed"]
    snapshot, = [e for e in receipts["events"] if e["stage"] == "snapshot" and e["status"] == "sealed"]
    archive = EvidenceArchive()
    bundle = archive.load("snapshot", snapshot["sha256"])
    published, _ = validate_evidence(bundle)
    manifest = bundle["manifest"]
    decision = clock(manifest["decision_as_of"])
    metadata = decoded(manifest["metadata_json"], dict)
    key = inputs["sha256"]
    if (manifest["snapshot_id"] != snapshot["snapshot_id"] or snapshot["snapshot_id"] != task["snapshot_id"]
            or manifest["strategy_id"] != task["strategy_id"] or manifest["strategy_version"] != task["strategy_version"]
            or metadata["input_read_view_hash"] != key or decision != clock(task["decision_as_of"])
            or clock(task["published_at"]) != published):
        raise ValueError("snapshot identity mismatch")
    envelope = archive.load("inputs", key)
    if clock(envelope["decision_as_of"]) != decision:
        raise ValueError("input decision mismatch")
    sources = [r for r in bundle["sources"] if r["dataset_name"] == "sentiment_selection_input"]
    if (len(sources) != 1 or sources[0]["payload_hash"] != key
            or set(envelope["source_manifest_ids"]) != {s["id"] for s in bundle["sources"] if s not in sources}):
        raise ValueError("input and source receipts disagree")
    ids = list(envelope["pit_v1"]["news_runs"]["receipts"])
    del envelope
    if not ids:
        raise ValueError("no independent news tasks")
    news_tasks = _read_tasks("market_opinion_update", ids)
    if require_provider_receipts:
        from app.data_ingestion.providers.receipts import verify_news_tasks
        verify_news_tasks(news_tasks, decision)
    rows = project_inputs(archive, key, news_archive=NewsHistoryArchive(),
                          news_receipts=news_tasks,
                          expected_pit_sha256=inputs["pit_sha256"])
    report = projection_diagnostics(rows)
    if not report["rows"]:
        raise ValueError("empty input universe")
    return {"status": "measured", "research_only": True, "news_task_count": len(ids),
            "news_provider_journal": "matched" if require_provider_receipts else "not_checked",
            "snapshot_digest": snapshot["sha256"][:12], "input_digest": key[:12], **report}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task-run-id", required=True)
    parser.add_argument("--require-provider-receipts", action="store_true",
                        help="also bind all news task metadata to the independent provider journal")
    args = parser.parse_args(argv)
    try:
        report = inspect_run(args.task_run_id, require_provider_receipts=args.require_provider_receipts)
    except Exception as exc:
        # No echo of vendor payloads, symbols, paths, credentials or raw identifiers.
        print(json.dumps({"status": "blocked", "error_type": type(exc).__name__,
                          "hint": "Check task identity, complete receipts, clocks and sealed archives"}))
        return 2
    print(json.dumps(report, ensure_ascii=False, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
