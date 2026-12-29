"""MySQL sidecar: one snapshot, one audited view, no fallback to another batch."""
from __future__ import annotations

import json
import logging
import os

from app.shared.db import mysql_read_conn
from app.stock_selection.candidate_pools import CAPS, STRATEGY, VERSION, canonical, digest, enabled
from app.stock_selection.signal_events import publish_events, terminal_events

logger = logging.getLogger(__name__)


def write_projection(cursor, manifest, projection, published, *, trigger):
    snapshot = manifest["snapshot_id"]
    metadata = manifest["metadata_json"]
    if (manifest["strategy_id"], manifest["strategy_version"]) != (STRATEGY, "0.5.1"):
        raise ValueError("projection strategy mismatch")
    view = metadata["input_read_view_hash"]
    summary = projection["summary"]
    if summary["universe"] != metadata["expected_entity_count"] or not view:
        raise ValueError("projection input scope mismatch")
    rows = [dict(r, signal_id=digest([snapshot, VERSION, r["code"]])) for r in projection["rows"]]
    if any(row["decision_as_of"] != manifest["decision_as_of"].isoformat() for row in rows):
        raise ValueError("projection decision mismatch")
    publish_events(cursor, rows, decision=manifest["decision_as_of"], published=published,
                   method=[STRATEGY, "0.5.1", VERSION, manifest["strategy_config_hash"]],
                   epoch=os.getenv("RESEARCH_FORWARD_EPOCH") or "unregistered",
                   trigger=trigger if trigger != "other" else snapshot)
    fingerprint = digest([view, summary, rows])
    if rows:
        cursor.executemany(
            """INSERT INTO research_candidate_projection
               (snapshot_id,projection_version,code,score_rank,pool,pool_rank,signal_id,payload_json)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
            [(snapshot, VERSION, r["code"], r["score_rank"], r["pool"], r["pool_rank"],
              r["signal_id"], canonical(r)) for r in rows],
        )
    cursor.execute(
        """INSERT INTO research_projection_manifest
           (snapshot_id,projection_version,input_view_hash,projection_hash,row_count,summary_json)
           VALUES (%s,%s,%s,%s,%s,%s)""",
        (snapshot, VERSION, view, fingerprint, len(rows), canonical(summary)),
    )


def _object(data):
    return data if isinstance(data, dict) else json.loads(data)


def load_projection(cursor, manifest):
    key = (manifest["snapshot_id"], VERSION)
    cursor.execute("""SELECT * FROM research_projection_manifest
                      WHERE snapshot_id=%s AND projection_version=%s""", key)
    record = cursor.fetchone()
    if not record:
        return {"projection_status": "not_recorded"}
    view = manifest["metadata_json"]["input_read_view_hash"]
    cursor.execute("""SELECT payload_json FROM research_candidate_projection
                      WHERE snapshot_id=%s AND projection_version=%s ORDER BY score_rank""", key)
    rows = [_object(r["payload_json"]) for r in cursor.fetchall()]
    summary = _object(record["summary_json"])
    if (len(rows) != record["row_count"] or record["input_view_hash"] != view
            or digest([view, summary, rows]) != record["projection_hash"]):
        return {"projection_status": "incomplete"}
    pools = {name: sorted((r for r in rows if r["pool"] == name), key=lambda r: r["pool_rank"])
             for name in CAPS}
    return {"projection_status": "complete", "candidate_pools": pools,
            "projection_hash": record["projection_hash"], "projected_count": len(rows),
            "projection_version": VERSION, "filter_summary": summary}


def snapshot_extension(manifest):
    # Only during worker execution. Full-set verification is not a hot GET operation.
    if not enabled() or manifest.get("strategy_id") != STRATEGY:
        return {}
    try:
        with mysql_read_conn() as conn, conn.cursor() as cur:
            return load_projection(cur, manifest)
    except Exception as exc:
        logger.error("projection read unavailable (%s)", type(exc).__name__)
        return {"projection_status": "unavailable"}


def current_extension(result):
    if not enabled():
        return {k: v for k, v in result.items() if k not in (
            "candidate_pools", "projection_status", "filter_summary", "projection_version",
            "projection_hash", "projected_count")}
    if "candidate_pools" not in result:
        return result
    pools = result["candidate_pools"]
    signals = [r["signal_id"] for group in pools.values() for r in group]
    if not signals:
        return result
    try:
        with mysql_read_conn() as conn, conn.cursor() as cur:
            events = terminal_events(cur, signals)
    except Exception as exc:
        logger.warning("signal status unavailable (%s)", type(exc).__name__)
        events = dict.fromkeys(signals, "unknown")
    return {**result, "candidate_pools": {
        pool: [dict(row, signal_event=events.get(row["signal_id"])) for row in entries]
        for pool, entries in pools.items()
    }}
