"""Append-only research lifecycle. No relation to broker positions or saved plans."""
from __future__ import annotations

from app.stock_selection.candidate_pools import digest


def scope_key(*, method, code, trigger, owner, epoch):
    return digest([method, code, trigger, owner, epoch])


def publish_events(cursor, rows, *, decision, published, method, trigger, epoch):
    # This product has one site administrator; individual API clients have no
    # authority to set the scope. Other/unbound snapshots are deliberately isolated.
    scoped = {
        scope_key(method=method, code=r["code"], trigger=trigger, owner="site", epoch=epoch): r
        for r in rows if r["pool"]
    }
    # Serialize even disjoint sets of codes before reading heads. The group
    # watermark survives a complete publication with no visible candidates.
    group = scope_key(method=method, code=None, trigger=trigger, owner="site", epoch=epoch)
    cursor.executemany(
        """INSERT INTO research_signal_head(scope_key,group_key) VALUES (%s,%s)
           ON DUPLICATE KEY UPDATE scope_key=scope_key""", [(group, group)])
    cursor.execute("""SELECT scope_key,signal_id,decision_at FROM research_signal_head
                      WHERE group_key=%s ORDER BY scope_key FOR UPDATE""", (group,))
    heads = {r["scope_key"]: r for r in cursor.fetchall()}
    latest = max((r["decision_at"] for r in heads.values() if r["decision_at"]), default=None)
    advances = latest is None or decision > latest
    events = []
    changes = [(group, group, None, decision)] if advances else []
    for key, row in sorted(scoped.items()):
        prior, current = heads.get(key, {}).get("signal_id"), row["signal_id"]
        if advances:
            changes.append((key, group, current, decision))
        if prior == current:
            continue
        if not advances:
            # A late publication is historical even if this stock had no
            # predecessor. Never link a newer decision as its predecessor.
            events.append((current, "recorded", None, published))
            events.append((current, "superseded" if prior else "invalidated", prior, published))
            continue
        row["previous_signal_id"] = prior
        events.append((current, "recorded", prior, published))
        if prior:
            events.append((prior, "superseded", current, published))
    if advances:
        for key, head in heads.items():
            if head["signal_id"] and key not in scoped:
                events.append((head["signal_id"], "invalidated", None, published))
    if events:
        cursor.executemany(
            """INSERT INTO research_signal_event(signal_id,event_type,related_id,event_at)
               VALUES (%s,%s,%s,%s)""", events)
    if changes:
        cursor.executemany(
            """INSERT INTO research_signal_head(scope_key,group_key,signal_id,decision_at)
               VALUES (%s,%s,%s,%s) ON DUPLICATE KEY UPDATE
               signal_id=VALUES(signal_id),decision_at=VALUES(decision_at)""", changes)
        # Only the current pointer index is mutable, never the event log.
        cursor.execute("""DELETE FROM research_signal_head
                          WHERE group_key=%s AND decision_at < %s""", (group, decision))


def terminal_events(cursor, signals):
    if not signals:
        return {}
    placeholders = ",".join(["%s"] * len(signals))
    cursor.execute(f"""SELECT signal_id,event_type FROM research_signal_event
                       WHERE signal_id IN ({placeholders})
                       AND event_type IN ('recorded','superseded','invalidated','ended')
                       ORDER BY event_at,event_type""", tuple(signals))
    rows = cursor.fetchall()
    recorded = {r["signal_id"] for r in rows if r["event_type"] == "recorded"}
    result = {r["signal_id"]: r["event_type"] for r in rows if r["event_type"] != "recorded"}
    result.update(dict.fromkeys(set(signals) - recorded, "unknown"))
    return result
