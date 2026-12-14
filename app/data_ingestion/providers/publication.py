"""Atomic ordering and fencing for realtime snapshot + minute writes."""
from __future__ import annotations

from contextlib import contextmanager, suppress
from datetime import datetime

from pymysql.cursors import Cursor


def fenced_upsert(insert: str, columns: str, *, snapshot: bool) -> str:
    """Check both clocks on the target row, under the duplicate-key row lock.

    MySQL evaluates assignments left-to-right. Receipt must be last, and
    source/request time penultimate (non-decreasing). Ties in BOTH clocks
    never replace the incumbent. No cross-batch filling of missing fields.
    """
    condition = (
        "VALUES(quote_time) >= quote_time AND "
        "(received_at IS NULL OR VALUES(received_at) > received_at)"
    )
    fields = columns.split()
    assignments = [(key, f"VALUES({key})") for key in fields]
    if snapshot:
        assignments.append(("updated_at", "CURRENT_TIMESTAMP"))
    assignments.extend([("quote_time", "VALUES(quote_time)"), ("received_at", "VALUES(received_at)")])
    return insert + " ON DUPLICATE KEY UPDATE " + ", ".join(
        f"{key}=IF({condition}, {value}, {key})" for key, value in assignments
    )


def require_owner(owner, name):
    if owner is None or owner.released or not owner.connection_id or owner.name != name:
        raise RuntimeError("realtime publication lock lost")


def check_publication(cursor, owner, *, stamp, receipt, ttl, moneyflow, before, batch_id):
    """Check clocks on the lock session. A late receipt must not insert missing
    symbols/minutes even if a different symbol sets a new maximum quote time.
    Scan only the bounded current snapshot, not intraday history.
    """
    table = "stock_realtime_moneyflow_snapshot" if moneyflow else "stock_realtime_snapshot"
    if before:
        cursor.execute(f"SELECT MAX(quote_time), MAX(received_at), SUM(batch_id=%s) FROM {table}",
                       (batch_id,))
        previous, last_receipt, reused = cursor.fetchone()
    # NOW() is the statement start time: sample AFTER any expensive SQL.
    cursor.execute("SELECT IS_USED_LOCK(%s), CONNECTION_ID(), NOW(6)", (owner.name,))
    current, session, now = cursor.fetchone()
    if owner.released or not owner.connection_id or not current == session == owner.connection_id:
        raise RuntimeError("realtime publication lock lost")
    requested = datetime.fromisoformat(stamp)
    received = receipt if isinstance(receipt, datetime) else datetime.fromisoformat(receipt)
    if (not requested <= received <= now or requested.date() != now.date()
            or now - requested > ttl):
        raise ValueError("late or invalid realtime publication")
    if before and (reused or (last_receipt and last_receipt >= received)
                   or (previous and (previous > requested or (moneyflow and previous == requested)))):
        raise ValueError("superseded realtime publication")


@contextmanager
def publication(owner, name, *, count, **guard):
    """No second connection: disconnect before COMMIT also loses the transaction.
    GET_LOCK survives COMMIT. The outer lock context releases it only afterwards.
    """
    require_owner(owner, name)
    conn = owner.conn
    try:
        if conn.get_autocommit():
            raise RuntimeError("realtime publication requires a transaction")
        with conn.cursor(Cursor) as cursor:
            check_publication(cursor, owner, before=True, **guard)
            yield cursor
            table = "stock_realtime_moneyflow_snapshot" if guard["moneyflow"] else "stock_realtime_snapshot"
            cursor.execute(f"SELECT COUNT(*) FROM {table} WHERE batch_id=%s", (guard["batch_id"],))
            if cursor.fetchone()[0] != count:
                raise ValueError("incomplete realtime snapshot publication")
            check_publication(cursor, owner, before=False, **guard)
        conn.commit()
    except BaseException:
        try:
            conn.rollback()
        except BaseException:
            # The outer advisory-lock context normally commits on exit; never
            # return an uncertain transaction to it or the connection pool.
            invalidate = getattr(conn, "invalidate", None)
            with suppress(Exception):  # already closed after a disconnect
                (invalidate or conn.close)()
        raise
