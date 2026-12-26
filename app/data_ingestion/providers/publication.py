"""Atomic ordering and fencing for realtime snapshot + minute writes."""
from __future__ import annotations

from collections import Counter
from contextlib import contextmanager, suppress
from datetime import datetime

from pymysql.cursors import Cursor

from .adapters.local import SPOT
from .contracts import fingerprint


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
        # Portfolio ETF refreshes share the quote table but have an independent
        # clock and may finish during the stock collector's page traversal.
        scope = "" if moneyflow else "WHERE source=%s OR LEFT(batch_id,18)='realtime_snapshot_'"
        cursor.execute(f"SELECT MAX(quote_time), MAX(received_at), SUM(batch_id=%s) FROM {table} {scope}",
                       (batch_id,) if moneyflow else (batch_id, SPOT))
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
    return now


class CoverageError(ValueError):
    def __init__(self, audit):
        self.audit = audit
        super().__init__("realtime publication coverage below 98%; previous snapshot retained")


class CommitUnconfirmed(RuntimeError):
    """A disconnect at COMMIT may mean the server committed without an ACK."""


def _universe(cursor, day):
    cursor.execute("""
        SELECT code FROM stock_basic
        WHERE instrument_type='stock' AND COALESCE(is_delisted, 0)=0
          AND EXISTS (SELECT 1 FROM etf_rotation_trade_calendar
                      WHERE exchange_code='SSE' AND source='tushare.trade_cal'
                        AND cal_date=%s AND is_open=1)
    """, (day,))
    codes = frozenset(row[0] for row in cursor.fetchall())
    if not codes:
        raise ValueError("missing open SSE calendar day or empty active stock universe")
    return codes


def _coverage(universe, clocks, cutoff, *, moneyflow, standard, phase, excluded=None):
    # A near-expiry quote can still become stale during the write itself.
    current = {code for code, stamp in clocks.items() if stamp >= cutoff}
    sh_sz = {code for code in universe if code.startswith(("sh.", "sz."))}

    def stats(codes):
        n = len(codes)
        actual = len(current.intersection(codes))
        reasons = Counter(
            "expired_before_publication" if code in clocks else (excluded or {}).get(code, "no_usable_row")
            for code in codes.difference(current)
        )
        return {"expected": n, "covered": actual, "missing": n - actual,
                "missing_by_reason": dict(reasons),
                "coverage": actual / n if n else None, "passed": n > 0 and actual * 100 >= n * 98}

    # THS is a collection-only feed. A diagnostic SH/SZ write never implies
    # all-market coverage, nor verified provider time, even with 100% rows.
    require_all = not moneyflow or standard
    audit = {"phase": phase, "universe_id": fingerprint(sorted(universe)),
             "scope": "all" if require_all else "sh_sz_diagnostic",
             "all": stats(universe), "sh_sz": stats(sh_sz),
             "sh": stats({code for code in sh_sz if code.startswith("sh.")}),
             "sz": stats({code for code in sh_sz if code.startswith("sz.")}),
             "bj": stats({code for code in universe if code.startswith("bj.")}),
             "provider_time_verified": not moneyflow}
    if not audit["sh_sz"]["passed"] or (require_all and not audit["all"]["passed"]):
        raise CoverageError(audit)
    return audit


def _verify_writes(cursor, batch_id, day, count, moneyflow):
    # The snapshot table is small. Probe precisely one indexed minute key per
    # snapshot row, with a constant partition date; never scan minute history.
    prefix = "stock_realtime_moneyflow" if moneyflow else "stock_realtime"
    key = "uniq_realtime_moneyflow_intraday_minute" if moneyflow else "uniq_realtime_intraday_minute"
    clock_match = "AND m.provider_observed_at <=> s.provider_observed_at AND m.source=s.source" if moneyflow else ""
    cursor.execute(f"""
        SELECT COUNT(*), COUNT(m.code)
        FROM {prefix}_snapshot s
        LEFT JOIN {prefix}_intraday m FORCE INDEX ({key})
          ON m.trade_date=%s AND m.code=s.code
         AND m.quote_minute=TIMESTAMPADD(SECOND, -SECOND(s.quote_time), s.quote_time)
         AND m.batch_id=s.batch_id AND m.received_at=s.received_at AND m.quote_time=s.quote_time
         {clock_match}
        WHERE s.trade_date=%s AND s.batch_id=%s
    """, (day, day, batch_id))
    if cursor.fetchone() != (count, count):
        raise ValueError("incomplete realtime snapshot or minute publication")


def _require_live_clocks(clocks, cutoff):
    if min(clocks.values()) < cutoff:
        raise ValueError("authorized moneyflow batch expired")


def _verify_flow_order(cursor, batch_id, now, clocks):
    # Keep comparison bounded to the retained day. Do not let a newly
    # timestamped envelope re-publish an earlier upstream batch or source clock.
    cursor.execute("""
        SELECT MAX(provider_observed_at), SUM(batch_id=%s)
        FROM stock_realtime_moneyflow_intraday WHERE trade_date=%s
    """, (batch_id, now.date()))
    last_clock, reused = cursor.fetchone()
    if reused or (last_clock is not None and min(clocks.values()) <= last_clock):
        raise ValueError("reused or non-increasing authorized moneyflow batch")


@contextmanager
def publication(owner, name, *, clocks, audit, standard=False, excluded=None,
                restrict_universe=False, verified_flow=False, **guard):
    """No second connection: disconnect before COMMIT also loses the transaction.
    GET_LOCK survives COMMIT. The outer lock context releases it only afterwards.
    """
    require_owner(owner, name)
    conn = owner.conn
    try:
        if conn.get_autocommit():
            raise RuntimeError("realtime publication requires a transaction")
        with conn.cursor(Cursor) as cursor:
            now = check_publication(cursor, owner, before=True, **guard)
            if verified_flow:
                _require_live_clocks(clocks, now - guard["ttl"])
                _verify_flow_order(cursor, guard["batch_id"], now, clocks)
            universe = _universe(cursor, now.date())
            if restrict_universe and not universe.issuperset(clocks):
                raise ValueError("unexpected stock in fallback batch")
            _coverage(universe, clocks, now - guard["ttl"], moneyflow=guard["moneyflow"],
                      standard=standard, phase="before_write", excluded=excluded)
            yield cursor
            _verify_writes(cursor, guard["batch_id"], now.date(), len(clocks), guard["moneyflow"])
            now = check_publication(cursor, owner, before=False, **guard)
            if verified_flow:
                _require_live_clocks(clocks, now - guard["ttl"])
            audit.update(_coverage(universe, clocks, now - guard["ttl"], moneyflow=guard["moneyflow"],
                                   standard=standard, phase="before_commit", excluded=excluded))
            if verified_flow:
                audit["provider_time_verified"] = True
        try:
            conn.commit()
        except Exception as exc:
            raise CommitUnconfirmed("realtime commit unconfirmed; reconcile batch ID before retry") from exc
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
