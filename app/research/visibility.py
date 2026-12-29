"""Post-commit visibility witnesses. Never equate publication with user exposure."""
from __future__ import annotations

import logging
import os
import re
from datetime import datetime, time, timedelta

from app.shared.db import mysql_conn
from app.shared.market_clock import SHANGHAI_TZ, to_shanghai_wall_clock
from app.shared.settings import _get_bool_env

logger = logging.getLogger(__name__)


def enabled() -> bool:
    return _get_bool_env("RESEARCH_FORWARD_ENABLED", False)


def epoch_name() -> str:
    value = os.getenv("RESEARCH_FORWARD_EPOCH", "").strip()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", value):
        raise ValueError("RESEARCH_FORWARD_EPOCH requires an independent cohort ID")
    return value


def database_time(cursor) -> datetime:
    """Use a single Shanghai wall clock for registration, sampling and receipt stamps."""
    cursor.execute("SELECT UTC_TIMESTAMP(6) + INTERVAL 8 HOUR AS shanghai_now")
    now = cursor.fetchone()["shanghai_now"]
    if abs(now - datetime.now(SHANGHAI_TZ).replace(tzinfo=None)) > timedelta(seconds=3):
        raise RuntimeError("research clock mismatch")
    return now


def record_snapshot_visibility(payload: dict, *, manual_run_id: str | None = None) -> None:
    """Called only after commit. A missing/late witness is a gap, never inferred by GET."""
    try:
        if not enabled():
            return
        from app.research.forward_cohort import cohort_state, runtime_identity

        epoch = epoch_name()
        decision = to_shanghai_wall_clock(payload["decision_as_of"])
        published = to_shanghai_wall_clock(payload["published_at"])
        with mysql_conn() as conn, conn.cursor() as cur:
            visible = database_time(cur)
            if not decision <= published <= visible:
                raise ValueError("invalid post-commit receipt")
            identity = runtime_identity()
            issue = cohort_state(cur, epoch, decision, identity)
            if issue:
                if issue != "before_start":
                    logger.warning("snapshot visibility blocked: %s", issue)
                return
            cur.execute("""
                INSERT INTO research_snapshot_visibility
                    (snapshot_id, epoch, strategy_id, strategy_version, decision_at,
                     published_at, visible_at, manual_run_id, identity_sha256)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON DUPLICATE KEY UPDATE snapshot_id=snapshot_id
            """, (payload["snapshot_id"], epoch, payload["strategy_id"], payload["strategy_version"],
                  decision, published, visible, manual_run_id, identity["digest"]))
    except Exception as exc:
        # This is a separate diagnostic transaction; the snapshot is already published.
        logger.error("post-commit visibility unavailable (%s)", type(exc).__name__)


def entry_clock_allows(*, decision: datetime, visible: datetime | None,
                       confirmed_at: datetime | None, opportunity: datetime,
                       expires: datetime) -> bool:
    """Temporal condition only, never permission to trade. Missing clocks fail closed."""
    if visible is None or confirmed_at is None:
        return False
    decision, visible, confirmed_at, opportunity, expires = map(
        to_shanghai_wall_clock, (decision, visible, confirmed_at, opportunity, expires)
    )
    continuous = ((time(9, 30) <= decision.time() <= opportunity.time() < time(11, 30))
                  or (time(13) <= decision.time() <= opportunity.time() < time(14, 57)))
    return (continuous and decision <= visible and decision <= confirmed_at < opportunity < expires
            and max(decision + timedelta(seconds=60), visible) <= opportunity
            and decision.date() == opportunity.date()
            and opportunity < decision + timedelta(minutes=5))
