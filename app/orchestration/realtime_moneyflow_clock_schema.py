"""Record receipt independently of first insert; never estimate it for old rows."""
from __future__ import annotations

from app.shared.db import mysql_maintenance_conn


TABLES = ("stock_realtime_moneyflow_snapshot", "stock_realtime_moneyflow_intraday")
COLUMNS = {
    "batch_id": "varchar(64)",
    "received_at": "datetime(6)",
    "provider_observed_at": "datetime(6)",
}


def ensure_realtime_moneyflow_clock_schema() -> dict:
    added = {}
    with mysql_maintenance_conn(dict_cursor=True, timeout_seconds=600) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SET SESSION lock_wait_timeout = 5")
            for table in TABLES:
                cursor.execute(
                    """
                    SELECT COLUMN_NAME AS name, COLUMN_TYPE AS col_type,
                           IS_NULLABLE AS is_nullable, COLUMN_DEFAULT AS default_value
                    FROM information_schema.COLUMNS
                    WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s
                    """,
                    (table,),
                )
                existing = {row["name"]: row for row in cursor.fetchall()}
                missing = []
                for name, col_type in COLUMNS.items():
                    if name not in existing:
                        missing.append(name)
                        continue
                    row = existing[name]
                    if (row["col_type"].lower() != col_type
                            or row["is_nullable"] != "YES"
                            or row["default_value"] is not None):
                        raise RuntimeError(f"incompatible existing column {table}.{name}")
                if missing:
                    changes = ", ".join(
                        f"ADD COLUMN {name} {COLUMNS[name]} NULL DEFAULT NULL" for name in missing
                    )
                    # A server without online add-column support must fail the
                    # migration rather than silently block live collectors.
                    cursor.execute(f"ALTER TABLE {table} {changes}, ALGORITHM=INPLACE, LOCK=NONE")
                added[table] = missing
    return {"status": "ok", "added": added}
