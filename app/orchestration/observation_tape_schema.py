"""Immutable research registrations, sealed manifests and bounded day/code objects."""

TABLES = ("research_tape_target", "research_tape_day", "research_tape_slice")


def ensure_observation_tape_schema(cursor):
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS research_tape_target (
            snapshot_id VARCHAR(96) NOT NULL PRIMARY KEY,
            decision_at DATETIME(6) NOT NULL,
            registered_at DATETIME(6) NOT NULL,
            status VARCHAR(24) NOT NULL,
            codes_json JSON NOT NULL,
            codes_sha256 CHAR(64) NOT NULL,
            KEY idx_tape_decision (decision_at, status)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS research_tape_day (
            trade_date DATE NOT NULL PRIMARY KEY,
            status VARCHAR(24) NOT NULL,
            summary_json JSON NOT NULL,
            summary_sha256 CHAR(64) NOT NULL,
            sealed_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS research_tape_slice (
            trade_date DATE NOT NULL,
            code VARCHAR(16) NOT NULL,
            status VARCHAR(24) NOT NULL,
            reasons_json JSON NOT NULL,
            payload_gzip MEDIUMBLOB,
            payload_sha256 CHAR(64),
            PRIMARY KEY (trade_date, code)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """)
    return {"status": "ok", "tables": list(TABLES)}
