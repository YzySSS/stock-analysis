"""Additive research sidecars. No dependency from operational data to research."""
from app.shared.db import mysql_maintenance_conn


PROJECTION_DDL = (
    """CREATE TABLE IF NOT EXISTS research_projection_manifest (
        snapshot_id VARCHAR(96) NOT NULL,
        projection_version VARCHAR(24) NOT NULL,
        input_view_hash CHAR(64) NOT NULL,
        projection_hash CHAR(64) NOT NULL,
        row_count INT UNSIGNED NOT NULL,
        summary_json JSON NOT NULL,
        PRIMARY KEY(snapshot_id,projection_version)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
    """CREATE TABLE IF NOT EXISTS research_candidate_projection (
        snapshot_id VARCHAR(96) NOT NULL,
        projection_version VARCHAR(24) NOT NULL,
        code VARCHAR(32) NOT NULL,
        score_rank INT UNSIGNED NOT NULL,
        pool VARCHAR(24) NULL,
        pool_rank INT UNSIGNED NULL,
        signal_id CHAR(64) NOT NULL,
        payload_json JSON NOT NULL,
        PRIMARY KEY(snapshot_id,projection_version,code),
        UNIQUE KEY uq_projection_signal(signal_id),
        UNIQUE KEY uq_projection_rank(snapshot_id,projection_version,score_rank)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
    """CREATE TABLE IF NOT EXISTS research_signal_head (
        scope_key CHAR(64) PRIMARY KEY,
        group_key CHAR(64) NOT NULL,
        signal_id CHAR(64) NULL,
        decision_at DATETIME(6) NULL,
        KEY ix_signal_group(group_key)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
    """CREATE TABLE IF NOT EXISTS research_signal_event (
        signal_id CHAR(64) NOT NULL,
        event_type VARCHAR(24) NOT NULL,
        related_id CHAR(64) NULL,
        event_at DATETIME(6) NOT NULL,
        PRIMARY KEY(signal_id,event_type)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
)


def ensure_research_batch_schema() -> dict:
    from app.orchestration.forward_cohort_schema import ensure_forward_cohort_schema
    from app.orchestration.observation_tape_schema import ensure_observation_tape_schema
    from app.orchestration.provider_receipts_schema import ensure_provider_receipts_schema

    with mysql_maintenance_conn(dict_cursor=True, timeout_seconds=600) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SET SESSION lock_wait_timeout = 5")
            for ddl in PROJECTION_DDL:
                cursor.execute(ddl)
            ensure_forward_cohort_schema(cursor)
            ensure_observation_tape_schema(cursor)
            ensure_provider_receipts_schema(cursor)
    return {"status": "ok", "schema": "research_batch_a"}
