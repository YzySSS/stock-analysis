"""The provider plan and the observation journal have no update path."""
from __future__ import annotations


def ensure_provider_receipts_schema(cursor):
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS provider_schedule_slot (
            slot_at DATETIME NOT NULL,
            dataset VARCHAR(16) NOT NULL,
            eligible TINYINT(1) NOT NULL,
            calendar_open TINYINT(1) NOT NULL,
            schedule_version VARCHAR(48) NOT NULL,
            schedule_hash CHAR(64) NOT NULL,
            routing_hash CHAR(64) NOT NULL,
            registered_at DATETIME(6) NOT NULL,
            PRIMARY KEY (slot_at, dataset)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """)
    # Do not FK to the plan. A lost registration must not hide actual attempts.
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS provider_attempt_receipt (
            slot_at DATETIME NOT NULL,
            dataset VARCHAR(16) NOT NULL,
            run_id VARCHAR(80) NOT NULL,
            attempt_no SMALLINT UNSIGNED NOT NULL,
            event_kind VARCHAR(16) NOT NULL,
            attempt_id CHAR(64) NOT NULL,
            retry_parent_id CHAR(64) NULL,
            routing_hash CHAR(64) NOT NULL,
            provider VARCHAR(80) NOT NULL,
            batch_id VARCHAR(80) NULL,
            started_at DATETIME(6) NOT NULL,
            finished_at DATETIME(6) NULL,
            collected_at DATETIME(6) NULL,
            received_at DATETIME(6) NULL,
            source_min DATETIME(6) NULL,
            source_max DATETIME(6) NULL,
            published_at DATETIME(6) NULL,
            outcome VARCHAR(40) NOT NULL,
            evidence_json JSON NOT NULL,
            PRIMARY KEY (slot_at, dataset, run_id, attempt_no, event_kind),
            UNIQUE KEY uq_attempt_event (attempt_id, event_kind),
            KEY idx_provider_batch (dataset, batch_id, event_kind),
            KEY idx_provider_run (dataset, run_id, event_kind)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """)
