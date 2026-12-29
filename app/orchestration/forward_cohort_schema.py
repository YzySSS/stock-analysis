"""Append-only intraday observations; never update opening campaigns or v1."""
from __future__ import annotations


def ensure_forward_cohort_schema(cursor) -> None:
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS research_forward_cohort (
            epoch VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
            start_on DATE NOT NULL,
            registered_at DATETIME(6) NOT NULL,
            protocol_sha256 CHAR(64) NOT NULL,
            identity_sha256 CHAR(64) NOT NULL,
            identity_json JSON NOT NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS research_snapshot_visibility (
            snapshot_id VARCHAR(96) PRIMARY KEY,
            epoch VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
            strategy_id VARCHAR(64) NOT NULL,
            strategy_version VARCHAR(32) NOT NULL,
            decision_at DATETIME(6) NOT NULL,
            published_at DATETIME(6) NOT NULL,
            visible_at DATETIME(6) NOT NULL,
            manual_run_id VARCHAR(64) NULL,
            identity_sha256 CHAR(64) NOT NULL,
            KEY ix_visibility_asof (epoch, strategy_id, manual_run_id, decision_at, visible_at)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS research_forward_observation (
            epoch VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
            observation_day DATE NOT NULL,
            slot_key VARCHAR(72) NOT NULL,
            strategy_id VARCHAR(64) NOT NULL,
            strategy_version VARCHAR(32) NOT NULL,
            scheduled_at DATETIME(6) NULL,
            observed_at DATETIME(6) NOT NULL,
            run_id VARCHAR(64) NULL,
            snapshot_id VARCHAR(96) NULL,
            decision_at DATETIME(6) NULL,
            published_at DATETIME(6) NULL,
            snapshot_visible_at DATETIME(6) NULL,
            first_visible_at DATETIME(6) NULL,
            expires_at DATETIME(6) NULL,
            state VARCHAR(48) NOT NULL,
            evidence_json JSON NOT NULL,
            PRIMARY KEY (epoch, observation_day, slot_key, strategy_id),
            UNIQUE KEY uq_forward_manual_run (run_id),
            KEY ix_forward_snapshot (snapshot_id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """)
