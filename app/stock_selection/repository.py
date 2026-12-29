from __future__ import annotations

import json
from contextlib import AbstractContextManager
from datetime import date
from typing import Any, Callable, Sequence

from app.data_ingestion.market_opinion_repository import hydrate_sector_opinion_rows
from app.data_ingestion.providers.contracts import fingerprint
from app.shared.db import mysql_conn, mysql_read_conn
from app.stock_selection.source_windows import daily_valid_sql, moneyflow_window_sql, quote_window_sql


ConnectionFactory = Callable[..., AbstractContextManager]


class SelectionRepository:
    """Persistence boundary for selection runs, candidates and saved results."""

    # Keep the result blob off the list, SSE, polling and duplicate-submit paths.
    RUN_SUMMARY_COLUMNS = """
        run_id, strategy_id, instrument_type, market_board, max_picks, score_threshold,
        save_requested, status, phase, progress_pct, estimated_seconds_left,
        result_count, request_json, idempotency_date, worker_id, locked_at,
        worker_heartbeat_at, cancel_requested, attempt_count, max_attempts, error_code,
        error_message, started_at, finished_at, created_at, updated_at
    """

    BOARD_FILTERS = {
        "all": "",
        "star": " AND sb.code LIKE 'sh.688%%' ",
        "chinext": " AND sb.code LIKE 'sz.300%%' ",
        "bse": " AND sb.code LIKE 'bj.%%' ",
        "main": " AND ((sb.code LIKE 'sh.6%%' AND sb.code NOT LIKE 'sh.688%%') OR sb.code REGEXP '^sz\\.(000|001|002)') ",
    }

    def __init__(
        self,
        connection_factory: ConnectionFactory | None = None,
        read_connection_factory: ConnectionFactory | None = None,
        replay_evidence: dict | None = None,
        audited_trade_date: date | None = None,
    ) -> None:
        self._connection_factory = connection_factory or mysql_conn
        self._replay_evidence = replay_evidence
        self._audited_trade_date = audited_trade_date
        # A borrowed connection (the snapshot materializer) must keep reads in
        # the caller's REPEATABLE READ transaction. Normal reads use the
        # rollback-on-exit context and never issue meaningless commits.
        self._read_connection_factory = (
            read_connection_factory or connection_factory or mysql_read_conn
        )

    def _connect(self, *, dict_cursor: bool = True):
        return self._connection_factory(dict_cursor=dict_cursor)

    def _read_connect(self, *, dict_cursor: bool = True):
        return self._read_connection_factory(dict_cursor=dict_cursor)

    @classmethod
    def market_board_filter_sql(cls, market_board: str) -> str:
        try:
            return cls.BOARD_FILTERS[market_board]
        except KeyError as exc:
            raise ValueError(f"unsupported market board: {market_board}") from exc

    def count_instruments(self, instrument_type: str) -> int:
        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT COUNT(*) AS count FROM stock_basic WHERE instrument_type = %s",
                    (instrument_type,),
                )
                return int((cursor.fetchone() or {}).get("count") or 0)

    def latest_result_run_meta(
        self,
        instrument_type: str,
        *,
        run_id: str | None = None,
        strategy_id: str | None = None,
    ) -> dict[str, Any]:
        sql = """
        SELECT
            sr.run_id,
            sr.trade_date,
            sr.strategy_id,
            MAX(sr.created_at) AS created_at
        FROM selection_result sr
        INNER JOIN stock_basic sb ON sr.code = sb.code
        WHERE sb.instrument_type = %s
        """
        params: list[Any] = [instrument_type]
        if run_id:
            sql += " AND sr.run_id = %s"
            params.append(run_id)
        elif strategy_id:
            sql += """
            AND sr.run_id = (
                SELECT sr2.run_id
                FROM selection_result sr2
                INNER JOIN stock_basic sb2 ON sr2.code = sb2.code
                WHERE sb2.instrument_type = %s
                  AND sr2.strategy_id = %s
                ORDER BY sr2.created_at DESC, sr2.id DESC
                LIMIT 1
            )
            """
            params.extend([instrument_type, strategy_id])
        else:
            sql += """
            AND sr.run_id = (
                SELECT sr2.run_id
                FROM selection_result sr2
                INNER JOIN stock_basic sb2 ON sr2.code = sb2.code
                WHERE sb2.instrument_type = %s
                ORDER BY sr2.created_at DESC, sr2.id DESC
                LIMIT 1
            )
            """
            params.append(instrument_type)
        sql += " GROUP BY sr.run_id, sr.trade_date, sr.strategy_id ORDER BY created_at DESC LIMIT 1"

        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, params)
                return cursor.fetchone() or {}

    def create_run(
        self,
        *,
        run_id: str,
        strategy_id: str,
        instrument_type: str,
        market_board: str | None,
        max_picks: int,
        score_threshold: float | None,
        idempotency_key: str,
        idempotency_date: Any,
        max_attempts: int,
        estimated_seconds_left: int,
        request_json: str,
    ) -> None:
        with self._connect(dict_cursor=False) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO selection_run (
                        run_id, strategy_id, instrument_type, market_board, max_picks, score_threshold,
                        save_requested, status, idempotency_key, active_idempotency_key, idempotency_date,
                        cancel_requested, attempt_count, max_attempts,
                        phase, progress_pct, estimated_seconds_left, request_json
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s,
                        0, 'queued', %s, %s, %s,
                        0, 0, %s,
                        '任务已提交', 0, %s, %s
                    )
                    """,
                    (
                        run_id,
                        strategy_id,
                        instrument_type,
                        market_board,
                        max_picks,
                        score_threshold,
                        idempotency_key,
                        idempotency_key,
                        idempotency_date,
                        max_attempts,
                        estimated_seconds_left,
                        request_json,
                    ),
                )

    def get_run(self, run_id: str, *, include_result: bool = True) -> dict[str, Any] | None:
        columns = self.RUN_SUMMARY_COLUMNS
        if include_result:
            columns += ", result_json"
        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(f"SELECT {columns} FROM selection_run WHERE run_id=%s", (run_id,))
                return cursor.fetchone()

    def list_runs(self, limit: int) -> list[dict[str, Any]]:
        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    f"""
                    SELECT {self.RUN_SUMMARY_COLUMNS}
                    FROM selection_run
                    ORDER BY id DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
                return cursor.fetchall() or []

    def latest_data_trade_date(self) -> Any:
        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT MAX(trade_date) AS trade_date FROM daily_kline")
                return (cursor.fetchone() or {}).get("trade_date")

    def get_active_run_by_idempotency(self, idempotency_key: str) -> dict[str, Any] | None:
        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    f"""
                    SELECT {self.RUN_SUMMARY_COLUMNS}
                    FROM selection_run
                    WHERE active_idempotency_key=%s
                      AND status IN ('queued', 'running')
                    ORDER BY id DESC
                    LIMIT 1
                    """,
                    (idempotency_key,),
                )
                return cursor.fetchone()

    def average_recent_runtime(
        self,
        *,
        strategy_id: str,
        instrument_type: str,
        max_seconds: int,
    ) -> Any:
        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT AVG(TIMESTAMPDIFF(SECOND, started_at, finished_at)) AS avg_seconds
                    FROM (
                        SELECT started_at, finished_at
                        FROM selection_run
                        WHERE status='success'
                          AND strategy_id=%s
                          AND instrument_type=%s
                          AND started_at IS NOT NULL
                          AND finished_at IS NOT NULL
                          AND TIMESTAMPDIFF(SECOND, started_at, finished_at) BETWEEN 2 AND %s
                        ORDER BY id DESC
                        LIMIT 12
                    ) recent_runs
                    """,
                    (strategy_id, instrument_type, max_seconds),
                )
                return (cursor.fetchone() or {}).get("avg_seconds")

    def mark_execution_stage(self, run_id: str, worker_id: str) -> bool:
        with self._connect(dict_cursor=False) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE selection_run
                    SET phase='策略计算中', progress_pct=10, worker_heartbeat_at=NOW()
                    WHERE run_id=%s AND status='running' AND worker_id=%s
                    """,
                    (run_id, worker_id),
                )
                return cursor.rowcount == 1

    def finish_success(
        self,
        *,
        run_id: str,
        worker_id: str,
        result_count: int,
        result_json: str,
    ) -> bool:
        with self._connect(dict_cursor=False) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE selection_run
                    SET status='success', phase='运行完成', progress_pct=100, estimated_seconds_left=0,
                        result_count=%s, result_json=%s, error_code=NULL, error_message=NULL,
                        finished_at=NOW(), worker_heartbeat_at=NOW(), active_idempotency_key=NULL
                    WHERE run_id=%s AND status='running' AND worker_id=%s AND cancel_requested=0
                    """,
                    (result_count, result_json, run_id, worker_id),
                )
                return cursor.rowcount == 1

    def finish_failed(
        self,
        *,
        run_id: str,
        worker_id: str,
        error_code: str,
        error_message: str,
    ) -> bool:
        with self._connect(dict_cursor=False) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE selection_run
                    SET status='failed', phase='运行失败', estimated_seconds_left=0,
                        error_code=%s, error_message=%s, finished_at=NOW(),
                        worker_heartbeat_at=NOW(), active_idempotency_key=NULL
                    WHERE run_id=%s AND status='running' AND worker_id=%s
                    """,
                    (error_code, error_message[:2000], run_id, worker_id),
                )
                return cursor.rowcount == 1

    def load_market_opinion_rows(
        self,
        *,
        requested_as_of: str | None,
        latest_candidate_trade_date: str | None,
        allowed_sector_types: Sequence[str] | None = None,
        excluded_sector_names: Sequence[str] | None = None,
        decision_as_of: Any | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        sector_filters: list[str] = []
        sector_filter_params: list[Any] = []
        normalized_types = sorted({str(value).strip() for value in (allowed_sector_types or []) if str(value).strip()})
        normalized_excluded = sorted({str(value).strip() for value in (excluded_sector_names or []) if str(value).strip()})
        if normalized_types:
            placeholders = ",".join(["%s"] * len(normalized_types))
            sector_filters.append(f"sector_type IN ({placeholders})")
            sector_filter_params.extend(normalized_types)
        if normalized_excluded:
            placeholders = ",".join(["%s"] * len(normalized_excluded))
            sector_filters.append(f"sector_name NOT IN ({placeholders})")
            sector_filter_params.extend(normalized_excluded)
        sector_filter_sql = "" if not sector_filters else "\n              AND " + "\n              AND ".join(sector_filters)
        point_in_time = decision_as_of or requested_as_of
        if requested_as_of:
            sql = f"""
            SELECT id, payload_version, trade_date, sector_type, sector_name, as_of_datetime, sector_score, weighted_impact_score,
                   news_count, source_count, stock_count, positive_news_count, negative_news_count,
                   top_stocks_json, top_news_json, source_json
            FROM sector_opinion_daily
            WHERE as_of_datetime = (
                SELECT MAX(as_of_datetime)
                FROM sector_opinion_daily
                WHERE as_of_datetime <= %s
                  AND created_at <= %s
                  AND updated_at <= %s
            )
            {sector_filter_sql}
            ORDER BY sector_score DESC
            LIMIT 30
            """
            params: Sequence[Any] = (
                requested_as_of,
                point_in_time,
                point_in_time,
                *sector_filter_params,
            )
        else:
            sql = f"""
            SELECT id, payload_version, trade_date, sector_type, sector_name, as_of_datetime, sector_score, weighted_impact_score,
                   news_count, source_count, stock_count, positive_news_count, negative_news_count,
                   top_stocks_json, top_news_json, source_json
            FROM sector_opinion_daily
            WHERE as_of_datetime = (
                SELECT MAX(as_of_datetime)
                FROM sector_opinion_daily
                WHERE (%s IS NULL OR trade_date >= %s)
            )
            {sector_filter_sql}
            ORDER BY sector_score DESC
            LIMIT 30
            """
            params = (latest_candidate_trade_date, latest_candidate_trade_date, *sector_filter_params)

        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, params)
                sectors = cursor.fetchall() or []
                if point_in_time:
                    cursor.execute(
                        """
                        SELECT sector_type, sector_name, net_amount, pct_chg, quote_time,
                               created_at AS received_at, source, source_unit
                        FROM market_sector_fund_flow_snapshot
                        WHERE trade_date = (
                            SELECT MAX(trade_date)
                            FROM market_sector_fund_flow_snapshot
                            WHERE quote_time <= %s AND created_at <= %s AND updated_at <= %s
                        )
                          AND quote_time <= %s
                          AND created_at <= %s
                          AND updated_at <= %s
                          AND quote_time >= DATE_SUB((
                              SELECT MAX(quote_time)
                              FROM market_sector_fund_flow_snapshot
                              WHERE quote_time <= %s AND created_at <= %s AND updated_at <= %s
                          ), INTERVAL 20 MINUTE)
                        """,
                        (point_in_time,) * 9,
                    )
                else:
                    cursor.execute(
                        """
                        SELECT sector_type, sector_name, net_amount, pct_chg, quote_time,
                               created_at AS received_at, source, source_unit
                        FROM market_sector_fund_flow_snapshot
                        WHERE trade_date = (SELECT MAX(trade_date) FROM market_sector_fund_flow_snapshot)
                          AND quote_time >= DATE_SUB((SELECT MAX(quote_time) FROM market_sector_fund_flow_snapshot), INTERVAL 20 MINUTE)
                        """
                    )
                fund_rows = cursor.fetchall() or []
            # The normalized news, stocks and sources must share the caller's
            # read view even if a refresh commits during paired evaluation.
            hydrate_sector_opinion_rows(sectors, connection=conn, replay_evidence=self._replay_evidence)
        return sectors, fund_rows

    def load_sentiment_v06_event_rows(
        self,
        *,
        codes: Sequence[str],
        decision_as_of: Any,
        max_rows_per_code: int = 20,
    ) -> list[dict[str, Any]]:
        """Read only event revisions and evidence available at the decision."""

        normalized_codes = sorted(
            {str(value).strip() for value in codes if str(value).strip()}
        )[:180]
        if not normalized_codes or decision_as_of is None:
            return []
        placeholders = ",".join(["%s"] * len(normalized_codes))
        per_code_limit = max(1, min(int(max_rows_per_code), 20))
        ledger_clocks = """
            relation.created_at AS relation_recorded_at,
            relation.updated_at AS relation_updated_at,
            revision.created_at AS revision_recorded_at,
            evidence.created_at AS evidence_recorded_at,
        """ if self._replay_evidence is not None else ""
        sql = f"""
        WITH ranked_evidence AS (
        SELECT
            {ledger_clocks}
            relation.relation_id,
            relation.canonical_event_id,
            relation.event_revision,
            relation.code,
            relation.relation_type,
            relation.relation_status,
            relation.relation_score,
            relation.benefit_scale,
            relation.benefit_scale_unit,
            relation.evidence_id AS relation_evidence_id,
            relation.evidence_excerpt AS relation_evidence_excerpt,
            relation.relation_reason,
            relation.is_adverse_veto,
            relation.valid_from,
            relation.valid_until,
            relation.relation_rule_version,
            event.event_type,
            revision.revision_hash,
            revision.content_role,
            revision.direction,
            revision.confirmation_status AS stored_confirmation_status,
            revision.delta_from_previous,
            revision.effective_until,
            revision.facts_json,
            evidence.evidence_id,
            evidence.raw_id,
            evidence.original_news_id,
            evidence.source_id,
            evidence.original_publisher,
            evidence.collection_channel,
            evidence.source_type,
            evidence.credibility_rule_version,
            evidence.credibility_score,
            evidence.impact_score,
            evidence.is_primary_source,
            evidence.is_independent_confirmation,
            evidence.repost_of_evidence_id,
            evidence.source_time,
            evidence.published_at,
            evidence.first_seen_at,
            evidence.received_at,
            evidence.available_at,
            evidence.title,
            evidence.evidence_excerpt,
            evidence.source_url,
            evidence.raw_payload_hash,
            evidence.metadata_json AS evidence_metadata_json,
            ROW_NUMBER() OVER (
                PARTITION BY relation.code
                ORDER BY relation.is_adverse_veto DESC,
                         relation.event_revision DESC,
                         evidence.available_at DESC,
                         evidence.evidence_id
            ) AS row_no
        FROM market_opinion_stock_relation relation
        INNER JOIN market_opinion_event event
          ON event.canonical_event_id=relation.canonical_event_id
        INNER JOIN market_opinion_event_revision revision
          ON revision.canonical_event_id=relation.canonical_event_id
         AND revision.event_revision=relation.event_revision
        INNER JOIN market_opinion_event_evidence evidence
          ON evidence.canonical_event_id=revision.canonical_event_id
         AND evidence.event_revision=revision.event_revision
        WHERE relation.code IN ({placeholders})
          AND relation.valid_from <= %s
          AND (relation.valid_until IS NULL OR relation.valid_until >= %s)
          AND revision.available_at <= %s
          AND revision.received_at <= %s
          AND (revision.source_time IS NULL OR revision.source_time <= %s)
          AND evidence.available_at <= %s
          AND evidence.received_at <= %s
          AND (evidence.source_time IS NULL OR evidence.source_time <= %s)
        )
        SELECT *
        FROM ranked_evidence
        WHERE row_no <= %s
        ORDER BY code, canonical_event_id, event_revision DESC,
                 available_at, evidence_id
        """
        params: list[Any] = [
            *normalized_codes,
            decision_as_of,
            decision_as_of,
            decision_as_of,
            decision_as_of,
            decision_as_of,
            decision_as_of,
            decision_as_of,
            decision_as_of,
            per_code_limit,
        ]
        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, params)
                rows = cursor.fetchall() or []
        if self._replay_evidence is not None:
            # Preserve join keys and independent DB clocks without adding
            # ancillary proof fields to the frozen selector's candidate hash.
            links = []
            for row in rows:
                link = {key: row.get(key) for key in (
                    "code", "relation_id", "relation_evidence_id", "valid_from", "valid_until",
                    "canonical_event_id", "event_revision", "revision_hash", "evidence_id",
                    "raw_id", "raw_payload_hash", "source_id", "original_news_id",
                )}
                for field in ("relation_recorded_at", "relation_updated_at",
                              "revision_recorded_at", "evidence_recorded_at"):
                    link[field] = row.pop(field, None)
                links.append(link)
            self._replay_evidence["ledger_refs"] = links
        return rows

    def capture_news_runs(self, decision):
        """Pin task identities at read time, not by rescanning an archive directory.

        Only same-day independent collector receipts are accepted. Anything
        outside this bounded scope retains missing proof, never a made-up clock.
        """
        if self._replay_evidence is None:
            return
        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT run_id, metadata_json
                    FROM task_run_log
                    WHERE task_name='market_opinion_update'
                      AND status IN ('success','partial_success')
                      AND created_at >= DATE(%s) AND finished_at < %s
                    ORDER BY id DESC LIMIT 65
                    """,
                    (decision, decision.replace(microsecond=0)),
                )
                rows = cursor.fetchall() or []
        refs = {}
        for row in rows:
            metadata = row.get("metadata_json")
            if isinstance(metadata, str):
                metadata = json.loads(metadata)
            # A marker-only log no longer carries summary_published; ignoring
            # it could turn a missing independent news version into a pass.
            if not isinstance(metadata, dict) or "_task_log_metadata" in metadata:
                self._replay_evidence["news_runs"] = {"status": "truncated"}
                return
            if not metadata.get("summary_published"):
                continue
            key = row.get("run_id")
            if not key or key in refs or metadata.get("run_id") != key:
                self._replay_evidence["news_runs"] = {"status": "ambiguous"}
                return
            refs[key] = fingerprint(metadata)
        self._replay_evidence["news_runs"] = {
            "status": "truncated" if len(rows) > 64 else "complete",
            "scope": "same_day_visible_summaries",
            "receipts": refs,
        }

    def load_sentiment_v06_direct_candidate_codes(
        self,
        *,
        decision_as_of: Any,
        max_codes: int = 180,
    ) -> list[str]:
        """Recall current direct-catalyst names before theme-pool truncation."""

        if decision_as_of is None:
            return []
        bounded_limit = max(1, min(int(max_codes), 180))
        sql = f"""
        SELECT relation.code
        FROM market_opinion_stock_relation relation
        INNER JOIN market_opinion_event event
          ON event.canonical_event_id=relation.canonical_event_id
        INNER JOIN market_opinion_event_revision revision
          ON revision.canonical_event_id=relation.canonical_event_id
         AND revision.event_revision=relation.event_revision
        WHERE relation.relation_status IN ('confirmed', 'confirmed_primary')
          AND relation.relation_type='direct_business'
          AND revision.content_role IN ('original_catalyst', 'catalyst_update')
          AND revision.direction='positive'
          AND relation.valid_from <= %s
          AND (relation.valid_until IS NULL OR relation.valid_until >= %s)
          AND revision.available_at <= %s
          AND revision.received_at <= %s
          AND (revision.source_time IS NULL OR revision.source_time <= %s)
        GROUP BY relation.code
        ORDER BY MAX(relation.relation_score) DESC,
                 MAX(relation.valid_from) DESC,
                 relation.code
        LIMIT {bounded_limit}
        """
        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, (decision_as_of,) * 5)
                return [
                    str(row.get("code") or "").strip()
                    for row in cursor.fetchall() or []
                    if str(row.get("code") or "").strip()
                ]

    def load_sentiment_v06_intraday_rows(
        self,
        *,
        codes: Sequence[str],
        decision_as_of: Any,
        window_minutes: int,
    ) -> list[dict[str, Any]]:
        """Load a bounded, partition-pruned minute path for mapped v0.6 names."""

        normalized_codes = sorted(
            {str(value).strip() for value in codes if str(value).strip()}
        )[:180]
        if not normalized_codes or decision_as_of is None:
            return []
        bounded_window = max(5, min(int(window_minutes), 120))
        decision_date = (
            decision_as_of.date()
            if hasattr(decision_as_of, "date") and not isinstance(decision_as_of, str)
            else str(decision_as_of)[:10]
        )
        placeholders = ",".join(["%s"] * len(normalized_codes))
        evidence_column = ", created_at" if self._replay_evidence is not None else ""
        sql = f"""
        SELECT code, trade_date, quote_time, quote_minute, latest_price,
               pre_close, open_price, high_price, low_price, volume, amount,
               batch_id, received_at, freshness_seconds, is_stale, source{evidence_column}
        FROM stock_realtime_intraday
        WHERE trade_date=%s
          AND code IN ({placeholders})
          AND quote_time > DATE_SUB(%s, INTERVAL {bounded_window} MINUTE)
          AND quote_time <= %s
          AND received_at <= %s
          AND created_at <= %s
          AND COALESCE(is_stale, 0)=0
        ORDER BY code, quote_time, received_at
        """
        params: list[Any] = [
            decision_date,
            *normalized_codes,
            decision_as_of,
            decision_as_of,
            decision_as_of,
            decision_as_of,
        ]
        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, params)
                rows = cursor.fetchall() or []
                if self._replay_evidence is not None:
                    # Keep exact inputs, not derived path summaries. Reuse this
                    # bounded SQL only; never re-read mutable minute rows later.
                    self._replay_evidence["minute_rows"] = [dict(row) for row in rows]
                    for row in rows:
                        row.pop("created_at", None)
                return rows

    def load_candidate_rows(
        self,
        *,
        daily_kline_operator: str | None,
        cutoff_date: str | None,
        use_pit_fundamental: bool,
        fundamental_date_operator: str,
        fundamental_as_of_date: str,
        use_realtime: bool,
        use_current_popularity: bool,
        instrument_type: str,
        market_board: str,
        candidate_limit: int | None,
        decision_as_of: Any | None = None,
        expected_realtime_batch_ids: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]:
        daily_kline_latest_filter = ""
        daily_kline_params: list[Any] = []
        technical_feature_filters: list[str] = []
        technical_feature_params: list[Any] = []
        if daily_kline_operator:
            if daily_kline_operator not in {"<", "<="} or not cutoff_date:
                raise ValueError("invalid daily kline cutoff")
            daily_kline_latest_filter = f"WHERE trade_date {daily_kline_operator} %s"
            daily_kline_params.append(cutoff_date)
            technical_feature_filters.append(f"trade_date {daily_kline_operator} %s")
            technical_feature_params.append(cutoff_date)
        if fundamental_date_operator not in {"<", "<="} or not fundamental_as_of_date:
            raise ValueError("invalid fundamental PIT cutoff")
        # PIT fundamentals are intentionally outside the hot sentiment-wide
        # query. They remain available to stock detail/risk workflows, while
        # selection uses event, market, technical, money-flow and chip data.
        fundamental_join_sql = ""
        fundamental_params: list[Any] = []
        market_board_filter = self.market_board_filter_sql(market_board)
        if decision_as_of is not None:
            technical_feature_filters.append("computed_at <= %s")
            technical_feature_params.append(decision_as_of)
        technical_feature_date_filter = (
            "WHERE " + " AND ".join(technical_feature_filters)
            if technical_feature_filters
            else ""
        )
        decision_date = None
        if decision_as_of is not None:
            decision_date = (
                decision_as_of.date()
                if hasattr(decision_as_of, "date") and not isinstance(decision_as_of, str)
                else str(decision_as_of)[:10]
            )
        status_cutoff_sql = "%s" if decision_date is not None else "CURRENT_DATE"
        status_knowledge_sql = ""
        status_params: list[Any] = []
        if decision_date is not None:
            status_params = [decision_date, decision_as_of, decision_as_of]
            status_knowledge_sql = " AND ss2.created_at <= %s AND ss2.updated_at <= %s"

        normalized_batch_ids = sorted(
            {
                str(value).strip()
                for value in (expected_realtime_batch_ids or [])
                if str(value).strip()
            }
        )
        if len(normalized_batch_ids) > 1:
            raise ValueError("selection requires one realtime batch, not a union")
        realtime_filter_sql = realtime_moneyflow_filter_sql = ""
        realtime_params: list[Any] = []
        realtime_moneyflow_params: list[Any] = []
        if use_realtime:
            quote_sql, realtime_params = quote_window_sql(
                decision_as_of,
                pinned_batch_id=normalized_batch_ids[0] if normalized_batch_ids else None,
            )
            flow_sql, realtime_moneyflow_params = moneyflow_window_sql(decision_as_of)
            realtime_filter_sql = f" AND {quote_sql}"
            realtime_moneyflow_filter_sql = f" AND {flow_sql}"

        popularity_filter_sql = ""
        popularity_params: list[Any] = []
        if decision_as_of is not None:
            popularity_filter_sql = """
              AND pop.quote_time <= %s
              AND pop.created_at <= %s
              AND pop.updated_at <= %s
            """
            popularity_params = [decision_as_of] * 3
        technical_feature_projection = """
            ma.ma5,
            ma.ma10,
            ma.ma20,
            ma.ma30,
            ma.ma60,
            ma.close_5d,
            ma.close_20d,
            ma.prev_close_1d,
            ma.max_close_20,
            ma.min_close_20,
            ma.avg_amount_5,
            ma.avg_amount_20,
            ma.median_amount_20,
            ma.kline_count_20,
            ma.kline_count_60,
            ma.std_return_20,
            ma.pct_chg_1d,
            ma.return_5d_pct,
            ma.return_20d_pct,
            ma.latest_amount AS technical_latest_amount,
            ma.amount_ratio_5_20,
            ma.trade_date AS technical_feature_trade_date,
            ma.source_trade_date AS technical_source_trade_date,
        """
        technical_feature_join = f"""
        LEFT JOIN stock_technical_feature_daily ma
          ON ma.code = sb.code
         AND ma.trade_date = (
             SELECT MAX(trade_date)
             FROM stock_technical_feature_daily
             {technical_feature_date_filter}
         )
        """
        daily_join = f"""
        LEFT JOIN (
            SELECT d1.code, d1.trade_date, d1.open, d1.high, d1.low, d1.close, d1.amount
            FROM daily_kline d1
            INNER JOIN (
                SELECT code, MAX(trade_date) AS max_date
                FROM daily_kline
                {daily_kline_latest_filter}
                GROUP BY code
            ) d2 ON d1.code = d2.code AND d1.trade_date = d2.max_date
        ) dk ON sb.code = dk.code
        """
        factor_filter = flow_filter = chip_filter = ""
        lifecycle_filter = name_filter = sentiment_filter = context_filter = ""
        lifecycle_params = name_params = daily_input_params = optional_params = []
        if self._audited_trade_date is not None:
            # The materializer already resolved the completed session in this
            # read view. A missing symbol is not a request for an older close.
            reference = self._audited_trade_date
            if (not decision_as_of or not cutoff_date or not daily_kline_operator
                    or reference > date.fromisoformat(cutoff_date)
                    or (daily_kline_operator == "<" and reference.isoformat() == cutoff_date)):
                raise ValueError("audited trade date is outside the decision cutoff")
            daily_join = f"""
            LEFT JOIN daily_kline dk ON dk.code=sb.code AND dk.trade_date=%s
              AND {daily_valid_sql('daily_kline', 'dk')} AND dk.updated_at<=%s
            """
            daily_kline_params = [reference, decision_as_of]
            technical_feature_join = f"""
            LEFT JOIN stock_technical_feature_daily ma ON ma.code=sb.code
              AND ma.trade_date=dk.trade_date AND {daily_valid_sql('stock_technical_feature_daily', 'ma')}
              AND ma.computed_at<=%s
            """
            technical_feature_params = [decision_as_of]
            factor_filter = f"AND {daily_valid_sql('factor_input_daily', 'fid')} AND fid.updated_at<=%s"
            flow_filter = f"AND {daily_valid_sql('stock_moneyflow_daily', 'mf')} AND mf.updated_at<=%s"
            chip_filter = f"AND {daily_valid_sql('stock_chip_daily', 'chip')} AND chip.updated_at<=%s"
            daily_input_params = [decision_as_of, decision_as_of]
            lifecycle_filter = """AND lifecycle.source_updated_at<=%s
                AND lifecycle.created_at<=%s AND lifecycle.updated_at<=%s"""
            lifecycle_params = [decision_as_of] * 3
            name_filter = """AND nh2.start_date<=%s AND (nh2.end_date IS NULL OR nh2.end_date>=%s)
                AND nh2.source_updated_at<=%s AND nh2.created_at<=%s AND nh2.updated_at<=%s"""
            name_params = [reference, reference, decision_as_of, decision_as_of, decision_as_of]
            sentiment_filter = "AND s2.trade_date<=%s AND s2.updated_at<=%s"
            context_filter = "AND trade_date=%s AND updated_at<=%s"
            # Chip, latest visible sentiment and the three reference indices.
            optional_params = [decision_as_of, reference, decision_as_of, reference, decision_as_of]
        sql_template = """
        SELECT
            sb.code,
            sb.name,
            sb.industry,
            sb.instrument_type,
            sb.is_st,
            lifecycle.list_status,
            (lifecycle.code IS NOT NULL) AS lifecycle_known,
            COALESCE(name_state.is_delisting_period, 0) AS is_delisting,
            COALESCE(status_state.status_label, '') AS stock_status_label,
            COALESCE(status_state.status_label, '') IN ('suspended', 'paused_listing') AS is_suspended,
            (dk.code IS NOT NULL) AS daily_data_available,
            (ma.code IS NOT NULL) AS technical_data_available,
            (fid.code IS NOT NULL) AS factor_data_available,
            (mf.code IS NOT NULL) AS daily_moneyflow_data_available,
            (chip.code IS NOT NULL) AS chip_data_available,
            (realtime.code IS NOT NULL) AS realtime_data_available,
            NULL AS pe_tushare,
            NULL AS pb_tushare,
            NULL AS roe,
            NULL AS roa,
            NULL AS grossprofit_margin,
            NULL AS netprofit_margin,
            NULL AS revenue_yoy,
            NULL AS profit_yoy,
            NULL AS eps,
            NULL AS legacy_fundamental_period,
            NULL AS pit_roe,
            NULL AS pit_roa,
            NULL AS pit_grossprofit_margin,
            NULL AS pit_netprofit_margin,
            NULL AS pit_revenue_yoy,
            NULL AS pit_profit_yoy,
            NULL AS pit_eps,
            NULL AS pit_fundamental_period,
            NULL AS pit_fundamental_publish_date,
            NULL AS pit_fundamental_source,
            0 AS pit_fundamental_available,
            dk.open,
            dk.high,
            dk.low,
            dk.close,
            dk.amount,
            dk.trade_date,
            {technical_feature_projection}
            fid.turnover_rate,
            NULL AS turnover_rate_5d_avg,
            DATEDIFF(dk.trade_date, sb.listing_date) AS listed_days,
            ma.kline_count_60 AS listed_trade_days,
            fid.volume_ratio,
            fid.total_mv,
            fid.completeness_score,
            mf.net_mf_amount,
            mf.net_mf_vol,
            mf.buy_lg_amount,
            mf.sell_lg_amount,
            mf.buy_elg_amount,
            mf.sell_elg_amount,
            realtime.latest_price AS realtime_price,
            realtime.source AS realtime_source,
            realtime.pct_chg AS realtime_pct_chg,
            realtime.pre_close AS realtime_pre_close,
            realtime.open_price AS realtime_open,
            realtime.high_price AS realtime_high,
            realtime.low_price AS realtime_low,
            realtime.amount AS realtime_amount,
            realtime.quote_time AS realtime_quote_time,
            realtime.trade_date AS realtime_trade_date,
            realtime.batch_id AS realtime_batch_id,
            realtime.received_at AS realtime_received_at,
            realtime.is_stale AS realtime_is_stale,
            realtime_mf.inflow_amount AS realtime_mf_inflow,
            realtime_mf.outflow_amount AS realtime_mf_outflow,
            realtime_mf.net_amount AS realtime_mf_net,
            realtime_mf.amount AS realtime_mf_amount,
            realtime_mf.turnover_rate AS realtime_mf_turnover_rate,
            realtime_mf.provider_observed_at AS realtime_mf_quote_time,
            realtime_mf.quote_time AS realtime_mf_collection_time,
            realtime_mf.batch_id AS realtime_mf_batch_id,
            realtime_mf.trade_date AS realtime_mf_trade_date,
            realtime_mf.received_at AS realtime_mf_received_at,
            realtime_mf.source AS realtime_mf_source,
            realtime_mf.source_unit AS realtime_mf_source_unit,
            pop.source AS popularity_source,
            pop.source_rank AS popularity_rank,
            pop.source_score AS popularity_source_score,
            pop.popularity_score,
            pop.quote_time AS popularity_quote_time,
            chip.his_low AS chip_his_low,
            chip.his_high AS chip_his_high,
            chip.cost_5pct AS chip_cost_5pct,
            chip.cost_15pct AS chip_cost_15pct,
            chip.cost_50pct AS chip_cost_50pct,
            chip.cost_85pct AS chip_cost_85pct,
            chip.cost_95pct AS chip_cost_95pct,
            chip.weight_avg AS chip_weight_avg,
            chip.winner_rate AS chip_winner_rate,
            ssd.sentiment_score,
            ssd.news_count,
            mcd.market_strength,
            mcd.market_state,
            mcd.market_index_trend_score,
            mcd.market_index_day_score,
            mcd.market_index_pct_chg,
            mcd.market_breadth_score,
            mcd.market_volume_score,
            mcd.market_index_count,
            mcd.market_index_codes,
            mcd.csi300_pct_chg,
            mcd.csi500_pct_chg,
            mcd.csi1000_pct_chg
        FROM stock_basic sb
        LEFT JOIN stock_instrument_lifecycle lifecycle ON lifecycle.code = sb.code
          {lifecycle_filter}
        {fundamental_join_sql}
        {daily_join}
        LEFT JOIN stock_name_history name_state ON name_state.id = (
            SELECT nh2.id
            FROM stock_name_history nh2
            WHERE nh2.code = sb.code
              {name_filter}
              AND (dk.trade_date IS NULL OR nh2.start_date <= dk.trade_date)
              AND (nh2.end_date IS NULL OR dk.trade_date IS NULL OR nh2.end_date >= dk.trade_date)
            ORDER BY nh2.start_date DESC, nh2.id DESC
            LIMIT 1
        )
        LEFT JOIN stock_status_snapshot status_state
          ON status_state.id = (
              SELECT ss2.id
              FROM stock_status_snapshot ss2
              WHERE ss2.code = sb.code
                AND ss2.trade_date <= {status_cutoff_sql}
                {status_knowledge_sql}
              ORDER BY ss2.trade_date DESC, ss2.id DESC
              LIMIT 1
          )
        {technical_feature_join}
        LEFT JOIN factor_input_daily fid ON fid.code = sb.code AND fid.trade_date = dk.trade_date
          {factor_filter}
        LEFT JOIN stock_moneyflow_daily mf ON mf.code = sb.code AND mf.trade_date = dk.trade_date
          {flow_filter}
        LEFT JOIN stock_realtime_snapshot realtime ON %s = 1 AND realtime.code = sb.code
          {realtime_filter_sql}
        LEFT JOIN stock_realtime_moneyflow_snapshot realtime_mf ON %s = 1
          AND realtime_mf.code = sb.code
          {realtime_moneyflow_filter_sql}
        LEFT JOIN stock_popularity_snapshot pop ON %s = 1 AND pop.code = sb.code
          {popularity_filter_sql}
        LEFT JOIN stock_chip_daily chip ON chip.code = sb.code AND chip.trade_date = dk.trade_date
          {chip_filter}
        LEFT JOIN stock_sentiment_daily ssd ON sb.code = ssd.code
          AND ssd.trade_date = (
              SELECT MAX(s2.trade_date)
              FROM stock_sentiment_daily s2
              WHERE s2.code = sb.code
                {sentiment_filter}
                AND (dk.trade_date IS NULL OR s2.trade_date <= dk.trade_date)
          )
        LEFT JOIN (
            SELECT
                trade_date,
                AVG(market_strength) AS market_strength,
                CASE
                    WHEN AVG(market_strength) >= 60 THEN 'bull'
                    WHEN AVG(market_strength) <= 40 THEN 'bear'
                    ELSE 'neutral'
                END AS market_state,
                AVG(trend_score) AS market_index_trend_score,
                AVG(sentiment_score) AS market_index_day_score,
                AVG(index_pct_chg) AS market_index_pct_chg,
                AVG(breadth_score) AS market_breadth_score,
                AVG(volume_score) AS market_volume_score,
                COUNT(DISTINCT index_code) AS market_index_count,
                GROUP_CONCAT(DISTINCT index_code ORDER BY index_code SEPARATOR ',') AS market_index_codes,
                MAX(CASE WHEN index_code = '000300.SH' THEN index_pct_chg END) AS csi300_pct_chg,
                MAX(CASE WHEN index_code = '000905.SH' THEN index_pct_chg END) AS csi500_pct_chg,
                MAX(CASE WHEN index_code = '000852.SH' THEN index_pct_chg END) AS csi1000_pct_chg
            FROM market_context_daily
            WHERE index_code IN ('000300.SH', '000905.SH', '000852.SH')
              {context_filter}
            GROUP BY trade_date
        ) mcd ON dk.trade_date = mcd.trade_date
        WHERE sb.is_delisted = 0
          AND sb.instrument_type = %s
          {market_board_filter}
        ORDER BY (dk.trade_date IS NULL), dk.trade_date DESC, sb.code
        """

        def build_sql() -> str:
            return sql_template.format(
                daily_join=daily_join,
                lifecycle_filter=lifecycle_filter,
                name_filter=name_filter,
                sentiment_filter=sentiment_filter,
                context_filter=context_filter,
                factor_filter=factor_filter,
                flow_filter=flow_filter,
                chip_filter=chip_filter,
                fundamental_join_sql=fundamental_join_sql,
                market_board_filter=market_board_filter,
                technical_feature_projection=technical_feature_projection,
                technical_feature_join=technical_feature_join,
                status_cutoff_sql=status_cutoff_sql,
                status_knowledge_sql=status_knowledge_sql,
                realtime_filter_sql=realtime_filter_sql,
                realtime_moneyflow_filter_sql=realtime_moneyflow_filter_sql,
                popularity_filter_sql=popularity_filter_sql,
            )

        sql = build_sql()
        params = [
            *lifecycle_params,
            *fundamental_params,
            *daily_kline_params,
            *name_params,
            *status_params,
            *technical_feature_params,
            *daily_input_params,
            1 if use_realtime else 0,
            *realtime_params,
            1 if use_realtime else 0,
            *realtime_moneyflow_params,
            1 if use_current_popularity else 0,
            *popularity_params,
            *optional_params,
            instrument_type,
        ]
        if candidate_limit:
            sql += " LIMIT %s"
            params.append(int(candidate_limit))
        with self._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, params)
                return cursor.fetchall() or []

    def save_result_rows(
        self,
        *,
        payload: list[tuple[Any, ...]],
        run_id: str,
    ) -> None:
        if not payload:
            return
        insert_sql = """
        INSERT INTO selection_result (
            run_id, trade_date, strategy_id, strategy_version, code,
            score, rank_no, metadata_json
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            run_id = VALUES(run_id),
            strategy_version = VALUES(strategy_version),
            score = VALUES(score),
            rank_no = VALUES(rank_no),
            metadata_json = VALUES(metadata_json)
        """
        run_dedupe_sql = """
        DELETE newer
        FROM selection_result newer
        INNER JOIN selection_result older
          ON newer.run_id = older.run_id
         AND newer.code = older.code
         AND newer.id > older.id
        WHERE newer.run_id = %s
        """
        tracking_dedupe_sql = """
        DELETE older
        FROM selection_result older
        INNER JOIN selection_result newer
          ON older.trade_date = newer.trade_date
         AND older.strategy_id = newer.strategy_id
         AND older.code = newer.code
         AND older.id < newer.id
        WHERE newer.trade_date = %s
          AND newer.strategy_id = %s
          AND newer.code = %s
        """
        with self._connect(dict_cursor=False) as conn:
            with conn.cursor() as cursor:
                cursor.executemany(insert_sql, payload)
                cursor.execute(run_dedupe_sql, (run_id,))
                for _, trade_date, strategy_id, _strategy_version, code, *_ in payload:
                    cursor.execute(tracking_dedupe_sql, (trade_date, strategy_id, code))

    def load_trade_plan_history(
        self, cutoffs: dict[str, str], *, decision_as_of: Any = None
    ) -> dict[str, list[dict[str, Any]]]:
        """Bound each indexed (code, trade_date) read without scanning the whole market.

        Materialization injects the active consistent-read connection. Never
        retry its failures against another transaction or a later snapshot.
        """
        if not cutoffs:
            return {}
        known = " AND updated_at <= %s" if decision_as_of is not None else ""
        branch = f"""
            SELECT code, trade_date, open, high, low, close, amount FROM (
                SELECT code, trade_date, open, high, low, close, amount
                FROM daily_kline
                WHERE code = %s AND trade_date <= %s{known}
                ORDER BY trade_date DESC LIMIT 40
            ) AS recent
        """
        grouped: dict[str, list[dict[str, Any]]] = {code: [] for code in cutoffs}
        pairs = list(cutoffs.items())
        with self._read_connect() as conn, conn.cursor() as cursor:
            for start in range(0, len(pairs), 100):
                batch = pairs[start:start + 100]
                params: list[Any] = []
                for code, cutoff in batch:
                    params.extend([code, cutoff])
                    if decision_as_of is not None:
                        params.append(decision_as_of)
                cursor.execute(" UNION ALL ".join([branch] * len(batch)), params)
                for row in cursor.fetchall():
                    grouped[row["code"]].append(row)
        for rows in grouped.values():
            rows.sort(key=lambda row: row["trade_date"])
        return grouped
