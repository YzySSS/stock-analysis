from __future__ import annotations

import json
import unittest
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

from app.api.routes import tracking as tracking_route
from app.error_learning.tracker import SelectionResultTracker
from app.shared.cache import InMemoryCacheBackend
from app.tracking.repository import TrackingRepository


class RecordingCursor:
    def __init__(self, executions: list[tuple[str, Any]]) -> None:
        self.executions = executions
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, sql: str, params=None) -> None:
        self.executions.append((" ".join(sql.split()), params))

    @staticmethod
    def fetchall():
        return []

    @staticmethod
    def fetchone():
        return {"count": 0}


class RecordingConnection:
    def __init__(self, executions: list[tuple[str, Any]]) -> None:
        self.executions = executions

    def cursor(self):
        return RecordingCursor(self.executions)


class RecordingConnectionFactory:
    def __init__(self) -> None:
        self.executions: list[tuple[str, Any]] = []

    @contextmanager
    def __call__(self, **_kwargs):
        yield RecordingConnection(self.executions)


class FakeTracker:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.retention_calls: list[dict[str, Any]] = []

    def enforce_stats_retention(self, **kwargs):
        self.retention_calls.append(dict(kwargs))
        return 0

    def build_latest_selection_snapshot(self, **kwargs):
        self.calls.append(dict(kwargs))
        if kwargs.get("include_in_stats_only"):
            return [
                {
                    "code": "sh.600000",
                    "name": "浦发银行",
                    "strategy_id": "strategy-a",
                    "strategy_display_name": "策略A",
                    "selection_date": "2026-07-15",
                    "include_in_stats": True,
                    "price_change_pct": 2.0,
                    "max_gain_pct": 3.0,
                    "max_drawdown_pct": -1.0,
                    "review_status": "tracking",
                }
            ]
        return [
            {
                "code": "sh.600000",
                "name": "浦发银行",
                "strategy_id": "strategy-a",
                "strategy_display_name": "策略A",
                "selection_date": "2026-07-15",
                "include_in_stats": True,
                "price_change_pct": 2.0,
                "max_gain_pct": 3.0,
                "max_drawdown_pct": -1.0,
                "review_status": "tracking",
            }
        ]

    @staticmethod
    def to_dict_list(records):
        return records


class TrackingRepositoryTests(unittest.TestCase):
    def test_unrealized_and_completed_outcomes_have_independent_denominators(self):
        summary = tracking_route._build_tracking_summary([
            {"review_status": "tracking", "price_change_pct": 2, "max_drawdown_pct": -3},
            {"review_status": "completed", "price_change_pct": -1},
            {"review_status": "pending", "price_change_pct": None},
        ])
        self.assertEqual(summary["observation_return_count"], 2)
        self.assertEqual(summary["observation_up_rate_pct"], 50)
        self.assertEqual(summary["win_rate_pct"], 50)
        self.assertEqual(summary["pending_count"], 1)
        self.assertEqual(summary["completed_return_count"], 1)
        self.assertEqual(summary["completed_win_rate_pct"], 0)
        self.assertEqual(summary["worst_individual_drawdown_pct"], -3)
        self.assertIsNone(summary["benchmark_return_pct"])
        self.assertIsNone(summary["excess_return_pct"])

    def test_plan_return_takes_precedence_over_later_mark_and_preserves_zero(self):
        item = {"review_status": "completed", "price_change_pct": -4, "trade_plan_status": {
            "completed": True, "completion_trade_date": "2026-12-11", "completion_return_pct": 6,
            "methodology_version": "test", "is_simulated": True,
        }}
        zero = {"review_status": "completed", "price_change_pct": 2,
                "trade_plan_status": {"completion_return_pct": 0}}
        missing = {"review_status": "completed", "price_change_pct": 5,
                   "trade_plan_status": {"completion_return_pct": None}}
        summary = tracking_route._build_tracking_summary([item, zero, missing])
        self.assertEqual(summary["completed_count"], 3)
        self.assertEqual(summary["completed_return_count"], 2)
        self.assertEqual(summary["completed_win_rate_pct"], 50)
        self.assertIsNone(tracking_route._build_tracking_summary([])["completed_win_rate_pct"])
        compact = tracking_route._compact_tracking_item(item)["trade_plan_status"]
        self.assertTrue(compact["is_simulated"])
        self.assertEqual(compact["completion_return_pct"], 6)
        self.assertEqual(compact["completion_trade_date"], "2026-12-11")

    def test_split_views_reuse_same_warm_revision_and_ignore_it_after_invalidation(self):
        from app.display_cache import service as display
        memory = InMemoryCacheBackend()
        scope = dict(run_id=None, strategy_id=None, selection_date=None, instrument_type="stock")
        page = dict(**scope, limit=10, offset=0, compact=True, include_runs=False, include_summary=False)
        with patch.object(display, "get_cache_backend", return_value=memory), \
             patch.object(tracking_route, "get_cache_backend", return_value=memory), \
             patch.object(tracking_route, "SelectionResultTracker", return_value=FakeTracker()), \
             patch.object(tracking_route, "_count_tracking_items", return_value=2) as count:
            display.refresh("tracking")
            count.reset_mock()
            result = tracking_route.get_tracking_by_run(**page)
            summary = tracking_route.get_tracking_summary(**scope, latest_only=False)
            count.assert_not_called()
            self.assertIsNone(result["filtered_summary"])
            self.assertEqual(result["strategy_summaries"], [])
            self.assertEqual(summary["filtered_summary"]["total_count"], 2)
            self.assertEqual(summary["revision"], result["summary_revision"])
            tracking_route.get_tracking_by_run(**{**page, "strategy_id": "custom"})
            count.assert_called_once()
            display.invalidate("market")
            with patch.object(tracking_route, "_full_tracking_summary") as aggregate:
                next_page = tracking_route.get_tracking_by_run(**page)
                aggregate.assert_not_called()
            self.assertNotEqual(result["summary_revision"], next_page["summary_revision"])
            self.assertEqual(count.call_count, 2)

    def test_compact_tracking_record_keeps_strategy_version(self):
        item = {
            "code": "sh.600000",
            "name": "浦发银行",
            "strategy_id": "a_share_sentiment",
            "strategy_version": "0.3.1",
            "strategy_display_name": "A股舆情",
        }

        compact = tracking_route._compact_tracking_item(item)

        self.assertEqual(compact["strategy_version"], "0.3.1")

    def test_v06_compact_tracking_record_keeps_only_research_contract(self):
        compact = tracking_route._compact_tracking_item(
            {
                "code": "sh.600000",
                "strategy_id": "a_share_sentiment_v06",
                "sentiment_context": {
                    "canonical_events": [{"large": "x" * 5000}],
                    "candidate_lanes": ["direct_catalyst"],
                    "primary_lane": "direct_catalyst",
                    "entry_eligibility": "conditions_met",
                    "entry_block_reasons": [],
                    "decision_as_of": "2026-09-15 11:00:00",
                    "valid_until": "2026-09-15 11:45:00",
                    "factor_schema_version": "sentiment-v06-factor-v1",
                    "evaluation_method_version": "sentiment-v06-forward-evaluation-v1",
                    "validation_status": "shadow_only",
                    "research_only": True,
                },
            }
        )

        context = compact["sentiment_context"]
        self.assertEqual(context["entry_eligibility"], "conditions_met")
        self.assertEqual(context["candidate_lanes"], ["direct_catalyst"])
        self.assertTrue(context["research_only"])
        self.assertNotIn("canonical_events", context)

    def test_v06_direct_event_context_is_preserved_without_sector(self):
        context = SelectionResultTracker._build_sentiment_context(
            {
                "sentiment_context": {
                    "canonical_events": [{"canonical_event_id": "event-1"}],
                    "candidate_lanes": ["direct_catalyst"],
                    "entry_eligibility": "observe",
                },
                "research_entry_assessment": {
                    "research_only": True,
                    "valid_until": "2026-09-15 11:45:00",
                },
                "explain": {"validation_status": "shadow_only"},
            },
            {},
        )

        self.assertEqual(context["entry_eligibility"], "observe")
        self.assertEqual(context["validation_status"], "shadow_only")
        self.assertTrue(context["research_only"])

    def test_v06_tracking_does_not_synthesize_legacy_trade_plan(self):
        tracker = SelectionResultTracker()
        row = {
            "code": "sh.600000",
            "name": "浦发银行",
            "selection_date": "2026-09-15",
            "selection_datetime": "2026-09-15 11:00:00",
            "strategy_id": "a_share_sentiment_v06",
            "strategy_version": "0.6.0",
            "selected_open_price": 10.0,
            "selected_close_price": 10.0,
            "current_price": 10.0,
            "latest_trade_date": "2026-09-15",
            "metadata_json": json.dumps(
                {
                    "sentiment_context": {
                        "canonical_events": [{"canonical_event_id": "event-1"}],
                        "candidate_lanes": ["direct_catalyst"],
                        "entry_eligibility": "conditions_met",
                    },
                    "research_entry_assessment": {"research_only": True},
                }
            ),
        }

        with patch("app.error_learning.tracker.build_selection_trade_plan") as builder:
            record = tracker._build_record_from_selection_result(row)

        builder.assert_not_called()
        self.assertIsNone(record.trade_plan)
        self.assertIsNone(record.trade_plan_status)

    def test_cross_version_strategy_summary_keeps_one_aggregate_and_lineage(self):
        items = [
            {
                "code": "sh.600000",
                "strategy_id": "a_share_sentiment",
                "strategy_version": "0.3.1",
                "strategy_display_name": "A股舆情",
                "selection_date": "2026-07-21",
            },
            {
                "code": "sz.000001",
                "strategy_id": "a_share_sentiment",
                "strategy_version": "0.4.4",
                "strategy_display_name": "A股舆情",
                "selection_date": "2026-07-22",
            },
        ]

        summaries = tracking_route._build_strategy_summaries(items)

        self.assertEqual(len(summaries), 1)
        self.assertEqual(summaries[0]["count"], 2)
        self.assertEqual(summaries[0]["strategy_versions"], ["0.3.1", "0.4.4"])

    def test_expired_stats_update_uses_strict_fourteen_day_cutoff(self):
        factory = RecordingConnectionFactory()
        repository = TrackingRepository(connection_factory=factory, use_daily_model=False)
        as_of = datetime(2026, 7, 20, 12, 0, 0)

        changed = repository.exclude_expired_from_stats(
            instrument_type="stock",
            max_age_days=14,
            as_of_datetime=as_of,
        )

        self.assertEqual(changed, 0)
        self.assertEqual(len(factory.executions), 1)
        sql, params = factory.executions[0]
        self.assertIn("SET sr.include_in_stats = 0", sql)
        self.assertIn("sr.created_at < %s", sql)
        self.assertEqual(params, (datetime(2026, 7, 6, 12, 0, 0), "stock"))

    def test_stats_window_expires_only_after_full_fourteen_days(self):
        selected_at = datetime(2026, 7, 6, 12, 0, 0)

        at_boundary = SelectionResultTracker._stats_window_state(
            selected_at,
            as_of_datetime=selected_at + timedelta(days=14),
        )
        after_boundary = SelectionResultTracker._stats_window_state(
            selected_at,
            as_of_datetime=selected_at + timedelta(days=14, seconds=1),
        )

        self.assertFalse(at_boundary[0])
        self.assertTrue(after_boundary[0])
        self.assertIn("14 个自然日", after_boundary[2])

    def test_enrichment_query_scopes_expensive_joins_to_target_page(self):
        factory = RecordingConnectionFactory()
        repository = TrackingRepository(connection_factory=factory, use_daily_model=False)

        rows = repository.list_selection_result_rows(
            limit=10,
            offset=20,
            instrument_type="stock",
            latest_only=False,
        )

        self.assertEqual(rows, [])
        self.assertEqual(len(factory.executions), 1)
        sql, params = factory.executions[0]
        self.assertIn("WITH target_selection AS", sql)
        self.assertIn("FROM target_selection target", sql)
        self.assertIn("LIMIT %s OFFSET %s", sql)
        self.assertIn("DAILY_KLINE DK FORCE INDEX (UNIQ_CODE_DATE)", sql.upper())
        self.assertIn("DK.TRADE_DATE > SR_INNER.TRADE_DATE", sql.upper())
        self.assertIn("STOCK_REALTIME_INTRADAY_TRACKED", sql.upper())
        self.assertIn("RI.QUOTE_MINUTE >= TIMESTAMP(DATE_ADD(SR_INNER.TRADE_DATE, INTERVAL 1 DAY))", sql.upper())
        self.assertNotIn("INNER JOIN STOCK_REALTIME_INTRADAY RI", sql.upper())
        self.assertEqual(params[-2:], [10, 20])

    def test_count_latest_scope_uses_one_query_without_recursive_run_lookup(self):
        factory = RecordingConnectionFactory()
        repository = TrackingRepository(connection_factory=factory, use_daily_model=False)

        count = repository.count_items(
            instrument_type="stock",
            strategy_id="strategy-a",
            latest_only=True,
        )

        self.assertEqual(count, 0)
        self.assertEqual(len(factory.executions), 1)
        self.assertIn("SELECT MAX(sr2.trade_date)", factory.executions[0][0])

    def test_tracking_payload_pages_first_and_summarizes_only_statistical_rows(self):
        fake_tracker = FakeTracker()
        tracking_route._invalidate_tracking_summary_cache()
        with patch.object(tracking_route, "SelectionResultTracker", return_value=fake_tracker), patch.object(
            tracking_route,
            "_count_tracking_items",
            return_value=176,
        ):
            first = tracking_route._tracking_payload(
                limit=10,
                offset=20,
                include_runs=False,
            )
            second = tracking_route._tracking_payload(
                limit=10,
                offset=20,
                include_runs=False,
            )

        self.assertEqual(first["pagination"]["total"], 176)
        self.assertEqual(first["filtered_summary"]["total_count"], 176)
        self.assertEqual(first["filtered_summary"]["excluded_count"], 175)
        self.assertEqual(first["stats_retention"]["max_age_days"], 14)
        self.assertEqual(fake_tracker.retention_calls, [])
        self.assertEqual(fake_tracker.calls[0]["limit"], 10)
        self.assertEqual(fake_tracker.calls[0]["offset"], 20)
        self.assertFalse(fake_tracker.calls[0].get("include_in_stats_only", False))
        self.assertEqual(fake_tracker.calls[1]["limit"], 176)
        self.assertTrue(fake_tracker.calls[1]["include_in_stats_only"])
        self.assertEqual(fake_tracker.calls[2]["limit"], 10)
        self.assertEqual(len(fake_tracker.calls), 3)
        self.assertEqual(second["filtered_summary"], first["filtered_summary"])

    def test_expired_tracking_item_cannot_be_reincluded(self):
        request = tracking_route.TrackingStatsToggleRequest(include_in_stats=True)
        with patch.object(
            tracking_route._TRACKING_REPOSITORY,
            "is_stats_window_expired",
            return_value=True,
        ), patch.object(tracking_route, "_set_tracking_include_in_stats") as update_mock:
            with self.assertRaises(tracking_route.HTTPException) as context:
                tracking_route.update_tracking_item_stats(
                    request,
                    code="sh.600000",
                    selection_date="2026-07-01",
                    strategy_id="strategy-a",
                    instrument_type="stock",
                )

        self.assertEqual(context.exception.status_code, 409)
        update_mock.assert_not_called()

    def test_route_and_tracker_have_no_direct_sql_connection(self):
        for path in [
            Path("app/api/routes/tracking.py"),
            Path("app/error_learning/tracker.py"),
        ]:
            source = path.read_text(encoding="utf-8")
            self.assertNotIn("mysql_conn", source)
            self.assertNotIn("SELECT ", source)


if __name__ == "__main__":
    unittest.main()
