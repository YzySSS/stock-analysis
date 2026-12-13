from __future__ import annotations

import unittest
from unittest.mock import MagicMock, patch

from app.backtest.service import BacktestRequest, BacktestService
from app.stock_selection.run_tasks import SelectionRunService
from app.strategies.service import StrategyService
from app.strategies.capability import StrategyCapabilityService
from scripts.run_strategy_factor_ci_daily_update import runtime_strategy_ids


def ready_snapshot(
    *,
    factor_codes: int = 100,
    moneyflow_codes: int = 100,
    moneyflow_expected_codes: int | None = None,
) -> dict:
    moneyflow = {"latest_at": "2026-07-15", "covered_codes": moneyflow_codes}
    if moneyflow_expected_codes is not None:
        moneyflow["expected_codes"] = moneyflow_expected_codes
    return {
        "stock_count": 100,
        "reference_trade_date": "2026-07-15",
        "snapshot_now": "2026-07-15 16:00:00",
        "strategy_snapshots": {
            "a_share_sentiment_v06:0.6.0": {
                "snapshot_id": "sentiment-v06-ready",
                "strategy_id": "a_share_sentiment_v06",
                "strategy_version": "0.6.0",
                "trade_date": "2026-07-15",
                "decision_as_of": "2026-07-15 14:30:00",
                "candidate_count": 3,
                "coverage_ratio": 0.99,
                "published_at": "2026-07-15 14:30:05",
            }
        },
        "datasets": {
            "daily_kline": {"latest_at": "2026-07-15", "covered_codes": 100},
            "factor_input_daily": {"latest_at": "2026-07-15", "covered_codes": factor_codes},
            "stock_moneyflow_daily": moneyflow,
            "stock_chip_daily": {"latest_at": "2026-07-15", "covered_codes": 100},
            "sector_opinion_daily": {"latest_at": "2026-07-15 15:30:00", "row_count": 10},
        },
    }


class StrategyCapabilityContractTests(unittest.TestCase):
    def test_live_snapshot_uses_latest_complete_stock_day_not_global_kline_max(self):
        connection_context = MagicMock()
        connection = MagicMock()
        cursor = MagicMock()
        connection_context.__enter__.return_value = connection
        connection.cursor.return_value.__enter__.return_value = cursor
        cursor.fetchone.side_effect = [
            {
                "stock_count": 100,
                "reference_trade_date": "2026-07-21",
                "factor_input_date": "2026-07-21",
                "moneyflow_date": "2026-07-21",
                "chip_date": "2026-07-21",
                "sector_opinion_at": "2026-07-22 14:45:00",
                "snapshot_now": "2026-07-22 15:00:00",
            },
            {"count": 99},
            {"count": 100},
            {"count": 90},
            {"count": 90},
            {"count": 99},
            {"count": 12},
        ]
        cursor.fetchall.return_value = [
            {
                "snapshot_id": "sentiment-v06-ready",
                "strategy_id": "a_share_sentiment_v06",
                "strategy_version": "0.6.0",
                "trade_date": "2026-07-21",
                "decision_as_of": "2026-07-22 14:30:00",
                "candidate_count": 3,
                "coverage_ratio": 0.99,
                "published_at": "2026-07-22 14:30:05",
            }
        ]

        with patch(
            "app.strategies.capability.mysql_read_conn",
            return_value=connection_context,
        ):
            snapshot = StrategyCapabilityService._query_dataset_snapshot()

        first_sql = cursor.execute.call_args_list[0].args[0]
        self.assertIn("HAVING COUNT(DISTINCT k.code)", first_sql)
        self.assertIn("daily_sb.instrument_type='stock'", first_sql)
        self.assertEqual(snapshot["reference_trade_date"], "2026-07-21")
        self.assertEqual(snapshot["datasets"]["daily_kline"]["covered_codes"], 99)
        self.assertEqual(
            snapshot["strategy_snapshots"]["a_share_sentiment_v06:0.6.0"]["snapshot_id"],
            "sentiment-v06-ready",
        )

    def test_registry_exposes_frozen_and_manual_experimental_sentiment_versions(self):
        service = StrategyService(dataset_snapshot=ready_snapshot())
        items = service.list_strategies()

        self.assertEqual(
            {item["id"] for item in items},
            {
                "a_share_sentiment",
                "a_share_sentiment_v05",
                "a_share_sentiment_v06",
            },
        )
        self.assertEqual(
            {item["id"] for item in items if item["runtime_ready"]},
            {
                "a_share_sentiment",
                "a_share_sentiment_v05",
                "a_share_sentiment_v06",
            },
        )
        self.assertFalse(any(item["backtest_ready"] for item in items))
        self.assertIsNone(service.get_default_strategy_id())
        self.assertFalse(any(item["is_default"] for item in items))
        self.assertFalse(any(item["validated"] for item in items))
        by_id = {item["id"]: item for item in items}
        self.assertEqual(by_id["a_share_sentiment"]["mode"], "frozen_baseline")
        self.assertEqual(by_id["a_share_sentiment"]["status"], "stable")
        self.assertEqual(by_id["a_share_sentiment_v05"]["mode"], "shadow_only")
        self.assertEqual(by_id["a_share_sentiment_v05"]["validation_status"], "shadow_only")
        self.assertEqual(by_id["a_share_sentiment_v05"]["availability"], "experimental")
        self.assertEqual(by_id["a_share_sentiment_v05"]["availability_label"], "实验可执行")
        self.assertEqual(by_id["a_share_sentiment_v06"]["mode"], "shadow_only")
        self.assertEqual(
            by_id["a_share_sentiment_v06"]["validation_status"], "shadow_only"
        )
        self.assertEqual(by_id["a_share_sentiment_v06"]["availability"], "experimental")
        self.assertTrue(by_id["a_share_sentiment_v06"]["snapshot_ready"])

    def test_v06_requires_a_ready_snapshot_from_current_day(self):
        snapshot = ready_snapshot()
        snapshot["strategy_snapshots"] = {}

        item = StrategyService(dataset_snapshot=snapshot).get_strategy_capability(
            "a_share_sentiment_v06"
        )

        self.assertTrue(item["data_ready"])
        self.assertFalse(item["snapshot_ready"])
        self.assertFalse(item["runtime_ready"])
        self.assertEqual(item["availability"], "snapshot_not_ready")
        self.assertIn("没有 ready/passed 候选快照", item["runtime_reasons"][0])

    def test_v06_rejects_previous_day_snapshot(self):
        snapshot = ready_snapshot()
        snapshot["strategy_snapshots"]["a_share_sentiment_v06:0.6.0"][
            "decision_as_of"
        ] = "2026-07-14 14:30:00"

        item = StrategyService(dataset_snapshot=snapshot).get_strategy_capability(
            "a_share_sentiment_v06"
        )

        self.assertFalse(item["snapshot_ready"])
        self.assertFalse(item["runtime_ready"])
        self.assertIn("不是当前日期", item["snapshot_reason"])

    def test_loadable_v05_is_runtime_ready_but_explicitly_experimental(self):
        item = StrategyService(dataset_snapshot=ready_snapshot()).get_strategy_capability(
            "a_share_sentiment_v05"
        )

        self.assertTrue(item["loadable"])
        self.assertTrue(item["data_ready"])
        self.assertEqual(item["runtime_status"], "enabled")
        self.assertTrue(item["runtime_ready"])
        self.assertEqual(item["availability"], "experimental")
        self.assertFalse(item["validated"])

    def test_v05_requires_98_percent_cross_sectional_coverage(self):
        item = StrategyService(
            dataset_snapshot=ready_snapshot(moneyflow_codes=97),
        ).get_strategy_capability("a_share_sentiment_v05")

        self.assertFalse(item["data_ready"])
        self.assertTrue(any("stock_moneyflow_daily" in reason for reason in item["runtime_reasons"]))

    def test_v05_requires_same_trade_day_for_hard_datasets(self):
        snapshot = ready_snapshot()
        snapshot["datasets"]["stock_moneyflow_daily"]["latest_at"] = "2026-07-14"

        item = StrategyService(dataset_snapshot=snapshot).get_strategy_capability(
            "a_share_sentiment_v05"
        )

        self.assertFalse(item["data_ready"])
        self.assertFalse(item["runtime_ready"])
        self.assertTrue(
            any("落后基准交易日 1 天" in reason for reason in item["runtime_reasons"])
        )

    def test_v05_moneyflow_uses_provider_supported_universe_denominator(self):
        snapshot = ready_snapshot(
            moneyflow_codes=5198,
            moneyflow_expected_codes=5201,
        )
        snapshot["stock_count"] = 5529
        for dataset_name in ("daily_kline", "factor_input_daily", "stock_chip_daily"):
            snapshot["datasets"][dataset_name]["expected_codes"] = 100

        item = StrategyService(dataset_snapshot=snapshot).get_strategy_capability(
            "a_share_sentiment_v05"
        )
        moneyflow = next(
            value
            for value in item["dataset_statuses"]
            if value["name"] == "stock_moneyflow_daily"
        )

        self.assertTrue(item["data_ready"])
        self.assertEqual(moneyflow["expected_codes"], 5201)
        self.assertAlmostEqual(moneyflow["coverage"], 5198 / 5201, places=6)

    def test_required_dataset_gap_blocks_runtime(self):
        item = StrategyService(
            dataset_snapshot=ready_snapshot(factor_codes=80),
        ).get_strategy_capability("a_share_sentiment")

        self.assertFalse(item["data_ready"])
        self.assertFalse(item["runtime_ready"])
        self.assertTrue(any("factor_input_daily" in reason for reason in item["runtime_reasons"]))


class CapabilityPreflightTests(unittest.TestCase):
    def test_factor_ci_uses_dynamic_runtime_capability_set(self):
        items = [
            {"id": "ready", "runtime_ready": True, "executable": True},
            {"id": "prototype", "runtime_ready": False, "executable": True},
        ]
        with patch(
            "scripts.run_strategy_factor_ci_daily_update.StrategyService"
        ) as service_cls:
            service_cls.return_value.list_strategies.return_value = items
            result = runtime_strategy_ids(instrument_type="stock")

        self.assertEqual(result, ["ready"])
        service_cls.return_value.list_strategies.assert_called_once_with(
            instrument_type="stock"
        )

    def test_selection_rejects_removed_strategy_before_estimate_or_insert(self):
        class RejectingStrategyService:
            def get_default_strategy_id(self):
                return None

            def require_runtime_ready(self, *_args, **_kwargs):
                raise ValueError("策略 removed_strategy 未注册")

        service = object.__new__(SelectionRunService)
        service._estimate_seconds = lambda **_kwargs: self.fail(
            "拒绝后不应估算任务时长"
        )
        service.repository = object()
        with patch(
            "app.stock_selection.run_tasks.StrategyService",
            return_value=RejectingStrategyService(),
        ):
            with self.assertRaisesRegex(ValueError, "未注册"):
                service.submit(
                    {
                        "strategy_id": "removed_strategy",
                        "instrument_type": "stock",
                        "limit": 3,
                    }
                )

    def test_selection_requires_explicit_strategy_before_estimate_or_insert(self):
        class UnexpectedStrategyService:
            def require_runtime_ready(self, *_args, **_kwargs):
                raise AssertionError("缺少策略时不应进入能力检查")

        service = object.__new__(SelectionRunService)
        service._estimate_seconds = lambda **_kwargs: self.fail(
            "缺少策略时不应估算任务时长"
        )
        service.repository = object()
        with patch(
            "app.stock_selection.run_tasks.StrategyService",
            return_value=UnexpectedStrategyService(),
        ):
            with self.assertRaisesRegex(ValueError, "明确指定 strategy_id"):
                service.submit({"instrument_type": "stock", "limit": 3})

    def test_backtest_uses_registry_capability_preflight(self):
        class RejectingStrategyService:
            def require_backtest_ready(self, *_args, **_kwargs):
                raise ValueError(
                    "策略 a_share_sentiment 当前不可回测：回测状态为 disabled"
                )

        request = BacktestRequest(
            strategy_id="a_share_sentiment",
            start_date="2026-07-01",
            end_date="2026-07-02",
        )
        with patch(
            "app.backtest.service.StrategyService",
            return_value=RejectingStrategyService(),
        ):
            with self.assertRaisesRegex(ValueError, "disabled"):
                BacktestService()._validate_request(request)


if __name__ == "__main__":
    unittest.main()
