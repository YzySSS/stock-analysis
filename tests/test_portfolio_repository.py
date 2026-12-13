from __future__ import annotations

import unittest
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

from app.portfolio.repository import PortfolioRepository
from app.portfolio.service import PortfolioService


class RecordingCursor:
    def __init__(self, executions: list[tuple[str, Any]]) -> None:
        self.executions = executions
        self._rows: list[dict[str, Any]] = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, sql: str, params=None) -> None:
        normalized = " ".join(sql.split())
        self.executions.append((normalized, params))
        if "FROM stock_basic" in normalized:
            self._rows = [
                {"code": "sh.600000", "name": "浦发银行", "instrument_type": "stock"},
                {"code": "sz.000001", "name": "平安银行", "instrument_type": "stock"},
            ]
        elif "FROM stock_realtime_snapshot" in normalized:
            self._rows = [
                {"code": "sh.600000", "latest_price": 10.2},
                {"code": "sz.000001", "latest_price": 11.3},
            ]
        elif "FROM daily_kline" in normalized:
            self._rows = [
                {"code": "sh.600000", "trade_date": "2026-07-14", "close": 10.0},
                {"code": "sh.600000", "trade_date": "2026-07-15", "close": 10.2},
                {"code": "sz.000001", "trade_date": "2026-07-15", "close": 11.3},
            ]
        elif "FROM stock_sentiment_daily" in normalized:
            self._rows = [{"code": "sh.600000", "sentiment_score": 62.0}]
        elif "FROM stock_realtime_moneyflow_snapshot" in normalized:
            self._rows = [{"code": "sh.600000", "net_amount": 123.0}]
        elif "FROM stock_chip_daily" in normalized:
            self._rows = [{"code": "sh.600000", "cost_50pct": 9.8}]
        else:
            raise AssertionError(f"unexpected SQL: {normalized}")

    def fetchall(self):
        return list(self._rows)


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


class StubPortfolioRepository:
    def __init__(self) -> None:
        self.loaded_codes: list[str] | None = None

    @staticmethod
    def list_positions(_include_inactive: bool = False):
        return [
            {
                "id": 1,
                "code": "sh.600000",
                "name": "浦发银行",
                "strategy_id": "short_term",
                "cost_price": 10,
                "quantity": 100,
                "is_active": 1,
            },
            {
                "id": 2,
                "code": "sz.000001",
                "name": "平安银行",
                "strategy_id": "swing",
                "cost_price": 11,
                "quantity": 200,
                "is_active": 1,
            },
        ]

    def load_market_contexts(self, codes: list[str]):
        self.loaded_codes = list(codes)
        return {
            code: {
                "basic": {"code": code, "instrument_type": "stock"},
                "quote": {},
                "history": [],
                "sentiment": {},
                "moneyflow": {},
                "chip": {},
            }
            for code in codes
        }

    @staticmethod
    def latest_advice_runs(_position_ids: list[int]):
        return {}


class PortfolioRepositoryBatchTests(unittest.TestCase):
    def test_portfolio_read_methods_use_read_transactions_not_commit_factory(self):
        factory = RecordingConnectionFactory()
        with patch("app.portfolio.repository.mysql_conn") as write, \
             patch("app.portfolio.repository.mysql_read_conn", factory):
            repo = PortfolioRepository()
            repo.load_market_contexts(["sh.600000"])
            write.assert_not_called()
        self.assertEqual(len(factory.executions), 6)

    def test_stale_advice_is_projected_without_mutating_repository_or_db(self):
        repo = Mock(spec=PortfolioRepository)
        repo.list_positions.return_value = StubPortfolioRepository.list_positions()[:1]
        repo.load_market_contexts.return_value = {"sh.600000": {"quote": {"latest_price": 11}}}
        row = {"status": "succeeded", "expires_at": datetime.now() + timedelta(days=1),
               "input_snapshot_json": {"realtime_price": 10}, "id": 32}
        original = dict(row)
        repo.latest_advice_runs.return_value = {1: row}
        repo.advice_outcomes.return_value = {}
        result = PortfolioService(repository=repo).list_positions()
        repo.expire_advice_run.assert_not_called()
        self.assertEqual(row, original)
        self.assertEqual(result["positions"][0]["ai_review"]["status"], "expired")
        self.assertEqual(result["summary"]["pnl_amount"], 100.0)
        self.assertEqual(result["summary"]["return_pct"], 10.0)

    def test_missing_etf_history_does_not_fetch_or_mark_position_to_zero(self):
        repo = StubPortfolioRepository()
        repo.load_market_contexts = lambda codes: {
            codes[0]: {"quote": {"latest_price": 10}},
            codes[1]: {"basic": {"instrument_type": "etf"}},
        }
        provider = Mock()
        with patch.dict("os.environ", {"PORTFOLIO_ENABLE_SYNC_ETF_HISTORY_FALLBACK": "1"}), \
             patch.dict("sys.modules", {"akshare": provider}), \
             patch("app.portfolio.service.fetch_etf_history") as fetch:
            result = PortfolioService(repository=repo).list_positions()
            provider.fund_etf_hist_em.assert_not_called()
            fetch.assert_not_called()
        self.assertIsNone(result["positions"][1]["market_value"])
        self.assertEqual(result["summary"]["missing_price_count"], 1)
        for key in ["market_value", "pnl_amount", "return_pct"]:
            self.assertIsNone(result["summary"][key])

    def test_invalid_realtime_price_never_relabeled_as_daily_close(self):
        service = PortfolioService(repository=StubPortfolioRepository())
        row = StubPortfolioRepository.list_positions()[0]
        context = {"quote": {"latest_price": 0, "source": "spot", "quote_time": "2026-12-01 10:00:00"},
                   "history": [{"trade_date": "2026-11-30", "close": 9.9}]}
        item = service._enrich_position(row, context)
        self.assertEqual(item["market"]["quote"]["source"], "daily_kline_close")
        self.assertEqual(item["market"]["quote"]["quote_time"], "2026-11-30")
        self.assertEqual(item["market_value"], 990.0)
        context["history"][0]["close"] = 0
        self.assertIsNone(service._enrich_position(row, context)["market_value"])

    def test_market_context_query_count_is_fixed_for_multiple_positions(self):
        factory = RecordingConnectionFactory()
        repository = PortfolioRepository(connection_factory=factory)

        contexts = repository.load_market_contexts(["sh.600000", "sz.000001"])

        self.assertEqual(len(factory.executions), 6)
        self.assertEqual(contexts["sh.600000"]["quote"]["latest_price"], 10.2)
        self.assertEqual(len(contexts["sh.600000"]["history"]), 2)
        self.assertEqual(contexts["sz.000001"]["history"][0]["close"], 11.3)

    def test_market_context_query_count_does_not_grow_with_position_count(self):
        factory = RecordingConnectionFactory()
        repository = PortfolioRepository(connection_factory=factory)

        repository.load_market_contexts(["sh.600000"])

        self.assertEqual(len(factory.executions), 6)

    def test_history_limits_each_unique_code_before_combining_and_keeps_old_minimum(self):
        factory = RecordingConnectionFactory()
        PortfolioRepository(connection_factory=factory).load_market_contexts(
            ["sh.600000", "sz.000001", "sh.600000", ""], history_limit=0,
        )
        sql, params = factory.executions[2]
        self.assertEqual(params, ["sh.600000", 1, "sz.000001", 1])
        self.assertEqual(sql.count("ORDER BY trade_date DESC LIMIT %s)"), 2)
        self.assertIn("UNION ALL", sql)
        self.assertNotIn("ROW_NUMBER", sql)

    def test_large_portfolio_bounds_union_size_without_losing_codes(self):
        factory = RecordingConnectionFactory()
        codes = [f"sh.fixture{i}" for i in range(101)]
        result = PortfolioRepository(connection_factory=factory).load_market_contexts(codes)
        history_queries = [(sql, params) for sql, params in factory.executions if "FROM daily_kline" in sql]
        self.assertEqual(len(history_queries), 3)
        self.assertEqual([sql.count("LIMIT %s") for sql, _ in history_queries], [50, 50, 1])
        self.assertEqual([code for _, params in history_queries for code in params[::2]], codes)
        self.assertEqual(set(result), set(codes))

    def test_empty_portfolio_has_no_database_work(self):
        factory = RecordingConnectionFactory()
        self.assertEqual(PortfolioRepository(connection_factory=factory).load_market_contexts([]), {})
        self.assertEqual(factory.executions, [])

    def test_service_loads_all_position_contexts_in_one_batch(self):
        repository = StubPortfolioRepository()
        service = PortfolioService(repository=repository)

        result = service.list_positions()

        self.assertEqual(repository.loaded_codes, ["sh.600000", "sz.000001"])
        self.assertEqual([item["code"] for item in result["positions"]], ["sh.600000", "sz.000001"])
        self.assertEqual(result["summary"]["count"], 2)

    def test_service_has_no_direct_database_connection(self):
        service_source = Path("app/portfolio/service.py").read_text(encoding="utf-8")
        self.assertNotIn("mysql_conn", service_source)
        self.assertIn("PortfolioRepository", service_source)


if __name__ == "__main__":
    unittest.main()
