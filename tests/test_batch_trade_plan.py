from __future__ import annotations

import sqlite3
import unittest
from contextlib import closing
from datetime import date, datetime, timedelta
from unittest.mock import Mock, patch

from app.stock_selection.repository import SelectionRepository
from app.stock_selection.selector import StockSelector
from app.stock_selection.trade_plan import build_selection_trade_plan
from tests.test_a_share_sentiment_technical_scoring import _candidate
from tests.test_selection_repository import FakeCursor, connection_factory


DECISION = datetime(2026, 12, 14, 11, 0, 0, 567890)
STABLE = "a_share_sentiment"
CODES = ["sh.600001", "sh.600002", "sh.600003"]


def history(code, offset=0):
    return [
        dict(code=code, trade_date=date(2026, 12, 11) - timedelta(days=n),
             high=10.6 + offset, low=9.8 + offset, close=10.1 + offset - n / 100)
        for n in range(40)
    ]


class BatchTechnicalTests(unittest.TestCase):
    def test_real_selection_uses_one_borrowed_read_no_retry_no_score_changes(self):
        candidates = [
            {**_candidate(code, strong_structure=True), "trade_date": "2026-12-11",
             "opinion_sector_name": f"theme-{i}", "opinion_sources": [{"id": i}]}
            for i, code in enumerate(CODES)
        ]
        rows = history(CODES[0]) + history(CODES[1], 0.1)
        cursor = FakeCursor(fetchall_values=[rows])
        borrowed = Mock(side_effect=connection_factory(cursor))
        selector = StockSelector(STABLE, {"decision_as_of": DECISION}, SelectionRepository(borrowed))
        bundle = {"candidates": candidates}
        with patch("app.stock_selection.trade_plan._fetch_technical_rows", side_effect=AssertionError):
            actual = selector.run(bundle)
            reranked = selector.finalize_sentiment_results(actual)
        self.assertEqual(actual, reranked)
        self.assertEqual([r["code"] for r in actual], CODES)
        borrowed.assert_called_once_with(dict_cursor=True)
        self.assertEqual(len(cursor.executed), 1)
        sql, params = cursor.executed[0]
        self.assertEqual(sql.count("LIMIT 40"), len(CODES))
        self.assertEqual(params, [p for code in CODES for p in (code, "2026-12-11", DECISION)])
        for index in (0, 1):
            self.assertAlmostEqual(actual[index]["trade_plan"]["technical"]["high20"], 10.6 + index / 10)
        fallback = actual[-1]["trade_plan"]["technical"]
        self.assertEqual(fallback["source"], "raw_metrics_fallback")
        self.assertEqual(fallback["fallback_reason"], "history_unavailable")

        # Reference: previous one-query-per-code builder with the same history.
        def previous(item, *, strategy_id, raw_metrics, technical_rows):
            return build_selection_trade_plan(item, strategy_id=strategy_id, raw_metrics=raw_metrics)

        def single(code, cutoff):
            return [r for r in reversed(rows) if r["code"] == code and str(r["trade_date"]) <= cutoff]

        with patch.object(selector, "_trade_plan_history", return_value={}), \
             patch("app.stock_selection.selector.build_selection_trade_plan", side_effect=previous), \
             patch("app.stock_selection.trade_plan._fetch_technical_rows", side_effect=single):
            expected = selector.run(bundle)
        for collection in (actual, expected):
            for item in collection:
                item["trade_plan"].pop("generated_at")
        self.assertEqual(actual, expected)

    def test_cutoff_updated_at_and_per_code_limit_use_real_sql(self):
        cursor = FakeCursor()
        selector = StockSelector("a_share_sentiment_v05", {"decision_as_of": DECISION},
                                 SelectionRepository(connection_factory(cursor)))
        selector._trade_plan_history([
            {"code": CODES[0], "trade_date": "2026-12-14"},
            {"code": CODES[1], "trade_date": "2026-12-10"},
        ])
        sql, params = cursor.executed[0]
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE daily_kline (code, trade_date, open, high, low, close, amount, updated_at)")
            for code in CODES:
                for days in range(70):
                    day = DECISION.date() - timedelta(days=days)
                    if day.weekday() >= 5:
                        continue
                    # Friday row was revised after the cutoff; today's EOD bar isn't known either.
                    updated = DECISION + timedelta(seconds=1) if days == 3 else DECISION
                    db.execute("INSERT INTO daily_kline VALUES(?,?,1,1,1,1,1,?)", [code, str(day), str(updated)])
            result = db.execute(sql.replace("%s", "?"), [str(p) for p in params]).fetchall()
        self.assertEqual(len(result), 80)
        self.assertEqual({r[0] for r in result}, set(CODES[:2]))
        self.assertEqual(max(r[1] for r in result if r[0] == CODES[0]), "2026-12-10")
        self.assertEqual(max(r[1] for r in result if r[0] == CODES[1]), "2026-12-10")
        self.assertNotIn("2026-12-11", [r[1] for r in result])

    def test_empty_research_and_invalid_input_do_not_query(self):
        repo = Mock()
        selector = StockSelector(STABLE, repository=repo)
        self.assertEqual(selector._trade_plan_history([]), {})
        self.assertEqual(selector._trade_plan_history([{"code": "x"}]), {})
        rows = [{"code": "x", "trade_date": "2026-12-11", "decision_as_of": DECISION}]
        with self.assertRaisesRegex(ValueError, "one decision"):
            selector._trade_plan_history(rows + [{**rows[0], "decision_as_of": "2026-12-14 11:01:00"}])
        research = StockSelector("a_share_sentiment_v06", repository=repo)
        self.assertEqual(research._trade_plan_history(rows), {})
        repo.load_trade_plan_history.assert_not_called()

    def test_batch_failure_does_not_open_another_connection(self):
        cursor = FakeCursor(execute_errors=[RuntimeError("read failed")])
        borrowed = Mock(side_effect=connection_factory(cursor))
        with self.assertRaisesRegex(RuntimeError, "read failed"):
            SelectionRepository(borrowed).load_trade_plan_history({"x": "2026-12-11"})
        borrowed.assert_called_once()

    def test_large_universe_splits_queries_but_not_transaction(self):
        cursor = FakeCursor()
        borrowed = Mock(side_effect=connection_factory(cursor))
        SelectionRepository(borrowed).load_trade_plan_history({str(i): "2026-12-11" for i in range(101)})
        self.assertEqual([sql.count("LIMIT 40") for sql, params in cursor.executed], [100, 1])
        borrowed.assert_called_once()
