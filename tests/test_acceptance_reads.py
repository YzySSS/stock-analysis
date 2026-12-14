import re
import sqlite3
import unittest
from unittest.mock import patch

from app.api.routes import selection
from app.jobs import readiness


class AcceptanceReadTests(unittest.TestCase):
    def test_only_registered_strategy_detail_uses_display_snapshot(self):
        with patch.object(selection, "_latest_run_meta", return_value={}), \
             patch.object(selection, "_sample_size", return_value=30), \
             patch("app.error_learning.tracker.SelectionResultTracker") as tracker, \
             patch.object(selection, "get_display_dataset_snapshot", return_value={"stock_count": 30}) as display, \
             patch.object(selection, "StrategyService") as service:
            tracker.return_value.to_dict_list.return_value = []
            service.return_value.is_registered_strategy.return_value = False
            self.assertEqual(selection.get_selection_results(None, None, 3, "stock")["status"], "no_history")
            selection.get_selection_results("old", "retired", 2, "stock")
            display.assert_not_called()
            service.return_value.is_registered_strategy.return_value = True
            service.return_value.get_strategy_detail.return_value = {"id": "active"}
            result = selection.get_selection_results("new", "active", 7, "stock")
            self.assertEqual(result["strategy"], {"id": "active"})
            display.assert_called_once_with()
            service.assert_called_with(dataset_snapshot={"stock_count": 30})
            tracker.return_value.build_latest_selection_snapshot.assert_called_with(
                limit=7, instrument_type="stock", run_id="new", strategy_id="active")

    def test_factor_partition_query_counts_actual_stock_closes_not_market_size(self):
        # Execute the production relational expression without MySQL index hints.
        sql = re.sub(r" FORCE INDEX \(\w+\)", "", readiness.FACTOR_PARTITION_COVERAGE_SQL)
        fixtures = """
        WITH daily_kline(code, trade_date, close) AS
            (VALUES ('a',1,10),('b',1,20),('c',1,0),('d',1,5),('e',1,6),('f',1,5)),
        stock_basic(code, instrument_type) AS
            (VALUES ('a','stock'),('b','stock'),('c','stock'),('d','etf'),('e','stock'),('f','stock')),
        factor_input_daily(code, trade_date, total_mv, circ_mv, turnover_rate) AS
            (VALUES ('a',1,1,1,0),('b',2,1,1,1),('c',1,1,1,1),('d',1,1,1,1),
                    ('e',1,1,NULL,1),('f',1,1,1,-1))
        """
        conn = sqlite3.connect(":memory:")
        self.addCleanup(conn.close)
        for day, expected in [(1, (4, 1)), (2, (0, 0)), (None, (0, 0))]:
            self.assertEqual(conn.execute(fixtures + sql.replace("%s", "?"), (day, day)).fetchone(), expected)
