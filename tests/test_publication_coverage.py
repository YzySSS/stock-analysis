from dataclasses import replace
from datetime import datetime, timedelta
import unittest
from unittest.mock import Mock, patch

from app.data_ingestion.providers.publication import CommitUnconfirmed, CoverageError
from scripts import run_realtime_moneyflow_update as flow, run_realtime_snapshot_update as spot
from tests.test_provider_contracts import quote
from tests.test_selection_repository import FakeCursor
from tests.test_ths_moneyflow import prepare, raw, writer_owner


NOW = datetime(2026, 12, 14, 14, 30)
STOCKS = [f"sh.{600000+i}" for i in range(100)]


def quotes(count, *, now=NOW, age=1):
    frame = Mock()
    timestamp = (now - timedelta(seconds=age)).strftime("%H:%M:%S")
    frame.iterrows.return_value = [(i, quote(i, 时间戳=timestamp, 成交量=0, 成交额=0)) for i in range(count)]
    return spot.convert_rows(frame, now)


class WriterCoverageTests(unittest.TestCase):
    def setUp(self):
        self.cursor = FakeCursor()
        self.partition = self.enterContext(patch.object(spot, "ensure_intraday_hot_partition", return_value=[]))

    def test_circuit_breaker_keeps_within_session_budget_and_resets_at_open(self):
        for previous, current in [
            (NOW.replace(hour=9, minute=24), NOW.replace(hour=9, minute=25)),
            (NOW.replace(hour=11, minute=30), NOW.replace(hour=13, minute=0)),
            (NOW, NOW + timedelta(days=1)),
        ]:
            state = {"consecutive_failures": 3, "degraded_until": str(current + timedelta(minutes=5)),
                     "last_failed_request_at": str(previous), "last_failed_at": str(current)}
            self.assertTrue(spot.should_skip_for_degrade(previous + timedelta(seconds=30), state)[0])
            self.assertEqual(state["consecutive_failures"], 3)
            self.assertFalse(spot.should_skip_for_degrade(current, state)[0])
            self.assertEqual(state["consecutive_failures"], 0)
            self.assertIsNone(state["degraded_until"])

    def test_commit_ack_loss_is_not_a_known_rejection_or_retried(self):
        owner = writer_owner(self.cursor, NOW, name=spot.LOCK_NAME)
        owner.conn.commit.side_effect = ConnectionError()
        with self.assertRaises(CommitUnconfirmed):
            spot.save_rows(quotes(1), "quotes", owner)
        owner.conn.commit.assert_called_once()
        owner.conn.rollback.assert_called_once()

    def test_partial_or_stale_batch_cannot_borrow_rows_from_outside_the_pool(self):
        rows = quotes(110)
        for bad in ({"latest_price": 0}, {"pct_chg": None}, {"amount": None}, {"volume": None},
                    {"pre_close": None}, {"quote_time": "2026-12-14 14:26:59",
                        "quote_minute": "2026-12-14 14:26:00", "freshness_seconds": 181, "is_stale": 1}):
            cursor = FakeCursor()
            owner = writer_owner(cursor, NOW, name=spot.LOCK_NAME, universe=STOCKS)
            batch = [replace(row, **bad) if i < 3 else row for i, row in enumerate(rows)]
            with self.subTest(bad=bad), self.assertRaises(CoverageError) as caught:
                spot.save_rows(batch, "quotes", owner)
            self.assertEqual(caught.exception.audit["all"]["covered"], 97)
            self.assertFalse(cursor.executed_many)
            owner.conn.rollback.assert_called_once()
        self.partition.assert_not_called()

    def test_auction_with_zero_volume_still_meets_exact_98_percent(self):
        now = NOW.replace(hour=9, minute=25, second=35)
        owner = writer_owner(self.cursor, now, name=spot.LOCK_NAME, universe=STOCKS, count=98)
        rows = quotes(98, now=now, age=35) + quotes(100, now=now, age=181)[98:]
        result = spot.save_rows(rows, "quotes", owner)
        self.assertEqual(result["publication_audit"]["all"]["coverage"], .98)
        self.assertEqual(result["published_rows"], 98)
        self.assertEqual([len(values) for _, values in self.cursor.executed_many], [98, 98])
        owner.conn.commit.assert_called_once()
        sql = self.cursor.executed[0][0]
        self.assertIn("source=%s", sql)
        self.assertIn("realtime_snapshot_", sql)

    def test_calendar_or_universe_absent_never_runs_partition_ddl(self):
        owner = writer_owner(self.cursor, NOW, name=spot.LOCK_NAME, universe=[])
        with self.assertRaisesRegex(ValueError, "calendar"):
            spot.save_rows(quotes(1), "quotes", owner)
        self.assertIn("source='tushare.trade_cal'", self.cursor.executed[-1][0])
        self.assertIn("is_open=1", self.cursor.executed[-1][0])
        self.partition.assert_not_called()
        owner.conn.rollback.assert_called_once()

    def test_age_rechecked_per_stock_after_write_not_just_max_quote(self):
        owner = writer_owner(self.cursor, NOW, name=spot.LOCK_NAME, count=100, universe=STOCKS)
        self.cursor.fetchone_values[-1] = (21, 21, NOW + timedelta(microseconds=1))
        batch = quotes(3, age=180) + quotes(100)[3:]
        with self.assertRaises(CoverageError) as caught:
            spot.save_rows(batch, "quotes", owner)
        self.assertEqual(caught.exception.audit["phase"], "before_commit")
        self.assertEqual(caught.exception.audit["all"]["covered"], 97)
        self.assertEqual(len(self.cursor.executed_many), 2)
        owner.conn.rollback.assert_called_once()
        owner.conn.commit.assert_not_called()

    def test_new_snapshot_with_rejected_minute_rolls_back_both(self):
        for moneyflow in (True, False):
            cursor = FakeCursor()
            owner = writer_owner(cursor) if moneyflow else writer_owner(cursor, NOW, name=spot.LOCK_NAME)
            cursor.fetchone_values[2] = (1, 0)
            with self.subTest(moneyflow=moneyflow), self.assertRaisesRegex(ValueError, "minute"):
                if moneyflow:
                    flow.save_rows(prepare([raw()]).rows, 1, batch_id="mf", lock_owner=owner)
                else:
                    spot.save_rows(quotes(1), "quotes", owner)
            sql, params = cursor.executed[-1]
            self.assertIn("m.trade_date=%s", sql)
            self.assertIn("m.quote_minute=", sql)
            self.assertIn("m.batch_id=s.batch_id", sql)
            self.assertIn("m.received_at=s.received_at", sql)
            self.assertEqual(sql.count("%s"), len(params))
            self.assertEqual(len(cursor.executed_many), 2)
            owner.conn.rollback.assert_called_once()
            owner.conn.commit.assert_not_called()

    def test_ths_supported_coverage_never_certifies_full_market_or_provider_time(self):
        rows = prepare([raw(净额=0)]).rows
        universe = ["sz.002019", "bj.920001"]
        owner = writer_owner(self.cursor, universe=universe)
        result = flow.save_rows(rows, 1, batch_id="mf", lock_owner=owner)
        audit = result["publication_audit"]
        self.assertTrue(audit["sh_sz"]["passed"])
        self.assertFalse(audit["all"]["passed"])
        self.assertEqual(audit["bj"]["missing"], 1)
        self.assertFalse(audit["provider_time_verified"])
        self.assertEqual(audit["scope"], "sh_sz_diagnostic")
        owner.conn.commit.assert_called_once()
        for standard, codes in ((True, universe), (False, universe + ["sh.600000"])):
            cursor = FakeCursor()
            owner = writer_owner(cursor, universe=codes)
            with self.assertRaises(CoverageError):
                flow.save_rows(rows, 1, batch_id="mf", lock_owner=owner, standard=standard)
            self.assertFalse(cursor.executed_many)
            owner.conn.rollback.assert_called_once()
