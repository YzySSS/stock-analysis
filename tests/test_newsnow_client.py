from __future__ import annotations

import unittest
from datetime import datetime
from unittest.mock import Mock, patch

from app.data_ingestion.newsnow_client import NewsNowClient, parse_timestamp
from app.shared.market_clock import SHANGHAI_TZ
from scripts import run_market_opinion_update as collector


class NewsNowClockTests(unittest.TestCase):
    def test_historical_cutoff_is_not_a_live_backfill(self):
        self.assertEqual(collector.parse_datetime_arg('2026-12-15T03:00:00Z'),
                         datetime(2026, 12, 15, 11))
        with patch('sys.argv', ['collector', '--as-of', '2020-01-01 11:00:00']), \
                patch.object(collector, 'acquire_lock') as acquire, patch('sys.stderr'):
            with self.assertRaises(SystemExit):
                collector.main()
            acquire.assert_not_called()

    @patch.object(collector, 'mysql_conn')
    def test_raw_keeps_missing_publication_and_aggregate_requires_actual_visibility(self, connect):
        cursor = connect.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
        receipt = datetime(2026, 12, 15, 11, 0, 0, 1)
        item = collector.NewsNowItem(
            source_id='test', source_name=None, source_column=None, source_type=None,
            status='success', rank_no=1, item_id='1', title='header', summary=None, url=None,
            mobile_url=None, published_at=None, crawl_time=receipt, raw={})
        collector.save_raw_item(item, 1, 1, 1, 1, 'fresh', receipt, 1, 'neutral', 'other')
        _, args = cursor.execute.call_args.args
        self.assertIsNone(args[10])
        self.assertEqual(args[11:14], ('2026-12-15 11:00:01',) * 3)
        cursor.fetchall.return_value = []
        self.assertEqual(collector.aggregate_sectors(receipt, 7), [])
        sql, args = cursor.execute.call_args.args
        self.assertEqual(sql.count('%s'), len(args))
        for col in ('r.crawl_time', 'r.updated_at', 'sec.created_at', 'sm.created_at'):
            self.assertIn(col + ' <= %s', sql)

    def test_all_sources_failed_or_empty_does_not_republish_old_articles(self):
        for name in ('acquire_lock', 'release_lock', 'TaskRunLogger', 'NewsNowClient',
                     'load_stock_refs', 'aggregate_sectors', 'save_sector_summaries'):
            self.enterContext(patch.object(collector, name))
        collector.load_stock_refs.return_value = ([], [])
        fetch = collector.NewsNowClient.return_value.fetch_source
        fetch.side_effect = [TimeoutError(), ('empty', [])]
        with patch('sys.argv', ['collector', '--sources', 'a,b', '--sleep-seconds', '0']), patch('builtins.print'):
            with self.assertRaisesRegex(RuntimeError, 'previous summary retained'):
                collector.main()
        collector.aggregate_sectors.assert_not_called()
        collector.save_sector_summaries.assert_not_called()
        collector.release_lock.assert_called_once()

    def test_provider_time_is_shanghai_wall_time_not_process_timezone(self):
        target = datetime(2026, 12, 15, 10, 23, 45)
        epoch = int(target.replace(tzinfo=SHANGHAI_TZ).timestamp())
        for value in (epoch, str(epoch), epoch * 1000, str(epoch * 1000), "2026-12-15 10:23:45",
                      "2026/12/15 10:23:45", "2026-12-15T02:23:45Z", "2026-12-14T21:23:45-05:00"):
            with self.subTest(value=value):
                self.assertEqual(parse_timestamp(value, target), target)
        self.assertEqual(parse_timestamp("2026-12-15T02:23:45.001234+00:00", target),
                         target.replace(microsecond=1234))
        self.assertEqual(parse_timestamp("2026-12-15 10:23", target), target.replace(second=0))
        for value in ("2026/12/15", "2026-12-15"):
            self.assertEqual(parse_timestamp(value, target), datetime(2026, 12, 15, 23, 59, 59))
        for value in (None, True, "20261215", "2026-12-15 10:23:45 bad", "2026-02-30", "not a timestamp"):
            self.assertIsNone(parse_timestamp(value, target))

    def test_observed_only_after_response_is_decoded_and_future_claim_not_backdated(self):
        client = NewsNowClient(base_url="https://feed.invalid")
        self.addCleanup(client.session.close)
        decoded = False
        observed = datetime(2026, 12, 15, 11, 0, 3, 90000)

        def observe(tz):
            self.assertTrue(decoded)
            self.assertEqual(tz, SHANGHAI_TZ)
            return observed.replace(tzinfo=tz)

        def decode():
            nonlocal decoded
            decoded = True
            return {"items": [{"title": "新闻一"}, {"title": "新闻二", "date": "2026-12-15T04:00:00Z"}]}

        response = Mock()
        response.json.side_effect = decode
        with patch.object(client.session, "get", return_value=response), patch(
                "app.data_ingestion.newsnow_client.datetime", wraps=datetime) as wall:
            wall.now.side_effect = observe
            _, rows = client.fetch_source("cls")
        self.assertEqual([row.crawl_time for row in rows], [observed, observed])
        self.assertIsNone(rows[0].published_at)
        self.assertEqual(rows[0].effective_time, observed)
        self.assertEqual(rows[1].effective_time, datetime(2026, 12, 15, 12))
