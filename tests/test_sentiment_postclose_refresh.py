from datetime import date, datetime
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

from scripts.refresh_sentiment_v06_postclose import DailyDependencyRepository, PostcloseDependencyError, refresh_postclose


class SentimentPostcloseRefreshTest(unittest.TestCase):
    def setUp(self):
        self.clock = datetime(2026, 11, 16, 18, 57, tzinfo=ZoneInfo('Asia/Shanghai'))
        self.repo = Mock()
        self.repo.calendar_day.return_value = {
            'cal_date': date(2026, 11, 16), 'is_open': 1, 'source': 'tushare.trade_cal'}
        self.repo.coverage.return_value = {'expected_rows': 100, 'covered_rows': 99}
        self.codes = [f'sh.{600000 + i}' for i in range(100)]
        self.repo.active_codes.return_value = set(self.codes)
        self.responses = {name: [SimpleNamespace(code=code, trade_date='2026-11-16',
                            net_mf_amount=0, cost_50pct=1, weight_avg=1, winner_rate=0)
                            for code in self.codes] for name in ('moneyflow', 'chip')}
        self.calls = []
        self.saved = []
        def sync(name):
            def fetch(day):
                self.calls.append((name, day))
                return self.responses[name]
            def save(rows):
                self.saved.append((name, len(rows)))
                return len(rows)
            return lambda: SimpleNamespace(fetch_for_trade_date=fetch, save_records=save)
        self.money = sync('moneyflow')
        self.chip = sync('chip')
        self.materializer = Mock()
        self.materializer.return_value.materialize.return_value = {
            'snapshot_status': 'ready', 'quality_status': 'passed', 'trade_date': '2026-11-16'}

    def run_refresh(self, **kwargs):
        return refresh_postclose(now=self.clock, repository=self.repo,
                                 moneyflow_factory=self.money, chip_factory=self.chip,
                                 materializer_factory=self.materializer, **kwargs)

    @patch('scripts.refresh_sentiment_v06_postclose.mysql_read_conn')
    def test_early_retry_requires_empty_chip_and_no_intervening_task(self, connect):
        cursor = connect.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
        repo = DailyDependencyRepository()
        start = self.clock.replace(tzinfo=None)
        now = self.clock.replace(hour=19, minute=7)
        metadata = {'trade_date': str(start.date()), 'failed_dependency': 'chip',
                    'snapshot_published': False, 'coverage': {'chip_rows': 0}}
        row = dict(status='failed', started_at=start, finished_at=start.replace(second=23), metadata_json=metadata)
        cursor.fetchone.return_value = row
        self.assertTrue(repo.missing_evening_chip(now))
        self.assertFalse(repo.missing_evening_chip(now.replace(minute=8)))
        for other in (None, dict(row, status='success'), dict(row, finished_at=None),
                      dict(row, started_at=now.replace(tzinfo=None)),
                      dict(row, metadata_json=dict(metadata, failed_dependency='moneyflow')),
                      dict(row, metadata_json=dict(metadata, coverage={'chip_rows': 97})),
                      dict(row, metadata_json=dict(metadata, trade_date='2026-11-13'))):
            cursor.fetchone.return_value = other
            self.assertFalse(repo.missing_evening_chip(now))

    def test_real_dependency_order_before_snapshot(self):
        self.assertEqual(self.run_refresh()['status'], 'success')
        self.assertEqual(self.calls, [('moneyflow', '2026-11-16'), ('chip', '2026-11-16')])
        self.assertEqual(self.saved, [('moneyflow', 100), ('chip', 100)])
        self.materializer.return_value.materialize.assert_called_once_with(
            strategy_id='a_share_sentiment_v06', allow_shadow=True)

    def test_missing_calendar_fails_without_provider_or_publish(self):
        self.repo.calendar_day.return_value = {}
        with self.assertRaisesRegex(ValueError, 'calendar'):
            self.run_refresh()
        self.assertFalse(self.calls)
        self.materializer.assert_not_called()

    def test_preopen_is_not_postclose_and_does_not_refresh(self):
        self.clock = self.clock.replace(hour=1)
        self.assertEqual(self.run_refresh()['status'], 'skipped')
        self.assertFalse(self.calls)
        self.materializer.assert_not_called()

    def test_weekend_does_not_refresh(self):
        self.repo.calendar_day.return_value['is_open'] = 0
        self.assertEqual(self.run_refresh()['status'], 'skipped')
        self.assertFalse(self.calls)

    def test_dry_run_never_calls_sources_or_materializer(self):
        self.assertEqual(self.run_refresh(dry_run=True)['status'], 'dry_run')
        self.assertFalse(self.calls)
        self.materializer.assert_not_called()

    def test_empty_provider_cannot_be_successful_publication(self):
        self.responses['moneyflow'] = []
        with self.assertRaisesRegex(ValueError, 'no data'):
            self.run_refresh()
        self.materializer.assert_not_called()

    @patch('app.data_ingestion.daily_kline_sync.DailyKlineSync')
    def test_dry_run_and_incomplete_repair_never_publish(self, daily):
        self.repo.coverage.return_value = {'expected_rows': 100, 'daily_rows': 0}
        self.assertEqual(self.run_refresh(dry_run=True, repair_inputs=True)['status'], 'dry_run')
        daily.assert_not_called()
        with self.assertRaisesRegex(ValueError, 'stock daily coverage'):
            self.run_refresh(repair_inputs=True)
        daily.return_value.run.assert_called_once_with(
            start_date='2026-11-16', end_date='2026-11-16', limit=None, instrument_type='stock')
        self.assertFalse(self.calls)
        self.materializer.assert_not_called()

    @patch('app.data_ingestion.factor_input_history_sync.FactorInputHistorySync')
    def test_unrelated_basic_rows_cannot_authorize_factor_update(self, factors):
        self.repo.coverage.return_value = {'expected_rows': 1, 'daily_rows': 1, 'factor_rows': 0}
        factors.return_value.fetch_stock_codes.return_value = ['sh.600001']
        factors.return_value.fetch_daily_basic_map.return_value = {
            '123456': {'turnover_rate': 0, 'total_mv': 20, 'circ_mv': 10}}
        with self.assertRaisesRegex(ValueError, 'daily_basic coverage'):
            self.run_refresh(repair_inputs=True)
        factors.return_value.run.assert_not_called()
        self.materializer.assert_not_called()

    @patch('app.stock_selection.technical_feature_daily.TechnicalFeatureDailyRefreshService')
    @patch('app.data_ingestion.factor_input_history_sync.FactorInputHistorySync')
    @patch('app.data_ingestion.daily_kline_sync.DailyKlineSync')
    def test_only_target_day_and_recheck_after_each_step(self, daily, factors, technical):
        missing = {'expected_rows': 1, 'daily_rows': 0, 'technical_rows': 0, 'factor_rows': 0}
        prices = dict(missing, daily_rows=1)
        valued = dict(prices, factor_rows=1)
        ready = dict(valued, technical_rows=1, covered_rows=1)
        self.repo.coverage.side_effect = [missing, prices, valued, ready, ready]
        factors.return_value.fetch_stock_codes.return_value = ['sh.600001']
        factors.return_value.fetch_daily_basic_map.return_value = {
            '600001': {'turnover_rate': 0, 'total_mv': 20, 'circ_mv': 10}}
        result = self.run_refresh(repair_inputs=True)
        self.assertEqual(list(result['dependencies']), ['daily', 'factor', 'technical', 'moneyflow', 'chip'])
        self.assertEqual(factors.return_value.run.call_args.kwargs['trade_dates_override'], ['2026-11-16'])
        technical.return_value.refresh.assert_called_once_with('2026-11-16')
        self.materializer.return_value.materialize.assert_called_once()

    @patch('app.stock_selection.technical_feature_daily.TechnicalFeatureDailyRefreshService')
    def test_stale_technical_source_date_blocks_after_repair(self, technical):
        self.repo.coverage.return_value = {
            'expected_rows': 100, 'daily_rows': 100, 'factor_rows': 100, 'technical_rows': 97}
        with self.assertRaisesRegex(ValueError, 'technical coverage'):
            self.run_refresh(repair_inputs=True)
        technical.return_value.refresh.assert_called_once()
        self.materializer.assert_not_called()

    def test_partially_missing_valid_intersection_preserves_old_snapshot(self):
        self.repo.coverage.return_value = {'expected_rows': 100, 'covered_rows': 97}
        with self.assertRaisesRegex(ValueError, 'below 98%'):
            self.run_refresh()
        self.materializer.assert_not_called()

    def test_no_daily_partition_not_replaced_by_previous_day(self):
        self.responses['chip'] = []
        with self.assertRaisesRegex(PostcloseDependencyError, 'no data') as error:
            self.run_refresh()
        self.assertEqual(error.exception.evidence['failed_dependency'], 'chip')
        self.assertEqual(error.exception.evidence['coverage']['chip_rows'], 0)
        self.assertEqual(error.exception.evidence['coverage']['pair_rows'], 0)
        self.assertFalse(self.saved)
        self.materializer.assert_not_called()

    def test_snapshot_must_still_pass_all_existing_quality_gates(self):
        self.materializer.return_value.materialize.return_value['quality_status'] = 'failed'
        with self.assertRaisesRegex(ValueError, 'ready/passed'):
            self.run_refresh()

    def test_disjoint_gaps_cannot_reuse_rows_from_earlier_refresh(self):
        self.responses['moneyflow'] = self.responses['moneyflow'][2:]
        self.responses['chip'] = self.responses['chip'][:-2]
        with self.assertRaisesRegex(PostcloseDependencyError, 'below 98%') as error:
            self.run_refresh()
        self.assertEqual(error.exception.evidence['coverage']['pair_rows'], 96)
        self.assertFalse(self.saved)
        self.materializer.assert_not_called()

    def test_exact_98_valid_and_only_usable_rows_saved(self):
        self.responses['moneyflow'][0].net_mf_amount = None
        self.responses['chip'][1].winner_rate = float('nan')
        self.responses['chip'][2].winner_rate = 100
        self.responses['moneyflow'][3].net_mf_amount = -1
        result = self.run_refresh()
        self.assertEqual(result['dependencies']['chip']['pair_rows'], 98)
        self.assertEqual(self.saved, [('moneyflow', 99), ('chip', 99)])

    def test_wrong_day_and_duplicate_symbol_block_both_writes(self):
        row = self.responses['chip'][0]
        row.trade_date = '2026-11-15'
        with self.assertRaisesRegex(PostcloseDependencyError, 'wrong date'):
            self.run_refresh()
        row.trade_date = '2026-11-16'
        self.responses['chip'].append(row)
        with self.assertRaisesRegex(PostcloseDependencyError, 'duplicate'):
            self.run_refresh()
        self.assertFalse(self.saved)

    @patch('scripts.refresh_sentiment_v06_postclose.mysql_read_conn')
    def test_five_part_coverage_sql(self, connection):
        cursor = connection.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = {'chip_rows': 98}
        DailyDependencyRepository().coverage(self.clock.date())
        sql, params = cursor.execute.call_args.args
        self.assertEqual(params, (self.clock.date(),) * 5)
        for predicate in ('c.winner_rate BETWEEN 0 AND 100', 'm.net_mf_amount IS NOT NULL',
                          't.source_trade_date=t.trade_date', 'f.circ_mv>0', 'k.close>0'):
            self.assertEqual(sql.count(predicate), 2)


if __name__ == '__main__':
    unittest.main()
