from __future__ import annotations

import json
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

from app.data_quality.daily_selection_inputs import (
    CONTRACT, FINANCIAL_FIELDS, DailySelectionRepository, DailyDataSelector,
    daily_selector_factory, flow_clock_context,
)
from app.stock_selection.selector import StockSelector
from app.stock_selection.sentiment_snapshot_materializer import SentimentSnapshotMaterializationService
from tests.test_selection_repository import FakeCursor, connection_factory
from app.stock_selection.repository import SelectionRepository

NOW = datetime(2026, 12, 4, 9, 35, 0)


def flow(**kwargs):
    return dict(code='sz.300607', trade_date=date(2026,12,4),
                quote_time=NOW-timedelta(minutes=2), created_at=NOW-timedelta(days=10),
                updated_at=NOW-timedelta(minutes=1), **kwargs)


class FlowClockTests(unittest.TestCase):
    def test_first_insertion_not_latest_receipt(self):
        result = flow_clock_context(flow(), NOW)
        self.assertTrue(result['usable'])
        self.assertIsNone(result['received_at'])
        self.assertEqual(result['last_persisted_at'], '2026-12-04 09:34:00')
        self.assertFalse(result['provider_time_verified'])
        self.assertIsNone(result['provider_observed_at'])

    def test_real_receipt_is_not_used_as_provider_timestamp(self):
        receipt = NOW - timedelta(minutes=1)
        context = flow_clock_context(flow(received_at=receipt, batch_id='flow-1'), NOW)
        self.assertTrue(context['usable'])
        self.assertEqual(context['received_at'], str(receipt))
        self.assertEqual(context['batch_id'], 'flow-1')
        self.assertFalse(context['provider_time_verified'])
        self.assertIsNone(context['provider_observed_at'])
        for invalid in (NOW + timedelta(seconds=1), NOW - timedelta(minutes=3)):
            self.assertFalse(flow_clock_context(flow(received_at=invalid), NOW)['usable'])

    def test_previous_day_not_realtime(self):
        row = flow();row['trade_date']=date(2026,12,3);row['quote_time']=NOW-timedelta(days=1)
        self.assertEqual(flow_clock_context(row,NOW)['status'],'previous_day')

    def test_same_day_old_collection_is_stale(self):
        row = flow();row['quote_time']=NOW-timedelta(minutes=21)
        self.assertEqual(flow_clock_context(row,NOW)['status'],'collection_expired')

    def test_future_update_not_available_at_decision(self):
        row=flow();row['updated_at']=NOW+timedelta(seconds=1)
        self.assertEqual(flow_clock_context(row,NOW)['status'],'not_available_at_decision')

    def test_receipt_and_quote_clock_order(self):
        row=flow();row['updated_at']=row['quote_time']-timedelta(seconds=1)
        self.assertFalse(flow_clock_context(row,NOW)['usable'])

    def test_missing_does_not_become_zero(self):
        self.assertEqual(flow_clock_context(None,NOW)['fallback'],'daily_check_required')


class RepositoryTests(unittest.TestCase):
    def adapter(self, *, rows=None, clocks=None):
        cursor=FakeCursor(fetchall_values=[clocks or []])
        base=SelectionRepository(connection_factory(cursor))
        base.load_candidate_rows=MagicMock(return_value=rows or [])
        return DailySelectionRepository(base), cursor

    def test_stale_optional_cleared_but_daily_retained(self):
        row={'code':'sz.300607','realtime_mf_net':100,'realtime_mf_amount':200,'net_mf_amount':33,
             'daily_moneyflow_data_available':True,'amount':1_000_000,'trade_date':'2026-12-03'}
        stale=flow();stale['trade_date']=date(2026,12,3)
        adapter,cursor=self.adapter(rows=[row],clocks=[stale])
        actual=adapter.load_candidate_rows(decision_as_of=NOW)[0]
        self.assertIsNone(actual['realtime_mf_net'])
        self.assertEqual(actual['net_mf_amount'],33)
        self.assertEqual(row['realtime_mf_net'],100)
        self.assertIn('LIMIT 8001',cursor.executed[0][0])
        self.assertEqual(adapter.flow_contexts['sz.300607']['fallback'],'daily_complete')
        self.assertEqual(adapter.flow_contexts['sz.300607']['daily_trade_date'],'2026-12-03')

    def test_missing_daily_not_falsely_labelled_valid_fallback(self):
        adapter,_=self.adapter(rows=[{'code':'sz.300607','net_mf_amount':None}],clocks=[])
        adapter.load_candidate_rows(decision_as_of=NOW)
        context=adapter.flow_contexts['sz.300607']
        self.assertFalse(context['daily_moneyflow_available'])
        self.assertEqual(context['fallback'],'daily_unavailable')
        self.assertIn('日频资金也缺失',context['note'])

    def test_valid_amounts_preserved_exact_receipt_remains_unknown(self):
        adapter,_=self.adapter(rows=[{'code':'sz.300607','realtime_mf_net':0}],clocks=[flow()])
        row=adapter.load_candidate_rows(decision_as_of=NOW)[0]
        self.assertEqual(row['realtime_mf_net'],0)
        self.assertIsNone(row['realtime_mf_received_at'])

    def test_never_resurrect_data_rejected_by_frozen_pit_view(self):
        adapter,_=self.adapter(rows=[{'code':'sz.300607','realtime_mf_net':None}],clocks=[flow()])
        adapter.load_candidate_rows(decision_as_of=NOW)
        self.assertEqual(adapter.flow_contexts['sz.300607']['status'],'not_in_pinned_read_view')

    def test_financial_query_two_clock_guards_and_exact_valuation_day(self):
        cursor=FakeCursor(fetchone_values=[{},{}])
        repo=DailySelectionRepository(SelectionRepository(connection_factory(cursor)))
        self.assertEqual(repo.financial_context([{'code':'sz.300607','trade_date':'2026-12-03'}],NOW),
                         {'sz.300607':{'financial':{},'valuation':{}}})
        sql,params=cursor.executed[0]
        self.assertIn('announcement_date < %s',sql)
        for column in ['period_end_date<=%s','created_at<=%s','updated_at<=%s','source_updated_at<=%s']:
            self.assertIn(column,sql)
        self.assertEqual(params[-3:],(NOW,NOW,NOW))
        sql,params=cursor.executed[1]
        self.assertIn('trade_date=%s',sql)
        self.assertEqual(params[:2],('sz.300607','2026-12-03'))
        self.assertIn('valuation_updated_at<=%s',sql)

    def test_afterclose_announcement_policy_and_bound(self):
        cursor=FakeCursor(fetchone_values=[{}])
        repo=DailySelectionRepository(SelectionRepository(connection_factory(cursor)))
        repo.financial_context([{'code':'x'}],NOW.replace(hour=16))
        self.assertIn('announcement_date <= %s',cursor.executed[0][0])
        with self.assertRaises(ValueError):repo.financial_context([{'code':'x'}]*4,NOW)

    def test_sector_uses_current_collections_and_not_first_creation(self):
        recent={**flow(),'sector_type':'concept','sector_name':'人形机器人'}
        stale={**flow(),'sector_type':'industry','sector_name':'半导体','trade_date':date(2026,12,3)}
        cursor=FakeCursor(fetchall_values=[[recent,stale]])
        base=SelectionRepository(connection_factory(cursor))
        base.load_market_opinion_rows=MagicMock(return_value=(['sector'],[
            {'sector_type':'concept','sector_name':'人形机器人','net_amount':3,'received_at':'2026-11-16'},
            {'sector_type':'industry','sector_name':'半导体','net_amount':4}]))
        sectors,funds=DailySelectionRepository(base).load_market_opinion_rows(decision_as_of=NOW)
        self.assertEqual(sectors,['sector']);self.assertEqual(len(funds),1)
        self.assertIsNone(funds[0]['received_at'])
        self.assertEqual(funds[0]['data_clock_context']['last_persisted_at'],'2026-12-04 09:34:00')


class SupplementTests(unittest.TestCase):
    def test_scoring_unchanged_context_survives_published_serialization(self):
        repository=MagicMock()
        financial={**{k:0 for k in FINANCIAL_FIELDS},'id':1,'period_end_date':date(2026,9,30),
          'announcement_date':date(2026,10,30),'created_at':datetime(2026,10,30),
          'updated_at':datetime(2026,12,4,4,40),'source':'tushare','source_sync_id':'sync-1'}
        valuation={'pe_tushare':None,'pb_tushare':5.2,'trade_date':date(2026,12,3),
                   'updated_at':datetime(2026,12,4,3,20)}
        repository.financial_context.return_value={'sz.300607':{'financial':financial,'valuation':valuation}}
        repository.flow_contexts={'sz.300607':flow_clock_context(None,NOW)}
        selector=DailyDataSelector(strategy_id='a_share_sentiment',repository=repository,
                                  strategy_overrides={'decision_as_of':NOW})
        original={'code':'sz.300607','name':'拓斯达','score':77,'rank_no':1,'trade_grade_state':'watch',
                  'explain':{'raw_metrics':{'eps':None,'pit_fundamental_available':False}}}
        with patch.object(StockSelector,'run',return_value=[original]):
            result=selector.run({'candidates':[]})[0]
        self.assertEqual(result['score'],77);self.assertEqual(result['rank_no'],1)
        self.assertEqual(result['eps'],0);self.assertIsNone(result['pe_tushare'])
        raw=result['explain']['raw_metrics']
        self.assertIsNone(raw['selection_financial_input']['eps'])
        self.assertEqual(raw['financial_data_context']['role'],'supplementary_not_used_in_scoring')
        self.assertEqual(raw['financial_data_context']['status'],'partial_or_missing')
        with patch('app.stock_selection.sentiment_snapshot_materializer.attach_turtle_research_shadow',return_value={}):
            stored=SentimentSnapshotMaterializationService._snapshot_candidates([result],[],strategy_id='a_share_sentiment')
        restored=json.loads(json.dumps(stored,default=str))[0]['explain_json']['raw_metrics']
        self.assertEqual(restored['eps'],0)
        self.assertEqual(restored['selection_data_contract'],CONTRACT)

    def test_factory_is_not_for_paired_research_or_other_versions(self):
        with self.assertRaises(ValueError):daily_selector_factory('a_share_sentiment_v05',{},MagicMock())

    def test_upsert_only_snapshot_advances_last_persistence_clock(self):
        from scripts import run_realtime_moneyflow_update as worker
        from tests.test_ths_moneyflow import prepare, raw, writer_owner

        cursor = FakeCursor()
        worker.save_rows(prepare([raw()]).rows, retention_days=1, batch_id="mf", lock_owner=writer_owner(cursor))
        (snapshot, _), (intraday, _) = cursor.executed_many
        self.assertIn("updated_at=IF(VALUES(quote_time) >= quote_time AND "
                      "(received_at IS NULL OR VALUES(received_at) > received_at), CURRENT_TIMESTAMP, updated_at)",
                      snapshot)
        self.assertNotIn("updated_at=", intraday)
        self.assertNotIn("created_at=", snapshot + intraday)

        source = Path("scripts/run_market_fund_flow_update.py").read_text()
        snapshot, intraday = source.split("intraday_sql =", 1)
        self.assertIn("updated_at=CURRENT_TIMESTAMP", snapshot)
        self.assertNotIn("updated_at=CURRENT_TIMESTAMP", intraday)
        self.assertNotIn("created_at=VALUES", source)


class ActualStrategyContractTests(unittest.TestCase):
    def test_stale_flow_really_uses_existing_daily_strategy_branch(self):
        from tests.test_a_share_sentiment_technical_scoring import _candidate
        row=_candidate('sz.300607',strong_structure=True)
        row.update(realtime_mf_net=-99_000_000,realtime_mf_amount=100_000_000,
                   daily_moneyflow_data_available=True,trade_date='2026-12-03')
        cursor=FakeCursor(fetchall_values=[[]])
        base=SelectionRepository(connection_factory(cursor))
        base.load_candidate_rows=MagicMock(return_value=[row])
        adapter=DailySelectionRepository(base)
        adjusted=adapter.load_candidate_rows(decision_as_of=NOW)
        strategy=StockSelector(strategy_id='a_share_sentiment').strategy
        actual=strategy.compute_factors(strategy.prepare_context({'candidates':adjusted}))[0]
        raw=actual['strategy_raw_metrics']
        self.assertEqual(raw['fund_flow_source'],'tushare_daily')
        self.assertEqual(raw['net_flow_intensity_pct'],7.5)
        self.assertIsNone(raw['realtime_mf_net'])
        self.assertEqual(adapter.flow_contexts['sz.300607']['fallback'],'daily_complete')

    def test_financial_context_is_not_dependency_of_current_v044_scoring_or_grade(self):
        import copy
        from tests.test_a_share_sentiment_technical_scoring import _candidate
        selector=StockSelector(strategy_id='a_share_sentiment')
        self.assertIsNone(selector.strategy.config['hard_filters']['min_roe'])
        before=_candidate('sz.300607',strong_structure=True)
        after={**before,**{field:-99.0 for field in FINANCIAL_FIELDS},'pb_tushare':300.0,'pe_tushare':999.0}
        outputs=[]
        for row in (before,after):
            context=selector.strategy.prepare_context({'candidates':[copy.deepcopy(row)]})
            scored=selector.strategy.score(selector.strategy.compute_factors(context))[0]
            scored['trade_plan']={'risk_control':{'compliant':True}}
            result=selector.finalize_sentiment_results([scored])[0]
            outputs.append({key:result.get(key) for key in ('score','factors','trade_grade_state','trade_grade_reason')})
        self.assertEqual(outputs[0],outputs[1])


if __name__=='__main__':unittest.main()
