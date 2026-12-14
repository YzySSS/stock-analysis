"""09:35 data adapter, deliberately outside the frozen 09:25 research engine.

Financial context is attached *after* selection, not fed into scoring. Money-flow
values must be collected on the decision date within 20 minutes; collection
clocks do not certify a provider observation time. No historical rows are patched.
"""
from __future__ import annotations

from datetime import datetime, time, timedelta
from typing import Any, Mapping

from app.stock_selection.repository import SelectionRepository
from app.stock_selection.selector import StockSelector

CONTRACT = 'daily-selection-data-v2'
FINANCIAL_FIELDS = ('roe', 'roa', 'grossprofit_margin', 'netprofit_margin',
                    'revenue_yoy', 'profit_yoy', 'eps')
MONEY_FIELDS = ('inflow', 'outflow', 'net', 'amount', 'turnover_rate', 'quote_time',
                'trade_date', 'received_at', 'source', 'source_unit', 'batch_id', 'collection_time')


def _clock(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            from zoneinfo import ZoneInfo
            value = value.astimezone(ZoneInfo('Asia/Shanghai'))
        return value.replace(tzinfo=None)
    try:
        return _clock(datetime.fromisoformat(str(value).replace('Z', '+00:00')))
    except ValueError:
        return None


def flow_clock_context(row: Mapping[str, Any] | None, decision: datetime) -> dict[str, Any]:
    row = row or {}
    quote, persisted = _clock(row.get('quote_time')), _clock(row.get('updated_at'))
    created = _clock(row.get('created_at'))
    received = _clock(row.get('received_at'))
    observed = _clock(row.get('provider_observed_at'))
    state = 'current_collection'
    if not row:
        state = 'missing'
    elif not quote or not persisted or not created:
        state = 'unknown_clock'
    elif quote > decision or persisted > decision or created > decision:
        state = 'not_available_at_decision'
    elif str(row.get('trade_date'))[:10] != decision.date().isoformat() or quote.date() != decision.date():
        state = 'previous_day'
    elif decision - quote > timedelta(minutes=20):
        state = 'collection_expired'
    elif persisted < quote:
        state = 'invalid_clock_order'
    elif received and (received < quote or received > decision):
        state = 'invalid_receipt_clock'
    elif observed and (not received or observed > received or observed.date() != decision.date()):
        state = 'invalid_source_clock'
    return {'contract': CONTRACT, 'status': state,
            'usable': state == 'current_collection',
            'collection_time': str(quote) if quote else None,
            'collection_time_basis': 'collector_request_time',
            'provider_observed_at': str(observed) if observed else None,
            'provider_time_verified': observed is not None and state == 'current_collection',
            'received_at': str(received) if received else None,
            'batch_id': row.get('batch_id'),
            'last_persisted_at': str(persisted) if persisted else None,
            'last_persisted_at_basis': 'snapshot.updated_at',
            'collection_trade_date': str(row['trade_date'])[:10] if row.get('trade_date') else None,
            'provider_trade_date': str(observed.date()) if observed else None,
            'fallback': None if state == 'current_collection' else 'daily_check_required',
            'note': '盘中采集时间，非上游行情时钟' if state == 'current_collection' else '盘中资金缺失或过期，日频可用性待核验'}


class DailySelectionRepository:
    """Borrow the exact materializer transaction; never open a second snapshot."""
    def __init__(self, base: SelectionRepository):
        self.base = base
        self.flow_contexts: dict[str, dict[str, Any]] = {}

    def __getattr__(self, name: str) -> Any:
        return getattr(self.base, name)

    def load_candidate_rows(self, **kwargs: Any) -> list[dict[str, Any]]:
        decision = _clock(kwargs.get('decision_as_of'))
        if decision is None:
            raise ValueError('daily data contract requires a fixed decision clock')
        rows = [dict(row) for row in self.base.load_candidate_rows(**kwargs)]
        # Small current snapshot only, never a history scan. Read the real last
        # persistence clock instead of interpreting first insertion as receipt.
        with self.base._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute('SELECT code,trade_date,quote_time,created_at,updated_at,'
                               'batch_id,received_at,provider_observed_at '
                               'FROM stock_realtime_moneyflow_snapshot LIMIT 8001')
                clocks = cursor.fetchall() or []
        if len(clocks) > 8000:
            raise ValueError('unexpected money-flow snapshot size')
        by_code = {str(row['code']): row for row in clocks}
        for row in rows:
            code = str(row['code'])
            context = flow_clock_context(by_code.get(code), decision)
            # The original PIT query can reject a row even when it was recently
            # collected (e.g. newer global provider batch). Never resurrect it.
            if context['usable'] and row.get('realtime_mf_net') is None:
                context = {**context, 'status': 'not_in_pinned_read_view', 'usable': False,
                           'note': '未进入固定决策视图'}
            daily_available = (bool(row.get('daily_moneyflow_data_available'))
                               and row.get('net_mf_amount') is not None
                               and row.get('amount') is not None and float(row['amount']) > 0)
            context.update(daily_moneyflow_available=daily_available,
                           daily_trade_date=str(row['trade_date']) if daily_available and row.get('trade_date') else None)
            if not context['usable']:
                context.update(fallback='daily_complete' if daily_available else 'daily_unavailable',
                               note='盘中资金缺失或过期，使用已完成日频数据' if daily_available
                               else '盘中资金缺失或过期，日频资金也缺失，不代表有效资金确认')
            self.flow_contexts[code] = context
            if not context['usable']:
                for field in MONEY_FIELDS:
                    row['realtime_mf_' + field] = None
            # Rows before migration 0041 have no receipt timestamp.
            row['realtime_mf_received_at'] = context['received_at'] if context['usable'] else None
        return rows

    def load_market_opinion_rows(self, **kwargs: Any):
        sectors, funds = self.base.load_market_opinion_rows(**kwargs)
        decision = _clock(kwargs.get('decision_as_of') or kwargs.get('requested_as_of'))
        if decision is None:
            raise ValueError('daily sector context requires a fixed decision clock')
        with self.base._read_connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute('SELECT sector_type,sector_name,trade_date,quote_time,created_at,updated_at '
                               'FROM market_sector_fund_flow_snapshot LIMIT 2001')
                clocks = cursor.fetchall() or []
        if len(clocks) > 2000:
            raise ValueError('unexpected sector money-flow snapshot size')
        by_sector = {(str(r['sector_type']), str(r['sector_name'])): r for r in clocks}
        valid = []
        for fund in funds:
            context = flow_clock_context(by_sector.get((str(fund['sector_type']), str(fund['sector_name']))), decision)
            if context['usable']:
                valid.append({**fund, 'received_at': None, 'data_clock_context': context})
        return sectors, valid

    def financial_context(self, items: list[dict[str, Any]], decision: datetime) -> dict[str, dict[str, Any]]:
        if len(items) > 3:
            raise ValueError('daily supplementary context is bounded to three selected stocks')
        operator = '<=' if decision.time() >= time(15, 5) else '<'
        result: dict[str, dict[str, Any]] = {}
        with self.base._read_connect() as conn:
            with conn.cursor() as cursor:
                for item in items:
                    code = str(item['code'])
                    cursor.execute(f'''SELECT id,code,announcement_date,period_end_date,{','.join(FINANCIAL_FIELDS)},
                        source,source_sync_id,source_updated_at,created_at,updated_at
                        FROM stock_fundamental_pit WHERE code=%s
                          AND announcement_date {operator} %s AND period_end_date<=%s
                          AND announcement_date>=period_end_date
                          AND created_at<=%s AND updated_at<=%s AND source_updated_at<=%s
                        ORDER BY period_end_date DESC,announcement_date DESC,update_flag DESC,id DESC LIMIT 1''',
                        (code, decision.date(), decision.date(), decision, decision, decision))
                    fundamental = cursor.fetchone() or {}
                    # Valuation belongs to the already selected daily price date,
                    # never today's price combined with arbitrary older ratios.
                    trade_date = item.get('trade_date')
                    valuation: dict[str, Any] = {}
                    if trade_date and (str(trade_date)[:10] <= decision.date().isoformat()
                                       if operator == '<=' else str(trade_date)[:10] < decision.date().isoformat()):
                        cursor.execute('''SELECT code,trade_date,pe_tushare,pb_tushare,valuation_source,
                            valuation_updated_at,created_at,updated_at FROM factor_input_daily
                            WHERE code=%s AND trade_date=%s AND created_at<=%s AND updated_at<=%s
                              AND valuation_updated_at<=%s LIMIT 1''',
                            (code, trade_date, decision, decision, decision))
                        valuation = cursor.fetchone() or {}
                    result[code] = {'financial': fundamental, 'valuation': valuation}
        return result


class DailyDataSelector(StockSelector):
    def load_candidates_from_mysql(self, **kwargs: Any) -> dict[str, Any]:
        bundle = super().load_candidates_from_mysql(**kwargs)
        bundle['candidates'] = [{**item, 'selection_data_contract': CONTRACT,
            'moneyflow_data_context': self.repository.flow_contexts.get(str(item['code']), {})}
            for item in bundle.get('candidates') or []]
        return bundle

    def run(self, data_bundle: dict[str, Any]) -> list[dict[str, Any]]:
        selected = super().run(data_bundle)
        decision = _clock(self.strategy_overrides.get('decision_as_of'))
        if decision is None:
            raise ValueError('daily selection must pin a decision clock')
        contexts = self.repository.financial_context(selected, decision)
        for item in selected:
            context = contexts.get(str(item['code']), {})
            financial, valuation = context.get('financial', {}), context.get('valuation', {})
            supplement = {key: float(financial[key]) if financial.get(key) is not None else None
                          for key in FINANCIAL_FIELDS}
            supplement.update({key: float(valuation[key]) if valuation.get(key) is not None else None
                               for key in ('pe_tushare', 'pb_tushare')})
            supplement.update({'fundamental_period': str(financial['period_end_date']) if financial else None,
                'fundamental_publish_date': str(financial['announcement_date']) if financial else None,
                'fundamental_source': financial.get('source'), 'pit_fundamental_available': bool(financial)})
            metadata = {'contract': CONTRACT, 'role': 'supplementary_not_used_in_scoring',
                'decision_as_of': str(decision), 'financial_row_id': financial.get('id'),
                'financial_first_persisted_at': str(financial['created_at']) if financial else None,
                'financial_last_updated_at': str(financial['updated_at']) if financial else None,
                'financial_source_sync_id': financial.get('source_sync_id'),
                'valuation_trade_date': str(valuation['trade_date']) if valuation else None,
                'valuation_last_updated_at': str(valuation['updated_at']) if valuation else None,
                'status': 'available' if financial and all(supplement.get(key) is not None
                                                        for key in (*FINANCIAL_FIELDS, 'pe_tushare', 'pb_tushare')) else 'partial_or_missing',
                'note': '基本面仅作补充展示，未参与本次舆情评分'}
            explain = dict(item.get('explain') or {})
            raw = dict(explain.get('raw_metrics') or {})
            # Preserve the original scoring input separately: result context must
            # not claim that these newly displayed values participated in scoring.
            raw['selection_financial_input'] = {key: raw.get(key) for key in supplement}
            raw.update(supplement)
            raw['fundamental_context'] = {**supplement, **metadata}
            raw['financial_data_context'] = metadata
            raw['moneyflow_data_context'] = self.repository.flow_contexts.get(str(item['code']), {})
            raw['selection_data_contract'] = CONTRACT
            explain['raw_metrics'] = raw
            item.update(supplement)
            item['explain'] = explain
        return selected


def daily_selector_factory(strategy_id: str, overrides: Mapping[str, Any], repository: SelectionRepository) -> StockSelector:
    if strategy_id != 'a_share_sentiment':
        raise ValueError('daily data adapter supports only the independent 09:35 v0.4.4 task')
    return DailyDataSelector(strategy_id=strategy_id, strategy_overrides=dict(overrides),
                             repository=DailySelectionRepository(repository))
