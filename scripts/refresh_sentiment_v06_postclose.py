"""Refresh real daily dependencies before publishing the v0.6 evening snapshot.

This is an operational refresh, not a forward observation or trading action.
The existing overnight updates remain as independent recovery paths.
"""
from __future__ import annotations

import argparse
import json
from math import isfinite
import sys
from datetime import date, datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.shared.db import mysql_read_conn
from app.shared.file_lock import lock_until_close
from app.stock_selection.source_windows import daily_valid_sql

TASK_NAME = 'sentiment_v06_postclose_refresh'


class PostcloseDependencyError(ValueError):
    def __init__(self, message, *, day, dependency, coverage):
        super().__init__(message)
        self.evidence = {'trade_date': str(day), 'failed_dependency': dependency,
                         'coverage': coverage, 'snapshot_published': False}


class DailyDependencyRepository:
    def missing_evening_chip(self, now: datetime) -> bool:
        """Allow one early retry only for today's empty 18:57 chip response.

        Called before starting the new task, under the same local file lock.
        Any intervening task, including an unfinished one, suppresses the retry.
        """
        if (now.hour, now.minute) != (19, 7):
            return False
        start = datetime.combine(now.date(), time(18, 57))
        with mysql_read_conn() as conn, conn.cursor() as cursor:
            cursor.execute("""
                SELECT status, started_at, finished_at, metadata_json FROM task_run_log
                WHERE task_name=%s AND started_at >= %s
                ORDER BY id DESC LIMIT 1
            """, (TASK_NAME, start))
            row = cursor.fetchone()
        if (not row or row["status"] != "failed" or row["started_at"].replace(second=0, microsecond=0) != start
                or not row["finished_at"] or not row["started_at"] <= row["finished_at"] <= now.replace(tzinfo=None)):
            return False
        payload = row.get("metadata_json") or {}
        if isinstance(payload, (str, bytes)):
            payload = json.loads(payload)
        return (isinstance(payload, dict) and payload.get("trade_date") == str(now.date())
                and payload.get("failed_dependency") == "chip" and payload.get("snapshot_published") is False
                and (payload.get("coverage") or {}).get("chip_rows") == 0)

    def active_codes(self) -> set[str]:
        with mysql_read_conn() as conn, conn.cursor() as cursor:
            cursor.execute("""SELECT code FROM stock_basic
                WHERE instrument_type='stock' AND COALESCE(is_delisted,0)=0
                  AND (code LIKE 'sh.%' OR code LIKE 'sz.%')""")
            return {r['code'] for r in cursor.fetchall()}

    def calendar_day(self, day: date) -> dict:
        with mysql_read_conn() as conn:
            with conn.cursor() as cursor:
                cursor.execute("""SELECT cal_date,is_open,source
                    FROM etf_rotation_trade_calendar
                    WHERE exchange_code='SSE' AND cal_date=%s""", (day,))
                return cursor.fetchone() or {}

    def coverage(self, day: date) -> dict:
        # Only this target partition, with the provider-supported SH/SZ universe.
        # Negative and zero net flow are valid; missing net flow is not zero.
        with mysql_read_conn() as conn:
            with conn.cursor() as cursor:
                checks = {
                    'daily': daily_valid_sql('daily_kline', 'k'),
                    'factor': daily_valid_sql('factor_input_daily', 'f'),
                    'technical': daily_valid_sql('stock_technical_feature_daily', 't'),
                    'moneyflow': daily_valid_sql('stock_moneyflow_daily', 'm'),
                    'chip': daily_valid_sql('stock_chip_daily', 'c'),
                }
                counts = ', '.join(f'COALESCE(SUM({test}),0) AS {name}_rows'
                                   for name, test in checks.items())
                cursor.execute(f"""SELECT COUNT(*) AS expected_rows, {counts},
                    COALESCE(SUM({' AND '.join(checks.values())}),0) AS covered_rows
                    FROM stock_basic b
                    LEFT JOIN daily_kline k ON k.code=b.code AND k.trade_date=%s
                    LEFT JOIN factor_input_daily f ON f.code=b.code AND f.trade_date=%s
                    LEFT JOIN stock_technical_feature_daily t ON t.code=b.code AND t.trade_date=%s
                    LEFT JOIN stock_moneyflow_daily m ON m.code=b.code AND m.trade_date=%s
                    LEFT JOIN stock_chip_daily c ON c.code=b.code AND c.trade_date=%s
                    WHERE b.instrument_type='stock' AND COALESCE(b.is_delisted,0)=0
                      AND (b.code LIKE 'sh.%%' OR b.code LIKE 'sz.%%')""", (day,) * 5)
                return {name: int(value) for name, value in (cursor.fetchone() or {}).items()}


def _repair_inputs(repo, day: date) -> dict:
    """Explicit operator command only. Never roll over to another trade date."""
    coverage = repo.coverage(day)
    target = str(day)
    expected = int(coverage.get('expected_rows') or 0)
    if expected <= 0:
        raise ValueError('stock universe missing; cannot repair daily inputs')

    def missing(name):
        return int(coverage.get(name + '_rows') or 0) * 100 < expected * 98

    repaired = {}
    if missing('daily'):
        from app.data_ingestion.daily_kline_sync import DailyKlineSync
        repaired['daily'] = DailyKlineSync().run(
            start_date=target, end_date=target, limit=None, instrument_type='stock')
        coverage = repo.coverage(day)
        if missing('daily'):
            raise ValueError('target-day stock daily coverage below 98% after repair')
    if missing('factor'):
        from app.data_ingestion.factor_input_history_sync import FactorInputHistorySync
        sync = FactorInputHistorySync()
        basic = sync.fetch_daily_basic_map(target)
        # A partial daily_basic response must not overwrite a better partition.
        stocks = sync.fetch_stock_codes()
        target_codes = {code.split('.')[-1] for code in stocks if code.startswith(('sh.', 'sz.'))}
        valid = sum(row.get('turnover_rate') is not None and row['turnover_rate'] >= 0
                    and (row.get('total_mv') or 0) > 0 and (row.get('circ_mv') or 0) > 0
                    for code, row in basic.items() if code in target_codes)
        if valid * 100 < expected * 98:
            raise ValueError('target-day daily_basic coverage below 98%; not writing factors')
        repaired['factor'] = sync.run(start_date=target, end_date=target,
                                      trade_dates_override=[target], daily_basic_maps={target: basic})
        coverage = repo.coverage(day)
        if missing('factor'):
            raise ValueError('target-day factor coverage below 98% after repair')
    if 'daily' in repaired or missing('technical'):
        from app.stock_selection.technical_feature_daily import TechnicalFeatureDailyRefreshService
        repaired['technical'] = TechnicalFeatureDailyRefreshService().refresh(target)
        coverage = repo.coverage(day)
        if missing('technical'):
            raise ValueError('target-day technical coverage below 98% after repair')
    return repaired


def _sync_pair(repo, day: date, moneyflow_factory, chip_factory) -> dict:
    """Check this response pair before either save; old target-day rows are not evidence."""
    universe = repo.active_codes()
    common = set(universe)
    counts = {'expected_rows': len(universe), 'pair_rows': 0}
    staged = {}

    def reject(name, reason):
        raise PostcloseDependencyError(f'{name}: {reason}; snapshot not published',
                                       day=day, dependency=name, coverage=counts)

    if not universe:
        reject('stock_basic', 'empty universe')
    for name, factory in [('moneyflow', moneyflow_factory), ('chip', chip_factory)]:
        sync = factory()
        records = sync.fetch_for_trade_date(str(day))
        if not records:
            counts[name + '_rows'] = 0
            reject(name, 'target day returned no data')
        seen = set()
        valid = []
        for row in records:
            if row.trade_date != str(day) or row.code in seen:
                reject(name, 'wrong date or duplicate code')
            seen.add(row.code)
            if name == 'moneyflow':
                usable = row.net_mf_amount is not None and isfinite(row.net_mf_amount)
            else:
                usable = (all(v is not None and isfinite(v)
                              for v in (row.cost_50pct, row.weight_avg, row.winner_rate))
                          and row.cost_50pct > 0 and row.weight_avg > 0 and 0 <= row.winner_rate <= 100)
            if usable:
                valid.append(row)
        codes = {row.code for row in valid} & universe
        counts[name + '_rows'] = len(codes)
        common.intersection_update(codes)
        if name == 'chip':
            counts['pair_rows'] = len(common)
        if len(common) * 100 < len(universe) * 98:
            reject(name, 'current response common coverage below 98%')
        staged[name] = sync, valid
    result = {}
    for name, (sync, records) in staged.items():
        saved = sync.save_records(records)
        if saved != len(records):
            reject(name, 'incomplete write')
        result[name] = {'trade_dates': 1, 'processed_days': 1, 'rows_synced': saved,
                        'valid_universe_rows': counts[name + '_rows'], 'pair_rows': len(common)}
    return result


def refresh_postclose(*, now: datetime | None = None, dry_run: bool = False,
                      repair_inputs: bool = False,
                      repository=None, moneyflow_factory=None, chip_factory=None,
                      materializer_factory=None) -> dict:
    current = now or datetime.now(ZoneInfo('Asia/Shanghai'))
    if current.tzinfo is None:
        raise ValueError('refresh clock must be timezone-aware')
    current = current.astimezone(ZoneInfo('Asia/Shanghai'))
    day = current.date()
    repo = repository or DailyDependencyRepository()
    calendar = repo.calendar_day(day)
    if (str(calendar.get('cal_date')) != str(day)
            or calendar.get('source') != 'tushare.trade_cal'
            or calendar.get('is_open') not in (0, 1)):
        raise ValueError('independent current-day calendar missing or invalid')
    if not calendar['is_open'] or current.time() < time(18, 45):
        return {'status': 'skipped', 'trade_date': str(day),
                'reason': 'not_open_day_or_before_1845', 'external_provider_calls': False}
    if dry_run:
        return {'status': 'dry_run', 'trade_date': str(day),
                'coverage': repo.coverage(day), 'external_provider_calls': False}
    if moneyflow_factory is None:
        from app.data_ingestion.moneyflow_sync import MoneyflowSync
        moneyflow_factory = MoneyflowSync
    if chip_factory is None:
        from app.data_ingestion.chip_sync import ChipSync
        chip_factory = ChipSync
    archive_enabled = materializer_factory is None
    if materializer_factory is None:
        from app.backtest.sentiment_evidence import archiving_materializer
        materializer_factory = archiving_materializer
    dependencies = _repair_inputs(repo, day) if repair_inputs else {}
    dependencies.update(_sync_pair(repo, day, moneyflow_factory, chip_factory))
    coverage = repo.coverage(day)
    expected = int(coverage.get('expected_rows') or 0)
    covered = int(coverage.get('covered_rows') or 0)
    if expected <= 0 or covered > expected or covered * 100 < expected * 98:
        raise PostcloseDependencyError(
            f'target-day valid daily dependency coverage {covered}/{expected} below 98% or inconsistent',
            day=day, dependency='intersection', coverage=coverage)
    materializer = materializer_factory()
    snapshot = materializer.materialize(
        strategy_id='a_share_sentiment_v06', allow_shadow=True)
    if (snapshot.get('snapshot_status') != 'ready' or snapshot.get('quality_status') != 'passed'
            or str(snapshot.get('trade_date')) != str(day)):
        raise ValueError('materializer did not return a ready/passed target-day snapshot')
    if archive_enabled:
        from app.backtest.sentiment_evidence import seal_published_result
        snapshot['evidence_archive'] = seal_published_result(
            snapshot, input_events=materializer.evidence_archive_events)
    return {'status': 'success', 'trade_date': str(day), 'dependencies': dependencies,
            'coverage': coverage, 'snapshot': snapshot, 'external_provider_calls': True}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--retry-missing-chip', action='store_true',
                        help='19:07 only: retry an empty 18:57 chip response once, with a new response pair')
    parser.add_argument('--repair-inputs', action='store_true',
                        help='repair missing same-day stock daily, factor and technical data first')
    args = parser.parse_args()
    if args.retry_missing_chip and (args.repair_inputs or args.dry_run):
        parser.error('--retry-missing-chip cannot be combined with --repair-inputs or --dry-run')
    if args.dry_run:
        print(json.dumps(refresh_postclose(dry_run=True), ensure_ascii=False, default=str))
        return 0
    from app.display_cache.events import TaskRunLogger
    task_name = TASK_NAME
    run_id = f'{task_name}_{datetime.now():%Y%m%d_%H%M%S_%f}'
    logger = TaskRunLogger()
    (PROJECT_ROOT / 'logs').mkdir(exist_ok=True)
    # The lock is local and never held while waiting for another process.
    with (PROJECT_ROOT / 'logs' / '.sentiment_v06_postclose.lock').open('a') as lock:
        try:
            lock_until_close(lock, blocking=False)
        except BlockingIOError:
            print(json.dumps({'status': 'skipped', 'reason': 'refresh_already_running'}))
            return 0
        if args.retry_missing_chip and not DailyDependencyRepository().missing_evening_chip(
                datetime.now(ZoneInfo('Asia/Shanghai'))):
            print(json.dumps({'status': 'skipped', 'reason': 'no_eligible_empty_chip_receipt',
                              'external_provider_calls': False}))
            return 0
        logger.start(task_name, run_id, {'strategy_id': 'a_share_sentiment_v06', 'repair_inputs': args.repair_inputs})
        try:
            result = refresh_postclose(repair_inputs=args.repair_inputs)
            result['retry_missing_chip'] = args.retry_missing_chip
            archive_warning = result.get('snapshot', {}).get('evidence_archive', {}).get('status') in (
                'warning', 'snapshot_only')
            message = result['status'] + (' 证据封存告警' if archive_warning else '')
            logger.finish(task_name, run_id, 'success', message, result)
            print(json.dumps(result, ensure_ascii=False, default=str))
            return 0
        except Exception as exc:
            details = {'error_code': type(exc).__name__, 'retry_missing_chip': args.retry_missing_chip,
                       **getattr(exc, 'evidence', {})}
            logger.finish(task_name, run_id, 'failed', str(exc)[:500], details)
            print(json.dumps({'status': 'failed', 'error': str(exc)[:1000], **details}, ensure_ascii=False),
                  file=sys.stderr)
            return 1


if __name__ == '__main__':
    raise SystemExit(main())
