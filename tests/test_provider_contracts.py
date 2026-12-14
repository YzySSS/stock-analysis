from __future__ import annotations

import hashlib
import json
import sys
import unittest
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

from app.data_ingestion.providers.adapters.local import CALENDAR, DAILY, FLOW, NEWS, SPOT
from app.data_ingestion.providers.adapters.collect import collect
from app.data_ingestion.providers.adapters.openbb import Archive, load_obbject
from app.data_ingestion.providers.contracts import Session, SourceQuery
from app.data_ingestion.providers.executor import execute, normalize_batch
from app.data_ingestion.providers.realtime import RejectedBatch, route_frame, routing
from app.data_ingestion.providers.units import convert, stock_code, timestamp
from scripts.run_realtime_snapshot_update import RealtimeRow
from scripts.run_realtime_moneyflow_update import RealtimeMoneyflowRow
from scripts import run_realtime_snapshot_update as spot


NOW = datetime(2026, 12, 14, 11)
OPEN = Session(cal_date=NOW.date(), is_open=True)
SESSIONS = tuple(Session(cal_date=NOW.date() - timedelta(days=i), is_open=i in (0, 3)) for i in range(4))


def query(dataset="quote", count=1, at=NOW, sessions=(OPEN,)):
    return SourceQuery(
        dataset=dataset, decision_at=at, sessions=sessions,
        universe=frozenset(str(600000 + i) for i in range(count)),
    )


def quote(index=0, **changes):
    return {"代码": str(600000 + index), "名称": "合成股票", "最新价": 10, "昨收": 10,
            "成交量": 1000, "成交额": 10000, "涨跌幅": 0, "时间戳": "10:59:50", **changes}


class SourceContractTests(unittest.TestCase):
    def test_units_round_trip_and_missing_is_not_zero(self):
        for before, unit, final, target in (
            (1, "lots", 100, "shares"), (0.01, "ratio", 1, "pp"),
            (2, "wanCNY", 20000, "CNY"), (1.5, "kCNY", 1500, "CNY"),
        ):
            self.assertEqual(convert(before, unit, target), final)
            self.assertEqual(convert(final, target, unit), before)
        self.assertIsNone(convert("--", "CNY", "CNY"))
        self.assertEqual(convert("0", "pp", "pp"), 0)
        self.assertRaises(ValueError, convert, 1, "shares", "pp")
        self.assertRaises(ValueError, convert, "100万", "CNY", "CNY")
        for raw, code in (("000001.SZ", "sz.000001"), ("sh600000", "sh.600000"), ("920001", "bj.920001")):
            self.assertEqual(stock_code(raw), code)
            self.assertEqual(stock_code(stock_code(code, suffix=True)), code)
        for raw in ("600000.SZ", "600000.0", "999999", "000001.SH", "6000000"):
            self.assertRaises(ValueError, stock_code, raw)
        self.assertEqual(timestamp("2026-12-14T03:00:00Z"), NOW)
        self.assertEqual(timestamp(NOW.replace(tzinfo=timezone(timedelta(hours=8)))), NOW)
        self.assertRaises(ValueError, timestamp, "2026-12-14")

    def test_decision_cutoff_and_required_values(self):
        for changes, rejected in (
            ({"时间戳": None}, "invalid_source_time"),
            ({"时间戳": "11:02:00"}, "future_source_time"),
            ({"时间戳": "10:56:59"}, "stale_quote"),
            ({"最新价": 0}, "invalid_fields"),
            ({"涨跌幅": None}, "invalid_fields"),
            ({"成交量": "5.2"}, "invalid_volume"),
            ({"成交额": None}, "invalid_fields"),
            ({"batch_id": "old"}, "wrong_batch"),
        ):
            with self.subTest(changes=changes):
                batch = normalize_batch(query(), SPOT, "1", [quote(**changes)], NOW)
                self.assertEqual(batch.rejected, {rejected: 1})
                self.assertEqual(batch.status, "rejected")
        self.assertEqual(normalize_batch(query(), SPOT, "1", [quote()], NOW+timedelta(seconds=1)).reason,
                         "late_receipt")
        batch = normalize_batch(query(), SPOT, "1", [quote(时间戳="10:57", 成交额=0)], NOW)
        self.assertEqual(batch.status, "accepted")
        self.assertEqual(batch.rows[0].amount, 0)
        self.assertEqual(batch.time_quality, "provider_clock")

    def test_batch_isolation_threshold_stable_fingerprint_and_no_smearing(self):
        universe = query(count=100)
        all_rows = [quote(i) for i in range(100)]
        partial = normalize_batch(universe, SPOT, "new", all_rows[:60], NOW)
        self.assertEqual((partial.coverage, partial.reason), (0.6, "incomplete"))
        mixed = all_rows[:60] + [{**row, "batch_id": "old"} for row in all_rows[60:]]
        mixed_batch = normalize_batch(universe, SPOT, "new", mixed, NOW)
        self.assertEqual((mixed_batch.coverage, mixed_batch.reason), (0.6, "wrong_batch"))
        complete = normalize_batch(universe, SPOT, "new", all_rows[:98], NOW)
        self.assertEqual((complete.coverage, complete.status), (0.98, "accepted"))
        reversed_rows = normalize_batch(universe, SPOT, "other", reversed(all_rows[:98]), NOW)
        self.assertEqual(complete.payload_hash, reversed_rows.payload_hash)
        self.assertNotIn("rows", complete.summary())
        duplicate = normalize_batch(universe, SPOT, "dup", all_rows + [quote()], NOW)
        self.assertEqual(duplicate.reason, "duplicate")

    def test_session_boundaries_do_not_promote_lunch_or_unknown_calendar(self):
        for at, sessions, reason in [
            (NOW, (), "missing_calendar"),
            (NOW, (Session(cal_date=NOW.date(), is_open=False),), "closed_session"),
            (NOW.replace(hour=12), (OPEN,), "lunch_recess"),
        ]:
            batch = normalize_batch(query(at=at, sessions=sessions), SPOT, "1", [quote()], at)
            self.assertEqual(batch.reason, reason)
        afternoon = NOW.replace(hour=13)
        batch = normalize_batch(query(at=afternoon), SPOT, "1", [quote(时间戳="12:59:59")], afternoon)
        self.assertEqual(batch.rejected, {"outside_trading_session": 1})

    def test_allowlist_before_fetch_and_retry_only_entire_batch(self):
        fetch = Mock(side_effect=[PermissionError("secret"), TimeoutError(), ([], NOW),
                                  ([quote(0)], NOW), ([quote(1)], NOW)])
        self.assertRaises(ValueError, execute, query(), ((SPOT, "1"), ("not_registered", "2")), fetch)
        self.assertRaises(ValueError, execute, query(), ((FLOW, "1"),), fetch)
        self.assertRaises(ValueError, execute, query(), ((SPOT, "1"), (SPOT, "1")), fetch)
        fetch.assert_not_called()
        selected, audit = execute(query(count=2), tuple((SPOT, str(i)) for i in range(5)), fetch)
        self.assertIsNone(selected)
        self.assertEqual([a["reason"] for a in audit],
                         ["permission_denied", "timeout", "empty", "incomplete", "incomplete"])
        self.assertNotIn("secret", str(audit))
        fetch = Mock(side_effect=[([quote(0)], NOW), ([quote(0), quote(1)], NOW)])
        selected, audit = execute(query(count=2), ((SPOT, "1"), (SPOT, "2")), fetch)
        self.assertEqual(selected.batch_id, "2")
        self.assertEqual([a["coverage"] for a in audit], [0.5, 1])

    def test_daily_data_uses_session_not_wall_seconds(self):
        daily = {"ts_code": "600000.SH", "trade_date": "20261211", "open": 9, "close": 10,
                 "high": 10, "low": 8, "vol": 100, "amount": 100}
        batch = normalize_batch(query("daily", sessions=SESSIONS), DAILY, "1", [daily], NOW)
        self.assertEqual(batch.status, "accepted")
        self.assertEqual((batch.rows[0].amount, batch.rows[0].volume), (100000, 10000))
        self.assertIsNone(batch.source_time)
        incomplete = normalize_batch(query("daily", sessions=SESSIONS[1:]), DAILY, "1", [daily], NOW)
        self.assertEqual(incomplete.reason, "missing_calendar")
        early = normalize_batch(query("daily", sessions=SESSIONS), DAILY, "1",
                                [{**daily, "trade_date": "20261214"}], NOW)
        self.assertEqual(early.status, "rejected")

    def test_collect_uses_existing_clients_and_does_not_fetch_after_bad_parameters(self):
        client = Mock()
        client.daily.return_value = None
        client.trade_cal.return_value = None
        client.get_stock_news.return_value = [{"title": "test"}]
        now = Mock(return_value=NOW)
        collect(query("daily", sessions=SESSIONS), DAILY, client, now=now)
        self.assertEqual(client.daily.call_args.kwargs["trade_date"], "20261211")
        collect(query("calendar", sessions=SESSIONS), CALENDAR, client, now=now)
        self.assertEqual(client.trade_cal.call_args.kwargs["end_date"], "20261214")
        self.assertEqual(client.trade_cal.call_args.kwargs["exchange"], "SSE")
        rows, received = collect(query("news"), NEWS, client, now=now)
        self.assertEqual((rows[0]["code"], received), ("sh.600000", NOW))
        self.assertRaises(ValueError, collect, query("news", count=2), NEWS, client, now=now)
        client.get_stock_news.assert_called_once_with("600000")
        self.assertEqual(now.call_count, 3)

    def test_shadow_worker_fetches_once_and_emits_discrepancy_summary(self):
        with ExitStack() as stack:
            stack.enter_context(patch.dict(sys.modules, {"akshare": Mock()}))
            stack.enter_context(patch.dict("os.environ", PROVIDER_ROUTING_QUOTE="shadow"))
            stack.enter_context(patch.object(sys, "argv", ["update", "--force"]))
            stack.enter_context(patch("builtins.print"))
            stack.enter_context(patch("app.data_ingestion.providers.realtime.read_scope",
                                      return_value=(frozenset({"600000"}), (OPEN,))))
            mocks = {name: stack.enter_context(patch.object(spot, name)) for name in (
                "acquire_mysql_advisory_lock", "release_mysql_advisory_lock", "mark_success",
                "load_state", "save_rows", "fetch_spot_rows", "TaskRunLogger", "datetime", "mark_failure",
            )}
            mocks["datetime"].now.return_value = NOW
            mocks["release_mysql_advisory_lock"].return_value = None
            mocks["datetime"].strptime.side_effect = datetime.strptime
            mocks["datetime"].combine.side_effect = datetime.combine
            for name in ("load_state", "mark_success", "save_rows"):
                mocks[name].return_value = {}
            frame = mocks["fetch_spot_rows"].return_value
            frame.iterrows.return_value = [(0, quote())]
            frame.to_dict.return_value = [quote()]
            frame.__len__.return_value = 1
            spot.main()
            mocks["fetch_spot_rows"].assert_called_once()
            mocks["save_rows"].assert_called_once()
            audit = mocks["TaskRunLogger"].return_value.finish.call_args.args[-1]["source_audit"]
            self.assertEqual((audit["routing"], audit["changed"]), ("shadow", 0))

    def test_calendar_and_news(self):
        cal = [{"cal_date": str(s.cal_date), "is_open": int(s.is_open), "exchange": "SSE"} for s in SESSIONS]
        scope = query("calendar", sessions=SESSIONS)
        self.assertEqual(normalize_batch(scope, CALENDAR, "1", cal, NOW).status, "accepted")
        self.assertEqual(normalize_batch(scope, CALENDAR, "1", cal[1:], NOW).reason, "incomplete_calendar")
        conflict = [{**cal[0], "is_open": 0}, *cal[1:]]
        self.assertEqual(normalize_batch(scope, CALENDAR, "1", conflict, NOW).reason, "conflicting_calendar")
        event = {"title": "合成事件", "datetime": "2026-12-14T02:59:00Z", "source": "synthetic",
                 "url": "https://example.invalid/1", "code": "sh.600000"}
        self.assertEqual(normalize_batch(query("news"), NEWS, "1", [event], NOW).status, "accepted")
        self.assertEqual(normalize_batch(query("news"), NEWS, "1", [event, event], NOW).reason, "duplicate")

    @patch("app.data_ingestion.providers.realtime.read_scope", return_value=(frozenset({"600000"}), (OPEN,)))
    def test_shadow_writes_legacy_standard_rejects_partial_and_config_fails_closed(self, scope):
        with patch.dict("os.environ", PROVIDER_ROUTING="standard", PROVIDER_ROUTING_QUOTE="bad"):
            self.assertRaises(ValueError, routing, "quote")
        frame = Mock()
        frame.to_dict.return_value = [quote()]
        args = dict(provider=SPOT, batch_id="1", frame=frame, requested_at=NOW,
                    received_at=NOW, storage_type=RealtimeRow)
        rows, audit = route_frame(**args, mode="standard", legacy_rows=None)
        self.assertEqual(rows[0].freshness_seconds, 10)
        self.assertEqual(audit["coverage"], 1)
        frame.to_dict.return_value = []
        legacy, audit = route_frame(**args, mode="shadow", legacy_rows=rows)
        self.assertIs(legacy, rows)
        self.assertEqual(audit["legacy_only"], 1)
        with self.assertRaises(RejectedBatch) as rejected:
            route_frame(**args, mode="standard", legacy_rows=None)
        self.assertEqual(rejected.exception.audit["reason"], "empty")
        scope.side_effect = RuntimeError("do not log upstream details")
        legacy, audit = route_frame(**args, mode="shadow", legacy_rows=rows)
        self.assertIs(legacy, rows)
        self.assertEqual(audit["reason"], "shadow_validation_unavailable")
        self.assertNotIn("upstream details", str(audit))
        with self.assertRaises(RuntimeError):
            route_frame(**args, mode="standard", legacy_rows=None)

    @patch("app.data_ingestion.providers.realtime.read_scope", return_value=(frozenset({"600000"}), (OPEN,)))
    @patch("app.data_ingestion.providers.realtime.read_flow_stocks", lambda: {"sh.600000": ("sh", "浦发银行")})
    def test_moneyflow_no_source_time_remains_diagnostic(self, scope):
        flow = {"股票代码": "600000", "净额": "-1.2万元", "成交额": "1亿元", "涨跌幅": "0%"}
        frame = Mock()
        frame.to_dict.return_value = [flow]
        rows, audit = route_frame(provider=FLOW, batch_id="1", frame=frame, requested_at=NOW,
                                  received_at=NOW, mode="standard", storage_type=RealtimeMoneyflowRow,
                                  legacy_rows=None)
        self.assertEqual(audit["status"], "diagnostic")
        self.assertEqual((rows[0].amount, rows[0].net_amount), (100000000, -12000))
        self.assertIsNone(rows[0].provider_observed_at)
        self.assertIsNone(audit["source_time"])
        self.assertEqual(audit["time_quality"], "collection_only")
        selected, _ = execute(query("moneyflow"), ((FLOW, "1"),), lambda _: ([flow], NOW))
        self.assertIsNone(selected)


class OpenBBArchiveTests(unittest.TestCase):
    def compare(self, items=None, **overrides):
        row = {"symbol": "600000.SH", "last_price": 10, "last_timestamp": "2026-12-14T03:00:00Z",
               "change_percent": 0.01, "volume": 2}
        records = [{**row, **item} for item in (items or [{}])]
        raw = json.dumps({"provider": "synthetic", "results": records}).encode()
        manifest = dict(
            protocol="obbject-cn-comparison-v1", sha256=hashlib.sha256(raw).hexdigest(),
            upstream_commit="0" * 40, provider="synthetic", snapshot_id="fixture",
            received_at=NOW, count=len(records), currency="CNY", volume_unit="lots",
            change_unit="ratio", adjustment="unadjusted",
        )
        return load_obbject(raw, Archive(**{**manifest, **overrides}), query=query(), snapshot_id="fixture")

    def test_export_is_for_comparison_not_signal_publication(self):
        comparison = self.compare()
        self.assertEqual(comparison.usage, "comparison_only")
        self.assertEqual((comparison.rows[0].change_pp, comparison.rows[0].volume), (1, 200))
        self.assertEqual(self.compare(received_at=None).usage, "post_hoc")
        self.assertEqual(self.compare(snapshot_id="other").usage, "post_hoc")
        self.assertEqual(self.compare([{"last_timestamp": None}]).usage, "post_hoc")
        self.assertEqual(self.compare([{"last_timestamp": "2026-12-14 11:02"}]).usage, "post_hoc")
        self.assertIn("unsupported_fields", self.compare([{"unexpected": 0}]).reasons)

    def test_bad_archive_is_rejected(self):
        for kwargs in (
            {"protocol": "wrong"}, {"sha256": "f" * 64}, {"count": 2},
            {"items": [{}, {}]}, {"items": [{"symbol": "600001.SH"}]},
            {"items": [{"currency": "USD"}]}, {"volume_unit": "unknown"},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.compare(**kwargs)
