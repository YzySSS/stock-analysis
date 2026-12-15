from __future__ import annotations

import sys
import unittest
from dataclasses import replace
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch

from app.data_ingestion.providers import realtime
from app.data_ingestion.providers.adapters import local, ths
from app.data_ingestion.providers.adapters.local import FLOW, moneyflow
from app.data_ingestion.providers.adapters.ths import legacy_row, prepare_flow
from app.data_ingestion.providers.contracts import Session
from app.data_ingestion.providers.units import stock_code
from scripts import run_realtime_moneyflow_update as flow
from tests.test_selection_repository import FakeCursor, connection_factory


REQUEST = datetime(2026, 12, 14, 13, 5, 2, 123456)
RECEIPT = REQUEST + timedelta(seconds=51, microseconds=1234)
ACTIVE = {"sz.000001": ("sz", "平安银行"), "sz.000002": ("sz", "万 科Ａ"),
          "sz.002019": ("sz", "亿帆医药"), "sz.002045": ("sz", "国光电器")}


def writer_owner(cursor, now=RECEIPT, *, name=flow.LOCK_NAME, count=1, universe=None):
    conn = Mock()
    conn.cursor.return_value = cursor
    conn.get_autocommit.return_value = False
    cursor.fetchone_values.extend([(None, None, None), (21, 21, now), (count, count), (21, 21, now)])
    if universe is None:
        universe = ["sz.002019" if name == flow.LOCK_NAME else "sh.600000"]
    cursor.fetchall_values.append([(code,) for code in universe])
    return SimpleNamespace(connection_id=21, name=name, released=False, conn=conn)


def raw(code=2019, name="亿帆医药", **changes):
    return {"股票代码": code, "股票简称": name, "净额": "360.77万", "成交额": "3751.80万",
            "流入资金": "2047.09万", "流出资金": "1686.32万", "最新价": 8.41,
            "涨跌幅": "0.96%", "换手率": "0.53%", **changes}


def frame(records):
    return SimpleNamespace(empty=False, to_dict=lambda _: records)


def prepare(records, active=ACTIVE):
    result = prepare_flow(records, active, "mf", lambda code, item: legacy_row(
        code, item, REQUEST, RECEIPT, flow.RealtimeMoneyflowRow))
    assert len(records) == len(result.rows) + sum(result.audit["rejected_rows"].values())
    return result


def route(records, mode, *, request=REQUEST, received=RECEIPT, previous=None):
    return realtime.route_frame(
        provider=FLOW, batch_id="mf", frame=frame(records), requested_at=request,
        received_at=received, mode=mode, storage_type=flow.RealtimeMoneyflowRow, legacy_rows=previous,
    )


class THSIdentityTests(unittest.TestCase):
    def test_active_reference_single_read_and_empty_frame_audit(self):
        cursor = FakeCursor(fetchall_values=[[{"code": "sz.002019", "name": "亿帆医药", "market": "sz"}]])
        with patch.object(realtime, "mysql_read_conn", connection_factory(cursor)):
            active = realtime.read_flow_stocks()
        self.assertEqual(active, {"sz.002019": ("sz", "亿帆医药")})
        (sql, _), = cursor.executed
        self.assertIn("FROM stock_basic", sql)
        self.assertIn("instrument_type='stock'", sql)
        self.assertIn("COALESCE(is_delisted, 0)=0", sql)
        result = prepare([], active)
        self.assertEqual(result.audit["missing"], 1)
        self.assertEqual(result.audit["coverage"], 0.0)
        self.assertFalse(result.rows)

    def test_integer_column_only_not_generic_padding(self):
        import pandas as pd
        from io import StringIO
        html = "<table><tr><th>股票代码</th></tr><tr><td>002019</td></tr></table>"
        item = pd.read_html(StringIO(html))[0].to_dict("records")[0]["股票代码"]
        self.assertEqual(item, 2019)
        self.assertRaises(ValueError, stock_code, item)
        self.assertRaises(ValueError, moneyflow, raw(item), RECEIPT)
        prepared = prepare([raw(item), raw(2, "万科A"), raw(1, "平安银行"), raw(2045, "国光电器")])
        self.assertEqual({r.code for r in prepared.rows}, set(ACTIVE))
        self.assertEqual(prepared.audit["recovered"], 4)
        self.assertTrue(all(r.source_code == r.code[3:] for r in prepared.rows))
        self.assertEqual(prepared.audit["prefixes"]["sz.00"]["missing"], 0)
        self.assertEqual(prepared.audit["sh_sz"]["coverage"], 1)

    def test_no_strings_floats_non_finite_arbitrary_short_or_malformed_codes(self):
        from decimal import Decimal
        values = [None, True, False, 0, -1, -2019, 1.0, 2019.0, 2019.1, "2019", "02019", "1",
                  "2019.0", "2.019e3", "sz.2019", "000001.0", "sh.002019", "002019.SH",
                  "x002019", "００２０１９", 4000, 9999, 10000, 99999, 1234567, "999002019",
                  float("nan"), float("inf"), float("-inf"), Decimal(2019), object()]
        ref = dict(ACTIVE, **{"sz.004000": ("sz", "亿帆X"), "sz.009999": ("sz", "亿帆Y")})
        records = [raw(v, {4000: "亿帆X", 9999: "亿帆Y", 1: "平安银行"}.get(v, "亿帆医药")) for v in values]
        self.assertEqual(prepare(records, ref).audit["rejected_rows"], {"invalid_code": len(values)})

    def test_recovery_requires_market_and_unambiguous_exact_name(self):
        self.assertRaises(ValueError, prepare, [raw()], {})
        self.assertFalse(prepare([raw()], {"sz.002019": ("sh", "亿帆医药")}).rows)
        self.assertFalse(prepare([raw()], {"sz.002019": ("sz", None)}).rows)
        self.assertFalse(prepare([raw()], {**ACTIVE, "sh.600000": ("sh", "亿 帆医药")}).rows)
        for name in (None, "", " ", "亿帆医", "亿帆医药-U", "ST亿帆医药", "平安银行"):
            self.assertFalse(prepare([raw(name=name)]).rows)
        self.assertEqual(prepare([raw(3999)]).audit["rejected_rows"], {"outside_universe": 1})
        self.assertFalse(prepare([raw(), raw(name="平安银行")]).rows)

    def test_unchanged_six_digit_symbols_not_recovered_by_name(self):
        ref = {"sh.600000": ("sh", "浦发银行"), "sh.688001": ("sh", "华兴源创"),
               "bj.920000": ("bj", "某某"), "sz.300001": ("sz", "特锐德"), **ACTIVE}
        keys = [600000, "688001.SH", "bj.920000", "sz300001", "002019"]
        result = prepare([raw(code, "原名") for code in keys], ref)
        self.assertEqual([r.source_code for r in result.rows], list(map(str, keys)))
        self.assertEqual([r.code for r in result.rows], [stock_code(k) for k in keys])
        self.assertEqual(result.audit["recovered"], 0)

    def test_bad_amounts_rejected_zeros_and_explicit_units_preserved(self):
        for value in (None, "--", "0.0%", "12万元垃圾", "1百", float("inf"), "NaN", 10**18,
                      True, "1,00万", "abc1万", "1亿元万", "1%元", "万1", "5-6", "7.1.2"):
            self.assertFalse(prepare([raw(净额=value)]).rows)
        for changes in ({"成交额": -1}, {"流入资金": "-1亿"}, {"换手率": "1万"}, {"最新价": "inf"}):
            self.assertFalse(prepare([raw(**changes)]).rows)
        row = prepare([raw(净额="-0.01亿", 成交额="1.45亿元", 流入资金="0.00", 流出资金="100万元")]).rows[0]
        self.assertEqual((row.net_amount, row.amount, row.inflow_amount, row.outflow_amount),
                         (-1000000, 145000000, 0, 1000000))
        self.assertEqual(prepare([raw(净额="-4600.00")]).rows[0].net_amount, -4600)

    def test_legacy_valid_grouping_zero_and_optional_nulls(self):
        row = prepare([raw(净额="-1,234.56万元", 成交额=0, 流入资金="--", 流出资金=None,
                           最新价="12.34元", 涨跌幅="-1.23%", 换手率=float("nan"))]).rows[0]
        self.assertEqual((row.net_amount, row.amount, row.inflow_amount, row.outflow_amount),
                         (-12345600, 0, None, None))
        self.assertEqual((row.latest_price, row.pct_chg, row.turnover_rate), (12.34, -1.23, None))

    def test_duplicate_mixed_alias_and_conflict_never_last_wins(self):
        records = [raw(序号=1), raw(序号=2), raw("002019"), raw(1, "平安银行"),
                   raw("000001", "平安银行", 净额=0), raw(1, "平安银行"), raw(2, "万科A", batch_id="old")]
        for source in (records, records[::-1]):
            result = prepare(source)
            self.assertEqual([r.code for r in result.rows], ["sz.002019"])
            self.assertEqual(result.audit["recovered"], 0)
            self.assertEqual(result.audit["duplicate_codes"], 2)
            self.assertEqual(result.audit["conflict_codes"], 1)
            self.assertEqual(result.audit["rejected_rows"], {"identical_duplicate": 2, "conflict": 3, "wrong_batch": 1})
        self.assertFalse(prepare([raw(), raw(净额="bad")]).rows)


class THSRoutingTests(unittest.TestCase):
    def setUp(self):
        self.active = {"sz.002019": ACTIVE["sz.002019"]}
        self.stocks = self.enterContext(patch.object(realtime, "read_flow_stocks", return_value=self.active))
        sessions = (Session(cal_date=REQUEST.date(), is_open=True),)
        self.scope = self.enterContext(patch.object(realtime, "read_scope", return_value=(frozenset(self.active), sessions)))

    def test_same_storage_rows_and_unverified_time_all_modes(self):
        rows, audit = route([raw()], "legacy")
        self.scope.assert_not_called()
        self.assertEqual(audit["ths"]["coverage"], 1.0)
        self.assertEqual((rows[0].quote_time, rows[0].received_at, rows[0].provider_observed_at),
                         ("2026-12-14 13:05:02", RECEIPT, None))
        for mode in ("shadow", "standard"):
            current, summary = route([raw()], mode)
            self.assertEqual(current, rows)
            self.assertEqual(summary["ths"], audit["ths"])
            self.assertEqual((summary["status"], summary["reason"]), ("diagnostic", "unverified_source_time"))
            self.assertIsNone(summary["source_time"])
            if mode == "shadow":
                self.assertEqual(summary["changed"], 0)
        self.assertRaisesRegex(ValueError, "duplicate", flow.save_rows, rows + rows, 1, batch_id="mf")

    def test_shadow_detects_wrong_standard_units_but_binds_only_legacy_amounts(self):
        yuan = local.yuan

        def wrong_unit(value):
            return yuan(value) * 10000 if value == "360.77万" else yuan(value)

        with patch.object(local, "yuan", side_effect=wrong_unit) as standard:
            legacy, _ = route([raw()], "legacy")
            standard.assert_not_called()
            shadow, summary = route([raw()], "shadow")
            self.assertEqual(summary["changed"], 1)
            self.assertEqual(summary["changed_fields"], {"net_amount": 1})
            self.assertEqual(shadow, legacy)
            self.assertEqual(shadow[0].net_amount, 3607700)
            self.assertEqual(route([raw()], "standard")[0][0].net_amount, 36077000000)
        cursor = FakeCursor()
        flow.save_rows(shadow, 1, batch_id="mf", lock_owner=writer_owner(cursor))
        self.assertEqual(len(cursor.executed_many), 2)
        for _, (values,) in cursor.executed_many:
            self.assertEqual(values[-9:], (20470900, 16863200, 3607700, 37518000,
                                           FLOW, "元", "mf", RECEIPT, None))

    def test_shadow_compares_legacy_float_at_storage_scale_and_all_clocks(self):
        old = 0.29 * 100_000_000
        records = [raw(净额="0.29亿")]
        rows, audit = route(records, "shadow")
        self.assertEqual(rows[0].net_amount, old)
        self.assertNotEqual(old, route(records, "standard")[0][0].net_amount)
        self.assertEqual(audit["changed"], 0)
        project = realtime._storage_row
        drift = dict(received_at=RECEIPT + timedelta(microseconds=1), provider_observed_at=REQUEST,
                     quote_minute="2026-12-14 13:04:00", quote_time="2026-12-14 13:05:01",
                     trade_date="2026-12-13", latest_price=8.4101, net_amount=29000000.01)
        with patch.object(realtime, "_storage_row", side_effect=lambda *a: {**project(*a), **drift}):
            shadow, summary = route(records, "shadow")
        self.assertEqual(shadow, rows)
        self.assertEqual(summary["changed"], 1)
        self.assertEqual(summary["changed_fields"], dict.fromkeys(drift, 1))

    def test_independent_rejections_and_standard_failure_do_not_block_legacy(self):
        legacy, _ = route([raw()], "legacy")
        for target, attr in ((local, "yuan"), (realtime, "_storage_row"), (realtime, "normalize_batch")):
            with patch.object(target, attr, side_effect=RuntimeError("redact me")) as fail:
                self.assertEqual(route([raw()], "legacy")[0], legacy)
                fail.assert_not_called()
                shadow, summary = route([raw()], "shadow")
                self.assertEqual(shadow, legacy)
                self.assertEqual(summary["reason"], "shadow_validation_unavailable")
                self.assertNotIn("redact me", str(summary))
                self.assertRaises(RuntimeError, route, [raw()], "standard")
        with patch.object(local, "yuan", side_effect=ValueError("invalid_unit")):
            shadow, summary = route([raw()], "shadow")
            self.assertEqual(shadow, legacy)
            self.assertEqual(summary["legacy_only"], 1)
            self.assertRaises(realtime.RejectedBatch, route, [raw()], "standard")
        with patch.object(ths, "_legacy_number", side_effect=ValueError("invalid_number")):
            shadow, summary = route([raw()], "shadow")
            self.assertEqual(shadow, [])
            self.assertEqual(summary["standard_only"], 1)
            self.assertEqual(route([raw()], "standard")[0], legacy)

    def test_invented_provider_clock_or_wrong_trade_date_rejected_and_visible_in_shadow(self):
        normalize = realtime.normalize_batch
        legacy, _ = route([raw()], "legacy")
        for corrupt, field, reason in (({"source_time": REQUEST}, "provider_observed_at", "unexpected_source_time"),
                                       ({"trade_date": REQUEST.date() - timedelta(days=1)}, "trade_date", "wrong_session")):
            def wrong_clock(*args):
                batch = normalize(*args)
                return batch.model_copy(update={"rows": (batch.rows[0].model_copy(update=corrupt),)})

            with patch.object(realtime, "normalize_batch", side_effect=wrong_clock):
                with self.assertRaises(realtime.RejectedBatch) as error:
                    route([raw()], "standard")
                self.assertEqual(error.exception.audit["reason"], reason)
                shadow, audit = route([raw()], "shadow")
                self.assertEqual(shadow, legacy)
                self.assertEqual(audit["changed_fields"], {field: 1})
                self.assertIsNone(shadow[0].provider_observed_at)

    def test_all_paths_reject_bad_request_clock_before_reference_or_write(self):
        cutoff = REQUEST.replace(microsecond=0) + timedelta(minutes=20)
        for mode in ("legacy", "shadow", "standard"):
            for request, received in ((REQUEST, REQUEST - timedelta(microseconds=1)),
                                      (REQUEST.replace(hour=23, minute=59), REQUEST.replace(hour=0, minute=1)
                                       + timedelta(days=1)), (REQUEST, cutoff + timedelta(microseconds=1))):
                with self.assertRaisesRegex(ValueError, "collector clock"):
                    route([raw()], mode, request=request, received=received)
        self.stocks.assert_not_called()
        for mode in ("legacy", "shadow", "standard"):
            self.assertEqual(route([raw()], mode, received=cutoff)[0][0].received_at, cutoff)

    def test_no_stale_rows_and_no_mixed_clock_or_unverified_source_write(self):
        previous = route([raw(净额=1)], "legacy")[0]
        for mode in ("legacy", "shadow"):
            rows, _ = route([raw(), raw(batch_id="old", 净额=3)], mode, previous=previous)
            self.assertEqual([r.net_amount for r in rows], [3607700])
            self.assertEqual(route([], mode, previous=previous)[0], [])
        with patch.object(flow, "publication") as connection:
            for change in (dict(quote_minute="2026-12-14 13:04:00"), dict(provider_observed_at=REQUEST),
                           dict(received_at=RECEIPT + timedelta(microseconds=1)), dict(trade_date="2026-12-13")):
                mixed = [previous[0], replace(previous[0], code="sz.000001", **change)]
                self.assertRaises(ValueError, flow.save_rows, mixed, 1, batch_id="mf")
            for invalid in (" ", "m" * 65):
                self.assertRaises(ValueError, flow.save_rows, previous, 1, batch_id=invalid)
            self.assertRaises(ValueError, flow.save_rows, [replace(previous[0], received_at=RECEIPT +
                              timedelta(minutes=20))], 1, batch_id="mf")
            connection.assert_not_called()

    def test_standard_duplicate_wrong_batch_and_coverage_not_weakened(self):
        for records, reason in (([raw(), raw()], "duplicate"), ([raw(), raw(provider="other")], "wrong_batch"),
                                ([raw(), raw(净额=1)], "duplicate")):
            with self.assertRaises(realtime.RejectedBatch) as error:
                route(records, "standard")
            self.assertEqual(error.exception.audit["reason"], reason)
            shadow, summary = route(records, "shadow")
            self.assertEqual(summary["reason"], reason)
            self.assertEqual(sum(summary["rejected"].values()) + summary["covered"], len(records))
            self.assertEqual(shadow, route(records, "legacy")[0])
        self.scope.return_value = (frozenset(ACTIVE), self.scope.return_value[1])
        self.stocks.return_value = ACTIVE
        with self.assertRaises(realtime.RejectedBatch) as error:
            route([raw()], "standard")
        self.assertEqual(error.exception.audit["reason"], "incomplete")
        self.assertEqual(error.exception.audit["coverage"], 0.25)

    def test_missing_reference_never_bypassed_in_shadow_or_legacy(self):
        self.stocks.side_effect = RuntimeError("reference unavailable")
        for mode in ("legacy", "shadow", "standard"):
            self.assertRaisesRegex(RuntimeError, "reference unavailable", route, [raw()], mode)

    def test_real_main_legacy_single_fetch_and_both_upsert_payloads(self):
        self._check_main_writes("legacy")

    def test_real_main_shadow_failure_still_writes_only_legacy(self):
        with patch.object(local, "yuan", side_effect=RuntimeError("private failure")):
            audit = self._check_main_writes("shadow")
        self.assertEqual(audit["reason"], "shadow_validation_unavailable")
        self.assertNotIn("private failure", str(audit))

    def _check_main_writes(self, mode):
        cursor = FakeCursor()
        owner = writer_owner(cursor)
        fetch = Mock(return_value=(frame([raw(), raw(), raw(3999)]), RECEIPT))
        logger = Mock()
        with patch.object(sys, "argv", ["update", "--force"]), patch.object(flow, "datetime", wraps=datetime) as clock, \
             patch.object(flow, "_fetch_frame", fetch), patch.object(flow, "routing", return_value=mode), \
             patch.object(flow, "TaskRunLogger", return_value=logger), patch.object(flow, "acquire_mysql_advisory_lock", return_value=owner), \
             patch.object(flow, "release_mysql_advisory_lock", return_value=None), patch("builtins.print"):
            clock.now.return_value = REQUEST
            flow.main()
        fetch.assert_called_once()
        self.stocks.assert_called_once()
        payload = logger.finish.call_args.args[-1]
        self.assertEqual(payload["rows"], 1)
        self.assertFalse(payload["provider_time_verified"])
        self.assertEqual(payload["source_audit"]["ths"]["raw_rows"], 3)
        self.assertEqual(len(cursor.executed_many), 2)
        for _, params in cursor.executed_many:
            self.assertEqual(len(params), 1)
            self.assertEqual(params[0][:2], ("sz.002019", "002019"))
            self.assertEqual(params[0][-9:], (20470900, 16863200, 3607700, 37518000,
                                              FLOW, "元", payload["run_id"], RECEIPT, None))
        return payload["source_audit"]
