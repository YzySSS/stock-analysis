from __future__ import annotations

import json
import os
import signal
import sqlite3
import sys
import tempfile
from pathlib import Path
import re
from contextlib import closing
import time
import unittest
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch

import requests
from pymysql.cursors import RE_INSERT_VALUES

from app.data_ingestion.providers import paging
from app.data_ingestion.providers.deadline import RealtimeFetchTimeout, fetch_deadline, remaining_seconds
from app.data_ingestion.providers.publication import check_publication
from scripts import run_realtime_moneyflow_update as flow, run_realtime_snapshot_update as spot
from tests.test_selection_repository import FakeCursor
from tests.test_ths_moneyflow import REQUEST, RECEIPT, prepare, raw, writer_owner


def html(page, pages, symbols):
    head = "".join(f"<th>{v}</th>" for v in paging._FLOW_HEADER)
    body = ""
    for index, code in enumerate(symbols, 1):
        cells = [(page - 1) * 50 + index, code, "样本", "7.1", "1%", "1%", "2亿", "3万", "1亿", "2亿"]
        body += "<tr>" + "".join(f"<td>{v}</td>" for v in cells) + "</tr>"
    return f'<span class="page_info">{page}/{pages}</span><table>{head}<tbody>{body}</tbody></table>'


def session(*texts):
    responses = []
    for text in texts:
        response = Mock(status_code=200, text=text)
        context = Mock()
        context.__enter__ = Mock(return_value=response)
        context.__exit__ = Mock(return_value=False)
        responses.append(context)
    http = Mock()
    http.get.side_effect = responses
    return http


class PagingTests(unittest.TestCase):
    def setUp(self):
        self.sdk = SimpleNamespace(
            zh_sina_a_stock_count_url="count", zh_sina_a_stock_url="page",
            zh_sina_a_stock_payload={"num": "80", "sort": "symbol", "asc": "1", "page": 1},
        )
        self.spot = [dict.fromkeys(paging._SPOT, "10.2") | dict(
            symbol=f"sh.{600000+i}".replace(".", ""), ticktime="13:05:01", name="样本", volume=50,
        ) for i in range(81)]
        self.first = html(1, 2, range(600050, 600000, -1))

    def test_same_session_count_plus_exact_pages_named_mapping(self):
        http = session('"81"', json.dumps(self.spot[:80]), json.dumps(self.spot[-1:]))
        progress = {}
        result = paging.spot_frame(http, self.sdk, progress)
        self.assertEqual(progress, dict(order="symbol_asc", page=2, pages=2, stage="frame", rows=81))
        self.assertEqual(len(result), 81)
        self.assertEqual(list(result.iloc[-1][["时间戳", "代码", "最新价", "成交量"]]),
                         ["13:05:01", "sh600080", 10.2, 50])
        self.assertEqual([c.kwargs["params"]["page"] for c in http.get.call_args_list[1:]], [1, 2])
        self.assertEqual(self.sdk.zh_sina_a_stock_payload["page"], 1)
        for call in http.get.call_args_list:
            self.assertEqual(call.kwargs["timeout"], (3, 5))
            self.assertFalse(call.kwargs["allow_redirects"])

    def test_spot_short_duplicate_bad_count_schema_fail_whole_attempt(self):
        for args in (("8001",), ("10", "[]"), ("2", json.dumps([self.spot[0]] * 2)),
                     ("1", '[{"symbol":"sh600000"}]')):
            with self.subTest(count=args[0]), self.assertRaises((ValueError, KeyError)):
                paging.spot_frame(session(*args), self.sdk)

    def test_code_order_uses_first_page_once_and_preserves_short_code_contract(self):
        http = session(self.first, html(2, 2, ["002019", "000001"]))
        data = paging.flow_frame(http, lambda: {})
        self.assertEqual(list(data["股票代码"])[-2:], [2019, 1])
        self.assertEqual(http.get.call_count, 2)
        for i, call in enumerate(http.get.call_args_list, 1):
            self.assertIn(f"/field/code/order/desc/page/{i}/", call.args[0])
            self.assertNotIn("/field/zdf/", call.args[0])

    def test_page_drift_duplicate_missing_schema_reordering_no_fallback(self):
        good = html(2, 2, ["000001"])
        for last in (html(2, 2, ["600001"]), html(2, 2, ["000001", "000002"]),
                     html(2, 3, ["000001"]), html(1, 1, ["000001"]), html(2, 2, []),
                     good.replace("(元)", "(万)"), good.replace(">51<", ">49<"),
                     good.replace("000001", "1"), good.split("</tbody>")[0], good + good,
                     good + '<span class="page_info">1/8</span>', "redirect"):
            http = session(self.first, last)
            with self.assertRaises(ValueError):
                progress = {}
                paging.flow_frame(http, lambda: {}, progress)
            self.assertEqual(progress, dict(order="code_desc", page=2, pages=2, stage="decode"))
            self.assertEqual(http.get.call_count, 2)
        with self.assertRaises(ValueError):
            paging.flow_page(html(1, 2, ["601000"]), 1)

    def test_full_synthetic_serial_frames(self):
        records = [dict(self.spot[0], symbol=f"sh{600000+i}") for i in range(5581)]
        http = session("5581", *(json.dumps(records[i:i+80]) for i in range(0, 5581, 80)))
        data = paging.spot_frame(http, self.sdk)
        self.assertEqual((len(data), data["代码"].nunique(), http.get.call_count), (5581, 5581, 71))
        codes = [f"{600000+i:06d}" for i in range(5218, 0, -1)] + ["000001"]
        http = session(*(html(i//50+1, 105, codes[i:i+50]) for i in range(0, 5219, 50)))
        data = paging.flow_frame(http, lambda: {})
        self.assertEqual((len(data), data["股票代码"].nunique(), http.get.call_count), (5219, 5219, 105))
        self.assertEqual(data.iloc[-1]["股票代码"], 1)

    def test_unsorted_page_boundary_or_mismatched_numeric_identity(self):
        for last in (dict(self.spot[-1], symbol="bj920100"), dict(self.spot[-1], code="600000")):
            with self.assertRaises(ValueError):
                paging.spot_frame(session("81", json.dumps(self.spot[:80]), json.dumps([last])), self.sdk)

    def test_wrapped_connection_refused_retried_on_count_only(self):
        reason = Exception()
        reason.__cause__ = ConnectionRefusedError()
        wrapped = requests.ConnectionError(SimpleNamespace(reason=reason))
        sdk = Mock(progress={"stage": "count"})
        sdk.stock_zh_a_spot.side_effect = [wrapped, "ok"]
        self.assertEqual(spot.fetch_spot_rows(sdk, 2, 0, 1), "ok")
        sdk.progress["stage"] = "request"
        sdk.stock_zh_a_spot.side_effect = [wrapped, "bad"]
        with self.assertRaises(requests.ConnectionError):
            spot.fetch_spot_rows(sdk, 2, 0, 1)
        self.assertEqual(sdk.stock_zh_a_spot.call_count, 3)

    def test_state_lock_excludes_stale_owner_without_marking_failure(self):
        with tempfile.TemporaryDirectory() as d, patch.object(spot, "STATE_FILE", Path(d)/"state.json"), (
            spot.STATE_FILE.with_suffix(".lock").open("a")
        ) as lock, patch.object(sys, "argv", ["worker", "--force"]), patch.object(
            spot, "acquire_mysql_advisory_lock"
        ), patch.object(spot, "release_mysql_advisory_lock", return_value=None) as release, patch.object(
            spot, "_collect"
        ) as collect, patch("builtins.print"):
            spot.lock_until_close(lock)
            spot.main()
            collect.assert_not_called()
            release.assert_called_once()
            self.assertFalse(spot.STATE_FILE.exists())

    def test_serial_connection_pool_is_rate_limited(self):
        with paging._SerialSession() as pool, patch.object(requests.Session, "get") as get, patch.object(
                paging.time, "monotonic", return_value=100), patch.object(paging.time, "sleep") as sleep:
            pool.get("first")
            pool.get("second")
            self.assertEqual(get.call_count, 2)
            sleep.assert_called_with(.5)

    @patch.dict(os.environ, REALTIME_PAGE_RETRY_ENABLED="true")
    def test_one_retry_across_all_pages_only_with_budget_and_no_restart(self):
        first, second = json.dumps(self.spot[:80]), json.dumps(self.spot[80:])
        pages = list(session("81", first, second).get.side_effect)
        for attempt in ("success", "second_fault", "count_fault", "no_budget"):
            progress = {}
            http = Mock()
            late = requests.ConnectionError(ConnectionResetError())
            http.get.side_effect = [
                requests.ConnectTimeout() if attempt == "count_fault" else pages[0],
                requests.ReadTimeout(), pages[1], late if attempt == "second_fault" else pages[2],
            ]
            with self.subTest(attempt=attempt), fetch_deadline(0 if attempt == "no_budget" else 10):
                if attempt == "success":
                    self.assertEqual(len(paging.spot_frame(http, self.sdk, progress)), 81)
                else:
                    with self.assertRaises(requests.RequestException):
                        paging.spot_frame(http, self.sdk, progress)
            expected = {"count_fault": 1, "no_budget": 2}.get(attempt, 4)
            self.assertEqual(http.get.call_count, expected)
            if expected == 4:
                self.assertEqual([c.kwargs["params"]["page"] for c in http.get.call_args_list[1:]], [1, 1, 2])
                self.assertEqual(progress["retry_page"], 1)
        self.assertIsNone(remaining_seconds())

    @patch.dict(os.environ, REALTIME_PAGE_RETRY_ENABLED="true")
    def test_flow_retry_regenerates_headers_without_reusing_other_pages(self):
        first, last = list(session(self.first, html(2, 2, ["000001"])).get.side_effect)
        http = Mock()
        http.get.side_effect = [first, requests.ReadTimeout(), last]
        headers = Mock(side_effect=[{"seq": n} for n in range(3)])
        with fetch_deadline(10):
            data = paging.flow_frame(http, headers)
        self.assertEqual(len(data), 51)
        self.assertEqual([c.kwargs["headers"]["seq"] for c in http.get.call_args_list], [0, 1, 2])
        self.assertEqual(http.get.call_args_list[1].args, http.get.call_args_list[2].args)

    def test_bad_status_schema_and_disabled_retries_are_terminal(self):
        for switch, case in (("false", requests.Timeout()), ("true", requests.HTTPError()),
                             ("true", requests.exceptions.SSLError()), ("true", "invalid")):
            http = Mock()
            http.get.side_effect = [next(session("1").get.side_effect),
                                    next(session("[]").get.side_effect) if case == "invalid" else case]
            with patch.dict(os.environ, REALTIME_PAGE_RETRY_ENABLED=switch), fetch_deadline(10):
                with self.assertRaises((requests.RequestException, ValueError)):
                    paging.spot_frame(http, self.sdk)
            self.assertEqual(http.get.call_count, 2)

    def test_budget_reserves_remaining_pages_after_throttle_and_stops_before_io(self):
        with paging._SerialSession() as pool, patch.object(requests.Session, "get") as get, patch.object(
                paging, "remaining_seconds", side_effect=[2.5, .5]), patch.object(paging.time, "sleep"):
            pool.pages_after = 3
            pool.get("first")
            timeout = get.call_args.kwargs["timeout"]
            self.assertEqual(timeout.total, 1.5)
            self.assertEqual(timeout.connect_timeout, 1.5)
            with self.assertRaisesRegex(RealtimeFetchTimeout, "remaining pages"):
                pool.get("second")
            get.assert_called_once()

    @patch.dict(os.environ, REALTIME_PAGE_RETRY_ENABLED="true")
    def test_serial_retry_obeys_pacing_and_consumes_one_batch_budget(self):
        clock = [100.0]
        starts = []
        limits = []
        replies = list(session("1", json.dumps(self.spot[:1])).get.side_effect)
        progress = {}

        def advance(duration):
            clock[0] += duration

        def reply(*args, **kwargs):
            starts.append(clock[0])
            limits.append(kwargs["timeout"].total)
            self.assertTrue(kwargs["stream"])
            if len(starts) == 2:
                advance(.25)
                raise requests.ReadTimeout("private")
            return replies.pop(0)

        with paging._SerialSession() as pool, patch.object(requests.Session, "get", side_effect=reply), (
            patch.object(paging.time, "sleep", side_effect=advance)
        ), patch.object(paging.time, "monotonic", side_effect=lambda: clock[0]), (
            patch.object(paging, "remaining_seconds", side_effect=lambda: 104 - clock[0])
        ):
            self.assertEqual(len(paging.spot_frame(pool, self.sdk, progress)), 1)
        self.assertEqual(starts, [100, 100.5, 101])
        self.assertEqual(limits, [4, 3.5, 3])
        self.assertEqual(progress["throttle_seconds"], .75)
        self.assertEqual(progress["slowest_seconds"], .25)
        self.assertEqual(progress["slowest_page"], 1)
        self.assertEqual(progress["retry_count"], 1)
        self.assertNotIn("private", str(progress))

    @patch.dict(os.environ, REALTIME_PAGE_RETRY_ENABLED="true")
    def test_no_retry_if_remaining_pages_consume_budget(self):
        http = Mock()
        http.get.side_effect = [next(session("81").get.side_effect), requests.ReadTimeout()]
        with patch.object(paging, "remaining_seconds", return_value=1), self.assertRaises(requests.ReadTimeout):
            paging.spot_frame(http, self.sdk)
        self.assertEqual(http.get.call_count, 2)

    def test_fetch_error_is_redacted_no_refetch(self):
        with patch.object(flow, "fetch_code_frame", side_effect=requests.ReadTimeout("private")) as fetch:
            with self.assertRaisesRegex(RuntimeError, "unavailable: timeout$"):
                flow._fetch_frame()
            fetch.assert_called_once()
        sdk = Mock()
        sdk.stock_zh_a_spot.side_effect = requests.ReadTimeout("private")
        with self.assertRaises(requests.ReadTimeout):
            spot.fetch_spot_rows(sdk, 2, 0, 1)
        sdk.stock_zh_a_spot.assert_called_once()

    @unittest.skipUnless(hasattr(signal, "setitimer"), "POSIX production timer")
    def test_alarm_escapes_sdk_exception_handler_covers_backoff_and_restores(self):
        prior = signal.getsignal(signal.SIGALRM)
        with self.assertRaises(RealtimeFetchTimeout):
            with fetch_deadline(.01):
                try:
                    time.sleep(.1)
                except Exception:
                    self.fail("alarm must not be swallowed by requests")
        self.assertEqual(signal.getsignal(signal.SIGALRM), prior)
        self.assertEqual(signal.getitimer(signal.ITIMER_REAL)[0], 0)
        sdk = Mock()
        sdk.stock_zh_a_spot.side_effect = ConnectionRefusedError
        with self.assertRaises(RealtimeFetchTimeout):
            spot.fetch_spot_rows(sdk, 2, .1, .01)
        sdk.stock_zh_a_spot.assert_called_once()
        with patch.object(flow, "FETCH_BUDGET_SECONDS", .01), patch.object(
                flow, "fetch_code_frame", side_effect=lambda progress: time.sleep(.1)):
            with self.assertRaisesRegex(RuntimeError, "timeout"):
                flow._fetch_frame()


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.owner = SimpleNamespace(name=flow.LOCK_NAME, released=False, connection_id=21)
        self.rows = prepare([raw()]).rows

    def test_quote_mixed_or_fractional_clock_never_reaches_partition_maintenance(self):
        frame = Mock()
        frame.iterrows.return_value = [(0, {"代码": "sh600000", "时间戳": "13:05:01", "最新价": 10})]
        row, = spot.convert_rows(frame, RECEIPT)
        owner = writer_owner(FakeCursor(), name=spot.LOCK_NAME)
        with patch.object(spot, "ensure_intraday_hot_partition") as create:
            for change in (dict(quote_time=row.quote_time + ".9"), dict(received_at=row.received_at + ".9"),
                           dict(freshness_seconds=0), dict(quote_minute="2026-12-14 13:04:00")):
                with self.assertRaisesRegex(ValueError, "quote clock"):
                    spot.save_rows([replace(row, **change)], "q", lock_owner=owner)
            create.assert_not_called()
            owner.conn.cursor.assert_not_called()

    def test_post_commit_logging_failure_does_not_trip_breaker(self):
        logger = Mock()
        logger.finish.side_effect = [RuntimeError("log down"), None]
        args = SimpleNamespace(force=True, fetch_timeout_seconds=1, retention_days=1, fetch_attempts=1,
                               fetch_retry_seconds=0, show_source_progress=False)
        with patch.object(spot, "load_state", return_value={}), patch.object(
            spot, "fetch_spot_rows", return_value=unittest.mock.MagicMock()
        ), patch.object(spot, "route_frame", return_value=([], {})), patch.object(
            spot, "save_rows", return_value={}
        ), patch.object(spot, "mark_success", return_value={}) as success, patch.object(
            spot, "mark_failure"
        ) as failure, patch("builtins.print"), self.assertRaisesRegex(RuntimeError, "log down"):
            spot._collect(args, logger, "run", REQUEST, self.owner)
        success.assert_called_once()
        failure.assert_not_called()

    def test_missing_wrong_and_autocommit_owners_never_write(self):
        bad = writer_owner(FakeCursor(), name=spot.LOCK_NAME)
        auto = writer_owner(FakeCursor())
        auto.conn.get_autocommit.return_value = True
        for owner in (None, bad, auto):
            with self.assertRaises(RuntimeError):
                flow.save_rows(self.rows, 1, batch_id="mf", lock_owner=owner)
            if owner:
                owner.conn.cursor.assert_not_called()

    def test_batch_late_or_lost_lock_refuses_before_upsert(self):
        for index, value in [(1, (20, 21, RECEIPT)), (1, (None, 21, RECEIPT)), (1, (21, 22, RECEIPT)),
                             (0, (REQUEST, None, None)), (0, (None, RECEIPT, 0)), (0, (None, None, 1)),
                             (1, (21, 21, REQUEST)), (1, (21, 21, REQUEST + timedelta(minutes=20)))]:
            cursor = FakeCursor()
            owner = writer_owner(cursor)
            cursor.fetchone_values[index] = value
            with self.assertRaises((RuntimeError, ValueError)):
                flow.save_rows(self.rows, 1, batch_id="mf", lock_owner=owner)
            self.assertFalse(cursor.executed_many)
            owner.conn.rollback.assert_called_once()
            owner.conn.commit.assert_not_called()

    def test_late_or_incomplete_writes_roll_back_both_tables(self):
        for index, value in [(2, (0,)), (3, (21, 21, REQUEST + timedelta(minutes=20)))]:
            cursor = FakeCursor()
            owner = writer_owner(cursor)
            cursor.fetchone_values[index] = value
            with self.assertRaises(ValueError):
                flow.save_rows(self.rows, 1, batch_id="mf", lock_owner=owner)
            self.assertEqual(len(cursor.executed_many), 2)
            owner.conn.rollback.assert_called_once()
            owner.conn.commit.assert_not_called()

    def test_rollback_on_ownership_loss_after_writing_and_fence_every_column(self):
        cursor = FakeCursor()
        owner = writer_owner(cursor)
        cursor.fetchone_values[-1] = (None, 21, RECEIPT)
        with self.assertRaisesRegex(RuntimeError, "lock lost"):
            flow.save_rows(self.rows, 1, batch_id="mf", lock_owner=owner)
        owner.conn.rollback.assert_called_once()
        owner.conn.commit.assert_not_called()
        self.assertEqual(len(cursor.executed_many), 2)
        for sql, params in cursor.executed_many:
            self.assertTrue(RE_INSERT_VALUES.match(sql))
            update = sql.split("ON DUPLICATE KEY UPDATE ")[1]
            self.assertEqual(update.count("=IF("), update.count("VALUES(quote_time) >= quote_time"))
            self.assertEqual(update.count("=IF("), update.count("VALUES(received_at) > received_at"))
            self.assertEqual(update.count("=IF("), len(params[0]) if "snapshot" in sql else len(params[0]) - 3)
            self.assertTrue(update.endswith(", VALUES(received_at), received_at)"))
            self.assertLess(update.index("batch_id=IF"), update.index("quote_time=IF"))

    def test_duplicate_arms_ignore_late_old_requests_and_older_receipts(self):
        # Execute the generated predicates in memory, translating only dialect.
        # InnoDB locking and MySQL assignment order still need a staging check.
        cursor = FakeCursor()
        owner = writer_owner(cursor)
        flow.save_rows(self.rows, 1, batch_id="test", lock_owner=owner)
        owner.conn.commit.assert_called_once()
        owner.conn.rollback.assert_not_called()
        for sql, _ in cursor.executed_many:
            fields = sql.split("(", 1)[1].split(")", 1)[0].strip().split(",")
            columns = [key.strip() for key in fields]
            if "updated_at=IF" in sql:
                columns.append("updated_at")
            updates = sql.split("ON DUPLICATE KEY UPDATE ")[1].replace("=IF(", "=IIF(")
            updates = re.sub(r"VALUES\((\w+)\)", r"excluded.\1", updates)
            with closing(sqlite3.connect(":memory:")) as db:
                db.execute("CREATE TABLE sink (" + ",".join(columns) + ", PRIMARY KEY(code))")
                statement = ("INSERT INTO sink(code,quote_time,received_at,batch_id) VALUES ('x',?,?,?) "
                             "ON CONFLICT(code) DO UPDATE SET " + updates)
                for stamp, receipt, batch, expected in (
                    (1, 10, "first", "first"), (0, 12, "late_old", "first"),
                    (2, 9, "early_receipt", "first"), (1, 10, "tie", "first"),
                    (1, 11, "same_quote", "same_quote"), (3, 12, "new", "new"),
                ):
                    db.execute(statement, (stamp, receipt, batch))
                    self.assertEqual(db.execute("SELECT batch_id FROM sink").fetchone()[0], expected)

    def test_quote_ttl_unchanged_and_exact_boundary(self):
        stamp = REQUEST.replace(microsecond=0)
        for delta, valid in ((180, True), (180.000001, False)):
            cursor = FakeCursor(fetchone_values=[(stamp, None, None), (21, 21, stamp + timedelta(seconds=delta))])
            kwargs = dict(stamp=str(stamp), ttl=timedelta(seconds=180), receipt=str(RECEIPT),
                          moneyflow=False, before=True, batch_id="test")
            if valid:
                check_publication(cursor, self.owner, **kwargs)
            else:
                with self.assertRaises(ValueError):
                    check_publication(cursor, self.owner, **kwargs)
