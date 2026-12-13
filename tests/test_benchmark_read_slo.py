from __future__ import annotations

import io
import json
import unittest
from contextlib import redirect_stdout
from datetime import datetime
from unittest.mock import MagicMock, patch

from scripts import benchmark_read_slo as bench


def response(payload=b"{}", *, status=200, content_type="application/json"):
    result = MagicMock(status_code=status, headers={"Content-Type": content_type})
    result.__enter__.return_value = result
    result.iter_content.return_value = [payload]
    return result


class ReadSloTests(unittest.TestCase):
    def test_limits_and_distinct_credentials_checked_before_first_get(self):
        with patch.dict("os.environ", {"STOCK_BENCH_SESSIONS": "a.b\na.b"}), \
                patch.object(bench.requests, "Session") as session:
            for args in ({"sessions": 2}, {"sessions": 21}, {"duration_seconds": 1801},
                         {"port": 0}, {"stock_code": "../stocks"}, {"run_id": "foo?refresh=true"},
                         {"max_age_seconds": 0}, {"phase": "unknown"}):
                with self.assertRaises(ValueError):
                    bench.benchmark(**args)
            session.assert_not_called()

    def test_only_bounded_read_paths(self):
        configured = bench.targets("sh.600519", "selection_task_20261214")
        self.assertEqual(len(configured), 12)
        self.assertEqual(len({t.path for t in configured}), len(configured))
        for t in configured:
            self.assertEqual(t.kind, "api")
            self.assertTrue(t.path.startswith("/api/"))
            self.assertNotIn("refresh", t.path)
            self.assertNotIn("cancel", t.path)

    def test_redirect_stops_requests_and_never_echoes_tokens_headers_or_content(self):
        with patch.dict("os.environ", {"STOCK_BENCH_SESSIONS": "secret.signature"}), \
                patch.object(bench.requests, "Session") as factory, redirect_stdout(io.StringIO()) as output:
            session = factory.return_value.__enter__.return_value
            session.get.return_value = response(b"secret body", status=303)
            self.assertEqual(bench.main([]), 2)
        session.get.assert_called_once()
        self.assertFalse(session.trust_env)
        self.assertFalse(session.get.call_args.kwargs["allow_redirects"])
        self.assertEqual(session.get.call_args.args[0], "http://127.0.0.1:8000/api/health")
        self.assertNotIn("secret", output.getvalue())
        self.assertEqual(json.loads(output.getvalue())["all"]["states"], {"redirect": 1})

    def test_invalid_content_and_transport_failures_never_count_as_success(self):
        session = MagicMock()
        target = bench.targets(None, None)[0]
        for data, expected in (
                (response(b"{}"), "invalid_content"),
                (response(b""), "invalid_content"),
                (response(b"login", content_type="text/html"), "invalid_content"),
                (response(b"malformed"), "invalid_content"),
                (response(status=401), "auth_required"),
                (response(status=500), "http_error"),
                (response(b'{"status":"ok"}'), "valid")):
            session.get.return_value = data
            self.assertEqual(bench.measure(session, 8000, target, 1, 180).state, expected)
        session.get.side_effect = bench.requests.Timeout("secret")
        self.assertEqual(bench.measure(session, 8000, target, 1, 180).state, "transport_error")

    def test_nearest_rank_and_separate_error_empty_stale_rates(self):
        samples = [bench.Sample("health", "valid", i) for i in range(1, 101)]
        samples.extend([bench.Sample("indices", "empty", 1), bench.Sample("health", "http_error", 99),
                        bench.Sample("overview", "stale", 900, 999)])
        report = bench.summarize(samples)
        self.assertEqual(report["valid_ms"], {"count": 100, "p50": 50, "p95": 95, "p99": 99})
        self.assertEqual(report["age_seconds"]["p95"], 999)
        self.assertEqual(report["error_rate_pct"], round(100 / 103, 4))
        self.assertEqual(report["valid_rate_pct"], round(10000 / 103, 4))
        self.assertIsNone(bench.summarize([])["valid_ms"]["p99"])

    def test_api_error_mismatched_identity_and_wrong_result_never_count(self):
        session = MagicMock()
        paths = {t.name: t for t in bench.targets("sh.600519", "job")}
        for name, body in (
            ("selection_results", b'{"status":"error","items":[{"code":"sh.600519"}]}'),
            ("run_status", b'{"status":"success","run_id":"other"}'),
            ("run_status", b'{"status":"success","run_id":"job","result":{}}'),
            ("overview", b'{"code":"sh.600000","quote":{}}'),
        ):
            session.get.return_value = response(body)
            self.assertEqual(bench.measure(session, 8000, paths[name], 1, 180).state, "invalid_content")

    def test_decision_and_quote_clocks_unknown_stale_future_and_expired(self):
        now = datetime(2026, 12, 14, 11, tzinfo=bench.SHANGHAI)
        data = {"code": "sh.600001", "quote": {"latest_price": 12}}
        for stamp, expected in (("2026-12-14 10:57:00", "valid"), ("2026-12-14 10:56:59", "stale"),
                                ("2026-12-14 11:00:01", "unknown_time"), ("bad", "unknown_time")):
            data["quote"]["quote_time"] = stamp
            self.assertEqual(bench.classify("overview", data, now, 180)[0], expected)
        self.assertEqual(bench.classify("tracking", {"items": []}, now, 180)[0], "empty")
        data = {"status": "success", "run_id": "one", "result": {"results": [{"window_status": "expired"}]},
                "data_freshness": {"decision_as_of": "2026-12-14 10:50:00"}}
        self.assertEqual(bench.classify("run_result", data, now, 180), ("stale", 600))
        data["result"]["results"][0]["window_status"] = "unknown"
        self.assertEqual(bench.classify("run_result", data, now, 180)[0], "unknown_time")
        data["result"]["results"][0]["window_status"] = "within_window"
        self.assertEqual(bench.classify("run_result", data, now, 180)[0], "stale")
        self.assertEqual(bench.classify("run_result", data, now, 600)[0], "valid")

    def test_a_single_complete_session_cannot_mask_an_incomplete_one(self):
        sessions = [MagicMock(), MagicMock()]

        def fake_measure(session, port, target, timeout, age):
            state = "empty" if session is sessions[0].__enter__.return_value and target.name == "indices" else "valid"
            return bench.Sample(target.name, state, 10)

        with patch.dict("os.environ", {"STOCK_BENCH_SESSIONS": "user1.abc\nuser2.abc"}), \
                patch.object(bench.requests, "Session", side_effect=sessions), \
                patch.object(bench, "measure", side_effect=fake_measure):
            report = bench.benchmark(sessions=2)
        self.assertEqual(report["status"], "incomplete")
        self.assertEqual(report["sessions_with_all_valid_targets"], 1)

    def test_concurrent_sessions_have_distinct_cookies_and_no_real_requests(self):
        sessions = [MagicMock(), MagicMock()]
        with patch.dict("os.environ", {"STOCK_BENCH_SESSIONS": "user1.abc\nuser2.abc"}), \
                patch.object(bench.requests, "Session", side_effect=sessions), \
                patch.object(bench, "measure", side_effect=lambda s, p, t, timeout, age: bench.Sample(t.name, "valid", 1)):
            report = bench.benchmark(sessions=2)
        self.assertEqual(report["status"], "measured")
        self.assertEqual(report["all"]["requests"], 2 * len(bench.targets(None, None)))
        self.assertEqual({s.__enter__.return_value.cookies.set.call_args.args[1] for s in sessions},
                         {"user1.abc", "user2.abc"})
        self.assertNotIn(".abc", json.dumps(report))
