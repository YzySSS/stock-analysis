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

    def test_dashboard_recomputes_absolute_coverage_and_requires_one_coherent_batch(self):
        now = datetime(2026, 12, 14, 11, tzinfo=bench.SHANGHAI)
        snapshot = dict(trade_date="2026-12-14", expected_total=10000, total=9800, fresh_count=9800,
                        coverage_ratio=.98, fresh_ratio=1., snapshot_batch_count=1,
                        earliest_quote_time="2026-12-14 10:57:00", latest_quote_time="2026-12-14 10:59:59",
                        latest_received_at="2026-12-14 10:59:59.000001")

        def classify(limit=180, **overrides):
            data = {"market_overview": {**snapshot, **overrides}}
            return bench.classify("dashboard_compact", data, now, limit)

        self.assertEqual(classify(), ("valid", 180))
        for args in (dict(fresh_count=9310, fresh_ratio=.95, snapshot_batch_count=2),
                     dict(fresh_count=9310, fresh_ratio=.95), dict(snapshot_batch_count=2),
                     dict(snapshot_batch_count=0), dict(fresh_count=9799),
                     dict(expected_total=100000, total=97999, fresh_count=97999)):
            self.assertEqual(classify(**args)[0], "degraded")
        for args in (dict(expected_total=0), dict(total=10001), dict(fresh_count=9801),
                     dict(fresh_count=-1), dict(fresh_count="9800"), dict(snapshot_batch_count=True),
                     dict(total=9800.), dict(expected_total=None), dict(snapshot_batch_count=9801)):
            self.assertEqual(classify(**args)[0], "invalid_content")
        self.assertEqual(classify(total=0, fresh_count=0, snapshot_batch_count=0)[0], "empty")
        self.assertEqual(classify(limit=3600, earliest_quote_time="2026-12-14 10:56:59.999999"),
                         ("stale", 180.000001))
        self.assertEqual(classify(limit=179)[0], "stale")
        self.assertEqual(classify(trade_date="2026-12-13")[0], "stale")
        for args in (dict(earliest_quote_time=None), dict(earliest_quote_time="2026-12-14 11:00:00"),
                     dict(latest_quote_time="2026-12-14 11:00:01"), dict(latest_received_at=None),
                     dict(latest_received_at="2026-12-14 10:59:58")):
            self.assertEqual(classify(**args)[0], "unknown_time")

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

    def steady(self, target_name, sample, duration=120, scope="live"):
        paths = {t.name: t for t in bench.targets(None, "job")}
        clock = [0.]

        def measure(*args):
            state, elapsed = sample(clock[0])
            clock[0] += 1
            return bench.Sample(target_name, state, elapsed)

        with patch.dict("os.environ", {"STOCK_BENCH_SESSIONS": "a.b"}), (
            patch.object(bench.requests, "Session")
        ), patch.object(bench, "targets", return_value=[paths[target_name]]), (
            patch.object(bench, "measure", side_effect=measure)
        ), patch.object(bench.time, "monotonic", side_effect=lambda: clock[0]), (
            patch.object(bench, "ThreadPoolExecutor")
        ) as pool, patch.object(bench.threading, "Event") as event, redirect_stdout(io.StringIO()) as output:
            pool.return_value.__enter__.return_value.map.side_effect = map
            event.return_value.is_set.return_value = False
            exit_code = bench.main(["--phase", "steady", "--duration-seconds", str(duration),
                                    "--run-id", "job", "--run-scope", scope])
        return exit_code, json.loads(output.getvalue())

    def test_valid_early_sample_cannot_hide_later_stale_or_degraded(self):
        for state in ("stale", "degraded", "unknown_time"):
            code, report = self.steady("indices", lambda t: ("valid" if t < 60 else state, 2))
            self.assertEqual(code, 2)
            self.assertEqual(report["status"], "incomplete")
            self.assertTrue(report["windows"][0]["complete"])
            second = report["windows"][1]["by_target"]["indices"]
            self.assertIn("unusable_rate", second["issues"])
            self.assertEqual(second["states"], {state: 60})
            self.assertEqual(second["valid_rate_pct"], 0)

    def test_expired_history_read_is_not_a_live_signal(self):
        sample = lambda t: ("stale", 5)
        self.assertEqual(self.steady("run_result", sample)[0], 2)
        code, report = self.steady("run_result", sample, scope="historical")
        self.assertEqual(code, 0)
        summary = report["by_target"]["run_result"]
        self.assertEqual((summary["stale_rate_pct"], summary["readable_rate_pct"]), (100, 100))
        self.assertEqual((summary["valid_rate_pct"], summary["valid_ms"]["p95"]), (0, None))
        self.assertEqual(report["sessions_with_all_valid_targets"], 0)
        self.assertEqual(report["production_acceptance"], "not_assessed")
        self.assertEqual(self.steady("indices", sample, scope="historical")[0], 2)
        self.assertEqual(self.steady("run_result", lambda t: ("job_failed", 5), scope="historical")[0], 2)

    def test_per_endpoint_latency_and_minimum_steady_sample_gates(self):
        for count, ms, issue in ((19, 1, "insufficient_samples"), (60, 50, "latency")):
            code, report = self.steady("health", lambda t: ("valid", ms), count)
            self.assertEqual(code, 2)
            self.assertIn(issue, report["by_target"]["health"]["issues"])
        self.assertEqual(self.steady("health", lambda t: ("valid", 49))[0], 0)

    def test_legacy_history_requires_consistent_publication_even_without_signal_deadline(self):
        target = bench.targets(None, "job")[-1]
        session = MagicMock()
        for stamp, readable in (("2001-01-01 10:10", True), ("2001-01-01 09:59", False),
                                ("2099-01-01 10:10", False), (None, False)):
            data = {"run_id": "job", "status": "success",
                    "data_freshness": {"decision_as_of": "2001-01-01 10:00", "published_at": stamp},
                    "result": {"results": [{"code": "sh.600001", "window_status": "unknown"}]}}
            session.get.return_value = response(json.dumps(data).encode())
            sample = bench.measure(session, 8000, target, 1, 180)
            self.assertEqual(sample.state, "unknown_time")
            self.assertFalse(bench._eligible(sample, "live"))
            self.assertEqual(bench._eligible(sample, "historical"), readable)
