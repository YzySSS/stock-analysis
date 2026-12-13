from __future__ import annotations

import unittest
from unittest.mock import patch

import requests

from app.dashboard import index_market as market
from app.shared.cache import InMemoryCacheBackend


class DashboardIndexTests(unittest.TestCase):
    def test_quote_uses_provider_clock_and_symbol(self):
        row = [""] * 34
        row[2], row[3], row[4] = "000001", "3655.83", "3680.64"
        row[30], row[32] = "20261112161427", "-0.67"
        quotes = market.parse_quotes('v_sh000001="' + "~".join(row) + '";')
        self.assertEqual(quotes["sh000001"]["quote_time"], "2026-11-12 16:14:27")
        self.assertEqual(quotes["sh000001"]["change_pct"], -.67)
        row[2] = "399001"
        self.assertEqual(market.parse_quotes('v_sh000001="' + "~".join(row) + '";'), {})

    def test_no_invented_quotes_from_invalid_prices_or_clocks(self):
        for price, clock in [("nan", "20261112161427"), ("-1", "20261112161427"), ("3655", "bad")]:
            row = [""] * 34
            row[2], row[3], row[30] = "000001", price, clock
            self.assertEqual(market.parse_quotes('v_sh000001="' + "~".join(row) + '";'), {})

    def test_minute_preserves_date_and_converts_cumulative_volume(self):
        data = {"code": 0, "data": {"sh000001": {"data": {"date": "20261112", "data": [
            "0930 3673 100 1000", "0931 3676 145 1400", "0931 9999 200 0",
            "1200 9999 300 0", "1300 3660 205 0", "1500 nan 220 0",
        ]}}}}
        result = market.parse_series(data, "sh000001", "minute")
        self.assertEqual(result["trade_date"], "2026-11-12")
        self.assertEqual([p["price"] for p in result["points"]], [3673, 3676, 3660])
        self.assertEqual([p["volume"] for p in result["points"]], [100, 45, 60])

    def test_daily_uses_close_not_open_and_keeps_sixty_points(self):
        data = {"code": 0, "data": {"sz399001": {"day": [
            ["2026-11-12", "200", "100", "205", "99", "10"],
            ["2026-11-11", "190", "95", "200", "90", "9"],
        ]}}}
        result = market.parse_series(data, "sz399001", "daily")
        self.assertEqual([p["price"] for p in result["points"]], [95, 100])
        self.assertEqual(result["trade_date"], "2026-11-12")

    def test_empty_or_wrong_symbol_series_is_unavailable_not_filled(self):
        for payload in [{"code": 1}, {"code": 0, "data": {}}, {"code": 0, "data": {"sz399001": {"day": []}}}]:
            with self.assertRaises(ValueError):
                market.parse_series(payload, "sh000001", "daily")

    def test_malformed_provider_shapes_fail_closed(self):
        for payload in [[], {"code": 0, "data": [1]}, {"code": 0, "data": {"sh000001": [1]}}, {"code": 0, "data": {"sh000001": {"data": [1]}}}]:
            with self.assertRaises(ValueError):
                market.parse_series(payload, "sh000001", "minute")

    def test_allowlist_rejects_arbitrary_symbol_and_period(self):
        with patch.object(market, "_http_session") as session:
            for symbol, period in [("http://evil", "minute"), ("sh000001", "week")]:
                with self.assertRaises(ValueError):
                    market.index_series(symbol, period)
            session.assert_not_called()

    def test_cold_and_stale_endpoints_never_call_provider_or_schedule_work(self):
        from app.api.routes import dashboard

        cache = InMemoryCacheBackend()
        with patch.object(market, "get_cache_backend", return_value=cache), \
             patch.object(market, "_http_session") as session, \
             patch.object(market, "_load_cached") as load, \
             patch.object(market.time, "time", return_value=1000):
            for _ in range(2):
                data = dashboard.get_index_overview()
                self.assertEqual(len(data["indices"]), 3)
                for item in data["indices"]:
                    self.assertIsNone(item["quote"])
                    self.assertEqual(item["series"]["status"], "unavailable")
                    self.assertEqual(item["series"]["cache_state"], "missing")
            self.assertEqual(dashboard.get_index_series("sh000001", "daily")["status"], "unavailable")
            self.assertEqual(cache.diagnostics()["entries"], 0)
            cache.set(market._CACHE_PREFIX + "quotes", {
                "cached_at": 960, "payload": {"quotes": {"sh000001": {"trade_date": "2026-11-12"}}}
            })
            item = dashboard.get_index_overview()["indices"][0]
            self.assertEqual(item["quote"]["trade_date"], "2026-11-12")
            self.assertTrue(item["quote_cache_stale"])
            self.assertFalse(item["quote_cache_refreshing"])
            session.assert_not_called()
            load.assert_not_called()

    def test_failed_warm_refresh_backs_off_without_extending_evidence_age(self):
        clock = [1000]
        cache = InMemoryCacheBackend(clock=lambda: clock[0])
        key = market._CACHE_PREFIX + "test"
        with patch.object(market, "get_cache_backend", return_value=cache), \
             patch.object(market.time, "time", side_effect=lambda: clock[0]):
            market._load_cached(cache, key, lambda: {"status": "available", "trade_date": "2026-11-12"})
            clock[0] = 1040
            def unavailable():
                raise requests.Timeout()
            market._load_cached(cache, key, unavailable)
            result = market._cached("test")
            self.assertTrue(result["cache_stale"])
            self.assertFalse(result["cache_refreshing"])
            self.assertEqual(result["cache_state"], "failed")
            self.assertEqual(result["trade_date"], "2026-11-12")
            self.assertEqual(cache.get(key)["cached_at"], 1000)
            market._load_cached(cache, key, lambda: self.fail("backoff was ignored"))
            clock[0] = 1901
            self.assertIsNone(cache.get(key))
            self.assertEqual(market._cached("test")["status"], "unavailable")

    def test_cache_reader_rejects_future_and_expired_cache_clock(self):
        cache = InMemoryCacheBackend()
        with patch.object(market, "get_cache_backend", return_value=cache), \
             patch.object(market.time, "time", return_value=1000):
            for clock in [None, "bad", 1001, 100]:
                cache.set(market._CACHE_PREFIX + "test", {"cached_at": clock, "payload": {"status": "available"}})
                self.assertEqual(market._cached("test")["status"], "unavailable")

    def test_serial_warmer_populates_seven_display_keys_and_reuses_fresh_entries(self):
        cache = InMemoryCacheBackend()
        def provider():
            # A read during the provider call never waits for the warmer's lock.
            self.assertTrue(market.index_overview()["indices"][0]["quote_cache_refreshing"])
            return {"quotes": {"sh000001": {"trade_date": "2026-11-12"}}, "status": "available"}
        with patch.object(market, "get_cache_backend", return_value=cache), \
             patch.object(market, "_load_quotes", side_effect=provider) as quote, \
             patch.object(market, "_load_series", return_value={"status": "available", "points": [2]}) as series:
            status = market.warm_index_cache()
            self.assertEqual(len(status), 7)
            self.assertEqual(set(status.values()), {"available"})
            self.assertEqual(market.warm_index_cache(), status)
            item = market.index_overview()["indices"][0]
            self.assertEqual(item["quote"]["trade_date"], "2026-11-12")
            self.assertFalse(item["quote_cache_refreshing"])
            self.assertEqual(market.index_series("sz399001", "daily")["points"], [2])
            quote.assert_called_once()
            self.assertEqual(series.call_count, 6)

    def test_cold_provider_failure_is_explicit_and_bounded(self):
        with patch.object(market, "get_cache_backend", return_value=InMemoryCacheBackend()), \
             patch.object(market, "_http_session") as session:
            session.return_value.get.side_effect = requests.Timeout()
            self.assertEqual(set(market.warm_index_cache().values()), {"failed"})
            market.warm_index_cache()
            result = market.index_overview()
            self.assertEqual(session.return_value.get.call_count, 7)
        self.assertTrue(all(row["quote"] is None and row["series"]["cache_state"] == "failed"
                            for row in result["indices"]))


if __name__ == "__main__":
    unittest.main()
