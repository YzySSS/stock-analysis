"""Bounded, authorized loopback GET measurements; never logs requests or bodies.

Use python -m scripts.benchmark_read_slo on the API host. STOCK_BENCH_SESSIONS
contains one distinct, pre-issued stock_analysis_session value per line. This
tool never creates sessions or tasks and never clears a cache. The first pass
is only cold if the operator independently arranged a cold test environment.
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import math
import os
import re
import threading
import time

import requests

from scripts.benchmark_page_responses import PROFILE_TARGETS, Target


SHANGHAI = timezone(timedelta(hours=8))
MAX_BODY_BYTES = 4 * 1024 * 1024
ERROR_STATES = {"transport_error", "http_error", "invalid_content", "redirect", "auth_required"}


@dataclass(frozen=True)
class Sample:
    target: str
    state: str
    elapsed_ms: float
    age_seconds: float | None = None
    queue_seconds: float | None = None
    publication_seconds: float | None = None


def targets(stock_code: str | None, run_id: str | None) -> list[Target]:
    result = [
        Target("health", "/api/health", "api"),
        Target("readiness", "/api/readiness", "api"),
        Target("system", "/api/system/status?compact=true", "api"),
        next(t for t in PROFILE_TARGETS["dashboard"] if t.name == "dashboard_compact"),
        Target("indices", "/api/dashboard/indices", "api"),
        Target("tracking", "/api/tracking?limit=10&compact=true&include_runs=false&include_summary=false", "api"),
        Target("tracking_summary", "/api/tracking/summary", "api"),
        next(t for t in PROFILE_TARGETS["selection"] if t.name == "selection_results"),
    ]
    if stock_code is not None:
        if not re.fullmatch(r"(sh|sz|bj)\.[0-9]{6}", stock_code):
            raise ValueError("invalid stock code")
        result.extend([Target("overview", f"/api/stocks/{stock_code}/overview", "api"),
                       Target("detail", f"/api/stocks/{stock_code}", "api")])
    if run_id is not None:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", run_id):
            raise ValueError("invalid run ID")
        result.extend([Target("run_status", f"/api/selection/runs/{run_id}?include_result=false", "api"),
                       Target("run_result", f"/api/selection/runs/{run_id}", "api")])
    return result


def _seconds(later, earlier) -> float | None:
    def parse(value):
        if isinstance(value, datetime):
            return value
        if not isinstance(value, str) or len(value) < 16:
            raise ValueError
        stamp = datetime.fromisoformat(value)
        return stamp if stamp.tzinfo else stamp.replace(tzinfo=SHANGHAI)
    try:
        return (parse(later) - parse(earlier)).total_seconds()
    except (ValueError, TypeError, OverflowError):
        return None


def classify(name: str, data: dict, now: datetime, max_age_seconds: int) -> tuple[str, float | None]:
    """Empty/unknown/stale responses are not included in useful-response p95."""
    if not isinstance(data, dict) or not data or data.get("error") or data.get("status") == "error":
        return "invalid_content", None
    if name == "health":
        return ("valid" if data.get("status") == "ok" else "invalid_content"), None
    if name in ("readiness", "system"):
        readiness = data if name == "readiness" else data.get("readiness")
        if not isinstance(readiness, dict) or not readiness.get("status"):
            return "invalid_content", None
        return ("valid" if readiness["status"] == "ready" and readiness.get("accepting_jobs") else "degraded"), None
    if name in ("tracking", "selection_results"):
        items = data.get("items")
        if not isinstance(items, list) or not all(isinstance(i, dict) and i.get("code") for i in items):
            return "invalid_content", None
        return ("valid" if items else "empty"), None
    if name == "tracking_summary":
        count = (data.get("filtered_summary") or {}).get("count")
        if type(count) is not int or count < 0:
            return "invalid_content", None
        return ("valid" if count else "empty"), None
    if name in ("run_status", "run_result"):
        if not data.get("run_id") or data.get("status") not in ("success", "queued", "running", "no_data", "failed", "cancelled"):
            return "invalid_content", None
        if name == "run_status":
            return ("valid" if "result" not in data else "invalid_content"), None
        if data["status"] in ("queued", "running"):
            return "pending", None
        if data["status"] != "success":
            return "empty" if data["status"] == "no_data" else "job_failed", None
        result = data.get("result") or {}
        if not isinstance(result.get("results"), list):
            return "invalid_content", None
        if not result["results"]:
            return "empty", None
        age = _seconds(now, (data.get("data_freshness") or {}).get("decision_as_of"))
        windows = [item.get("window_status") for item in result["results"]]
        if age is None or age < 0 or any(w in (None, "unknown") for w in windows):
            return "unknown_time", age
        if age > max_age_seconds or not all(w == "within_window" for w in windows):
            return "stale", age
        return "valid", age
    if name == "dashboard_compact":
        overview = data.get("market_overview")
        if not isinstance(overview, dict):
            return "invalid_content", None
        if not overview.get("total"):
            return "empty", None
        if (overview.get("coverage_ratio") or 0) < .98 or (overview.get("fresh_ratio") or 0) < .95:
            return "degraded", None
        stamps = [overview.get("latest_quote_time")]
    elif name == "indices":
        indices = data.get("indices")
        if not isinstance(indices, list):
            return "invalid_content", None
        if len(indices) != 3 or not all(i.get("quote") and (i.get("series") or {}).get("points") for i in indices):
            return "empty", None
        if any(i.get("quote_cache_stale") or i["series"].get("cache_stale")
               or i["series"].get("trade_date") != i["quote"].get("trade_date") for i in indices):
            return "stale", None
        stamps = [i["quote"].get("quote_time") for i in indices]
    elif name in ("overview", "detail"):
        if not data.get("code"):
            return "invalid_content", None
        quote = data.get("quote" if name == "overview" else "realtime") or {}
        if not quote.get("latest_price"):
            return "empty", None
        if not math.isfinite(quote["latest_price"]) or quote["latest_price"] < 0:
            return "invalid_content", None
        stamps = [quote.get("quote_time")]
    else:
        raise ValueError("target not supported")
    ages = [_seconds(now, stamp) for stamp in stamps]
    if any(age is None or age < 0 for age in ages):
        return "unknown_time", None
    age = max(ages)
    return ("stale" if age > max_age_seconds else "valid"), age


def measure(session, port: int, target: Target, timeout: float, max_age: int) -> Sample:
    started = time.monotonic()
    state = "invalid_content"
    age = queue = publication = None
    try:
        with session.get(f"http://127.0.0.1:{port}{target.path}", allow_redirects=False,
                         timeout=timeout, stream=True) as response:
            if response.status_code in (401, 403):
                state = "auth_required"
            elif 300 <= response.status_code < 400:
                state = "redirect"
            elif response.status_code != 200:
                state = "http_error"
            elif response.headers.get("Content-Type", "").split(";")[0].strip().lower() == "application/json":
                body = bytearray()
                for chunk in response.iter_content(65536):
                    if len(body) + len(chunk) > MAX_BODY_BYTES:
                        raise ValueError("oversize")
                    if time.monotonic() - started > timeout:
                        raise requests.Timeout()
                    body.extend(chunk)
                data = json.loads(body)
                state, age = classify(target.name, data, datetime.now(SHANGHAI), max_age)
                if target.name in ("run_status", "run_result") and data.get("run_id") != target.path.split("?")[0].split("/")[-1]:
                    raise ValueError("run identity mismatch")
                if target.name in ("overview", "detail") and data.get("code") != target.path.split("/")[3]:
                    raise ValueError("stock identity mismatch")
                if target.name == "run_result" and state != "invalid_content":
                    queue = _seconds(data.get("started_at"), data.get("created_at"))
                    freshness = data.get("data_freshness") or {}
                    publication = _seconds(freshness.get("published_at"), freshness.get("decision_as_of"))
    except requests.RequestException:
        state = "transport_error"
    except (TypeError, ValueError, AttributeError, KeyError, RecursionError, OverflowError):
        state = "invalid_content"
    return Sample(target.name, state, (time.monotonic() - started) * 1000, age, queue, publication)


def percentiles(values) -> dict:
    ordered = sorted(x for x in values if x is not None and x >= 0)
    return {"count": len(ordered), **{
        f"p{q}": round(ordered[math.ceil(q * len(ordered) / 100) - 1], 3) if ordered else None
        for q in (50, 95, 99)
    }}


def summarize(samples: list[Sample]) -> dict:
    counts = Counter(s.state for s in samples)
    errors = sum(counts[key] for key in ERROR_STATES)
    return {
        "requests": len(samples), "states": dict(counts),
        "error_rate_pct": round(100 * errors / len(samples), 4) if samples else None,
        "valid_rate_pct": round(100 * counts["valid"] / len(samples), 4) if samples else None,
        "all_ms": percentiles(s.elapsed_ms for s in samples),
        "valid_ms": percentiles(s.elapsed_ms for s in samples if s.state == "valid"),
        "age_seconds": percentiles(s.age_seconds for s in samples),
    }


def benchmark(*, port=8000, sessions=1, duration_seconds=10, phase="first",
              stock_code=None, run_id=None, max_age_seconds=180) -> dict:
    if not (1 <= port <= 65535 and 1 <= sessions <= 20 and 1 <= duration_seconds <= 1800
            and 1 <= max_age_seconds <= 3600 and phase in ("first", "steady")):
        raise ValueError("invalid bounds")
    endpoints = targets(stock_code, run_id)
    tokens = os.environ.get("STOCK_BENCH_SESSIONS", "").splitlines()[:sessions]
    if len(set(tokens)) != sessions or any(len(t) > 4096 or not re.fullmatch(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", t) for t in tokens):
        raise ValueError("missing or malformed session credentials")
    stop = threading.Event()
    started = time.monotonic()
    end = started + duration_seconds

    def worker(index):
        results = []
        with requests.Session() as session:
            session.trust_env = False
            session.cookies.set("stock_analysis_session", tokens[index], domain="127.0.0.1", path="/")
            session.headers.update({"Accept": "application/json", "Accept-Encoding": "identity"})
            while not stop.is_set():
                for target in endpoints:
                    remaining = end - time.monotonic()
                    if remaining <= 0 or stop.is_set():
                        return results
                    sample = measure(session, port, target, min(5, remaining), max_age_seconds)
                    results.append(sample)
                    if sample.state in {"redirect", "auth_required"}:
                        stop.set()
                        return results
                    if phase == "steady":
                        stop.wait(max(0, min(.5, end - time.monotonic())))
                if phase == "first":
                    break
        return results

    with ThreadPoolExecutor(max_workers=sessions) as pool:
        groups = list(pool.map(worker, range(sessions)))
    samples = [sample for group in groups for sample in group]
    by_target = {t.name: summarize([s for s in samples if s.target == t.name]) for t in endpoints}
    covered = sum(len({s.target for s in group if s.state == "valid"}) == len(endpoints) for group in groups)
    return {
        "status": "incomplete" if covered < sessions or stop.is_set() else "measured",
        "phase": phase, "sessions": sessions, "elapsed_seconds": round(time.monotonic() - started, 3),
        "sessions_with_all_valid_targets": covered,
        "quote_age_limit_seconds": max_age_seconds,
        "all": summarize(samples), "by_target": by_target,
        "run_queue_seconds": percentiles(s.queue_seconds for s in samples),
        "run_publication_seconds": percentiles(s.publication_seconds for s in samples),
        "scope": "GET only; first is not proof of a cold cache. Historical lists measure content, not trade eligibility. "
                 "Run timings are repeated observations of one existing job, not a distribution across jobs.",
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--sessions", type=int, default=1)
    parser.add_argument("--duration-seconds", type=int, default=10)
    parser.add_argument("--phase", choices=("first", "steady"), default="first")
    parser.add_argument("--stock-code")
    parser.add_argument("--run-id")
    parser.add_argument("--max-age-seconds", type=int, default=180)
    args = parser.parse_args(argv)
    try:
        report = benchmark(**vars(args))
    except ValueError:
        print(json.dumps({"status": "invalid_configuration", "hint": "Check limits, identifiers and STOCK_BENCH_SESSIONS"}))
        return 1
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["status"] == "measured" and not report["all"]["error_rate_pct"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
