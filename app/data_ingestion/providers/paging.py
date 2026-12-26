"""Serial, same-provider transports for the installed AkShare feed contracts.

Keep a single connection pool per batch. No global SDK/requests patches,
redirects, cross-provider fallback or cross-batch cache.
"""
from __future__ import annotations

import json
import os
import re
import time
from contextlib import contextmanager

import requests
from urllib3.exceptions import ProtocolError, ReadTimeoutError
from urllib3.util import Timeout

from .deadline import RealtimeFetchTimeout, remaining_seconds
from .executor import failure_reason


_INTERVAL = 0.5


class FeedFailure(RuntimeError):
    """No provider response, URL or request headers enter task/state logs."""

    def __init__(self, feed, error, progress):
        reason = failure_reason(error)
        stage = (progress or {}).get("stage")
        cause = error.args[0] if error.args else None
        self.retry_after_seconds = 0
        if reason in ("rate_limited", "permission_denied"):
            category = "access"
            detail = reason
            headers = getattr(getattr(error, "response", None), "headers", {})
            delay = headers.get("Retry-After") if headers else None
            if isinstance(delay, str) and re.fullmatch(r"[0-9]{1,7}", delay):
                self.retry_after_seconds = int(delay)
        elif isinstance(error, RealtimeFetchTimeout):
            category = "transport"
            detail = "page_budget" if "remaining pages" in str(error) else "batch_deadline"
        elif isinstance(error, requests.ConnectTimeout):
            category, detail = "transport", "connect_timeout"
        elif isinstance(error, requests.ReadTimeout) or isinstance(cause, ReadTimeoutError):
            category, detail = "transport", "read_timeout"
        elif isinstance(error, InvalidPage):
            category, detail = "decode", error.code
        elif isinstance(error, requests.RequestException) or reason == "timeout":
            category, detail = "transport", reason
        elif stage in ("frame", "decode", "count"):
            category, detail = "decode", "schema_or_payload"
        else:
            category, detail = "transport", reason
        if progress is not None:
            progress.update(failure_class=category, failure_code=detail)
        self.category = category
        self.detail = detail
        super().__init__(f"{feed} source unavailable: {reason}")


class InvalidPage(ValueError):
    def __init__(self, code, message):
        self.code = code
        super().__init__(message)


@contextmanager
def _decode_timer(session, progress):
    # Keep request time separate from HTML parsing, including a failed page.
    if not isinstance(session, _SerialSession) or progress is None:
        yield
        return
    started = time.monotonic()
    try:
        yield
    finally:
        progress["decode_ms"] = progress.get("decode_ms", 0) + round((time.monotonic() - started) * 1000)


class _SerialSession(requests.Session):
    """Bound request rate even when keepalive eliminates connection setup."""

    def __init__(self):
        super().__init__()
        self._next = 0.0
        self.pages_after = 0
        self.waited = 0.0

    def get(self, *args, **kwargs):
        wait = max(0.0, self._next - time.monotonic())
        if wait:
            started = time.monotonic()
            try:
                time.sleep(wait)
            finally:
                self.waited += time.monotonic() - started
        left = remaining_seconds()
        if left is not None:
            if left <= self.pages_after * _INTERVAL:
                raise RealtimeFetchTimeout("insufficient batch budget for remaining pages")
            # The first interval overlaps this response. Keep the minimum
            # start-to-start spacing for all subsequent requests in reserve.
            budget = left - max(0, self.pages_after - 1) * _INTERVAL
            if budget < 8:
                kwargs["timeout"] = Timeout(total=budget, connect=3, read=5)
        self._next = time.monotonic() + _INTERVAL
        return super().get(*args, **kwargs)


def _get(session, url, **kwargs):
    # Inspect the status before reading the body: a truncated rate-limit
    # response must not be mistaken for a retryable transfer interruption.
    with session.get(url, timeout=(3, 5), stream=True, allow_redirects=False, **kwargs) as response:
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError("unexpected page status")
        return response.text


def _transient(error):
    # requests wraps socket read timeouts as ConnectionError while streaming.
    if isinstance(error, (requests.Timeout, requests.exceptions.ChunkedEncodingError)):
        return True
    return (type(error) is requests.ConnectionError and bool(error.args)
            and isinstance(error.args[0], (ReadTimeoutError, ProtocolError, ConnectionResetError)))


class _Pages:
    """Never restart a scan. One optional retry across all data pages, not per page."""

    def __init__(self, session, progress):
        self.session = session
        self.progress = progress
        self.retry = os.getenv("REALTIME_PAGE_RETRY_ENABLED", "false").lower() in {"true", "1", "yes"}
        self.retries = 0

    def get(self, url, page, pages=None, *, headers=None, **kwargs):
        serial = isinstance(self.session, _SerialSession)
        if serial:
            self.session.pages_after = (pages - page) if pages else 0
        while True:
            if headers:
                kwargs["headers"] = headers()
            started = time.monotonic()
            previous_wait = self.session.waited if serial else 0
            try:
                return _get(self.session, url, **kwargs)
            except requests.RequestException as exc:
                # Count requests follow the CLI's connection-refusal policy.
                # Do not retry HTTP statuses, invalid data, or unbounded scans.
                left = remaining_seconds()
                if (not page or not self.retry or self.retries or not _transient(exc)
                        or left is None or left <= ((pages or page) - page + 1) * _INTERVAL):
                    raise
                self.retries += 1
                if self.progress is not None:
                    self.progress.update(retry_page=page, retry_type=type(exc).__name__)
            finally:
                if serial and self.progress is not None:
                    elapsed = time.monotonic() - started - (self.session.waited - previous_wait)
                    self.progress["requests"] = self.progress.get("requests", 0) + 1
                    self.progress["request_ms"] = self.progress.get("request_ms", 0) + round(elapsed * 1000)
                    if elapsed >= 2:
                        self.progress["slow_requests"] = self.progress.get("slow_requests", 0) + 1
                    self.progress.update(retry_count=self.retries, throttle_seconds=round(self.session.waited, 3))
                    if elapsed > self.progress.get("slowest_seconds", 0):
                        self.progress.update(slowest_seconds=round(elapsed, 3), slowest_page=page)


_SPOT = {
    "symbol": "代码", "name": "名称", "trade": "最新价", "pricechange": "涨跌额",
    "changepercent": "涨跌幅", "buy": "买入", "sell": "卖出", "settlement": "昨收",
    "open": "今开", "high": "最高", "low": "最低", "volume": "成交量",
    "amount": "成交额", "ticktime": "时间戳",
}


class SinaSpot:
    """AkShare stock_zh_a_spot's count + symbol-ordered 80-row page contract."""

    def __init__(self, progress):
        self.progress = progress

    def stock_zh_a_spot(self):
        from akshare.stock import stock_zh_a_sina as sdk

        with _SerialSession() as session:
            return spot_frame(session, sdk, self.progress)


def spot_frame(session, sdk, progress=None):
    import pandas as pd

    if progress is not None:
        progress.update(order="symbol_asc", stage="count")
    transport = _Pages(session, progress)
    raw = transport.get(sdk.zh_sina_a_stock_count_url, 0).strip()
    if not re.fullmatch(r'(?:[0-9]{1,5}|"[0-9]{1,5}")', raw):
        raise InvalidPage("spot_count", "invalid spot page count")
    total = int(raw.strip('"'))
    params = sdk.zh_sina_a_stock_payload
    if not 0 < total <= 8000 or (params["num"], params["sort"], params["asc"]) != ("80", "symbol", "1"):
        raise InvalidPage("spot_pagination", "unexpected spot pagination")
    records = []
    previous = None
    for offset in range(0, total, 80):
        number = offset // 80 + 1
        pages = (total + 79) // 80
        if progress is not None:
            progress.update(stage="request", page=number, pages=pages)
        text = transport.get(sdk.zh_sina_a_stock_url, number, pages,
                             params=dict(params, page=number))
        if progress is not None:
            progress.update(stage="decode")
        with _decode_timer(session, progress):
            try:
                page = json.loads(text)
            except json.JSONDecodeError:
                page = sdk.demjson.decode(text)
        if not isinstance(page, list) or len(page) != min(total - offset, 80):
            raise InvalidPage("spot_length", "incomplete spot page")
        for row in page:
            code = row["symbol"]
            if (not re.fullmatch(r"(sh|sz|bj)[0-9]{6}", code)
                    or (previous is not None and code <= previous)
                    or row.get("code", code[2:]) != code[2:]):
                raise InvalidPage("spot_identity", "invalid or non-ascending spot symbol")
            previous = code
            records.append({label: row[key] for key, label in _SPOT.items()})
    if progress is not None:
        progress.update(stage="frame", rows=len(records))
    return pd.DataFrame.from_records(records).astype(
        {label: "float" for key, label in _SPOT.items() if key not in {"symbol", "name", "ticktime"}}
    )


_FLOW_COLUMNS = ("序号", "股票代码", "股票简称", "最新价", "涨跌幅", "换手率",
                 "流入资金", "流出资金", "净额", "成交额")
_FLOW_HEADER = tuple(name if i < 6 else name + "(元)" for i, name in enumerate(_FLOW_COLUMNS))
_FLOW_URL = "http://data.10jqka.com.cn/funds/ggzjl/field/code/order/desc/page/{}/ajax/1/free/1/"


def flow_page(text, page, expected_pages=None):
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(text, "lxml")
    markers = soup.select("span.page_info")
    # lxml repairs truncated HTML. A partial last page would otherwise
    # satisfy the variable tail length check.
    if (len(markers) != 1 or len(soup.find_all("table")) != 1 or len(soup.find_all("tbody")) != 1
            or not re.search(r"</tbody>\s*</table>", text, re.IGNORECASE)):
        raise InvalidPage("ths_document", "ambiguous or incomplete THS page")
    match = re.fullmatch(r"([0-9]+)/([0-9]+)", markers[0].get_text(strip=True))
    if not match or int(match[1]) != page:
        raise InvalidPage("ths_page_marker", "invalid THS page marker")
    pages = int(match[2])
    if not page <= pages <= 120 or (expected_pages is not None and pages != expected_pages):
        raise InvalidPage("ths_page_count", "invalid THS page count")
    table = soup.find("table")
    if not table or tuple(th.get_text(strip=True) for th in table.find_all("th")) != _FLOW_HEADER:
        raise InvalidPage("ths_columns", "invalid THS columns")
    result = []
    for tr in table.select("tbody tr"):
        cells = [td.get_text(strip=True) for td in tr.find_all("td")]
        if (len(cells) != len(_FLOW_COLUMNS) or cells[0] != str((page - 1) * 50 + len(result) + 1)
                or not re.fullmatch(r"[0-9]{6}", cells[1])):
            raise InvalidPage("ths_row_identity", "invalid THS row identity")
        # Preserve SDK read_html integer semantics, including mandatory
        # active-name verification of leading-zero symbols downstream.
        record = dict(zip(_FLOW_COLUMNS, cells, strict=True))
        record["股票代码"] = int(cells[1])
        record["序号"] = int(cells[0])
        result.append(record)
    if not 1 <= len(result) <= 50 or (page < pages and len(result) != 50):
        raise InvalidPage("ths_length", "incomplete THS page")
    return pages, result


def flow_frame(session, headers, progress=None):
    import pandas as pd

    records = []
    transport = _Pages(session, progress)
    pages = previous = None
    page = 1
    while pages is None or page <= pages:
        if progress is not None:
            progress.update(order="code_desc", stage="request", page=page)
        text = transport.get(_FLOW_URL.format(page), page, pages, headers=headers)
        if progress is not None:
            progress.update(stage="decode")
        with _decode_timer(session, progress):
            pages, rows = flow_page(text, page, pages)
        if progress is not None:
            progress.update(pages=pages)
        for row in rows:
            code = row["股票代码"]
            if previous is not None and code >= previous:
                raise InvalidPage("ths_order", "duplicate or non-descending THS code")
            previous = code
        records.extend(rows)
        page += 1
    if progress is not None:
        progress.update(stage="frame", rows=len(records))
    return pd.DataFrame.from_records(records)


def fetch_code_frame(progress=None):
    """Same SDK's 即时 endpoint and header generation, code order throughout.
    Page one supplies both count and rows, so N requests rather than N+1.
    """
    from akshare.stock_feature import stock_fund_flow as sdk

    script = sdk._get_file_content_ths("ths.js")

    def headers():
        js = sdk.py_mini_racer.MiniRacer()
        js.eval(script)
        return {
            "Accept": "text/html, */*; q=0.01",
            "hexin-v": js.call("v"),
            "Referer": "http://data.10jqka.com.cn/funds/hyzjl/",
            "X-Requested-With": "XMLHttpRequest",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                          "(KHTML, like Gecko) Chrome/90.0.4430.85 Safari/537.36",
        }

    with _SerialSession() as session:
        return flow_frame(session, headers, progress)
