"""Serial, same-provider transports for the installed AkShare feed contracts.

Keep a single connection pool per batch. No global SDK/requests patches,
pagination retries, redirects, cross-provider fallback or cross-batch cache.
"""
from __future__ import annotations

import json
import re
import time

import requests


class _SerialSession(requests.Session):
    """Bound request rate even when keepalive eliminates connection setup."""

    def __init__(self):
        super().__init__()
        self._next = 0.0

    def get(self, *args, **kwargs):
        time.sleep(max(0.0, self._next - time.monotonic()))
        self._next = time.monotonic() + 0.5
        return super().get(*args, **kwargs)


def _get(session, url, **kwargs):
    with session.get(url, timeout=(3, 5), allow_redirects=False, **kwargs) as response:
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError("unexpected page status")
        return response.text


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
    raw = _get(session, sdk.zh_sina_a_stock_count_url).strip()
    if not re.fullmatch(r'(?:[0-9]{1,5}|"[0-9]{1,5}")', raw):
        raise ValueError("invalid spot page count")
    total = int(raw.strip('"'))
    params = sdk.zh_sina_a_stock_payload
    if not 0 < total <= 8000 or (params["num"], params["sort"], params["asc"]) != ("80", "symbol", "1"):
        raise ValueError("unexpected spot pagination")
    records = []
    previous = None
    for offset in range(0, total, 80):
        if progress is not None:
            progress.update(stage="request", page=offset // 80 + 1, pages=(total + 79) // 80)
        text = _get(session, sdk.zh_sina_a_stock_url, params=dict(params, page=offset // 80 + 1))
        if progress is not None:
            progress.update(stage="decode")
        try:
            page = json.loads(text)
        except json.JSONDecodeError:
            page = sdk.demjson.decode(text)
        if not isinstance(page, list) or len(page) != min(total - offset, 80):
            raise ValueError("incomplete spot page")
        for row in page:
            code = row["symbol"]
            if (not re.fullmatch(r"(sh|sz|bj)[0-9]{6}", code)
                    or (previous is not None and code <= previous)
                    or row.get("code", code[2:]) != code[2:]):
                raise ValueError("invalid or non-ascending spot symbol")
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
        raise ValueError("ambiguous or incomplete THS page")
    match = re.fullmatch(r"([0-9]+)/([0-9]+)", markers[0].get_text(strip=True))
    if not match or int(match[1]) != page:
        raise ValueError("invalid THS page marker")
    pages = int(match[2])
    if not page <= pages <= 120 or (expected_pages is not None and pages != expected_pages):
        raise ValueError("invalid THS page count")
    table = soup.find("table")
    if not table or tuple(th.get_text(strip=True) for th in table.find_all("th")) != _FLOW_HEADER:
        raise ValueError("invalid THS columns")
    result = []
    for tr in table.select("tbody tr"):
        cells = [td.get_text(strip=True) for td in tr.find_all("td")]
        if (len(cells) != len(_FLOW_COLUMNS) or cells[0] != str((page - 1) * 50 + len(result) + 1)
                or not re.fullmatch(r"[0-9]{6}", cells[1])):
            raise ValueError("invalid THS row identity")
        # Preserve SDK read_html integer semantics, including mandatory
        # active-name verification of leading-zero symbols downstream.
        record = dict(zip(_FLOW_COLUMNS, cells, strict=True))
        record["股票代码"] = int(cells[1])
        record["序号"] = int(cells[0])
        result.append(record)
    if not 1 <= len(result) <= 50 or (page < pages and len(result) != 50):
        raise ValueError("incomplete THS page")
    return pages, result


def flow_frame(session, headers, progress=None):
    import pandas as pd

    records = []
    pages = previous = None
    page = 1
    while pages is None or page <= pages:
        if progress is not None:
            progress.update(order="code_desc", stage="request", page=page)
        text = _get(session, _FLOW_URL.format(page), headers=headers())
        if progress is not None:
            progress.update(stage="decode")
        pages, rows = flow_page(text, page, pages)
        if progress is not None:
            progress.update(pages=pages)
        for row in rows:
            code = row["股票代码"]
            if previous is not None and code >= previous:
                raise ValueError("duplicate or non-descending THS code")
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
