"""Raw AkShare/Tushare payloads in; normalized domain rows out. No writes."""
from __future__ import annotations

from datetime import date, datetime
from typing import Any, Mapping

from ..contracts import DailyBar, Moneyflow, News, Quote, Session
from ..units import convert, stock_code, timestamp

SPOT = "akshare_stock_zh_a_spot"
FLOW = "akshare_ths_stock_fund_flow_individual"
DAILY = "tushare_daily"
NEWS = "akshare_stock_news_em"
CALENDAR = "tushare.trade_cal"
Raw = Mapping[str, Any]


def _text(value: Any, size: int) -> str | None:
    clean = str(value).strip()
    return None if clean.lower() in {"", "none", "nan", "<na>"} else clean[:size]


def yuan(value: Any) -> float | None:
    return convert(value, "CNY", "CNY", allow_suffix=True)


def points(value: Any) -> float | None:
    return convert(value, "pp", "pp", allow_suffix=True)


def shares(value: Any, unit: str) -> int:
    quantity = convert(value, unit, "shares")
    if quantity is None or not quantity.is_integer():
        raise ValueError("invalid_volume")
    return int(quantity)


def quote(row: Raw, received: datetime) -> Quote:
    source = str(row.get("代码")).strip()
    clock = timestamp(row.get("时间戳"), day_from=received)
    return Quote(
        code=stock_code(source), source_code=source, name=_text(row.get("名称"), 64),
        trade_date=clock.date(), source_time=clock,
        latest_price=yuan(row.get("最新价")), change_amount=yuan(row.get("涨跌额")),
        pct_chg=points(row.get("涨跌幅")), bid_price=yuan(row.get("买入")),
        ask_price=yuan(row.get("卖出")), pre_close=yuan(row.get("昨收")),
        open_price=yuan(row.get("今开")), high_price=yuan(row.get("最高")),
        low_price=yuan(row.get("最低")), volume=shares(row.get("成交量"), "shares"),
        amount=yuan(row.get("成交额")),
    )


def moneyflow(row: Raw, received: datetime) -> Moneyflow:
    source = str(row.get("股票代码")).strip()
    # THS 即时 has no verified vendor timestamp. Never promote a request clock.
    return Moneyflow(
        code=stock_code(source), source_code=source, name=_text(row.get("股票简称"), 64),
        trade_date=received.date(), source_time=None,
        latest_price=yuan(row.get("最新价")), pct_chg=points(row.get("涨跌幅")),
        turnover_rate=points(row.get("换手率")), inflow_amount=yuan(row.get("流入资金")),
        outflow_amount=yuan(row.get("流出资金")), net_amount=yuan(row.get("净额")),
        amount=yuan(row.get("成交额")),
    )


def _day(value: Any) -> date:
    text = str(value)
    if len(text) == 8 and text.isdigit():
        text = f"{text[:4]}-{text[4:6]}-{text[6:]}"
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise ValueError("invalid_date") from None


def daily(row: Raw, received: datetime) -> DailyBar:
    source = str(row.get("ts_code")).strip()
    return DailyBar(
        code=stock_code(source), source_code=source, trade_date=_day(row.get("trade_date")),
        source_time=None,  # Only the trading session is supplied by Tushare daily.
        open=yuan(row.get("open")), high=yuan(row.get("high")),
        low=yuan(row.get("low")), close=yuan(row.get("close")),
        volume=shares(row.get("vol"), "lots"),
        amount=convert(row.get("amount"), "kCNY", "CNY"),
    )


def news(row: Raw, received: datetime) -> News:
    # Use the queried stock code, never infer entity relevance from text.
    return News(
        code=stock_code(row.get("code")),
        source_time=timestamp(row.get("datetime")), title=str(row.get("title") or "").strip(),
        publisher=str(row.get("source") or "").strip(), url=str(row.get("url") or "").strip(),
    )


def calendar(row: Raw, received: datetime) -> Session:
    if str(row.get("is_open")) not in {"0", "1"}:
        raise ValueError("invalid_session")
    return Session(
        cal_date=_day(row.get("cal_date")), exchange=row.get("exchange"),
        is_open=str(row["is_open"]) == "1",
    )
