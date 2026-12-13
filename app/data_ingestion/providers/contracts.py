"""Versioned models of one provider response, never a union of snapshots."""
from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, time, timedelta
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.shared.market_clock import to_shanghai_wall_clock
from .units import stock_code

CONTRACT = "cn-source-v1"
Dataset = Literal["quote", "moneyflow", "daily", "news", "calendar"]


def fingerprint(obj: Any) -> str:
    raw = json.dumps(obj, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


class Model(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False, strict=True)


class Session(Model):
    cal_date: date
    is_open: bool
    exchange: Literal["SSE"] = "SSE"


class SourceQuery(Model):
    dataset: Dataset
    decision_at: datetime
    universe: frozenset[str]
    sessions: tuple[Session, ...] = ()

    @field_validator("decision_at")
    @classmethod
    def local_time(cls, value: datetime) -> datetime:
        return to_shanghai_wall_clock(value)

    @field_validator("universe")
    @classmethod
    def normalize(cls, values: frozenset[str]) -> frozenset[str]:
        return frozenset(stock_code(code) for code in values)

    @model_validator(mode="after")
    def valid_scope(self) -> SourceQuery:
        if self.dataset != "calendar" and not self.universe:
            raise ValueError("empty_universe")
        if len({s.cal_date for s in self.sessions}) != len(self.sessions):
            raise ValueError("duplicate_session")
        return self

    @property
    def universe_id(self) -> str:
        if self.dataset == "calendar":
            return fingerprint(sorted(str(s.cal_date) for s in self.sessions))
        return fingerprint(sorted(self.universe))

    def reference_day(self) -> date:
        calendar = {s.cal_date: s.is_open for s in self.sessions}
        current = self.decision_at.date()
        while current in calendar:
            if calendar[current] and (current < self.decision_at.date() or self.decision_at.time() >= time(15, 5)):
                return current
            current -= timedelta(days=1)
        raise ValueError("missing_calendar")


class StockData(Model):
    code: str
    source_code: str
    source_time: datetime | None
    trade_date: date
    name: str | None = None


class Quote(StockData):
    source_time: datetime
    latest_price: float = Field(gt=0)
    pct_chg: float
    amount: float = Field(ge=0)
    volume: int = Field(ge=0)
    pre_close: float = Field(gt=0)
    open_price: float | None = Field(default=None, ge=0)
    high_price: float | None = Field(default=None, ge=0)
    low_price: float | None = Field(default=None, ge=0)
    bid_price: float | None = Field(default=None, ge=0)
    ask_price: float | None = Field(default=None, ge=0)
    change_amount: float | None = None


class Moneyflow(StockData):
    net_amount: float
    amount: float = Field(ge=0)
    turnover_rate: float | None = None
    latest_price: float | None = None
    pct_chg: float | None = None
    inflow_amount: float | None = None
    outflow_amount: float | None = None


class DailyBar(StockData):
    open: float = Field(gt=0)
    high: float = Field(gt=0)
    low: float = Field(gt=0)
    close: float = Field(gt=0)
    volume: int = Field(ge=0)
    amount: float = Field(ge=0)

    @model_validator(mode="after")
    def prices(self) -> DailyBar:
        if not (self.low <= min(self.open, self.close) <= max(self.open, self.close) <= self.high):
            raise ValueError("invalid_ohlc")
        return self


class News(Model):
    code: str
    title: str = Field(min_length=1, max_length=1024)
    url: str = Field(pattern=r"^https?://[^ /]+", max_length=4096)
    source_time: datetime
    publisher: str = Field(min_length=1, max_length=256)


class Batch(Model):
    contract_version: Literal["cn-source-v1"] = CONTRACT
    provider: str
    dataset: Dataset
    batch_id: str = Field(min_length=1, max_length=128)
    universe_id: str
    decision_at: datetime
    source_time: datetime | None
    received_at: datetime
    time_quality: Literal["provider", "provider_clock", "session", "collection_only", "unknown"]
    units: dict[str, str]
    adjustment: Literal["unadjusted", "not_applicable"]
    expected: int
    covered: int
    coverage: float
    payload_hash: str
    status: Literal["accepted", "diagnostic", "rejected"]
    reason: str | None
    rejected: dict[str, int]
    rows: tuple[Quote | Moneyflow | DailyBar | News | Session, ...]

    def summary(self) -> dict[str, Any]:
        return self.model_dump(mode="json", exclude={"rows"})
