"""Static capabilities: a provider string cannot import or execute arbitrary code."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from typing import Callable

from .adapters import local
from .contracts import DailyBar, Dataset, Model, Moneyflow, News, Quote, Session


@dataclass(frozen=True)
class Capability:
    dataset: Dataset
    adapter: Callable[[local.Raw, datetime], Model]
    model: type[Model]
    clock: str
    permission: str
    pagination: str
    markets: tuple[str, ...] = ("SH", "SZ", "BJ")
    # None means unverified, not unlimited or instantaneous.
    quota_per_minute: int | None = None
    latency_seconds: int | None = None

    @property
    def fields(self) -> tuple[str, ...]:
        return tuple(self.model.model_fields)


SOURCES = MappingProxyType({
    local.SPOT: Capability("quote", local.quote, Quote, "provider_clock", "akshare", "sdk"),
    local.FLOW: Capability("moneyflow", local.moneyflow, Moneyflow, "collection_only", "akshare", "sdk"),
    local.DAILY: Capability("daily", local.daily, DailyBar, "session", "tushare_token", "by_date"),
    local.NEWS: Capability("news", local.news, News, "provider", "akshare", "by_stock"),
    local.CALENDAR: Capability("calendar", local.calendar, Session, "session", "tushare_token", "by_year", ("SSE",)),
})


def resolve(provider: str, dataset: Dataset) -> Capability:
    source = SOURCES.get(provider)
    if source is None or source.dataset != dataset:
        raise ValueError("unsupported_provider_or_dataset")
    return source
