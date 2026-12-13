"""One-use handoff of raw SQL rows inside a single paired REPEATABLE READ."""
from __future__ import annotations

from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from app.stock_selection.repository import SelectionRepository


# MySQL dictionary cursors normally return scalar columns. Keep those shared;
# isolate any nested mutable values from custom cursors/future JSON decoders.
_IMMUTABLE = {str, int, float, bool, bytes, Decimal, date, datetime, type(None)}


def _copy_row(row: dict[str, Any]) -> dict[str, Any]:
    result = row.copy()
    for key, value in row.items():
        if type(value) not in _IMMUTABLE:
            result[key] = deepcopy(value)
    return result


class PairedCandidateRows:
    """Forward everything except one matching read. Never cache scored candidates.

    Only the first leg may prime the handoff. The second leg consumes the rows,
    releasing them immediately. On mismatch discard the old rows before loading
    replacements, so we never retain two full source responses in this object.
    """

    def __init__(self, base: SelectionRepository, decision: datetime):
        self._base = base
        self._decision = decision
        self._params: dict[str, Any] | None = None
        self._rows: list[dict[str, Any]] | None = None
        self._first_leg = True
        self.reused = False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._base, name)

    def next_leg(self) -> None:
        self._first_leg = False

    def clear(self) -> None:
        self._first_leg = False
        self._params = None
        self._rows = None

    def load_candidate_rows(self, **params: Any) -> list[dict[str, Any]]:
        if params.get("decision_as_of") != self._decision:
            self.clear()
            return self._base.load_candidate_rows(**params)
        if self._first_leg and self._params is None:
            self._params = deepcopy(params)
            self._rows = self._base.load_candidate_rows(**params)
            return [_copy_row(row) for row in self._rows]
        if not self._first_leg and self._rows is not None:
            if self._params == params and all(
                type(value) is type(self._params[key]) for key, value in params.items()
            ):
                rows = self._rows
                self.clear()
                self.reused = True
                return rows
            self.clear()
        return self._base.load_candidate_rows(**params)
