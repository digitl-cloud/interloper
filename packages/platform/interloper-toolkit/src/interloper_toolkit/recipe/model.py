"""The recipe: a structured, JSON-serialisable question over an organisation's star schema views."""

from __future__ import annotations

from datetime import date, timedelta
from typing import Literal

import ibis
from pydantic import BaseModel, ConfigDict, Field, model_validator

RelativeRange = Literal[
    "yesterday",
    "last_7_days",
    "last_14_days",
    "last_28_days",
    "last_30_days",
    "last_90_days",
    "previous_week",
    "previous_month",
    "month_to_date",
    "year_to_date",
]
_LAST_N: dict[RelativeRange, int] = {
    "last_7_days": 7,
    "last_14_days": 14,
    "last_28_days": 28,
    "last_30_days": 30,
    "last_90_days": 90,
}


class RecipeError(ValueError):
    """A recipe that cannot run; the message says what to change."""


class DateRange(BaseModel):
    """Either a relative range or an explicit inclusive ``start`` and ``end``."""

    model_config = ConfigDict(extra="forbid")

    relative: RelativeRange | None = None
    start: date | None = None
    end: date | None = None

    @model_validator(mode="after")
    def _exactly_one_form(self) -> DateRange:
        """Check the range takes exactly one form, an explicit one with both bounds.

        Returns:
            The range, unchanged.

        Raises:
            ValueError: Both forms or neither are given, or an explicit range lacks a bound.
        """
        explicit = self.start is not None or self.end is not None
        if (self.relative is None) == (not explicit):
            raise ValueError("give either relative, or start and end")
        if explicit and (self.start is None or self.end is None):
            raise ValueError("an explicit range needs both start and end")
        return self

    def resolve(self, *, today: date) -> tuple[date, date]:
        """Resolve the range to inclusive ``(start, end)`` days, today excluded.

        Args:
            today: The organisation's current date; the range ends before it.

        Returns:
            The first and last day, both included.

        Raises:
            RecipeError: The range holds no complete day, or an explicit range is reversed or reaches today.
        """
        yesterday = today - timedelta(days=1)
        if self.relative is None:
            assert self.start is not None and self.end is not None
            if self.start > self.end:
                raise RecipeError(f"date_range start {self.start} is after end {self.end}")
            if self.end >= today:
                raise RecipeError(f"date_range end must be before today ({today}): today is not complete yet")
            return self.start, self.end
        relative = self.relative
        if relative == "yesterday":
            return yesterday, yesterday
        if relative == "previous_week":
            monday = today - timedelta(days=today.weekday())
            return monday - timedelta(days=7), monday - timedelta(days=1)
        if relative == "previous_month":
            last = today.replace(day=1) - timedelta(days=1)
            return last.replace(day=1), last
        if relative == "month_to_date":
            if today.day == 1:
                raise RecipeError("month_to_date has no complete day yet this month: use previous_month")
            return today.replace(day=1), yesterday
        if relative == "year_to_date":
            if today.timetuple().tm_yday == 1:
                raise RecipeError("year_to_date has no complete day yet this year: use last_30_days")
            return today.replace(month=1, day=1), yesterday
        return today - timedelta(days=_LAST_N[relative]), yesterday


class Filter(BaseModel):
    """Keep rows whose dimension matches."""

    model_config = ConfigDict(extra="forbid")

    dimension: str
    op: Literal["eq", "neq", "in", "contains", "not_contains"]
    value: str | list[str]

    def condition(self, column: ibis.Value) -> ibis.BooleanValue:
        """Build the filter's condition on its column; ``neq`` and ``not_contains`` keep rows where it is NULL.

        Args:
            column: The filtered column, compared as text.

        Returns:
            The condition.
        """
        text = column.cast("string")
        if self.op == "in":
            return text.isin([ibis.literal(value) for value in self.value])
        if self.op == "eq":
            return text == self.value
        if self.op == "neq":
            return text.isnull() | (text != self.value)
        contains = text.lower().contains(str(self.value).lower())
        return contains if self.op == "contains" else text.isnull() | ~contains


class Sort(BaseModel):
    """Order the result by a selected metric or dimension."""

    model_config = ConfigDict(extra="forbid")

    field: str
    desc: bool = True


class Recipe(BaseModel):
    """What to compute. ``platforms=None`` means every platform the organisation has."""

    model_config = ConfigDict(extra="forbid")

    platforms: list[str] | None = None
    metrics: list[str]
    dimensions: list[str] = Field(default_factory=list)
    filters: list[Filter] = Field(default_factory=list)
    date_range: DateRange
    sort: list[Sort] = Field(default_factory=list)
    limit: int | None = None


class DerivedMetric(BaseModel):
    """A ratio of two base metrics, computed after they are summed."""

    label: str
    numerator: str
    denominator: str
    scale: float = 1.0

    @property
    def formula(self) -> str:
        """Write the metric's formula.

        Returns:
            Such as ``cost / purchases``, with ``× <scale>`` when it is scaled.
        """
        ratio = f"{self.numerator} / {self.denominator}"
        return ratio if self.scale == 1 else f"{ratio} × {self.scale:g}"


DERIVED: dict[str, DerivedMetric] = {
    "ctr": DerivedMetric(label="CTR", numerator="clicks", denominator="impressions"),
    "cpc": DerivedMetric(label="CPC", numerator="cost", denominator="clicks"),
    "cpm": DerivedMetric(label="CPM", numerator="cost", denominator="impressions", scale=1000.0),
    "roas": DerivedMetric(label="ROAS", numerator="revenue", denominator="cost"),
    "cpa": DerivedMetric(label="CPA", numerator="cost", denominator="purchases"),
    "conversion_roas": DerivedMetric(label="Conversion ROAS", numerator="conversion_value", denominator="cost"),
}
