"""Tests for ``interloper_toolkit.recipe.dates`` and the date ranges it resolves."""

from datetime import UTC, date, datetime
from typing import get_args

import pytest

from interloper_toolkit.recipe.dates import today_in
from interloper_toolkit.recipe.model import DateRange, RecipeError, RelativeRange

MONDAY = date(2026, 12, 7)


@pytest.mark.parametrize(
    ("relative", "expected"),
    [
        ("last_7_days", (date(2026, 11, 30), date(2026, 12, 6))),
        ("yesterday", (date(2026, 12, 6), date(2026, 12, 6))),
        ("previous_week", (date(2026, 11, 30), date(2026, 12, 6))),
        ("previous_month", (date(2026, 11, 1), date(2026, 11, 30))),
        ("month_to_date", (date(2026, 12, 1), date(2026, 12, 6))),
        ("year_to_date", (date(2026, 1, 1), date(2026, 12, 6))),
        ("last_90_days", (date(2026, 9, 8), date(2026, 12, 6))),
    ],
)
def test_relative_ranges(relative, expected):
    assert DateRange(relative=relative).resolve(today=MONDAY) == expected


def test_previous_month_across_a_year_boundary():
    assert DateRange(relative="previous_month").resolve(today=date(2026, 1, 15)) == (
        date(2025, 12, 1),
        date(2025, 12, 31),
    )


def test_explicit_range_is_returned_as_given():
    explicit = DateRange(start=date(2026, 11, 1), end=date(2026, 11, 5))
    assert explicit.resolve(today=MONDAY) == (date(2026, 11, 1), date(2026, 11, 5))


def test_month_to_date_on_the_first_has_no_complete_day():
    with pytest.raises(RecipeError, match="no complete day yet this month"):
        DateRange(relative="month_to_date").resolve(today=date(2026, 12, 1))


def test_explicit_range_reaching_today_is_refused():
    with pytest.raises(RecipeError, match="before today"):
        DateRange(start=date(2026, 12, 1), end=MONDAY).resolve(today=MONDAY)


@pytest.mark.parametrize("relative", get_args(RelativeRange))
def test_every_relative_range_resolves_to_complete_days(relative):
    start, end = DateRange(relative=relative).resolve(today=MONDAY)
    assert start <= end < MONDAY


def test_today_follows_org_timezone():
    assert today_in("Europe/Berlin", now=datetime(2026, 12, 6, 23, 30, tzinfo=UTC)) == date(2026, 12, 7)
