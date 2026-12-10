"""Tests for ``interloper_toolkit.recipe.model``."""

from datetime import date

import pytest
from pydantic import ValidationError

from interloper_toolkit.recipe.model import DERIVED, DateRange, Filter, Recipe, Sort


def test_recipe_round_trips_json():
    recipe = Recipe(
        platforms=["facebook_ads"],
        metrics=["cost", "roas"],
        dimensions=["date:week", "campaign_id"],
        filters=[Filter(dimension="campaign_name", op="in", value=["a", "b"])],
        date_range=DateRange(start=date(2026, 11, 1), end=date(2026, 11, 30)),
        sort=[Sort(field="cost")],
        limit=10,
    )
    assert Recipe.model_validate_json(recipe.model_dump_json()) == recipe


def test_date_range_needs_exactly_one_form():
    with pytest.raises(ValidationError):
        DateRange()
    with pytest.raises(ValidationError):
        DateRange(relative="yesterday", start=date(2026, 1, 1), end=date(2026, 1, 2))
    with pytest.raises(ValidationError):
        DateRange(start=date(2026, 1, 1))


def test_derived_metrics():
    assert set(DERIVED) == {"ctr", "cpc", "cpm", "roas", "cpa", "conversion_roas"}
    assert (DERIVED["cpm"].numerator, DERIVED["cpm"].denominator, DERIVED["cpm"].scale) == ("cost", "impressions", 1000)


def test_relative_recipe_round_trips_json():
    recipe = Recipe(metrics=["cost"], date_range=DateRange(relative="last_7_days"))
    assert Recipe.model_validate_json(recipe.model_dump_json()) == recipe


@pytest.mark.parametrize(
    "payload",
    [
        {"metrics": ["cost"], "date_range": {"relative": "yesterday"}, "dimension": ["date"]},
        {"metrics": ["cost"], "date_range": {"relative": "yesterday"}, "filter": []},
        {"metrics": ["cost"], "date_range": {"time_range": "yesterday"}},
        {"metrics": ["cost"], "date_range": {"relative": "yesterday"}, "sort": [{"field": "cost", "sort_by": 1}]},
        {
            "metrics": ["cost"],
            "date_range": {"relative": "yesterday"},
            "filters": [{"dimension": "a", "op": "eq", "value": "b", "extra": 1}],
        },
    ],
)
def test_unknown_keys_are_refused(payload):
    with pytest.raises(ValidationError):
        Recipe.model_validate(payload)


def test_a_derived_metric_writes_its_formula_with_its_scale():
    assert DERIVED["roas"].formula == "revenue / cost"
    assert DERIVED["cpm"].formula == "cost / impressions × 1000"
