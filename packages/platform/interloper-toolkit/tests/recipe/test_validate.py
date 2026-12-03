"""Tests for ``interloper_toolkit.recipe.validate``."""

from datetime import date
from typing import Literal

import pytest
from interloper import Schema
from interloper.semantics import dimension, metric, semantics_of
from pydantic import Field

from interloper_toolkit.recipe.model import DateRange, Filter, Recipe, Sort
from interloper_toolkit.recipe.validate import RecipeError, ValidatedRecipe, Vocabulary

TODAY = date(2026, 12, 7)


def _dim(comparable: bool = True):
    return Field(default=None, json_schema_extra=dimension(comparable=comparable))


def _metric(unit: Literal["count", "money"], comparable: bool = True):
    return Field(default=None, json_schema_extra=metric(unit=unit, comparable=comparable))


class FacebookFact(Schema):
    date: str | None = _dim()
    account_id: str | None = _dim()
    campaign_id: str | None = _dim()
    currency: str | None = _dim()
    impressions: int | None = _metric("count")
    clicks: int | None = _metric("count")
    cost: float | None = _metric("money")
    purchases: int | None = _metric("count")
    revenue: float | None = _metric("money")


class BingFact(Schema):
    date: str | None = _dim()
    account_id: str | None = _dim()
    campaign_id: str | None = _dim()
    currency: str | None = _dim()
    impressions: int | None = _metric("count")
    clicks: int | None = _metric("count")
    cost: float | None = _metric("money")
    conversions: int | None = _metric("count", comparable=False)
    conversion_value: float | None = _metric("money", comparable=False)


class DimCampaigns(Schema):
    campaign_id: str | None = _dim()
    campaign_name: str | None = _dim()
    status: str | None = _dim(comparable=False)
    objective: str | None = _dim(comparable=False)
    campaign_type: str | None = _dim(comparable=False)


class DimAccounts(Schema):
    account_id: str | None = _dim()
    account_name: str | None = _dim()
    currency: str | None = _dim()


def _merge(*schemas):
    merged = {}
    for schema in schemas:
        merged.update(semantics_of(schema))
    return merged


VOCABULARY = Vocabulary(
    platforms={
        "facebook_ads": _merge(FacebookFact, DimCampaigns, DimAccounts),
        "bing_ads": _merge(BingFact, DimCampaigns, DimAccounts),
    }
)


def _recipe(**fields):
    fields.setdefault("metrics", ["cost"])
    fields.setdefault("date_range", DateRange(relative="last_7_days"))
    return Recipe(**fields)


def _validate(recipe, max_days=400):
    return ValidatedRecipe.from_recipe(recipe, vocabulary=VOCABULARY, max_days=max_days, today=TODAY)


def test_unknown_metric_is_refused():
    with pytest.raises(RecipeError, match="nope") as error:
        _validate(_recipe(metrics=["nope"]))
    assert "clicks" in str(error.value) and "roas" in str(error.value)


def test_conversions_refused_cross_platform():
    with pytest.raises(RecipeError, match=r"conversions.*platform-only"):
        _validate(_recipe(platforms=["facebook_ads", "bing_ads"], metrics=["conversions"]))


def test_conversions_allowed_single_platform():
    assert _validate(_recipe(platforms=["bing_ads"], metrics=["conversions"])).platforms == ["bing_ads"]


def test_status_dimension_refused_cross_platform():
    with pytest.raises(RecipeError, match=r"status.*platform-only"):
        _validate(_recipe(dimensions=["status"]))


def test_unpublished_comparable_base_metric_is_allowed():
    validated = _validate(_recipe(metrics=["purchases"]))
    assert validated.platforms == ["bing_ads", "facebook_ads"]


def test_base_metric_no_platform_publishes_is_refused():
    with pytest.raises(RecipeError, match="purchases"):
        _validate(_recipe(platforms=["bing_ads"], metrics=["purchases"]))


def test_derived_metric_needs_its_inputs():
    with pytest.raises(RecipeError, match="revenue"):
        _validate(_recipe(platforms=["bing_ads"], metrics=["roas"]))
    with pytest.raises(RecipeError, match=r"bing_ads|platform"):
        _validate(_recipe(metrics=["roas"]))
    assert _validate(_recipe(metrics=["roas"], dimensions=["platform"])).platforms == ["bing_ads", "facebook_ads"]


def test_derived_metric_on_a_platform_with_inputs():
    assert _validate(_recipe(platforms=["facebook_ads"], metrics=["roas", "ctr"])).platforms == ["facebook_ads"]


def test_conversion_roas_is_platform_only():
    bing = _validate(_recipe(platforms=["bing_ads"], metrics=["conversion_roas"]))
    assert bing.money_metrics == {"conversion_roas"}
    with pytest.raises(RecipeError, match=r"conversion_roas.*platform-only"):
        _validate(_recipe(metrics=["conversion_roas"]))
    with pytest.raises(RecipeError, match="conversion_value"):
        _validate(_recipe(platforms=["facebook_ads"], metrics=["conversion_roas"]))
    by_platform = _validate(_recipe(metrics=["conversion_roas"], dimensions=["platform"]))
    assert by_platform.platforms == ["bing_ads", "facebook_ads"]
    with pytest.raises(RecipeError, match="conversion_value"):
        _validate(_recipe(platforms=["facebook_ads"], metrics=["conversion_roas"], dimensions=["platform"]))


def test_range_longer_than_max_days_refused():
    with pytest.raises(RecipeError, match="400"):
        _validate(_recipe(date_range=DateRange(start=date(2025, 1, 1), end=date(2026, 11, 1))), max_days=400)


def test_unknown_platform_refused():
    with pytest.raises(RecipeError, match="tiktok_ads"):
        _validate(_recipe(platforms=["tiktok_ads"]))


def test_platforms_none_means_all():
    assert _validate(_recipe()).platforms == sorted(VOCABULARY.platforms)


def test_dates_are_resolved():
    validated = _validate(_recipe())
    assert (validated.start, validated.end) == (date(2026, 11, 30), date(2026, 12, 6))


def test_money_metrics():
    validated = _validate(_recipe(platforms=["facebook_ads"], metrics=["cost", "clicks", "cpc", "ctr", "roas"]))
    assert validated.money_metrics == {"cost", "cpc", "roas"}


def test_date_grain_is_accepted_only_on_date():
    _validate(_recipe(dimensions=["date:week", "campaign_name"]))
    with pytest.raises(RecipeError, match="grain"):
        _validate(_recipe(dimensions=["campaign_name:week"]))
    with pytest.raises(RecipeError, match="grain"):
        _validate(_recipe(dimensions=["date:year"]))


def test_filter_on_non_comparable_dimension_refused_cross_platform():
    objective = Filter(dimension="objective", op="eq", value="x")
    with pytest.raises(RecipeError, match=r"objective.*platform-only"):
        _validate(_recipe(filters=[objective]))
    _validate(_recipe(platforms=["bing_ads"], filters=[objective]))


def test_filter_value_shape():
    with pytest.raises(RecipeError, match="list"):
        _validate(_recipe(filters=[Filter(dimension="campaign_name", op="in", value="a")]))
    with pytest.raises(RecipeError, match="single"):
        _validate(_recipe(filters=[Filter(dimension="campaign_name", op="eq", value=["a"])]))


def test_filter_on_metric_refused():
    with pytest.raises(RecipeError, match="not a dimension"):
        _validate(_recipe(filters=[Filter(dimension="cost", op="eq", value="1")]))


def test_sort_must_name_a_selected_column():
    _validate(_recipe(sort=[Sort(field="cost")]))
    with pytest.raises(RecipeError, match="sort"):
        _validate(_recipe(sort=[Sort(field="clicks")]))


def test_limit_must_be_positive():
    with pytest.raises(RecipeError, match="limit"):
        _validate(_recipe(limit=0))


def test_duplicates_and_conflicting_grains_refused():
    with pytest.raises(RecipeError, match="metric 'cost'"):
        _validate(_recipe(metrics=["cost", "cost"]))
    with pytest.raises(RecipeError, match="dimension 'campaign_name'"):
        _validate(_recipe(dimensions=["campaign_name", "campaign_name"]))
    with pytest.raises(RecipeError, match="dimension 'date'"):
        _validate(_recipe(dimensions=["date", "date:week"]))


def test_empty_grain_refused():
    with pytest.raises(RecipeError, match="date:"):
        _validate(_recipe(dimensions=["date:"]))


def test_unknown_dimension_refused():
    with pytest.raises(RecipeError, match=r"nope.*available"):
        _validate(_recipe(dimensions=["nope"]))


def test_empty_metrics_refused():
    with pytest.raises(RecipeError, match="at least one metric"):
        _validate(_recipe(metrics=[]))


def test_empty_platforms_refused():
    with pytest.raises(RecipeError, match="no platforms"):
        _validate(_recipe(platforms=[]))


def test_start_after_end_refused():
    with pytest.raises(RecipeError, match="after end"):
        _validate(_recipe(date_range=DateRange(start=date(2026, 11, 5), end=date(2026, 11, 1))))


def test_filter_on_date_points_to_date_range():
    with pytest.raises(RecipeError, match="set date_range"):
        _validate(_recipe(filters=[Filter(dimension="date", op="eq", value="2026-12-01")]))
