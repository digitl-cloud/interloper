"""Tests for ``interloper_toolkit.recipe.result``: columns, currency checks and truncation, on DuckDB rows."""

import datetime as dt

import pytest

from interloper_toolkit.recipe import RecipeError
from interloper_toolkit.recipe.model import Sort


def _column(result, name: str):
    return next(c for c in result.columns if c.name == name)


def test_result_echoes_range_platforms_and_recipe(warehouse):
    result = warehouse().run(metrics=["cost"])
    assert (result.start, result.end) == (dt.date(2026, 11, 1), dt.date(2026, 11, 2))
    assert result.platforms == ["bing_ads", "facebook_ads"]
    assert result.recipe.metrics == ["cost"]
    assert not result.truncated


def test_column_labels_roles_and_units(warehouse):
    result = warehouse().run(
        platforms=["facebook_ads"],
        metrics=["cost", "clicks", "ctr", "cpc", "roas"],
        dimensions=["platform", "date:week"],
    )
    described = [(c.name, c.label, c.role, c.unit) for c in result.columns]
    assert described == [
        ("platform", "Platform", "dimension", None),
        ("date", "Week", "dimension", None),
        ("cost", "Cost", "metric", "money"),
        ("clicks", "Clicks", "metric", "count"),
        ("ctr", "CTR", "metric", "ratio"),
        ("cpc", "CPC", "metric", "money"),
        ("roas", "ROAS", "metric", "ratio"),
    ]


def test_unavailable_on_names_platforms_that_do_not_publish(warehouse):
    seeded = warehouse()
    result = seeded.run(metrics=["cost", "purchases"], dimensions=["account_name"])
    assert _column(result, "purchases").unavailable_on == ["bing_ads"]
    assert _column(result, "account_name").unavailable_on == ["bing_ads"]
    assert _column(result, "cost").unavailable_on == []
    roas = seeded.run(metrics=["roas"], dimensions=["platform"])
    assert _column(roas, "roas").unavailable_on == ["bing_ads"]
    assert _column(roas, "platform").unavailable_on == []


def test_single_currency_is_set_on_money_columns(warehouse):
    result = warehouse().run(platforms=["facebook_ads"], metrics=["cost", "cpc", "ctr", "clicks"])
    currencies = {c.name: c.currency for c in result.columns}
    assert currencies == {"cost": "EUR", "cpc": "EUR", "ctr": None, "clicks": None}
    assert result.rows == [{"cost": 300.0, "cpc": 3.0, "ctr": pytest.approx(100 / 2200), "clicks": 100}]


def test_mixed_currencies_refused(warehouse):
    seeded = warehouse(b_currency="CHF")
    with pytest.raises(RecipeError, match=r"^cost mixes CHF and EUR; add 'currency' as a dimension$"):
        seeded.run(platforms=["facebook_ads"], metrics=["cost"])
    with pytest.raises(RecipeError, match="cpc mixes CHF and EUR"):
        seeded.run(platforms=["facebook_ads"], metrics=["cpc"])


def test_mixed_currencies_across_rows_refused(warehouse):
    with pytest.raises(RecipeError, match="cost mixes CHF and EUR"):
        warehouse(b_currency="CHF").run(platforms=["facebook_ads"], metrics=["cost"], dimensions=["account_id"])


def test_mixed_currencies_refused_beyond_the_limit(warehouse):
    with pytest.raises(RecipeError, match="mixes"):
        warehouse(b_currency="CHF").run(platforms=["facebook_ads"], metrics=["cost"], dimensions=["date"], limit=1)


def test_missing_currency_mixed_with_one_refused(warehouse):
    seeded = warehouse(b_currency=None)
    with pytest.raises(RecipeError, match="cost mixes EUR and no currency"):
        seeded.run(platforms=["facebook_ads"], metrics=["cost"])
    with pytest.raises(RecipeError, match="cost mixes EUR and no currency"):
        seeded.run(platforms=["facebook_ads"], metrics=["cost"], dimensions=["account_id"])


def test_currency_dimension_leaves_column_currency_unset(warehouse):
    result = warehouse(b_currency="CHF").run(
        platforms=["facebook_ads"], metrics=["cost", "cpc"], dimensions=["currency"], sort=[Sort(field="currency")]
    )
    assert result.rows == [
        {"currency": "EUR", "cost": 200.0, "cpc": 5.0},
        {"currency": "CHF", "cost": 100.0, "cpc": 100.0 / 60},
    ]
    assert _column(result, "cost").currency is None
    assert _column(result, "cpc").currency is None


def test_truncated_when_over_max_rows(warehouse):
    seeded = warehouse()
    capped = seeded.run(max_rows=2, metrics=["cost"], dimensions=["campaign_id"], sort=[Sort(field="cost")])
    assert capped.truncated
    assert capped.rows == [{"campaign_id": "c1", "cost": 200.0}, {"campaign_id": "c2", "cost": 100.0}]
    over_cap = seeded.run(max_rows=2, metrics=["cost"], dimensions=["campaign_id"], limit=3)
    assert over_cap.truncated
    assert len(over_cap.rows) == 2
    full = seeded.run(max_rows=4, metrics=["cost"], dimensions=["campaign_id"])
    assert not full.truncated
    assert len(full.rows) == 4


def test_own_limit_is_not_truncation(warehouse):
    result = warehouse().run(metrics=["cost"], dimensions=["campaign_id"], sort=[Sort(field="cost")], limit=1)
    assert result.rows == [{"campaign_id": "c1", "cost": 200.0}]
    assert not result.truncated
