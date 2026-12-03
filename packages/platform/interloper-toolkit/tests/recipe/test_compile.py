"""Tests for ``interloper_toolkit.recipe.compile``: the query's numbers, run on DuckDB, compiled for BigQuery too."""

import datetime as dt

import ibis
import pytest

from interloper_toolkit.recipe import Filter, RecipeError, Sort


def test_cross_platform_cost_total(warehouse):
    result = warehouse().run(metrics=["cost", "clicks"])
    assert result.rows == [{"cost": 350.0, "clicks": 120}]


def test_purchases_total_over_publishing_platforms_only(warehouse):
    seeded = warehouse()
    result = seeded.run(metrics=["purchases", "cost"])
    assert result.rows == [{"purchases": 6, "cost": 350.0}]
    assert next(c for c in result.columns if c.name == "purchases").unavailable_on == ["bing_ads"]

    by_platform = seeded.run(metrics=["purchases"], dimensions=["platform"], sort=[Sort(field="platform", desc=False)])
    assert by_platform.rows == [
        {"platform": "bing_ads", "purchases": None},
        {"platform": "facebook_ads", "purchases": 6},
    ]


def test_group_by_platform_and_week(warehouse):
    result = warehouse().run(
        metrics=["cost"],
        dimensions=["platform", "date:week"],
        sort=[Sort(field="platform", desc=False), Sort(field="date:week", desc=False)],
    )
    # 2026-11-01 is a Sunday, so it belongs to the ISO week starting Monday 2026-10-26
    assert result.rows == [
        {"platform": "bing_ads", "date": dt.date(2026, 10, 26), "cost": 20.0},
        {"platform": "bing_ads", "date": dt.date(2026, 11, 2), "cost": 30.0},
        {"platform": "facebook_ads", "date": dt.date(2026, 10, 26), "cost": 150.0},
        {"platform": "facebook_ads", "date": dt.date(2026, 11, 2), "cost": 150.0},
    ]


def test_derived_metric_is_ratio_of_sums(warehouse):
    result = warehouse().run(platforms=["facebook_ads"], metrics=["ctr", "cpm"])
    assert result.rows[0]["ctr"] == pytest.approx(100 / 2200)
    assert result.rows[0]["cpm"] == pytest.approx(300 / 2200 * 1000)


def test_derived_metric_zero_denominator_is_null(warehouse):
    result = warehouse().run(
        platforms=["facebook_ads"],
        metrics=["ctr", "roas"],
        filters=[Filter(dimension="campaign_id", op="eq", value="c4")],
    )
    assert result.rows == [{"ctr": None, "roas": None}]


def test_derived_metric_missing_input_is_null_with_platform_dimension(warehouse):
    result = warehouse().run(metrics=["roas"], dimensions=["platform"], sort=[Sort(field="platform", desc=False)])
    assert result.rows[0] == {"platform": "bing_ads", "roas": None}
    assert result.rows[1]["roas"] == pytest.approx(550 / 300)


def test_conversion_roas_by_platform_is_null_where_an_input_is_missing(warehouse):
    result = warehouse().run(
        metrics=["conversion_roas"], dimensions=["platform"], sort=[Sort(field="platform", desc=False)]
    )
    assert result.rows[0]["conversion_roas"] == pytest.approx(100 / 50)
    assert result.rows[1]["conversion_roas"] is None
    column = result.columns[1]
    assert (column.label, column.unit, column.unavailable_on) == ("Conversion ROAS", "ratio", ["facebook_ads"])


def test_campaign_name_filter_contains_is_case_insensitive(warehouse):
    result = warehouse().run(
        metrics=["cost"], filters=[Filter(dimension="campaign_name", op="contains", value="summer")]
    )
    assert result.rows == [{"cost": 250.0}]


def test_filters_keep_and_drop(warehouse):
    seeded = warehouse()
    rows = seeded.run(
        metrics=["cost"],
        dimensions=["campaign_id"],
        filters=[Filter(dimension="campaign_id", op="in", value=["c1", "c3"])],
        sort=[Sort(field="campaign_id", desc=False)],
    ).rows
    assert rows == [{"campaign_id": "c1", "cost": 200.0}, {"campaign_id": "c3", "cost": 50.0}]
    not_summer = [Filter(dimension="campaign_name", op="not_contains", value="SUMMER")]
    assert seeded.run(metrics=["cost"], filters=not_summer).rows == [{"cost": 100.0}]
    not_c1 = [Filter(dimension="campaign_id", op="neq", value="c1")]
    assert seeded.run(metrics=["cost"], filters=not_c1).rows == [{"cost": 150.0}]


def test_dimension_a_platform_lacks_is_null_there(warehouse):
    result = warehouse().run(metrics=["cost"], dimensions=["account_name"], sort=[Sort(field="cost")])
    assert result.rows == [
        {"account_name": "Shop DE", "cost": 200.0},
        {"account_name": "Shop CH", "cost": 100.0},
        {"account_name": None, "cost": 50.0},
    ]


def test_count_metrics_are_not_split_by_currency(warehouse):
    result = warehouse(b_currency="CHF").run(platforms=["facebook_ads"], metrics=["clicks"])
    assert result.rows == [{"clicks": 100}]


def test_platform_without_rows_still_listed(warehouse):
    result = warehouse(bing_rows=[]).run(metrics=["cost", "purchases"])
    assert result.platforms == ["bing_ads", "facebook_ads"]
    assert result.rows == [{"cost": 300.0, "purchases": 6}]


def test_two_instances_of_one_platform_are_unioned(warehouse):
    seeded = warehouse()
    seeded.add_facebook_instance("facebook_ads_2", [("2026-11-01", "D", "c9", 10, 1, 7.0, 1, 9.0)], {"D": "EUR"})
    assert seeded.run(platforms=["facebook_ads"], metrics=["cost"]).rows == [{"cost": 307.0}]


@pytest.mark.parametrize(
    "recipe",
    [
        {"metrics": ["cost"]},
        {"metrics": ["clicks"], "dimensions": ["campaign_id"]},
        {"metrics": ["cost"], "dimensions": ["platform", "date"]},
    ],
)
def test_overlapping_instances_of_one_platform_are_refused(warehouse, recipe):
    seeded = warehouse()
    seeded.add_facebook_instance("facebook_ads_2", [("2026-11-01", "A", "c1", 1000, 10, 100.0, 2, 300.0)], {"A": "EUR"})
    with pytest.raises(RecipeError, match=r"^the star schemas overlap: facebook_ads account A is in more than one"):
        seeded.run(**recipe)


def test_overlap_names_every_account_counted_twice(warehouse):
    seeded = warehouse()
    rows = [("2026-11-01", "A", "c1", 1, 1, 1.0, 0, 0.0), ("2026-11-01", "B", "c2", 1, 1, 1.0, 0, 0.0)]
    seeded.add_facebook_instance("facebook_ads_2", rows, {"A": "EUR", "B": "EUR"})
    with pytest.raises(RecipeError, match="facebook_ads account A and facebook_ads account B"):
        seeded.run(metrics=["clicks"], dimensions=["campaign_id"])


def test_overlap_outside_the_filtered_rows_is_not_refused(warehouse):
    seeded = warehouse()
    seeded.add_facebook_instance("facebook_ads_2", [("2026-11-01", "A", "c1", 1, 1, 1.0, 0, 0.0)], {"A": "EUR"})
    only_b = [Filter(dimension="account_id", op="eq", value="B")]
    assert seeded.run(platforms=["facebook_ads"], metrics=["cost"], filters=only_b).rows == [{"cost": 100.0}]


def test_query_returns_one_row_past_the_limit(warehouse):
    expression = warehouse().expression(max_rows=2, metrics=["clicks"], dimensions=["campaign_id"])
    assert "LIMIT 3" in str(ibis.to_sql(expression, dialect="bigquery"))


def test_dim_joins_only_when_needed(warehouse):
    seeded = warehouse()

    def sql(**recipe) -> str:
        return str(ibis.to_sql(seeded.expression(**recipe), dialect="bigquery"))

    plain = sql(metrics=["cost"], dimensions=["campaign_id", "account_id"])
    assert "dim_campaigns" not in plain
    assert "dim_accounts" not in plain
    named = sql(metrics=["cost"], dimensions=["campaign_name"])
    assert "dim_campaigns" in named
    assert "dim_accounts" not in named
    filtered = sql(metrics=["cost"], filters=[Filter(dimension="account_name", op="eq", value="x")])
    assert "dim_accounts" in filtered
