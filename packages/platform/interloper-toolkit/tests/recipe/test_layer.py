"""Tests for ``interloper_toolkit.recipe.layer``: the organisation's metric definitions, and their effect on recipes.

The seeded rows in range: Facebook (accounts A, B) cost 300, purchases 6, revenue 550, clicks 100; Bing (account C)
cost 50, conversions 3, conversion_value 100, clicks 20. ``Warehouse.run`` also compiles every recipe for BigQuery.
"""

import ibis
import pytest

from interloper_toolkit.recipe import RecipeError

PURCHASES = {"kind": "mapping", "platform": "bing_ads", "source_metric": "conversions", "metric": "purchases"}
REVENUE = {"kind": "mapping", "platform": "bing_ads", "source_metric": "conversion_value", "metric": "revenue"}
COST_PER_ORDER = {
    "kind": "metric",
    "metric": "cost_per_order",
    "label": "Cost per order",
    "numerator": "cost",
    "denominator": "purchases",
    "description": "What one online order costs us",
}


def _column(result, name: str):
    return next(column for column in result.columns if column.name == name)


class TestDefinitions:
    def test_blank_rows_are_ignored(self, warehouse):
        layer = warehouse().layer({}, {"kind": "  ", "metric": None}, PURCHASES)
        assert [mapping.metric for mapping in layer.mappings] == ["purchases"]
        assert layer.skipped == ()

    @pytest.mark.parametrize(
        ("row", "reason"),
        [
            ({"kind": "alias", "metric": "x"}, "unknown kind 'alias'"),
            ({"metric": "x", "description": "kindless"}, "kind is empty"),
            ({**PURCHASES, "platform": "tiktok_ads"}, "unknown platform 'tiktok_ads'"),
            ({**PURCHASES, "source_metric": "leads"}, "bing_ads publishes no metric 'leads'"),
            ({**PURCHASES, "metric": "orders"}, "unknown metric 'orders'"),
            ({**PURCHASES, "metric": "clicks"}, "bing_ads already publishes 'clicks'"),
            ({**PURCHASES, "metric": "revenue"}, "conversions is count and revenue is money"),
            ({**PURCHASES, "platform": None}, "a mapping needs platform"),
            ({**COST_PER_ORDER, "metric": "roas"}, "'roas' is already a metric or dimension"),
            ({**COST_PER_ORDER, "metric": "cost"}, "'cost' is already a metric or dimension"),
            ({**COST_PER_ORDER, "metric": "Cost Per Order"}, "snake_case"),
            ({**COST_PER_ORDER, "denominator": "orders"}, "unknown metric 'orders'"),
            ({**COST_PER_ORDER, "denominator": "currency"}, "unknown metric 'currency'"),
            ({**COST_PER_ORDER, "scale": 0.0}, "scale cannot be 0"),
        ],
    )
    def test_an_invalid_row_is_skipped_with_its_reason(self, warehouse, row, reason):
        layer = warehouse().layer(row)
        assert layer.mappings == () and layer.metrics == ()
        [skipped] = layer.skipped
        assert reason in skipped.reason
        assert skipped.description == row.get("description")

    def test_two_definitions_of_the_same_thing_are_both_skipped(self, warehouse):
        layer = warehouse().layer(
            PURCHASES,
            {**PURCHASES, "source_metric": "clicks"},
            COST_PER_ORDER,
            {**COST_PER_ORDER, "numerator": "clicks"},
            REVENUE,
        )
        assert [mapping.metric for mapping in layer.mappings] == ["revenue"]
        assert layer.metrics == ()
        assert len(layer.skipped) == 4
        assert all("defined more than once" in skipped.reason for skipped in layer.skipped)

    def test_a_kpi_may_use_a_mapped_metric_and_infers_its_unit(self, warehouse):
        layer = warehouse().layer(
            {"kind": "metric", "metric": "rate", "numerator": "purchases", "denominator": "clicks", "scale": 100.0},
            COST_PER_ORDER,
            {"kind": "metric", "metric": "orders_per_euro", "numerator": "purchases", "denominator": "cost"},
        )
        units = {metric.name: metric.unit for metric in layer.metrics}
        assert units == {"cost_per_order": "money", "orders_per_euro": "ratio", "rate": "ratio"}
        rate = next(metric for metric in layer.metrics if metric.name == "rate")
        assert rate.label == "Rate" and rate.formula == "purchases / clicks × 100"
        assert layer.metrics[0].provenance == "Cost per order = cost / purchases (organisation metric)"


class TestMappings:
    def test_mappings_make_purchases_revenue_and_roas_cross_platform(self, warehouse):
        seeded = warehouse()
        layer = seeded.layer(PURCHASES, REVENUE)
        result = seeded.run(layer=layer, metrics=["purchases", "revenue", "cost", "roas"])
        assert result.rows == [{"purchases": 9, "revenue": 650.0, "cost": 350.0, "roas": pytest.approx(650 / 350)}]
        assert _column(result, "purchases").unavailable_on == []
        assert _column(result, "purchases").organisation_definitions == ["bing_ads: conversions counted as purchases"]
        assert _column(result, "roas").organisation_definitions == ["bing_ads: conversion_value counted as revenue"]
        assert _column(result, "cost").organisation_definitions == []

    def test_bing_conversions_sum_as_purchases_on_their_own(self, warehouse):
        seeded = warehouse()
        result = seeded.run(layer=seeded.layer(PURCHASES), platforms=["bing_ads"], metrics=["purchases"])
        assert result.rows == [{"purchases": 3}]
        assert _column(result, "purchases").unit == "count"

    def test_split_by_platform(self, warehouse):
        seeded = warehouse()
        result = seeded.run(layer=seeded.layer(PURCHASES), metrics=["purchases"], dimensions=["platform"])
        assert {row["platform"]: row["purchases"] for row in result.rows} == {"facebook_ads": 6, "bing_ads": 3}

    def test_without_the_mapping_the_same_recipe_is_refused(self, warehouse):
        with pytest.raises(RecipeError, match="bing_ads does not publish"):
            warehouse().run(metrics=["roas"])

    def test_a_unit_mismatched_mapping_changes_nothing(self, warehouse):
        seeded = warehouse()
        layer = seeded.layer({**PURCHASES, "metric": "revenue"})
        with pytest.raises(RecipeError, match="bing_ads does not publish"):
            seeded.run(layer=layer, metrics=["roas"])

    def test_a_mapping_onto_a_native_metric_changes_nothing(self, warehouse):
        seeded = warehouse()
        layer = seeded.layer({**PURCHASES, "source_metric": "clicks", "metric": "impressions"})
        result = seeded.run(layer=layer, platforms=["bing_ads"], metrics=["impressions"])
        assert result.rows == [{"impressions": 1000}]
        assert _column(result, "impressions").organisation_definitions == []


class TestOrganisationMetrics:
    def test_kpi_is_a_ratio_of_sums(self, warehouse):
        seeded = warehouse()
        result = seeded.run(layer=seeded.layer(COST_PER_ORDER), platforms=["facebook_ads"], metrics=["cost_per_order"])
        assert result.rows == [{"cost_per_order": 50.0}]
        column = _column(result, "cost_per_order")
        assert (column.label, column.unit, column.currency) == ("Cost per order", "money", "EUR")
        assert column.organisation_definitions == ["Cost per order = cost / purchases (organisation metric)"]

    def test_kpi_over_a_mapped_metric_names_both_definitions(self, warehouse):
        seeded = warehouse()
        result = seeded.run(
            layer=seeded.layer(COST_PER_ORDER, PURCHASES), metrics=["cost_per_order"], dimensions=["platform"]
        )
        by_platform = {row["platform"]: row["cost_per_order"] for row in result.rows}
        assert by_platform == {"facebook_ads": 50.0, "bing_ads": pytest.approx(50 / 3)}
        assert _column(result, "cost_per_order").organisation_definitions == [
            "Cost per order = cost / purchases (organisation metric)",
            "bing_ads: conversions counted as purchases",
        ]

    def test_kpi_divides_by_zero_as_null(self, warehouse):
        seeded = warehouse()
        result = seeded.run(
            layer=seeded.layer(COST_PER_ORDER),
            platforms=["facebook_ads"],
            metrics=["cost_per_order"],
            dimensions=["campaign_name"],
        )
        assert {row["campaign_name"]: row["cost_per_order"] for row in result.rows} == {
            "Brand": pytest.approx(100 / 3),
            "Summer Sale": pytest.approx(200 / 3),
            "Zero": None,
        }

    def test_kpi_refuses_mixed_currencies(self, warehouse):
        seeded = warehouse(b_currency="CHF")
        with pytest.raises(RecipeError, match="cost_per_order mixes CHF and EUR"):
            seeded.run(layer=seeded.layer(COST_PER_ORDER), platforms=["facebook_ads"], metrics=["cost_per_order"])

    def test_kpi_is_comparable_only_when_its_inputs_are(self, warehouse):
        seeded = warehouse()
        layer = seeded.layer(
            {"kind": "metric", "metric": "cost_per_conversion", "numerator": "cost", "denominator": "conversions"}
        )
        with pytest.raises(RecipeError, match="platform-only"):
            seeded.run(layer=layer, metrics=["cost_per_conversion"])
        result = seeded.run(layer=layer, platforms=["bing_ads"], metrics=["cost_per_conversion"])
        assert result.rows == [{"cost_per_conversion": pytest.approx(50 / 3)}]

    def test_kpi_compiles_for_bigquery(self, warehouse):
        seeded = warehouse()
        expression = seeded.expression(
            layer=seeded.layer(COST_PER_ORDER, PURCHASES), metrics=["cost_per_order"], dimensions=["platform"]
        )
        sql = str(ibis.to_sql(expression, dialect="bigquery"))
        assert "NULLIF" in sql.upper() and "`conversions`" in sql

    def test_without_a_layer_the_kpi_is_unknown(self, warehouse):
        with pytest.raises(RecipeError, match="unknown metric 'cost_per_order'"):
            warehouse().run(metrics=["cost_per_order"])
