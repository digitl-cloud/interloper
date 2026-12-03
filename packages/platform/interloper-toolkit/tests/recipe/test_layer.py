"""Tests for ``interloper_toolkit.recipe.layer``: the semantic layer's rules, and their effect on recipes run on DuckDB.

The seeded campaigns in range: Facebook c1 "Summer Sale" (200 EUR), c2 "Brand" (100), c4 "Zero" (0), and Bing c3
"SUMMER Search" (50). ``Warehouse.run`` also compiles every recipe for BigQuery.
"""

import ibis
import pytest

from interloper_toolkit.recipe import UNGROUPED, Filter, GroupRule, RecipeError, SemanticLayer, Sort


def _layer(*rules: tuple) -> SemanticLayer:
    return SemanticLayer.from_rows(
        [dict(zip(("pattern", "campaign_group", "exclude", "priority"), rule, strict=True)) for rule in rules]
    )


def _by_group(result) -> dict:
    return {row["campaign_group"]: row["cost"] for row in result.rows}


class TestRules:
    def test_rows_without_a_pattern_are_ignored(self):
        layer = _layer(("", "A", False, 1), ("  ", "B", False, 1), (None, "C", True, 1), ("x", "D", None, None))
        assert [rule.pattern for rule in layer.rules] == ["x"]
        assert layer.rules[0] == GroupRule(pattern="x", campaign_group="D", exclude=False, priority=None)

    def test_rules_rank_by_priority_then_pattern_then_group(self):
        layer = _layer(("b", "G", False, None), ("b", "F", False, 2), ("a", "Z", False, 2), ("c", "Y", False, 1))
        assert [(rule.pattern, rule.campaign_group) for rule in layer.rules] == [
            ("c", "Y"),
            ("a", "Z"),
            ("b", "F"),
            ("b", "G"),
        ]

    def test_groups_list_named_groups_and_ungrouped_last(self):
        layer = _layer(("a", "Search", False, 1), ("b", "Brand", None, 1), ("c", "Hidden", True, 1))
        assert layer.groups == ["Brand", "Search", UNGROUPED]
        assert layer.exclusions == 1


class TestRecipes:
    def test_groups_by_priority_case_insensitively_with_ungrouped(self, warehouse):
        layer = _layer(("summer", "Seasonal", False, 2), ("SALE", "Promo", False, 1))
        result = warehouse().run(
            layer=layer,
            metrics=["cost"],
            dimensions=["campaign_group"],
            sort=[Sort(field="campaign_group", desc=False)],
        )
        assert _by_group(result) == {"Promo": 200.0, "Seasonal": 50.0, UNGROUPED: 100.0}
        assert result.excluded_campaigns == 0
        group = next(column for column in result.columns if column.name == "campaign_group")
        assert group.role == "dimension" and group.unavailable_on == []

    def test_equal_priorities_break_ties_by_pattern(self, warehouse):
        layer = _layer(("summer", "A", False, 1), ("sale", "Z", False, 1))
        result = warehouse().run(
            layer=layer, platforms=["facebook_ads"], metrics=["cost"], dimensions=["campaign_group"]
        )
        assert _by_group(result) == {"Z": 200.0, UNGROUPED: 100.0}

    def test_exclusion_drops_campaigns_from_every_total(self, warehouse):
        seeded = warehouse()
        layer = _layer(("brand", None, True, None), ("zero", "Ignored", True, 1))
        result = seeded.run(layer=layer, metrics=["cost", "clicks"])
        assert result.rows == [{"cost": 250.0, "clicks": 60}]
        assert result.excluded_campaigns == 2
        by_platform = seeded.run(layer=layer, metrics=["cost"], dimensions=["platform"])
        assert {row["platform"]: row["cost"] for row in by_platform.rows} == {"facebook_ads": 200.0, "bing_ads": 50.0}

    def test_excluded_count_survives_when_nothing_is_left(self, warehouse):
        layer = _layer(("s", None, True, None), ("brand", None, True, None), ("zero", None, True, None))
        result = warehouse().run(layer=layer, metrics=["cost"], dimensions=["campaign_name"])
        assert result.rows == []
        assert result.excluded_campaigns == 4

    def test_filter_on_campaign_group(self, warehouse):
        layer = _layer(("summer", "Seasonal", False, 1))
        result = warehouse().run(
            layer=layer, metrics=["cost"], filters=[Filter(dimension="campaign_group", op="eq", value="Seasonal")]
        )
        assert result.rows == [{"cost": 250.0}]

    def test_compiles_for_bigquery(self, warehouse):
        layer = _layer(("summer", "Seasonal", False, 1), ("brand", None, True, None))
        expression = warehouse().expression(layer=layer, metrics=["cost"], dimensions=["campaign_group", "platform"])
        sql = str(ibis.to_sql(expression, dialect="bigquery"))
        assert "Seasonal" in sql and "Ungrouped" in sql and "brand" in sql

    def test_without_a_layer_campaign_group_is_unknown(self, warehouse):
        with pytest.raises(RecipeError, match="unknown dimension 'campaign_group'"):
            warehouse().run(metrics=["cost"], dimensions=["campaign_group"])
