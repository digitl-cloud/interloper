"""Tests for ``interloper_toolkit.recipe.explain``: the recipes a lineage is read from, and the tree read off them."""

from __future__ import annotations

from typing import Any

from interloper_toolkit.recipe import Filter, MetricLineage, Recipe

from .conftest import RANGE


def _scope(metric: str, **fields: Any) -> Recipe:
    return Recipe(metrics=[metric], date_range=RANGE, **fields)


def test_a_derived_metric_reads_its_inputs_in_total_and_by_platform(warehouse):
    seeded = warehouse()
    scope = _scope(
        "roas",
        platforms=["facebook_ads"],
        filters=[Filter(dimension="currency", op="eq", value="EUR")],
        dimensions=["date"],
        limit=3,
    )

    total, by_platform = MetricLineage.recipes(scope, seeded.vocabulary())

    assert (total.metrics, total.dimensions) == (["roas", "revenue", "cost"], [])
    assert (by_platform.metrics, by_platform.dimensions) == (["revenue", "cost"], ["platform"])
    for recipe in (total, by_platform):
        assert (recipe.platforms, recipe.filters, recipe.date_range) == (scope.platforms, scope.filters, RANGE)
        assert recipe.limit is None


def test_the_tree_adds_up_and_says_where_each_platform_part_comes_from(warehouse):
    seeded = warehouse()
    layer = seeded.layer(
        {"kind": "mapping", "platform": "bing_ads", "source_metric": "conversions", "metric": "purchases"}
    )
    vocabulary = seeded.vocabulary(layer)
    scope = _scope("cpa")
    total, by_platform = MetricLineage.recipes(scope, vocabulary)

    lineage = MetricLineage.from_results(
        scope,
        vocabulary,
        seeded.run(layer=layer, **total.model_dump(exclude_none=True)),
        seeded.run(layer=layer, **by_platform.model_dump(exclude_none=True)),
    )

    root = lineage.root
    cost, purchases = root.children
    assert root.formula == "cost / purchases"
    assert root.value is not None and cost.value is not None and purchases.value
    assert abs(root.value - cost.value / purchases.value) < 1e-9
    for node in (cost, purchases):
        assert sum(child.value or 0 for child in node.children) == node.value
    assert [(child.name, child.provenance) for child in purchases.children] == [
        ("bing_ads", "mapped from conversions"),
        ("facebook_ads", "native"),
    ]
