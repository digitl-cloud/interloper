"""A metric's lineage: how its value is built, from its formula down to each platform's own column.

The tree is read off two recipe results over the same scope, so every number in it obeys the recipe rules: the
**total** recipe selects the metric and, for a derived metric, its numerator and denominator; the **by-platform**
recipe selects the base metrics with ``platform`` as a dimension. A base metric is summed, so its platform leaves add
up to it; a derived metric is its numerator's total divided by its denominator's, scaled.
"""

from __future__ import annotations

from datetime import date
from typing import Any, Literal

from pydantic import BaseModel, Field

from interloper_toolkit.recipe.model import Recipe
from interloper_toolkit.recipe.result import ColumnMeta, RecipeResult
from interloper_toolkit.recipe.validate import Vocabulary

__all__ = ["LineageNode", "MetricLineage"]

NATIVE = "native"
NOT_PUBLISHED = "not published"


class LineageNode(BaseModel):
    """One step of a metric's lineage: a metric with its value, or one platform's part of a base metric.

    A derived metric carries its ``formula`` and its numerator and denominator as children; a base metric one child
    per selected platform. A platform node's ``provenance`` is ``native``, ``mapped from <source_metric>`` (the
    organisation's mapping, its platform column in ``source_metric``) or ``not published``, its value then ``None``.
    ``currency`` is set on money values.
    """

    name: str
    label: str
    kind: Literal["metric", "platform"]
    unit: str | None
    value: int | float | None
    currency: str | None = None
    formula: str | None = None
    provenance: str | None = None
    source_metric: str | None = None
    children: list[LineageNode] = Field(default_factory=list)


class MetricLineage(BaseModel):
    """A metric's lineage tree over a scope: the days and platforms it covers, and the organisation's definitions used.

    ``recipe`` is the scope as given, its one metric the explained one.
    """

    status: Literal["success"] = "success"
    metric: str
    root: LineageNode
    start: date
    end: date
    platforms: list[str]
    recipe: Recipe
    organisation_definitions: list[str]

    # -- Construction ----------------------------------------------------------

    @classmethod
    def recipes(cls, scope: Recipe, vocabulary: Vocabulary) -> tuple[Recipe, Recipe]:
        """Build the two recipes the tree is read from.

        Args:
            scope: The scope: its one metric, platforms, filters and date range; anything else is ignored.
            vocabulary: What the platforms publish, with the organisation's KPIs.

        Returns:
            The total recipe (the metric, then a derived metric's inputs) and the by-platform recipe (the base
            metrics, by ``platform``).
        """
        metric = scope.metrics[0]
        inputs = cls._inputs(metric, vocabulary)
        common: dict[str, Any] = {
            "platforms": scope.platforms,
            "filters": scope.filters,
            "date_range": scope.date_range,
        }
        total = Recipe(metrics=list(dict.fromkeys([metric, *inputs])), **common)
        by_platform = Recipe(metrics=inputs, dimensions=["platform"], **common)
        return total, by_platform

    @classmethod
    def from_results(
        cls, scope: Recipe, vocabulary: Vocabulary, total: RecipeResult, by_platform: RecipeResult
    ) -> MetricLineage:
        """Read the tree off the results of the two recipes ``recipes`` built.

        Args:
            scope: The scope the recipes were built from.
            vocabulary: The vocabulary they ran under.
            total: The total recipe's result: one row.
            by_platform: The by-platform recipe's result: a row per platform with data.

        Returns:
            The lineage; a platform without rows in the scope has the value ``None``.
        """
        metric = scope.metrics[0]
        columns = {column.name: column for column in total.columns}
        totals = total.rows[0] if total.rows else {}
        platform_rows = {str(row["platform"]): row for row in by_platform.rows}
        inputs = cls._inputs(metric, vocabulary)
        bases = {name: cls._base(columns[name], totals, platform_rows, vocabulary, total.platforms) for name in inputs}
        derived = vocabulary.derived.get(metric)
        if derived is None:
            root = bases[metric]
        else:
            column = columns[metric]
            root = LineageNode(
                name=metric,
                label=column.label,
                kind="metric",
                unit=column.unit,
                value=totals.get(metric),
                currency=column.currency,
                formula=derived.formula,
                children=[bases[name] for name in inputs],
            )
        definitions = [definition for column in total.columns for definition in column.organisation_definitions]
        return cls(
            metric=metric,
            root=root,
            start=total.start,
            end=total.end,
            platforms=total.platforms,
            recipe=scope,
            organisation_definitions=list(dict.fromkeys(definitions)),
        )

    # -- Internals -------------------------------------------------------------

    @classmethod
    def _inputs(cls, metric: str, vocabulary: Vocabulary) -> list[str]:
        """Return the base metrics a metric is built from.

        Args:
            metric: The metric, base or derived.
            vocabulary: The vocabulary with the organisation's KPIs.

        Returns:
            A derived metric's numerator and denominator, distinct; a base metric itself.
        """
        derived = vocabulary.derived.get(metric)
        if derived is None:
            return [metric]
        return list(dict.fromkeys([derived.numerator, derived.denominator]))

    @classmethod
    def _base(
        cls,
        column: ColumnMeta,
        totals: dict[str, Any],
        platform_rows: dict[str, dict[str, Any]],
        vocabulary: Vocabulary,
        platforms: list[str],
    ) -> LineageNode:
        """Build a base metric's node: its total, and one child per platform saying where its part comes from.

        Args:
            column: The metric's column in the total result.
            totals: The total result's row, empty when it returned none.
            platform_rows: Each platform to its row in the by-platform result.
            vocabulary: The vocabulary, whose native columns and mappings set each platform's provenance.
            platforms: The selected platforms, in order.

        Returns:
            The node.
        """
        children: list[LineageNode] = []
        for platform in platforms:
            mapping = vocabulary.layer.mapped(platform).get(column.name)
            if column.name in vocabulary.platforms[platform]:
                provenance, source = NATIVE, None
            elif mapping is not None:
                provenance, source = f"mapped from {mapping.source_metric}", mapping.source_metric
            else:
                provenance, source = NOT_PUBLISHED, None
            value = platform_rows.get(platform, {}).get(column.name) if provenance != NOT_PUBLISHED else None
            children.append(
                LineageNode(
                    name=platform,
                    label=platform,
                    kind="platform",
                    unit=column.unit,
                    value=value,
                    currency=column.currency,
                    provenance=provenance,
                    source_metric=source,
                )
            )
        return LineageNode(
            name=column.name,
            label=column.label,
            kind="metric",
            unit=column.unit,
            value=totals.get(column.name),
            currency=column.currency,
            children=children,
        )
