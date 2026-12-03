"""A recipe's result: its rows, and per column what a widget needs to show it."""

from __future__ import annotations

from datetime import date
from typing import Any, Literal

from pydantic import BaseModel

from interloper_toolkit.recipe.compile import (
    CURRENCY_MAX,
    CURRENCY_MIN,
    CURRENCY_NULLS,
    EXCLUDED_COUNT,
    OVERLAP_COUNT,
    OVERLAP_MAX,
    OVERLAP_MIN,
    PRESENT,
    RecipeQuery,
)
from interloper_toolkit.recipe.model import DERIVED, Recipe, RecipeError

__all__ = ["ColumnMeta", "RecipeResult"]


class ColumnMeta(BaseModel):
    """One result column: its label, role, unit, and the selected platforms that do not publish it.

    ``currency`` is the one currency of a money column when ``currency`` is not a dimension; with it as a
    dimension, each row carries its own and ``currency`` is ``None``.
    """

    name: str
    label: str
    role: Literal["metric", "dimension"]
    unit: str | None
    unavailable_on: list[str]
    currency: str | None = None

    @classmethod
    def from_dimension(cls, query: RecipeQuery, dimension: str) -> ColumnMeta:
        """Describe a requested dimension.

        Args:
            query: The query the dimension belongs to.
            dimension: The dimension as the recipe names it, with any date grain.

        Returns:
            The column, named without its grain and labelled by the grain when it has one.
        """
        name, _, grain = dimension.partition(":")
        unavailable = [] if name == "platform" else cls._missing(query, (name,))
        label = grain.title() if grain else cls._title(name)
        return cls(name=name, label=label, role="dimension", unit=None, unavailable_on=unavailable)

    @classmethod
    def from_metric(cls, query: RecipeQuery, metric: str, currency: str | None) -> ColumnMeta:
        """Describe a requested metric.

        Args:
            query: The query the metric belongs to.
            metric: The base or derived metric name.
            currency: The rows' one currency, set on a money column; ``None`` when unknown or per row.

        Returns:
            The column; a derived metric is ``money`` when it divides money by a count, otherwise a ``ratio``.
        """
        if metric in DERIVED:
            derived = DERIVED[metric]
            numerator, denominator = (query.semantics(name) for name in (derived.numerator, derived.denominator))
            is_money = numerator is not None and numerator.unit == "money"
            is_money = is_money and (denominator is None or denominator.unit != "money")
            unavailable = cls._missing(query, (derived.numerator, derived.denominator))
            return cls(
                name=metric,
                label=derived.label,
                role="metric",
                unit="money" if is_money else "ratio",
                unavailable_on=unavailable,
                currency=currency if is_money else None,
            )
        semantics = query.semantics(metric)
        unit = semantics.unit if semantics is not None else None
        return cls(
            name=metric,
            label=cls._title(metric),
            role="metric",
            unit=unit,
            unavailable_on=cls._missing(query, (metric,)),
            currency=currency if unit == "money" else None,
        )

    @classmethod
    def _missing(cls, query: RecipeQuery, columns: tuple[str, ...]) -> list[str]:
        """Return the selected platforms that lack any of the columns.

        Args:
            query: The query whose platforms are checked.
            columns: The columns every platform needs.

        Returns:
            The platforms, sorted.
        """
        return [
            platform
            for platform in query.validated.platforms
            if any(platform not in query.publishers(column) for column in columns)
        ]

    @classmethod
    def _title(cls, name: str) -> str:
        """Label a column by its name, title-cased.

        Args:
            name: The column name.

        Returns:
            The label, ``campaign_name`` as ``Campaign Name``.
        """
        return name.replace("_", " ").title()


class RecipeResult(BaseModel):
    """The rows a recipe returned, its columns, the days and platforms it covered, and the recipe itself.

    ``excluded_campaigns`` counts the distinct campaigns in range on the selected platforms that the organisation's
    semantic layer left out of every number, 0 without a layer.
    """

    status: Literal["success"] = "success"
    columns: list[ColumnMeta]
    rows: list[dict[str, Any]]
    start: date
    end: date
    platforms: list[str]
    recipe: Recipe
    truncated: bool
    excluded_campaigns: int = 0

    @classmethod
    def from_rows(cls, query: RecipeQuery, rows: list[dict[str, Any]]) -> RecipeResult:
        """Check the rows the compiled query returned and shape them into the result.

        Args:
            query: The query that returned the rows.
            rows: Its rows, by column name, up to one past the row limit; with a semantic layer, a padding row with
                ``_present`` NULL when no group is left, carrying only the summaries.

        Returns:
            The result, cut to the row limit, ``truncated`` when ``max_rows`` cut rows off.

        Raises:
            RecipeError: Two instances of one platform count the same account, or money is requested without
                ``currency`` as a dimension and the rows carry more than one currency, or some with none.
        """
        recipe = query.validated.recipe
        excluded = 0
        if query.layer is not None:
            excluded = next((row[EXCLUDED_COUNT] for row in rows), None) or 0
            rows = [row for row in rows if row[PRESENT] is not None]
        overlapping = next((row for row in rows if row[OVERLAP_COUNT]), None)
        if overlapping is not None:
            first, last, count = overlapping[OVERLAP_MIN], overlapping[OVERLAP_MAX], overlapping[OVERLAP_COUNT]
            accounts = {1: first, 2: f"{first} and {last}"}.get(count, f"{first}, {last} and {count - 2} more")
            raise RecipeError(
                f"the star schemas overlap: {accounts} is in more than one star schema instance of its platform, "
                "so its numbers would count twice. Narrow each instance to its own accounts, or remove one."
            )
        currency = None
        if query.checks_currency:
            returned = rows[: query.row_limit]
            groups = [cls._currencies(row) for row in rows]
            for found in [*groups, set().union(*groups[: len(returned)])]:
                if len(found) > 1:
                    money = ", ".join(metric for metric in recipe.metrics if metric in query.validated.money_metrics)
                    names = [
                        *sorted(code for code in found if code is not None),
                        *(["no currency"] if None in found else []),
                    ]
                    raise RecipeError(f"{money} mixes {' and '.join(names)}; add 'currency' as a dimension")
            currency = next((code for row in returned for code in cls._currencies(row)), None)
        columns = [ColumnMeta.from_dimension(query, dimension) for dimension in recipe.dimensions]
        columns += [ColumnMeta.from_metric(query, metric, currency) for metric in recipe.metrics]
        names = [column.name for column in columns]
        return cls(
            columns=columns,
            rows=[{name: row[name] for name in names} for row in rows[: query.row_limit]],
            start=query.validated.start,
            end=query.validated.end,
            platforms=query.validated.platforms,
            recipe=recipe,
            truncated=query.capped and len(rows) > query.row_limit,
            excluded_campaigns=excluded,
        )

    @classmethod
    def _currencies(cls, row: dict[str, Any]) -> set[str | None]:
        """Return the currencies one group's rows carried, ``None`` standing for rows without one.

        Args:
            row: A result row with the query's currency bounds and NULL count.

        Returns:
            The currencies; more than one means the group's money mixes them.
        """
        found: set[str | None] = {code for code in (row[CURRENCY_MIN], row[CURRENCY_MAX]) if code is not None}
        if row[CURRENCY_NULLS]:
            found.add(None)
        return found
