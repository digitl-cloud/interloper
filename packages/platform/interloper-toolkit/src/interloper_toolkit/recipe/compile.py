"""Compile a validated recipe into one ibis query over the star schema views.

Each platform's ``fact_campaign_performance`` is filtered to the date range, joined to its own ``dim_campaigns`` and
``dim_accounts`` only when a requested column lives there, projected to the requested columns and stamped with its
platform. The platforms are unioned, filtered, grouped and summed; derived metrics are ratios of those sums. A column
a platform does not publish is a typed NULL on its rows, so a sum covers only the platforms that publish it.

Money is grouped by ``currency`` when the recipe asks for it. Otherwise the query carries the smallest and largest
currency of each group and how many of its rows have none, so the result can refuse a sum that mixes currencies even
past the row limit.

Instances of one platform over overlapping accounts would count those accounts twice. Every branch is stamped with its
instance's position, and the query carries a one-row summary of the accounts that appear in more than one instance,
over the same filtered rows the sums read, so the result refuses a double count whatever the recipe groups by.

With the organisation's semantic layer, every branch also reads its campaigns' names from ``dim_campaigns`` to compute
``campaign_group`` and whether the campaign is excluded; excluded rows are dropped right after the union, before any
filter or sum. The query then carries how many distinct campaigns were dropped, and returns that count on a padding
row (``_present`` NULL) even when no group is left.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from decimal import Decimal
from functools import cached_property
from typing import Any, Literal, cast

import ibis
import ibis.expr.datatypes as dtypes
import ibis.expr.types as ir
from interloper.destination import TableReference
from interloper.semantics import ColumnSemantics, semantics_of

from interloper_toolkit.recipe.layer import CAMPAIGN_GROUP, SemanticLayer
from interloper_toolkit.recipe.model import DERIVED, RecipeError
from interloper_toolkit.recipe.validate import ValidatedRecipe

__all__ = [
    "CURRENCY_MAX",
    "CURRENCY_MIN",
    "CURRENCY_NULLS",
    "EXCLUDED_COUNT",
    "OVERLAP_COUNT",
    "OVERLAP_MAX",
    "OVERLAP_MIN",
    "PRESENT",
    "PlatformViews",
    "RecipeQuery",
    "table_of",
]

CURRENCY_MIN = "_currency_min"
CURRENCY_MAX = "_currency_max"
CURRENCY_NULLS = "_currency_nulls"
OVERLAP_COUNT = "_overlap_count"
OVERLAP_MIN = "_overlap_min"
OVERLAP_MAX = "_overlap_max"
EXCLUDED_COUNT = "_excluded_count"
PRESENT = "_present"
_INSTANCE = "_instance"
_ACCOUNT = "_account"
_CAMPAIGN = "_campaign"
_EXCLUDED = "_excluded"

_IBIS_TYPES: dict[Any, str] = {
    str: "string",
    int: "int64",
    float: "float64",
    bool: "boolean",
    dt.date: "date",
    dt.datetime: "timestamp('UTC')",
    Decimal: "decimal",
    bytes: "binary",
}
_GRAIN_UNITS: dict[str, Literal["W", "M"]] = {"week": "W", "month": "M"}


def table_of(reference: TableReference) -> ibis.Table:
    """Build the unbound ibis table a reference points at, typed from its declared schema.

    Args:
        reference: The table's reference.

    Returns:
        The table, named by the reference's last part inside its outer parts.

    Raises:
        RecipeError: The reference declares no schema to type its columns.
    """
    if reference.schema is None:
        raise RecipeError(f"view {reference.name} declares no schema")
    columns = {spec.name: _IBIS_TYPES.get(spec.type, "string") for spec in reference.schema.field_specs()}
    *outer, name = reference.parts
    location = {}
    if outer:
        location["database"] = outer[-1]
    if len(outer) > 1:
        location["catalog"] = outer[-2]
    return ibis.table(ibis.schema(columns), name=name, **location)


@dataclass(frozen=True)
class PlatformViews:
    """One star schema instance's views: its campaign fact and, when published, its campaign and account dimensions."""

    platform: str
    fact: TableReference
    campaigns: TableReference | None = None
    accounts: TableReference | None = None

    @cached_property
    def tables(self) -> dict[str, ibis.Table]:
        """The views as ibis tables, the fact first, then the dimensions it joins.

        Returns:
            ``fact``, ``campaign_id`` and ``account_id`` (a dimension keyed by its join column) to its table.
        """
        tables = {"fact": table_of(self.fact)}
        if self.campaigns is not None:
            tables["campaign_id"] = table_of(self.campaigns)
        if self.accounts is not None:
            tables["account_id"] = table_of(self.accounts)
        return tables

    @cached_property
    def semantics(self) -> dict[str, ColumnSemantics]:
        """The declared semantics of every column the views publish, the fact's winning a shared name.

        Returns:
            Column name to its semantics.
        """
        merged: dict[str, ColumnSemantics] = {}
        for reference in (self.accounts, self.campaigns, self.fact):
            if reference is not None and reference.schema is not None:
                merged.update(semantics_of(reference.schema))
        return merged

    def publishes(self, column: str) -> bool:
        """Say whether any of the views carries a column.

        Args:
            column: The column name.

        Returns:
            Whether the fact or a dimension has it.
        """
        return any(column in table.columns for table in self.tables.values())

    def type_of(self, column: str) -> dtypes.DataType | None:
        """Return a column's type in the first view that carries it.

        Args:
            column: The column name.

        Returns:
            Its ibis type, or ``None`` when no view carries it.
        """
        for table in self.tables.values():
            if column in table.columns:
                return table.schema()[column]
        return None

    def branch(self, instance: int, types: dict[str, dtypes.DataType], query: RecipeQuery) -> ibis.Table:
        """Project this instance's fact over the range to the requested columns, stamped with its platform.

        Args:
            instance: This instance's position among the query's views, stamped on its rows with its account so the
                query can find an account two instances both count.
            types: Every projected column's type, the same on every branch so the union lines up.
            query: The query being built, for its columns, metrics, range, date grain and semantic layer.

        Returns:
            One row per fact row in range, every column cast to its shared type, a missing one NULL; with a semantic
            layer, also each row's campaign, and whether the layer excludes it.
        """
        columns, metrics = query.columns, query.base_metrics
        fact = self.tables["fact"]
        rows = fact.filter(fact.date.between(query.validated.start, query.validated.end))
        expressions: dict[str, ibis.Value] = {
            column: rows[column] for column in [*query.view_columns, *metrics] if column in fact.columns
        }
        joined = rows
        dimensions = {key: table for key, table in self.tables.items() if key != "fact"}
        for key, table in dimensions.items():
            wanted = [column for column in query.view_columns if column not in expressions and column in table.columns]
            if not wanted:
                continue
            side = table.select(**{f"_{key}": table[key]}, **{column: table[column] for column in wanted})
            joined = joined.left_join(side, rows[key] == side[f"_{key}"])
            expressions.update({column: side[column] for column in wanted})
        if query.date_grain is not None and "date" in expressions:
            start = cast(ir.DateValue, expressions["date"]).truncate(_GRAIN_UNITS[query.date_grain])
            # DuckDB truncates a date to a timestamp, and ibis drops a cast to the type it already infers
            expressions["date"] = ibis.date(start.year(), start.month(), start.day())
        projected: dict[str, ibis.Value] = {
            "platform": ibis.literal(self.platform),
            _INSTANCE: ibis.literal(instance, type="int64"),
            _ACCOUNT: rows.account_id.cast("string"),
        }
        if query.layer is not None:
            name = expressions.get("campaign_name", ibis.null("string")).cast("string")
            expressions[CAMPAIGN_GROUP] = query.layer.group(name)
            projected[_CAMPAIGN] = rows.campaign_id.cast("string")
            projected[_EXCLUDED] = query.layer.excluded(name)
        for column in [*columns, *metrics]:
            projected[column] = (
                expressions[column].cast(types[column]) if column in expressions else ibis.null(types[column])
            )
        return joined.select(**projected)


@dataclass(frozen=True)
class RecipeQuery:
    """A validated recipe over the views of its platforms: what the query selects, groups and returns."""

    validated: ValidatedRecipe
    views: list[PlatformViews]
    max_rows: int
    layer: SemanticLayer | None = None

    @classmethod
    def from_views(
        cls,
        validated: ValidatedRecipe,
        views: list[PlatformViews],
        max_rows: int,
        layer: SemanticLayer | None = None,
    ) -> RecipeQuery:
        """Keep the views of the recipe's platforms.

        Args:
            validated: The validated recipe.
            views: Every star schema instance's views, of any platform; several of one platform are all unioned.
            max_rows: The most rows a result may return; the query returns one more so truncation shows.
            layer: The organisation's semantic layer, ``None`` when it has none: no ``campaign_group``, nothing
                excluded.

        Returns:
            The query over the selected platforms' views.
        """
        return cls(validated, [view for view in views if view.platform in validated.platforms], max_rows, layer)

    @cached_property
    def dimensions(self) -> list[str]:
        """The grouped columns, in recipe order, a date grain stripped from its name.

        Returns:
            The output names of the requested dimensions.
        """
        return [dimension.partition(":")[0] for dimension in self.validated.recipe.dimensions]

    @cached_property
    def columns(self) -> list[str]:
        """The non-metric columns every branch projects: dimensions, filtered columns and, when checked, currency.

        Returns:
            Distinct column names, without ``platform``, which every branch stamps.
        """
        recipe = self.validated.recipe
        names = [
            *self.dimensions,
            *(recipe_filter.dimension for recipe_filter in recipe.filters),
            *(["currency"] if self.checks_currency else []),
        ]
        return [column for column in dict.fromkeys(names) if column != "platform"]

    @cached_property
    def view_columns(self) -> list[str]:
        """The non-metric columns read from the views, ``campaign_name`` included whenever there is a layer.

        ``campaign_group`` is not read: the semantic layer computes it from ``campaign_name``.

        Returns:
            Distinct column names.
        """
        names = [column for column in self.columns if column != CAMPAIGN_GROUP]
        if self.layer is not None:
            names.append("campaign_name")
        return list(dict.fromkeys(names))

    @cached_property
    def date_grain(self) -> str | None:
        """The grain ``date`` is grouped by, ``None`` for days.

        Returns:
            ``week``, ``month`` or ``None``.
        """
        return next(
            (
                dimension.partition(":")[2] or None
                for dimension in self.validated.recipe.dimensions
                if dimension.partition(":")[0] == "date"
            ),
            None,
        )

    @cached_property
    def base_metrics(self) -> list[str]:
        """The base metrics the recipe sums, its derived metrics' inputs included.

        Returns:
            Distinct base metric names, in first-use order.
        """
        names: list[str] = []
        for metric in self.validated.recipe.metrics:
            inputs = (DERIVED[metric].numerator, DERIVED[metric].denominator) if metric in DERIVED else (metric,)
            names.extend(name for name in inputs if name not in names)
        return names

    @cached_property
    def checks_currency(self) -> bool:
        """Whether a money metric is summed without ``currency`` as a dimension.

        Returns:
            Whether the query carries each group's currency bounds for the result to check.
        """
        return bool(self.validated.money_metrics) and "currency" not in self.dimensions

    @cached_property
    def row_limit(self) -> int:
        """The most rows the result returns: the recipe's limit, capped at ``max_rows``.

        Returns:
            The row limit.
        """
        limit = self.validated.recipe.limit
        return min(limit, self.max_rows) if limit is not None else self.max_rows

    @cached_property
    def capped(self) -> bool:
        """Whether ``max_rows``, not the recipe's own limit, bounds the rows returned.

        Returns:
            Whether the recipe sets no limit, or one above ``max_rows``.
        """
        limit = self.validated.recipe.limit
        return limit is None or limit > self.max_rows

    def publishers(self, column: str) -> set[str]:
        """Return the selected platforms that publish a column in at least one of their views.

        Args:
            column: The column name.

        Returns:
            The platforms publishing it; ``campaign_group`` is published where ``campaign_name`` is, when there is a
            semantic layer.
        """
        if column == CAMPAIGN_GROUP:
            return self.publishers("campaign_name") if self.layer is not None else set()
        return {view.platform for view in self.views if view.publishes(column)}

    def semantics(self, column: str) -> ColumnSemantics | None:
        """Return a column's declared semantics from the first view that declares it.

        Args:
            column: The column name.

        Returns:
            Its semantics, or ``None`` when no view declares it.
        """
        return next((view.semantics[column] for view in self.views if column in view.semantics), None)

    def expression(self) -> ibis.Table:
        """Build the query.

        Returns:
            The unbound ibis expression, sorted and limited to one row past the row limit.

        Raises:
            RecipeError: None of the selected platforms has views.
        """
        if not self.views:
            raise RecipeError(f"no star schema views for {', '.join(self.validated.platforms)}")
        recipe = self.validated.recipe
        types = {column: self._type_of(column) for column in [*self.columns, *self.base_metrics]}
        branches = (views.branch(instance, types, self) for instance, views in enumerate(self.views))
        union = ibis.union(*branches, distinct=False)
        excluded: ibis.Table | None = None
        if self.layer is not None:
            excluded = self._exclusions(union)
            union = union.filter(~union[_EXCLUDED])

        for recipe_filter in recipe.filters:
            union = union.filter(recipe_filter.condition(union[recipe_filter.dimension]))

        aggregates: list[ir.Scalar] = []
        for metric in recipe.metrics:
            if metric in DERIVED:
                derived = DERIVED[metric]
                ratio = union[derived.numerator].sum() / union[derived.denominator].sum().nullif(0)
                aggregates.append((ratio * derived.scale if derived.scale != 1 else ratio).name(metric))
            else:
                aggregates.append(union[metric].sum().name(metric))
        if self.checks_currency:
            aggregates += [
                union.currency.min().name(CURRENCY_MIN),
                union.currency.max().name(CURRENCY_MAX),
                union.currency.isnull().cast("int64").sum().name(CURRENCY_NULLS),
            ]
        grouped = union.aggregate(aggregates, by=[union[dimension] for dimension in self.dimensions])
        summary = self._overlaps(union)
        if excluded is None:
            result = grouped.cross_join(summary)
        else:
            grouped = grouped.mutate(**{PRESENT: ibis.literal(1, type="int64")})
            result = grouped.right_join(summary.cross_join(excluded), [])

        sorted_by = [sort.field.partition(":")[0] for sort in recipe.sort]
        order = [
            ibis.desc(name) if sort.desc else ibis.asc(name) for sort, name in zip(recipe.sort, sorted_by, strict=True)
        ]
        order += [ibis.asc(dimension) for dimension in self.dimensions if dimension not in sorted_by]
        if order:
            result = result.order_by(order)
        return result.limit(self.row_limit + 1)

    def _overlaps(self, union: ibis.Table) -> ibis.Table:
        """Summarise the accounts more than one instance of their platform counts, over the rows the sums read.

        Args:
            union: Every branch's rows, filtered as the recipe filters them.

        Returns:
            One row: how many such accounts there are, and the first and last of them as ``<platform> account <id>``,
            NULL when there is none.
        """
        accounts = union.group_by(["platform", _ACCOUNT]).aggregate(instances=union[_INSTANCE].nunique())
        overlapping = accounts.filter(accounts.instances > 1)
        label = overlapping.platform.concat(" account ", overlapping[_ACCOUNT].fill_null("(none)"))
        return overlapping.aggregate(
            [
                overlapping.count().name(OVERLAP_COUNT),
                label.min().name(OVERLAP_MIN),
                label.max().name(OVERLAP_MAX),
            ]
        )

    def _exclusions(self, union: ibis.Table) -> ibis.Table:
        """Count the distinct campaigns the semantic layer excludes, over every branch's rows in range.

        Args:
            union: Every branch's rows, before the exclusion and the recipe's filters.

        Returns:
            One row: how many campaigns, told apart by platform and id, the layer excludes.
        """
        dropped = union.filter(union[_EXCLUDED])
        campaign = dropped.platform.concat(":", dropped[_CAMPAIGN].fill_null(""))
        return dropped.aggregate([campaign.nunique().name(EXCLUDED_COUNT)])

    def _type_of(self, column: str) -> dtypes.DataType:
        """Return the type a column takes on every branch: its type in the first view that carries it.

        Args:
            column: The column name.

        Returns:
            Its ibis type, ``string`` when no view carries it.
        """
        found = (view.type_of(column) for view in self.views)
        return next((found_type for found_type in found if found_type is not None), dtypes.string)
