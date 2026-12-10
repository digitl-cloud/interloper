"""Data tools: the organisation's star schema views, described and queried through recipes.

A star schema source (catalog key ``<platform>_star_schema``) publishes its views to a database destination; each
instance contributes its campaign fact and, where enabled, its campaign and account dimensions, at the tables its
destination names for them (a discriminated instance's carry its ``__<value>`` suffix). Every instance of one platform
is unioned into that platform; an instance that does not enable a dimension view its platform's other instances
publish contributes its rows with that dimension's columns NULL. A recipe compiles to one query, so every view must be
reachable from the destination the query runs on.

An organisation with a ``campaign_semantic_layer`` source has its own semantic layer: the rows of its
``metric_definitions`` table, read once per call from the destination the query runs on, map platforms' own metrics
onto the vocabulary and define the organisation's KPIs. A table that lives where the query cannot reach it, or is not
materialized yet, holds no definitions, and recipes run as they would without it.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from functools import cached_property
from typing import Any

import ibis
import interloper as il
from interloper.destination import DatabaseDestination, TableReference
from interloper.errors import QueryLimitError
from interloper.semantics import ColumnSemantics
from interloper.settings import RecipeSettings
from interloper_db import ComponentDriftError, ComponentQuery, HydrationError
from pydantic import ValidationError

from interloper_toolkit.context import ToolkitContext, serialize
from interloper_toolkit.models import ToolError, VocabularyDescription
from interloper_toolkit.recipe import (
    DateRange,
    Filter,
    MetricLineage,
    PlatformViews,
    Recipe,
    RecipeError,
    RecipeQuery,
    RecipeResult,
    SemanticLayer,
    ValidatedRecipe,
    Vocabulary,
    table_of,
    today_in,
)

logger = logging.getLogger(__name__)

STAR_SCHEMA_SUFFIX = "_star_schema"
VIEWS = {"fact_campaign_performance": "fact", "dim_campaigns": "campaigns", "dim_accounts": "accounts"}
SEMANTIC_LAYER = "campaign_semantic_layer"
METRIC_DEFINITIONS = "metric_definitions"
DEFINITION_COLUMNS = (
    "kind",
    "platform",
    "source_metric",
    "metric",
    "label",
    "numerator",
    "denominator",
    "scale",
    "description",
)


@dataclass(frozen=True)
class _StarView:
    """One view of a star schema instance, and the destination it materializes to."""

    asset: il.Asset
    destination: DatabaseDestination

    @classmethod
    def from_asset(cls, asset: il.Asset) -> _StarView | None:
        """Pair an asset with the database destination a query reads it through, its default one first.

        Args:
            asset: The hydrated asset.

        Returns:
            The view, or ``None`` when the asset writes to no database destination.
        """
        ordered = sorted(asset.destinations, key=lambda candidate: candidate.key != asset.default_destination_key)
        destination = next((candidate for candidate in ordered if isinstance(candidate, DatabaseDestination)), None)
        return cls(asset, destination) if destination is not None else None

    @cached_property
    def reference(self) -> TableReference:
        """The view as a query names it, through its own destination.

        Returns:
            The qualified table reference, typed by the view's schema.
        """
        table, dataset = self.asset.table, self.asset.dataset or None
        return TableReference(
            name=self.destination.qualified_name(table, dataset),
            parts=self.destination.table_parts(table, dataset),
            schema=self.asset.schema,
        )

    @property
    def label(self) -> str:
        """The view's path, as the error messages name it.

        Returns:
            The unquoted, dot-joined path to the view.
        """
        return ".".join(self.reference.parts)

    def materialized(self) -> bool:
        """Ask the destination whether the view exists.

        Returns:
            Whether its table or view is there to query.

        Raises:
            RecipeError: The destination could not answer; the backend's own message is logged, not returned.
        """
        try:
            return self.destination.has_table(self.asset.table, self.asset.dataset or None)
        except Exception as error:
            logger.exception("Checking view %s on destination '%s' failed", self.label, self.destination.key)
            raise RecipeError(
                f"could not check whether {self.label} exists on destination '{self.destination.key}' "
                f"({type(error).__name__})"
            ) from error


@dataclass(frozen=True)
class _StarSchemaInstance:
    """One star schema source: its platform and the views a recipe reads, keyed by their role."""

    platform: str
    name: str
    views: dict[str, _StarView]

    @classmethod
    def from_source(cls, platform: str, name: str, source: il.Source) -> _StarSchemaInstance | None:
        """Pick a hydrated star schema source's campaign fact and dimensions.

        Args:
            platform: The source's platform, its catalog key without ``_star_schema``.
            name: The source's name, for messages.
            source: The hydrated source.

        Returns:
            The instance, with the views the source enables; ``None`` when the source publishes no campaign fact,
            whose dimensions alone a recipe cannot read.

        Raises:
            RecipeError: A view has no database destination.
        """
        assets = [asset for asset in source.assets if asset.key in VIEWS]
        if not any(VIEWS[asset.key] == "fact" for asset in assets):
            return None
        views: dict[str, _StarView] = {}
        for asset in assets:
            view = _StarView.from_asset(asset)
            if view is None:
                raise RecipeError(f"star schema '{name}' writes {asset.key} to no database destination")
            views[VIEWS[asset.key]] = view
        return cls(platform=platform, name=name, views=views)

    @cached_property
    def platform_views(self) -> PlatformViews:
        """The instance's views, as the recipe compiler takes them.

        Returns:
            The fact and whichever dimensions the source enables.
        """
        campaigns, accounts = self.views.get("campaigns"), self.views.get("accounts")
        return PlatformViews(
            platform=self.platform,
            fact=self.views["fact"].reference,
            campaigns=campaigns.reference if campaigns is not None else None,
            accounts=accounts.reference if accounts is not None else None,
        )

    def used(self, columns: list[str]) -> list[_StarView]:
        """Return the views a query over these columns reads, as the compiler joins them.

        The fact is always read; a dimension only when it carries a column the fact and the dimensions joined
        before it do not.

        Args:
            columns: The dimension and filter columns a recipe names, without ``platform``.

        Returns:
            The fact's view, then each dimension's view the query joins.
        """
        tables = self.platform_views.tables
        covered = set(tables["fact"].columns)
        used = [self.views["fact"]]
        for key, role in (("campaign_id", "campaigns"), ("account_id", "accounts")):
            wanted = {
                column
                for column in columns
                if column not in covered and key in tables and column in tables[key].columns
            }
            if wanted:
                used.append(self.views[role])
                covered |= wanted
        return used


@dataclass(frozen=True)
class _StarSchemas:
    """Every star schema instance of an organisation, the destination a recipe's query runs on, and its semantic layer.

    ``layer_tables`` are the ``metric_definitions`` tables of the organisation's semantic layer sources that a query on
    ``destination`` can reach.
    """

    destination: DatabaseDestination
    instances: list[_StarSchemaInstance]
    layer_tables: list[_StarView]

    @classmethod
    def from_context(cls, context: ToolkitContext) -> _StarSchemas:
        """Load the organisation's star schema sources.

        Args:
            context: The call's context, whose organisation's sources are loaded.

        Returns:
            Every instance that publishes a campaign fact, the query running on the first one's destination, and the
            ``metric_definitions`` table of every semantic layer source that destination reaches.

        Raises:
            RecipeError: The organisation has no star schema, one cannot be loaded, or their views live on
                destinations one query cannot reach together.
        """
        rows = context.store.components.list(context.org_id, ComponentQuery(kind=["source"], limit=None)).items
        instances: list[_StarSchemaInstance] = []
        layers: list[il.Source] = []
        for row in rows:
            if not row.key.endswith(STAR_SCHEMA_SUFFIX) and row.key != SEMANTIC_LAYER:
                continue
            try:
                source = context.store.components.load(row.id)
            except ComponentDriftError as error:
                raise RecipeError(str(error)) from error
            except HydrationError as error:
                logger.error("Star schema '%s' (%s) failed to hydrate: %s", row.name, row.key, error)
                # Never forward the wrapped message: pydantic errors embed the stored input values.
                if isinstance(error.__cause__, ValidationError):
                    fields = ", ".join(
                        ".".join(str(loc) for loc in failure["loc"]) or "(root)" for failure in error.__cause__.errors()
                    )
                    detail = f"its stored config is no longer valid (invalid fields: {fields})"
                else:
                    detail = "it could not be reconstructed"
                raise RecipeError(f"star schema '{row.name or row.key}' could not be loaded: {detail}") from error
            if not isinstance(source, il.Source):
                continue
            if row.key == SEMANTIC_LAYER:
                layers.append(source)
                continue
            instance = _StarSchemaInstance.from_source(
                row.key.removesuffix(STAR_SCHEMA_SUFFIX), row.name or row.key, source
            )
            if instance is not None:
                instances.append(instance)
        if not instances:
            raise RecipeError("the organisation has no star schema: add a platform's star schema source first")
        destination = instances[0].views["fact"].destination
        for instance in instances:
            for view in instance.views.values():
                if not destination.reaches(view.destination):
                    raise RecipeError(
                        f"star schema views on destinations '{destination.key}' and '{view.destination.key}' cannot "
                        f"be queried together ({view.label}): write every star schema to one warehouse"
                    )
        return cls(destination=destination, instances=instances, layer_tables=cls._layer_tables(layers, destination))

    @classmethod
    def _layer_tables(cls, layers: list[il.Source], destination: DatabaseDestination) -> list[_StarView]:
        """Pick each semantic layer source's ``metric_definitions`` table that a query on the destination reaches.

        Args:
            layers: The organisation's hydrated ``campaign_semantic_layer`` sources.
            destination: The destination the recipe's query runs on.

        Returns:
            The reachable tables; one written elsewhere is logged and left out.
        """
        tables: list[_StarView] = []
        for layer in layers:
            for asset in layer.assets:
                if asset.key != METRIC_DEFINITIONS:
                    continue
                table = _StarView.from_asset(asset)
                if table is None or not destination.reaches(table.destination):
                    logger.warning("Semantic layer table %s is not on destination '%s'", asset.key, destination.key)
                    continue
                tables.append(table)
        return tables

    @property
    def views(self) -> list[PlatformViews]:
        """Every instance's views, as the recipe compiler takes them.

        Returns:
            One entry per instance; several may share a platform.
        """
        return [instance.platform_views for instance in self.instances]

    def semantic_layer(self, *, max_bytes_billed: int) -> SemanticLayer:
        """Read the organisation's metric definitions from every reachable, materialized ``metric_definitions`` table.

        Args:
            max_bytes_billed: The most bytes each read may bill.

        Returns:
            The layer, its definitions checked against what the platforms publish natively; empty when no table is
            reachable and materialized. Checking or reading a table fails with a ``RecipeError`` whose backend
            message is logged, not returned.
        """
        tables = [table for table in self.layer_tables if table.materialized()]
        rows: list[dict[str, Any]] = []
        for table in tables:
            reference = table_of(table.reference)
            columns = [column for column in DEFINITION_COLUMNS if column in reference.columns]
            rows += self.query(reference.select(*columns), max_bytes_billed=max_bytes_billed)
        return SemanticLayer.from_rows(rows, self.native) if rows else SemanticLayer()

    @cached_property
    def native(self) -> dict[str, dict[str, ColumnSemantics]]:
        """Merge what each platform's instances declare they publish.

        Returns:
            Each platform to its columns' semantics.
        """
        platforms: dict[str, dict[str, ColumnSemantics]] = {}
        for views in self.views:
            platforms.setdefault(views.platform, {}).update(views.semantics)
        return platforms

    def vocabulary(self, layer: SemanticLayer | None = None) -> Vocabulary:
        """Describe what each platform publishes, under the organisation's semantic layer.

        Args:
            layer: The organisation's semantic layer, ``None`` when it has none.

        Returns:
            Each platform to its columns' semantics, and the layer.
        """
        return Vocabulary(platforms=self.native, layer=layer if layer is not None else SemanticLayer())

    def check_materialized(self, query: RecipeQuery) -> None:
        """Make sure every view a recipe reads exists: each selected instance's fact, and the dimensions it joins.

        Args:
            query: The compiled recipe, whose columns name the dimensions joined.

        Raises:
            RecipeError: Naming the views that are not materialized yet.
        """
        missing = [
            view.label
            for instance in self.instances
            if instance.platform in query.validated.platforms
            for view in instance.used(query.columns)
            if not view.materialized()
        ]
        if missing:
            raise RecipeError(
                f"{', '.join(missing)} not materialized yet: run the star schema source that publishes it first"
            )

    def run(self, recipe: Recipe, vocabulary: Vocabulary, *, today: date, settings: RecipeSettings) -> RecipeResult:
        """Validate, compile and run a recipe over the views.

        Args:
            recipe: The recipe.
            vocabulary: What the platforms publish, under the organisation's semantic layer.
            today: The organisation's current date; ranges end before it.
            settings: The recipe limits: days, rows and bytes billed.

        Returns:
            The result. A recipe the rules refuse fails with a ``RecipeError`` saying what to change.
        """
        validated = ValidatedRecipe.from_recipe(recipe, vocabulary=vocabulary, max_days=settings.max_days, today=today)
        query = RecipeQuery.from_views(validated, self.views, settings.max_rows, vocabulary.layer)
        self.check_materialized(query)
        rows = self.query(query.expression(), max_bytes_billed=settings.max_bytes_billed)
        return RecipeResult.from_rows(query, rows)

    def query(self, expression: ibis.Table, *, max_bytes_billed: int) -> list[dict[str, Any]]:
        """Run a compiled recipe on the destination.

        Args:
            expression: The compiled query.
            max_bytes_billed: The most bytes the query may bill.

        Returns:
            Its rows, JSON-safe: decimals as floats, dates and instants as ISO strings.

        Raises:
            QueryLimitError: The query would bill more than max_bytes_billed.
            RecipeError: The destination speaks no SQL dialect, or rejected the query for another reason than its
                limit; the backend's own message is logged, not returned.
        """
        dialect = self.destination.dialect
        if dialect is None:
            raise RecipeError(f"destination '{self.destination.key}' declares no SQL dialect to query")
        try:
            rows = self.destination.query(
                str(ibis.to_sql(expression, dialect=dialect)), max_bytes_billed=max_bytes_billed
            )
        except (QueryLimitError, NotImplementedError):
            raise
        except Exception as error:
            logger.exception("Recipe query on destination '%s' failed", self.destination.key)
            raise RecipeError(
                f"the query on destination '{self.destination.key}' failed ({type(error).__name__}); "
                "rerun the star schema sources if their views are out of date"
            ) from error
        return [serialize(row) for row in rows]


def describe_vocabulary(ctx: ToolkitContext) -> VocabularyDescription | ToolError:
    """Describe what the organisation's advertising data can answer, before writing a recipe for run_recipe.

    Per platform (facebook_ads, bing_ads, ...): its metrics with their unit and whether they are comparable across
    platforms, its dimensions, and the derived metrics (ctr, cpc, cpm, roas, cpa, conversion_roas) its own metrics
    compute; plus the organisation's timezone, the relative date ranges and the longest range a recipe may span.

    A recipe over several platforms may only use comparable metrics and dimensions; a platform-only one (such as
    conversions, whose meaning is the vendor's) needs a single platform. 'platform' is always a dimension, and 'date'
    groups by day, or by 'date:week' or 'date:month'. Days are counted in the organisation's timezone and today is
    always excluded, since it is not complete yet: relative ranges end yesterday, and an explicit end must be before
    today.

    The organisation can define what numbers mean for it. metric_mappings lists the platform metrics it counts as a
    vocabulary metric (bing_ads conversions counted as purchases): that platform then publishes the metric, marked
    mapped_from, and it compares and sums across platforms like the native one. organisation_metrics lists its own
    KPIs (name, label, formula, description), used in a recipe like the built-in derived metrics, under the same
    rules: comparable across platforms only when their inputs are, money only in one currency. skipped_definitions
    lists the organisation's rows that break a rule and why; mention them when the user asks about a definition.
    These definitions only add meaning: where the organisation declared nothing, the refusals still apply.
    """
    settings = RecipeSettings.get()
    try:
        schemas = _StarSchemas.from_context(ctx)
        timezone = ctx.store.organisations.get(ctx.org_id).timezone
        layer = schemas.semantic_layer(max_bytes_billed=settings.max_bytes_billed)
    except Exception as error:
        return ToolError.from_exception(error, tool="describe_vocabulary")
    return VocabularyDescription.from_vocabulary(
        schemas.vocabulary(layer), timezone=timezone, max_days=settings.max_days
    )


def run_recipe(ctx: ToolkitContext, recipe: Recipe) -> RecipeResult | ToolError:
    """Answer a question about the organisation's advertising data with a recipe over its star schema views.

    Call describe_vocabulary first: it lists each platform's metrics and dimensions and the cross-platform rules. A
    recipe names its metrics (base or derived), the dimensions to group by, optional filters on dimensions (eq, neq,
    in, contains, not_contains), a date_range (a relative range, or an explicit inclusive start and end before
    today), an optional sort over selected fields and a row limit. platforms left out means every platform.

    Money summed over several currencies is refused: add 'currency' as a dimension then. Each column says its unit,
    its currency when there is one, and the selected platforms that do not publish it (their rows count nothing
    towards it). truncated means the row cap cut the result: narrow the recipe or set a limit. A column's
    organisation_definitions names the organisation's own definitions it relies on (a mapping, a KPI's formula); say
    so in the answer when it is not empty.

    When the tool refuses a metric or a combination, explain the refusal to the user instead of computing the number
    yourself from other columns; if the organisation could settle it with a definition (a mapping onto purchases or
    revenue, a KPI), say so instead of assuming one. For a platform's own conversion value per cost use
    conversion_roas, with a single platform or split by platform.
    """
    try:
        recipe = Recipe.model_validate(recipe)
    except ValidationError as error:
        return ToolError.from_invalid_recipe(error)
    settings = RecipeSettings.get()
    try:
        schemas = _StarSchemas.from_context(ctx)
        today = today_in(ctx.store.organisations.get(ctx.org_id).timezone)
        layer = schemas.semantic_layer(max_bytes_billed=settings.max_bytes_billed)
        return schemas.run(recipe, schemas.vocabulary(layer), today=today, settings=settings)
    except Exception as error:
        return ToolError.from_exception(error, tool="run_recipe")


def explain_metric(
    ctx: ToolkitContext,
    metric: str,
    date_range: DateRange,
    platforms: list[str] | None = None,
    filters: list[Filter] | None = None,
) -> MetricLineage | ToolError:
    """Explain how a metric is built: its formula, its inputs, and where each platform's part of them comes from.

    Use it for "how is X built", "where does X come from", "explain X". metric is a base metric (cost, purchases), a
    built-in derived one (roas, cpa, ...) or one of the organisation's KPIs; date_range, platforms (left out: every
    platform) and filters scope it as in a recipe.

    The tree's root is the metric with its value and, when derived, its formula; a derived metric's children are its
    numerator and denominator with their values; each base metric has one child per platform with that platform's
    part and its provenance: native, mapped from <source_metric> (the organisation's mapping) or not published.
    organisation_definitions names the organisation's definitions the tree relies on.

    The numbers follow run_recipe's rules and refusals: money in several currencies is refused (filter to one
    currency's accounts), and a platform-only metric needs a single platform. Explain a refusal to the user instead of
    computing the numbers yourself.
    """
    try:
        scope = Recipe.model_validate(
            {"metrics": [metric], "platforms": platforms, "filters": filters or [], "date_range": date_range}
        )
    except ValidationError as error:
        return ToolError.from_invalid_recipe(error)
    settings = RecipeSettings.get()
    try:
        schemas = _StarSchemas.from_context(ctx)
        today = today_in(ctx.store.organisations.get(ctx.org_id).timezone)
        vocabulary = schemas.vocabulary(schemas.semantic_layer(max_bytes_billed=settings.max_bytes_billed))
        total, by_platform = MetricLineage.recipes(scope, vocabulary)
        return MetricLineage.from_results(
            scope,
            vocabulary,
            schemas.run(total, vocabulary, today=today, settings=settings),
            schemas.run(by_platform, vocabulary, today=today, settings=settings),
        )
    except Exception as error:
        return ToolError.from_exception(error, tool="explain_metric")
