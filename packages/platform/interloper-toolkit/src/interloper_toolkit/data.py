"""Data tools: the organisation's star schema views, described and queried through recipes.

A star schema source (catalog key ``<platform>_star_schema``) publishes its views to a database destination; each
instance contributes its campaign fact and, where enabled, its campaign and account dimensions, at the tables its
destination names for them (a discriminated instance's carry its ``__<value>`` suffix). Every instance of one platform
is unioned into that platform; an instance that does not enable a dimension view its platform's other instances
publish contributes its rows with that dimension's columns NULL. A recipe compiles to one query, so every view must be
reachable from the destination the query runs on.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from functools import cached_property
from typing import Any

import ibis
import interloper as il
from interloper.destination import DatabaseDestination, TableReference
from interloper.errors import QueryLimitError
from interloper.settings import RecipeSettings
from interloper_db import ComponentDriftError, ComponentQuery, HydrationError
from pydantic import ValidationError

from interloper_toolkit.context import ToolkitContext, serialize
from interloper_toolkit.models import ToolError, VocabularyDescription
from interloper_toolkit.recipe import (
    PlatformViews,
    Recipe,
    RecipeError,
    RecipeQuery,
    RecipeResult,
    ValidatedRecipe,
    Vocabulary,
    today_in,
)

logger = logging.getLogger(__name__)

STAR_SCHEMA_SUFFIX = "_star_schema"
VIEWS = {"fact_campaign_performance": "fact", "dim_campaigns": "campaigns", "dim_accounts": "accounts"}


@dataclass(frozen=True)
class _StarView:
    """One view of a star schema instance, and the destination it materializes to."""

    asset: il.Asset
    destination: DatabaseDestination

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
            ordered = sorted(asset.destinations, key=lambda candidate: candidate.key != asset.default_destination_key)
            destination = next((candidate for candidate in ordered if isinstance(candidate, DatabaseDestination)), None)
            if destination is None:
                raise RecipeError(f"star schema '{name}' writes {asset.key} to no database destination")
            views[VIEWS[asset.key]] = _StarView(asset, destination)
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
    """Every star schema instance of an organisation, and the destination a recipe's query runs on."""

    destination: DatabaseDestination
    instances: list[_StarSchemaInstance]

    @classmethod
    def from_context(cls, context: ToolkitContext) -> _StarSchemas:
        """Load the organisation's star schema sources.

        Args:
            context: The call's context, whose organisation's sources are loaded.

        Returns:
            Every instance that publishes a campaign fact, the query running on the first one's destination.

        Raises:
            RecipeError: The organisation has no star schema, one cannot be loaded, or their views live on
                destinations one query cannot reach together.
        """
        rows = context.store.components.list(context.org_id, ComponentQuery(kind=["source"], limit=None)).items
        instances: list[_StarSchemaInstance] = []
        for row in rows:
            if not row.key.endswith(STAR_SCHEMA_SUFFIX):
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
        return cls(destination=destination, instances=instances)

    @property
    def views(self) -> list[PlatformViews]:
        """Every instance's views, as the recipe compiler takes them.

        Returns:
            One entry per instance; several may share a platform.
        """
        return [instance.platform_views for instance in self.instances]

    def vocabulary(self) -> Vocabulary:
        """Merge what each platform's instances publish.

        Returns:
            Each platform to its columns' semantics.
        """
        platforms: dict[str, dict] = {}
        for views in self.views:
            platforms.setdefault(views.platform, {}).update(views.semantics)
        return Vocabulary(platforms=platforms)

    def check_materialized(self, validated: ValidatedRecipe) -> None:
        """Make sure every view a recipe reads exists: each selected instance's fact, and the dimensions it joins.

        Args:
            validated: The validated recipe.

        Raises:
            RecipeError: Naming the views that are not materialized yet.
        """
        recipe = validated.recipe
        names = [dimension.partition(":")[0] for dimension in recipe.dimensions] + [
            recipe_filter.dimension for recipe_filter in recipe.filters
        ]
        columns = [column for column in dict.fromkeys(names) if column != "platform"]
        missing = [
            view.label
            for instance in self.instances
            if instance.platform in validated.platforms
            for view in instance.used(columns)
            if not view.materialized()
        ]
        if missing:
            raise RecipeError(
                f"{', '.join(missing)} not materialized yet: run the star schema source that publishes it first"
            )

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
    """
    try:
        schemas = _StarSchemas.from_context(ctx)
        timezone = ctx.store.organisations.get(ctx.org_id).timezone
    except Exception as error:
        return ToolError.from_exception(error, tool="describe_vocabulary")
    return VocabularyDescription.from_vocabulary(
        schemas.vocabulary(), timezone=timezone, max_days=RecipeSettings.get().max_days
    )


def run_recipe(ctx: ToolkitContext, recipe: Recipe) -> RecipeResult | ToolError:
    """Answer a question about the organisation's advertising data with a recipe over its star schema views.

    Call describe_vocabulary first: it lists each platform's metrics and dimensions and the cross-platform rules. A
    recipe names its metrics (base or derived), the dimensions to group by, optional filters on dimensions (eq, neq,
    in, contains, not_contains), a date_range (a relative range, or an explicit inclusive start and end before
    today), an optional sort over selected fields and a row limit. platforms left out means every platform.

    Money summed over several currencies is refused: add 'currency' as a dimension then. Each column says its unit,
    its currency when there is one, and the selected platforms that do not publish it (their rows count nothing
    towards it). truncated means the row cap cut the result: narrow the recipe or set a limit.

    When the tool refuses a metric or a combination, explain the refusal to the user instead of computing the number
    yourself from other columns. For a platform's own conversion value per cost use conversion_roas, with a single
    platform or split by platform.
    """
    try:
        recipe = Recipe.model_validate(recipe)
    except ValidationError as error:
        problems = "; ".join(
            f"{'.'.join(str(loc) for loc in failure['loc']) or '(root)'}: {failure['msg']}"
            for failure in error.errors()
        )
        fields = ", ".join(Recipe.model_fields)
        return ToolError(error=f"invalid recipe ({problems}). A recipe takes: {fields}")
    settings = RecipeSettings.get()
    try:
        schemas = _StarSchemas.from_context(ctx)
        today = today_in(ctx.store.organisations.get(ctx.org_id).timezone)
        validated = ValidatedRecipe.from_recipe(
            recipe, vocabulary=schemas.vocabulary(), max_days=settings.max_days, today=today
        )
        schemas.check_materialized(validated)
        query = RecipeQuery.from_views(validated, schemas.views, settings.max_rows)
        rows = schemas.query(query.expression(), max_bytes_billed=settings.max_bytes_billed)
        return RecipeResult.from_rows(query, rows)
    except Exception as error:
        return ToolError.from_exception(error, tool="run_recipe")
