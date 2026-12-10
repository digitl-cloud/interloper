"""Check a recipe against what the organisation's platforms publish, before anything is compiled."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from functools import cached_property

from interloper.semantics import ColumnSemantics

from interloper_toolkit.recipe.layer import SemanticLayer
from interloper_toolkit.recipe.model import DerivedMetric, Filter, Recipe, RecipeError

__all__ = ["RecipeError", "ValidatedRecipe", "Vocabulary"]

GRAINS = ("week", "month")


@dataclass(frozen=True)
class Vocabulary:
    """What each platform publishes: its views' column semantics merged, keyed by platform.

    ``platforms`` is what the views declare. ``layer`` is the organisation's semantic layer, empty when it has none:
    its mappings add their targets to ``columns``, its KPIs to ``derived``.
    """

    platforms: dict[str, dict[str, ColumnSemantics]]
    layer: SemanticLayer = field(default_factory=SemanticLayer)

    @cached_property
    def columns(self) -> dict[str, dict[str, ColumnSemantics]]:
        """What each platform publishes once the organisation's mappings apply.

        Returns:
            Each platform to its columns' semantics, a mapped target with the target's semantics.
        """
        return self.layer.publish(self.platforms)

    @property
    def derived(self) -> dict[str, DerivedMetric]:
        """Every derived metric a recipe may name: the built-in ones and the organisation's KPIs.

        Returns:
            Each derived metric's name to its definition.
        """
        return self.layer.derived

    def published(self, platforms: list[str], role: str) -> dict[str, list[ColumnSemantics]]:
        """Collect the columns of one role that any of the platforms publishes, mappings included.

        Args:
            platforms: The platforms to read, each a key of ``platforms``.
            role: ``metric`` or ``dimension``.

        Returns:
            Each column name to its semantics on every platform that publishes it, in platform order.
        """
        columns: dict[str, list[ColumnSemantics]] = {}
        for platform in platforms:
            for name, semantics in self.columns[platform].items():
                if semantics.role == role:
                    columns.setdefault(name, []).append(semantics)
        return columns


@dataclass(frozen=True)
class ValidatedRecipe:
    """A recipe resolved against the vocabulary, ready to compile."""

    recipe: Recipe
    platforms: list[str]
    start: date
    end: date
    money_metrics: set[str]

    # -- Construction ----------------------------------------------------------

    @classmethod
    def from_recipe(cls, recipe: Recipe, *, vocabulary: Vocabulary, max_days: int, today: date) -> ValidatedRecipe:
        """Validate a recipe and resolve its platforms and dates.

        Args:
            recipe: The recipe to check.
            vocabulary: What each platform publishes.
            max_days: The longest date range allowed, in days.
            today: The organisation's current date.

        Returns:
            The recipe with its platforms, day bounds and money metrics resolved.

        Raises:
            RecipeError: The recipe cannot run; the message says what to change.
        """
        known = sorted(vocabulary.platforms)
        platforms = sorted(set(recipe.platforms)) if recipe.platforms is not None else known
        if not platforms:
            raise RecipeError("no platforms selected")
        for platform in platforms:
            if platform not in vocabulary.platforms:
                raise RecipeError(f"unknown platform {platform!r}; available: {', '.join(known)}")

        start, end = recipe.date_range.resolve(today=today)
        days = (end - start).days + 1
        if days > max_days:
            raise RecipeError(f"date range spans {days} days; the limit is {max_days}. Shorten it.")
        if recipe.limit is not None and recipe.limit < 1:
            raise RecipeError("limit must be at least 1")
        if not recipe.metrics:
            raise RecipeError("select at least one metric")

        cls._check_unique(recipe)
        metrics = vocabulary.published(platforms, "metric")
        dimensions = vocabulary.published(platforms, "dimension")
        dimension_names = [cls._split_grain(dimension)[0] for dimension in recipe.dimensions]
        by_platform = "platform" in dimension_names

        money: set[str] = set()
        for metric in recipe.metrics:
            if cls._check_metric(metric, vocabulary, platforms, metrics, by_platform):
                money.add(metric)

        for name in dimension_names:
            cls._check_dimension(name, dimensions, platforms)
        for recipe_filter in recipe.filters:
            cls._check_filter(recipe_filter, {*metrics, *vocabulary.derived}, dimensions, platforms)

        selected = {*recipe.metrics, *recipe.dimensions, *dimension_names}
        for sort in recipe.sort:
            if sort.field not in selected:
                raise RecipeError(
                    f"sort field {sort.field!r} is not selected; sort by one of: {', '.join(sorted(selected))}"
                )

        return cls(recipe=recipe, platforms=platforms, start=start, end=end, money_metrics=money)

    # -- Internals -------------------------------------------------------------

    @classmethod
    def _split_grain(cls, dimension: str) -> tuple[str, str | None]:
        """Split a dimension into its column and its date grain.

        Args:
            dimension: The dimension as the recipe names it, such as ``campaign_name`` or ``date:week``.

        Returns:
            The column name, and the grain, ``None`` when the dimension names none.

        Raises:
            RecipeError: The dimension names a grain on a column other than ``date``, or one not in ``GRAINS``.
        """
        name, separator, grain = dimension.partition(":")
        if separator and (name != "date" or grain not in GRAINS):
            raise RecipeError(
                f"dimension {dimension!r} has an unsupported grain: only date takes one, {', '.join(GRAINS)}"
            )
        return name, grain or None

    @classmethod
    def _check_unique(cls, recipe: Recipe) -> None:
        """Refuse a metric or dimension listed twice; ``date`` counts once whatever its grain.

        Args:
            recipe: The recipe to check.

        Raises:
            RecipeError: A metric or dimension is listed more than once.
        """
        dimension_names = [cls._split_grain(dimension)[0] for dimension in recipe.dimensions]
        for kind, names in (("metric", recipe.metrics), ("dimension", dimension_names)):
            seen: set[str] = set()
            for name in names:
                if name in seen:
                    raise RecipeError(f"{kind} {name!r} is listed more than once (date takes one grain only)")
                seen.add(name)

    @classmethod
    def _check_comparable(cls, kind: str, name: str, semantics: list[ColumnSemantics], platforms: list[str]) -> None:
        """Refuse a platform-only column in a recipe over several platforms.

        Args:
            kind: ``metric`` or ``dimension``, for the message.
            name: The column name.
            semantics: The column's semantics on every selected platform that publishes it.
            platforms: The selected platforms.

        Raises:
            RecipeError: Several platforms are selected and the column is not comparable on all of them.
        """
        if len(platforms) > 1 and not all(column.comparable for column in semantics):
            raise RecipeError(
                f"{kind} {name!r} is platform-only: its meaning differs between platforms. "
                f"Select a single platform, or choose a comparable {kind}."
            )

    @classmethod
    def _check_metric(
        cls,
        metric: str,
        vocabulary: Vocabulary,
        platforms: list[str],
        metrics: dict[str, list[ColumnSemantics]],
        by_platform: bool,
    ) -> bool:
        """Check one base or derived metric against the selected platforms.

        Args:
            metric: The metric name.
            vocabulary: What each platform publishes.
            platforms: The selected platforms.
            metrics: Each base metric the selected platforms publish, to its semantics on each.
            by_platform: Whether ``platform`` is a dimension, so a derived metric may lack inputs on some platforms.

        Returns:
            Whether its value is an amount of money.

        Raises:
            RecipeError: The metric is unknown, platform-only across platforms, or lacks inputs.
        """
        derived = vocabulary.derived
        if metric not in derived:
            if metric not in metrics:
                raise RecipeError(f"unknown metric {metric!r}; available: {', '.join(sorted({*metrics, *derived}))}")
            cls._check_comparable("metric", metric, metrics[metric], platforms)
            return metrics[metric][0].unit == "money"
        inputs = (derived[metric].numerator, derived[metric].denominator)
        for name in inputs:
            if name not in metrics:
                raise RecipeError(f"metric {metric!r} needs {name!r}, which none of {', '.join(platforms)} publishes")
        publishers = [
            platform for platform in platforms if all(name in vocabulary.columns[platform] for name in inputs)
        ]
        if not publishers:
            raise RecipeError(
                f"metric {metric!r} needs {' and '.join(inputs)} on one platform, "
                f"which none of {', '.join(platforms)} publishes together"
            )
        if not by_platform:
            for name in inputs:
                cls._check_comparable("metric", metric, metrics[name], platforms)
            missing = [
                platform for platform in platforms if any(name not in vocabulary.columns[platform] for name in inputs)
            ]
            if missing:
                raise RecipeError(
                    f"metric {metric!r} needs {' and '.join(inputs)}, which {', '.join(missing)} does not publish. "
                    "Add 'platform' to dimensions, or select only platforms that publish them."
                )
        return any(metrics[name][0].unit == "money" for name in inputs)

    @classmethod
    def _check_dimension(cls, name: str, dimensions: dict[str, list[ColumnSemantics]], platforms: list[str]) -> None:
        """Check one dimension column against the selected platforms; ``platform`` is always one.

        Args:
            name: The dimension's column, without a grain.
            dimensions: Each dimension the selected platforms publish, to its semantics on each.
            platforms: The selected platforms.

        Raises:
            RecipeError: No selected platform publishes the dimension.
        """
        if name == "platform":
            return
        if name not in dimensions:
            available = sorted({*dimensions, "platform"})
            raise RecipeError(f"unknown dimension {name!r}; available: {', '.join(available)}")
        cls._check_comparable("dimension", name, dimensions[name], platforms)

    @classmethod
    def _check_filter(
        cls,
        recipe_filter: Filter,
        metrics: set[str],
        dimensions: dict[str, list[ColumnSemantics]],
        platforms: list[str],
    ) -> None:
        """Check one filter: on a dimension other than ``date``, with a value shaped for its operator.

        Args:
            recipe_filter: The filter.
            metrics: Each base metric the selected platforms publish, and every derived metric.
            dimensions: Each dimension the selected platforms publish, to its semantics on each.
            platforms: The selected platforms.

        Raises:
            RecipeError: The filter is on a metric or on ``date``, or its value does not suit its operator.
        """
        if recipe_filter.dimension in metrics:
            raise RecipeError(
                f"filter {recipe_filter.dimension!r} is not a dimension; filters apply to dimensions only"
            )
        if recipe_filter.dimension.partition(":")[0] == "date":
            raise RecipeError("days are not filtered: set date_range to choose them")
        cls._check_dimension(recipe_filter.dimension, dimensions, platforms)
        if recipe_filter.op == "in" and not isinstance(recipe_filter.value, list):
            raise RecipeError(f"filter {recipe_filter.dimension!r} with op 'in' needs a list of values")
        if recipe_filter.op != "in" and isinstance(recipe_filter.value, list):
            raise RecipeError(
                f"filter {recipe_filter.dimension!r} with op {recipe_filter.op!r} needs a single value, not a list"
            )
