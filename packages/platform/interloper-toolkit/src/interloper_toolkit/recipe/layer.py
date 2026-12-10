"""The organisation's semantic layer: its own metric definitions, compiled into every recipe.

The definitions are the rows of the ``campaign_semantic_layer`` source's ``metric_definitions`` table, read once per
recipe run and checked against what the platforms publish natively. A definition adds meaning and never overrides
Interloper's vocabulary or its safety rules:

- a **mapping** says that one platform's own metric counts as a vocabulary metric it does not publish (Bing's
  ``conversions`` counted as ``purchases``). On that platform the target is read from the source column and takes the
  target's semantics, so it compares and sums with the platforms that publish it natively. Both must be in the same
  unit, and a platform's native column is never replaced.
- a **metric** is the organisation's own KPI, a ratio of two summed metrics like the built-in derived metrics, named
  so it clashes with nothing the recipe engine already knows.

A row that breaks a rule is skipped and reported with the reason, never failing a recipe; two definitions of the same
thing are both skipped, since nothing says which one is meant. Without definitions, the layer is empty and changes
nothing.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from functools import cached_property
from typing import Any

from interloper.semantics import ColumnSemantics

from interloper_toolkit.recipe.model import DERIVED, DerivedMetric

__all__ = ["MetricMapping", "OrganisationMetric", "SemanticLayer", "SkippedDefinition"]

_FIELDS = ("kind", "platform", "source_metric", "metric", "label", "numerator", "denominator", "scale", "description")
_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
_RESERVED = frozenset({"platform", "date"})


class _Invalid(ValueError):
    """A definition row that breaks a rule; the message is the reason it is skipped."""


@dataclass(frozen=True)
class MetricMapping:
    """One platform's own metric, counted as a vocabulary metric that platform does not publish natively."""

    platform: str
    source_metric: str
    metric: str
    semantics: ColumnSemantics
    description: str | None = None

    @property
    def provenance(self) -> str:
        """Say what the mapping does, for a result column it feeds.

        Returns:
            Such as ``bing_ads: conversions counted as purchases``.
        """
        return f"{self.platform}: {self.source_metric} counted as {self.metric}"


@dataclass(frozen=True)
class OrganisationMetric:
    """The organisation's own KPI: a ratio of two summed metrics, scaled."""

    name: str
    label: str
    numerator: str
    denominator: str
    scale: float
    unit: str
    description: str | None = None

    @property
    def formula(self) -> str:
        """Write the KPI's formula.

        Returns:
            Such as ``cost / purchases``, with ``× <scale>`` when it is scaled.
        """
        ratio = f"{self.numerator} / {self.denominator}"
        return ratio if self.scale == 1 else f"{ratio} × {self.scale:g}"

    @property
    def provenance(self) -> str:
        """Say what the KPI computes, for its result column.

        Returns:
            Such as ``Cost per order = cost / purchases (organisation metric)``.
        """
        return f"{self.label} = {self.formula} (organisation metric)"

    @property
    def derived(self) -> DerivedMetric:
        """The KPI as the recipe engine computes a derived metric.

        Returns:
            Its label, inputs and scale.
        """
        return DerivedMetric(label=self.label, numerator=self.numerator, denominator=self.denominator, scale=self.scale)


@dataclass(frozen=True)
class SkippedDefinition:
    """A definition row the layer left out, and why."""

    definition: str
    reason: str
    description: str | None = None


@dataclass(frozen=True)
class _Row:
    """One row of the ``metric_definitions`` table, its text stripped, blank values ``None``."""

    kind: str | None
    platform: str | None
    source_metric: str | None
    metric: str | None
    label: str | None
    numerator: str | None
    denominator: str | None
    scale: float | None
    description: str | None

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> _Row | None:
        """Read one row of the table.

        Args:
            row: The row, by column name; any column may be missing or NULL.

        Returns:
            The row, or ``None`` when every field is blank.
        """
        values = {
            name: (value.strip() or None) if isinstance(value, str) else value
            for name, value in ((name, row.get(name)) for name in _FIELDS)
        }
        if all(value is None for value in values.values()):
            return None
        scale = values.pop("scale")
        kind = values.pop("kind")
        return cls(
            kind=kind.lower() if isinstance(kind, str) else None,
            scale=float(scale) if scale is not None else None,
            **{name: str(value) if value is not None else None for name, value in values.items()},
        )

    @property
    def summary(self) -> str:
        """Name the row in a report of skipped definitions.

        Returns:
            Such as ``mapping bing_ads.conversions -> purchases`` or ``metric cost_per_order``.
        """
        if self.kind == "mapping":
            return f"mapping {self.platform or '?'}.{self.source_metric or '?'} -> {self.metric or '?'}"
        if self.kind == "metric":
            return f"metric {self.metric or '?'}"
        return f"{self.kind or 'row without a kind'} {self.metric or ''}".strip()

    @property
    def identity(self) -> tuple[str, ...]:
        """What the row defines: two rows with the same identity define the same thing.

        Returns:
            ``(platform, metric)`` for a mapping, the KPI's name for a metric.
        """
        if self.kind == "mapping":
            return ("mapping", self.platform or "", self.metric or "")
        return ("metric", self.metric or "")

    def mapping(self, native: dict[str, dict[str, ColumnSemantics]]) -> MetricMapping:
        """Check the row as a mapping against what the platforms publish natively.

        Args:
            native: Each platform to the semantics of the columns its views publish.

        Returns:
            The mapping, with the target's semantics.

        Raises:
            _Invalid: The platform, source or target is missing or unknown, the platform already publishes the
                target, or the units differ.
        """
        if not self.platform or not self.source_metric or not self.metric:
            raise _Invalid("a mapping needs platform, source_metric and metric")
        if self.platform not in native:
            raise _Invalid(f"unknown platform {self.platform!r}; available: {', '.join(sorted(native))}")
        columns = native[self.platform]
        source = columns.get(self.source_metric)
        if source is None or source.role != "metric":
            raise _Invalid(f"{self.platform} publishes no metric {self.source_metric!r}")
        if self.metric in columns:
            raise _Invalid(f"{self.platform} already publishes {self.metric!r}; a definition never replaces it")
        publishers = [
            columns[self.metric]
            for _, columns in sorted(native.items())
            if self.metric in columns and columns[self.metric].role == "metric"
        ]
        if not publishers:
            raise _Invalid(f"unknown metric {self.metric!r}: no platform publishes it")
        target = publishers[0]
        if source.unit != target.unit:
            raise _Invalid(
                f"{self.source_metric} is {source.unit or 'unitless'} and {self.metric} is "
                f"{target.unit or 'unitless'}: a mapping keeps the unit"
            )
        return MetricMapping(
            platform=self.platform,
            source_metric=self.source_metric,
            metric=self.metric,
            semantics=target,
            description=self.description,
        )

    def organisation_metric(self, columns: dict[str, ColumnSemantics]) -> OrganisationMetric:
        """Check the row as a KPI against every column the platforms publish, mappings included.

        Args:
            columns: Every column any platform publishes, natively or through a mapping, to its semantics.

        Returns:
            The KPI, its unit inferred from its inputs'.

        Raises:
            _Invalid: The name is missing, not snake_case or already taken, an input is missing or unknown, or the
                scale is 0.
        """
        if not self.metric or not _NAME.match(self.metric):
            raise _Invalid("a metric needs a snake_case name in metric, such as cost_per_order")
        if self.metric in columns or self.metric in DERIVED or self.metric in _RESERVED:
            raise _Invalid(f"{self.metric!r} is already a metric or dimension; choose another name")
        if not self.numerator or not self.denominator:
            raise _Invalid("a metric needs numerator and denominator")
        units = []
        for name in (self.numerator, self.denominator):
            semantics = columns.get(name)
            if semantics is None or semantics.role != "metric":
                raise _Invalid(f"unknown metric {name!r}; a metric divides two published metrics")
            units.append(semantics.unit)
        if self.scale == 0:
            raise _Invalid("scale cannot be 0")
        return OrganisationMetric(
            name=self.metric,
            label=self.label or self.metric.replace("_", " ").capitalize(),
            numerator=self.numerator,
            denominator=self.denominator,
            scale=self.scale if self.scale is not None else 1.0,
            unit="money" if units == ["money", "count"] else "ratio",
            description=self.description,
        )


@dataclass(frozen=True)
class SemanticLayer:
    """The organisation's checked definitions, and the rows it skipped."""

    mappings: tuple[MetricMapping, ...] = ()
    metrics: tuple[OrganisationMetric, ...] = ()
    skipped: tuple[SkippedDefinition, ...] = ()

    # -- Construction ----------------------------------------------------------

    @classmethod
    def from_rows(cls, rows: list[dict[str, Any]], native: dict[str, dict[str, ColumnSemantics]]) -> SemanticLayer:
        """Check the rows of the ``metric_definitions`` table: mappings first, then the KPIs over them.

        Args:
            rows: The table's rows, by column name; blank rows are ignored.
            native: Each platform to the semantics of the columns its views publish.

        Returns:
            The layer, each list sorted; every invalid or duplicated row in ``skipped`` with its reason.
        """
        parsed = [row for row in (_Row.from_row(raw) for raw in rows) if row is not None]
        skipped: list[SkippedDefinition] = []
        counts: dict[tuple[str, ...], int] = {}
        for row in parsed:
            counts[row.identity] = counts.get(row.identity, 0) + 1

        def skip(row: _Row, reason: str) -> None:
            skipped.append(SkippedDefinition(definition=row.summary, reason=reason, description=row.description))

        mappings: list[MetricMapping] = []
        kpis: list[_Row] = []
        for row in parsed:
            if row.kind not in ("mapping", "metric"):
                skip(row, f"unknown kind {row.kind!r}: use mapping or metric" if row.kind else "kind is empty")
            elif counts[row.identity] > 1:
                skip(row, "defined more than once; keep one definition")
            elif row.kind == "metric":
                kpis.append(row)
            else:
                try:
                    mappings.append(row.mapping(native))
                except _Invalid as error:
                    skip(row, str(error))

        columns: dict[str, ColumnSemantics] = {}
        for _, published in sorted(native.items()):
            for name, semantics in published.items():
                columns.setdefault(name, semantics)
        for mapping in mappings:
            columns.setdefault(mapping.metric, mapping.semantics)
        metrics: list[OrganisationMetric] = []
        for row in kpis:
            try:
                metrics.append(row.organisation_metric(columns))
            except _Invalid as error:
                skip(row, str(error))

        return cls(
            mappings=tuple(sorted(mappings, key=lambda mapping: (mapping.platform, mapping.metric))),
            metrics=tuple(sorted(metrics, key=lambda metric: metric.name)),
            skipped=tuple(sorted(skipped, key=lambda skipped_row: (skipped_row.definition, skipped_row.reason))),
        )

    # -- Introspection ---------------------------------------------------------

    @cached_property
    def derived(self) -> dict[str, DerivedMetric]:
        """Every derived metric a recipe may name: the built-in ones, then the organisation's KPIs.

        Returns:
            Each derived metric's name to its definition.
        """
        return {**DERIVED, **{metric.name: metric.derived for metric in self.metrics}}

    def mapped(self, platform: str) -> dict[str, MetricMapping]:
        """Return the mappings that apply to one platform.

        Args:
            platform: The platform.

        Returns:
            Each target metric to its mapping on that platform.
        """
        return {mapping.metric: mapping for mapping in self.mappings if mapping.platform == platform}

    def publish(self, native: dict[str, dict[str, ColumnSemantics]]) -> dict[str, dict[str, ColumnSemantics]]:
        """Add each mapping's target, with the target's semantics, to what its platform publishes.

        Args:
            native: Each platform to the semantics of the columns its views publish.

        Returns:
            Each platform to its columns, the mapped targets after its own.
        """
        published = {platform: dict(columns) for platform, columns in native.items()}
        for mapping in self.mappings:
            if mapping.platform in published:
                published[mapping.platform][mapping.metric] = mapping.semantics
        return published

    def provenance(self, names: tuple[str, ...], platforms: list[str]) -> list[str]:
        """Say which of the organisation's definitions a result column relies on.

        Args:
            names: The column, then the inputs it is computed from (a derived metric's numerator and denominator).
            platforms: The recipe's platforms; a mapping on another platform plays no part.

        Returns:
            The KPI's provenance first when the column is one, then each mapping onto an input, in order, distinct.
        """
        notes: list[str] = []
        by_name = {metric.name: metric for metric in self.metrics}
        if names and names[0] in by_name:
            notes.append(by_name[names[0]].provenance)
        notes.extend(
            mapping.provenance for mapping in self.mappings if mapping.metric in names and mapping.platform in platforms
        )
        return list(dict.fromkeys(notes))
