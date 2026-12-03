"""Column semantics a schema declares for the recipe engine.

A column is a metric (aggregated, in a unit) or a dimension (grouped and filtered by). ``comparable`` says
whether the column means the same on every platform that publishes it, so a recipe may combine it across them.
The declaration rides on the field as ``json_schema_extra`` under ``x-recipe``, so it also reaches the JSON schema.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, cast

from interloper.schema import Schema

KEY = "x-recipe"


@dataclass(frozen=True)
class ColumnSemantics:
    """What a recipe may do with a column."""

    role: Literal["metric", "dimension"]
    unit: str | None
    comparable: bool
    aggregation: str | None

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> ColumnSemantics:
        """Read a declaration as ``metric`` or ``dimension`` wrote it under ``x-recipe``.

        Args:
            payload: The declaration: ``role`` and ``comparable``, plus ``unit`` and ``aggregation`` on a metric.

        Returns:
            The semantics, ``unit`` and ``aggregation`` ``None`` on a dimension.
        """
        return cls(
            role=payload["role"],
            unit=payload.get("unit"),
            comparable=payload["comparable"],
            aggregation=payload.get("aggregation"),
        )


def metric(*, aggregation: Literal["sum"] = "sum", unit: Literal["count", "money"], comparable: bool) -> dict[str, Any]:
    """Declare a column as a metric, for a field's ``json_schema_extra``.

    Args:
        aggregation: How the column is combined over rows.
        unit: What the column counts or measures.
        comparable: Whether it means the same on every platform that publishes it.

    Returns:
        The ``json_schema_extra`` payload.
    """
    return {KEY: {"role": "metric", "aggregation": aggregation, "unit": unit, "comparable": comparable}}


def dimension(*, comparable: bool) -> dict[str, Any]:
    """Declare a column as a dimension, for a field's ``json_schema_extra``.

    Args:
        comparable: Whether it means the same on every platform that publishes it.

    Returns:
        The ``json_schema_extra`` payload.
    """
    return {KEY: {"role": "dimension", "comparable": comparable}}


def semantics_of(schema: type[Schema]) -> dict[str, ColumnSemantics]:
    """Return the semantics a schema declares for its columns.

    Args:
        schema: The schema class whose fields are read.

    Returns:
        Each declared column's name to its semantics, in field order; a column without a declaration is left out.
    """
    declared: dict[str, ColumnSemantics] = {}
    for name, field in schema.model_fields.items():
        extra = field.json_schema_extra
        payload = extra.get(KEY) if isinstance(extra, dict) else None
        if isinstance(payload, dict):
            declared[name] = ColumnSemantics.from_payload(cast(dict[str, Any], payload))
    return declared
