"""Polars representation: table views and schema operations for eager and lazy Polars frames.

Registered with core through the ``representations`` section of this
package's ``extension.yaml``. polars is imported where a frame is handled,
never at module level: every conversion loads the registered
representations, and that must not load polars into a process that never
holds a frame. Every operation on a lazy frame stays lazy but `collect` and
`to_rows`, so a plan runs where whoever stores it decides.
"""

from __future__ import annotations

import logging
import sys
from typing import TYPE_CHECKING, Any, ClassVar

from interloper.errors import SchemaError
from interloper.representation import Representation, TableData, iso_label
from interloper.schema import Schema
from pydantic import create_model

if TYPE_CHECKING:
    import polars as pl

logger = logging.getLogger(__name__)


class PolarsRepresentation(Representation):
    """Generic table views and schema operations for Polars frames, eager or lazy."""

    key: ClassVar[str] = "polars"

    def matches(self, data: Any) -> bool:
        """Return whether *data* is a Polars ``DataFrame`` or ``LazyFrame``.

        Without polars imported, no value can be one, so the check never
        imports it.

        Args:
            data: The value to test.

        Returns:
            ``True`` for Polars frames.
        """
        polars = sys.modules.get("polars")
        return polars is not None and isinstance(data, (polars.DataFrame, polars.LazyFrame))

    def collect(self, data: pl.DataFrame | pl.LazyFrame) -> pl.DataFrame:
        """Run a lazy frame's plan; an eager frame comes back as it is.

        Args:
            data: The frame.

        Returns:
            The eager frame.
        """
        import polars as pl

        return data.collect() if isinstance(data, pl.LazyFrame) else data

    def to_rows(self, data: pl.DataFrame | pl.LazyFrame) -> list[dict[str, Any]]:
        """Return the frame as rows, running a lazy frame's plan.

        Args:
            data: The frame to view.

        Returns:
            One dict per row, nulls as ``None``.
        """
        return self.collect(data).to_dicts()

    def from_rows(self, rows: list[dict[str, Any]]) -> pl.DataFrame:
        """Build an eager frame from rows, each column's type inferred from all its values.

        Args:
            rows: The rows to hold.

        Returns:
            The frame.
        """
        import polars as pl

        return pl.DataFrame(rows, infer_schema_length=None)

    def from_table(self, table: TableData) -> pl.DataFrame:
        """Import a table that exports the Arrow C stream directly; any other through its rows.

        Args:
            table: The table to convert, bound to its own representation.

        Returns:
            The table as an eager frame.
        """
        if not hasattr(table.data, "__arrow_c_stream__"):
            return super().from_table(table)
        import polars as pl

        return pl.DataFrame(table.data)

    def columns(self, data: pl.DataFrame | pl.LazyFrame) -> list[str]:
        """Return the frame's column names, resolving a lazy frame's schema without running it.

        Args:
            data: The frame.

        Returns:
            The names, in order.
        """
        return data.collect_schema().names()

    def filter_eq(self, data: pl.DataFrame | pl.LazyFrame, column: str, value: Any) -> pl.DataFrame | pl.LazyFrame:
        """Return the rows whose *column* equals *value*, compared as strings.

        Args:
            data: The frame.
            column: Name of the column to compare.
            value: The value each kept row's *column* must equal.

        Returns:
            The matching rows, lazy when *data* is.
        """
        import polars as pl

        return data.filter(pl.col(column).cast(pl.String) == str(value))

    def filter_range(
        self, data: pl.DataFrame | pl.LazyFrame, column: str, start: Any, end: Any
    ) -> pl.DataFrame | pl.LazyFrame:
        """Return the rows whose *column* falls in ``[start, end)``.

        Each bound is cast to the column's type, so a naive datetime bound
        compares with a zoned column in that zone. A string column compares
        ISO labels, as the rows representation does.

        Args:
            data: The frame.
            column: Name of the column to compare.
            start: Inclusive lower bound of the range.
            end: Exclusive upper bound of the range.

        Returns:
            The matching rows, lazy when *data* is.
        """
        import polars as pl

        dtype = data.collect_schema()[column]
        lower, upper = (
            pl.lit(iso_label(bound)) if dtype == pl.String else pl.lit(bound).cast(dtype) for bound in (start, end)
        )
        return data.filter((pl.col(column) >= lower) & (pl.col(column) < upper))

    def reconcile(
        self, data: pl.DataFrame | pl.LazyFrame, schema: type[Schema], *, strict: bool = False
    ) -> pl.DataFrame | pl.LazyFrame:
        """Select the declared columns in order, each cast to its declared Polars type.

        A missing nullable column is filled with nulls; a missing required one
        is refused. Non-strict drops extra columns and turns a value that does
        not cast into a null. Strict refuses an extra column, and a value that
        does not cast fails when the frame is collected. Nulls in a
        non-nullable column are refused on an eager frame; a lazy frame's are
        not checked, as that would run its plan.

        Args:
            data: The frame.
            schema: The schema whose field specs drive the casts (see `polars_schema`).
            strict: Refuse mismatches instead of repairing them; defaults to ``False``.

        Returns:
            The reconciled frame, lazy when *data* is.

        Raises:
            SchemaError: If a required column is missing, a non-nullable column of an eager frame
                holds a null, or, when strict, an extra column is present.
        """
        import polars as pl

        from interloper_polars.types import polars_schema

        present = data.collect_schema().names()
        specs = schema.field_specs()
        extra = sorted(set(present) - {spec.name for spec in specs})
        if extra and strict:
            raise SchemaError(f"Reconciliation failed: columns not in the schema: {', '.join(extra)}.")
        if extra:
            logger.warning(
                "Reconciliation to schema '%s' dropped columns not in the schema: %s", schema.__name__, extra
            )
        for spec in specs:
            if spec.name not in present and not spec.nullable:
                raise SchemaError(f"Reconciliation failed: required column '{spec.name}' is missing.")
        types = polars_schema(schema)
        reconciled = data.with_columns(pl.lit(None).alias(name) for name in types if name not in present).select(
            pl.col(name).cast(dtype, strict=strict) for name, dtype in types.items()
        )
        if isinstance(reconciled, pl.DataFrame):
            for spec in specs:
                if not spec.nullable and reconciled[spec.name].null_count():
                    raise SchemaError(f"Reconciliation failed: non-nullable column '{spec.name}' contains null values.")
        return reconciled

    def infer(self, data: pl.DataFrame | pl.LazyFrame) -> type[Schema]:
        """Infer a `Schema` from the frame's types, resolving a lazy frame's schema without running it.

        All fields are optional, mirroring :meth:`Schema.infer`.

        Args:
            data: The frame to infer from.

        Returns:
            A dynamically created Schema subclass.

        Raises:
            SchemaError: If the frame has no columns.
        """
        from interloper_polars.types import python_type

        types = data.collect_schema()
        if not types:
            raise SchemaError("Cannot infer schema from a frame with no columns.")
        fields: dict[str, Any] = {name: (python_type(dtype) | None, None) for name, dtype in types.items()}
        return create_model("InferredSchema", __base__=Schema, **fields)

    def concat(self, tables: list[Any]) -> pl.DataFrame | pl.LazyFrame:
        """Return the rows of every frame, in order, widening a column's type where frames differ.

        Args:
            tables: The frames to join, all eager or all lazy.

        Returns:
            One frame, lazy when the inputs are.
        """
        import polars as pl

        return pl.concat(tables, how="vertical_relaxed")


POLARS_REPRESENTATION = PolarsRepresentation()
