"""Arrow representation: table views for pyarrow tables and record batches.

Registered with core through the ``representations`` section of this
package's ``extension.yaml``. pyarrow is imported where a table is handled,
never at module level: every conversion loads the registered
representations, and that must not load pyarrow into a process that never
holds an Arrow table.
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any, ClassVar

from interloper.representation import Representation, RowsRepresentation, TableData

if TYPE_CHECKING:
    import pyarrow as pa
    from interloper.schema import Schema


class ArrowRepresentation(Representation):
    """Generic table views for pyarrow tables and record batches.

    It imports any table that exports the Arrow C stream without going
    through rows. Filters, reconciliation and inference go through rows.
    """

    key: ClassVar[str] = "arrow"
    _rows: ClassVar[RowsRepresentation] = RowsRepresentation()

    def matches(self, data: Any) -> bool:
        """Return whether *data* is a pyarrow ``Table`` or ``RecordBatch``.

        Without pyarrow imported, no value can be one, so the check never
        imports it.

        Args:
            data: The value to test.

        Returns:
            ``True`` for Arrow tables and record batches.
        """
        pyarrow = sys.modules.get("pyarrow")
        return pyarrow is not None and isinstance(data, (pyarrow.Table, pyarrow.RecordBatch))

    def to_rows(self, data: pa.Table | pa.RecordBatch) -> list[dict[str, Any]]:
        """Return the table as rows.

        Args:
            data: The table or record batch to view.

        Returns:
            One dict per row, nulls as ``None``.
        """
        return data.to_pylist()

    def from_rows(self, rows: list[dict[str, Any]]) -> pa.Table:
        """Build a table from rows, its types inferred by pyarrow.

        Args:
            rows: The rows to hold.

        Returns:
            The table.
        """
        import pyarrow as pa

        return pa.Table.from_pylist(rows)

    def from_table(self, table: TableData) -> pa.Table:
        """Import a table that exports the Arrow C stream directly; any other through its rows.

        Args:
            table: The table to convert, bound to its own representation.

        Returns:
            The table as an Arrow table.
        """
        if not hasattr(table.data, "__arrow_c_stream__"):
            return super().from_table(table)
        import pyarrow as pa

        return pa.table(table.data)

    def columns(self, data: pa.Table | pa.RecordBatch) -> list[str]:
        """Return the table's column names.

        Args:
            data: The table or record batch.

        Returns:
            The names, in order.
        """
        return list(data.schema.names)

    def filter_eq(self, data: pa.Table | pa.RecordBatch, column: str, value: Any) -> pa.Table:
        """Return the rows whose *column* equals *value*, compared as strings, keeping the table's types.

        Args:
            data: The table or record batch.
            column: Name of the column to compare.
            value: The value each kept row's *column* must equal.

        Returns:
            The matching rows, as an Arrow table with the input's schema.
        """
        return self._typed(self._rows.filter_eq(self.to_rows(data), column, value), data)

    def filter_range(self, data: pa.Table | pa.RecordBatch, column: str, start: Any, end: Any) -> pa.Table:
        """Return the rows whose *column* falls in ``[start, end)``, keeping the table's types.

        Args:
            data: The table or record batch.
            column: Name of the column to compare.
            start: Inclusive lower bound of the range.
            end: Exclusive upper bound of the range.

        Returns:
            The matching rows, as an Arrow table with the input's schema.
        """
        return self._typed(self._rows.filter_range(self.to_rows(data), column, start, end), data)

    def reconcile(self, data: pa.Table | pa.RecordBatch, schema: type[Schema], *, strict: bool = False) -> pa.Table:
        """Reconcile the table against the schema, through rows.

        Args:
            data: The table or record batch.
            schema: The schema to align the rows to.
            strict: Refuse extra or missing columns and values the schema rejects; defaults to ``False``.

        Returns:
            The reconciled rows, as an Arrow table.
        """
        return self.from_rows(self._rows.reconcile(self.to_rows(data), schema, strict=strict))

    def infer(self, data: pa.Table | pa.RecordBatch) -> type[Schema]:
        """Infer a `Schema` from the table, through rows.

        Args:
            data: The table or record batch.

        Returns:
            A dynamically created Schema subclass.
        """
        return self._rows.infer(self.to_rows(data))

    def concat(self, tables: list[pa.Table | pa.RecordBatch]) -> pa.Table:
        """Return the rows of every table, in order, as one table.

        A window's partitions need not share one schema, as Polars and pandas
        join them: a column one table lacks or left all null takes its type
        from the others, and integers joined with floats become floats.

        Args:
            tables: The tables or record batches to join.

        Returns:
            One Arrow table.
        """
        import pyarrow as pa

        return pa.concat_tables([pa.table(table) for table in tables], promote_options="permissive")

    @staticmethod
    def _typed(rows: list[dict[str, Any]], like: pa.Table | pa.RecordBatch) -> pa.Table:
        """Build a table from rows with another table's schema, so a filter keeps its types.

        Args:
            rows: The rows kept.
            like: The table they were taken from.

        Returns:
            The rows as an Arrow table with *like*'s schema.
        """
        import pyarrow as pa

        return pa.Table.from_pylist(rows, schema=like.schema)


ARROW_REPRESENTATION = ArrowRepresentation()
