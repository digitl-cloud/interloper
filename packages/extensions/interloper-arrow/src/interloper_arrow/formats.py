"""The Parquet file format, written and read through pyarrow.

pyarrow is imported where a payload is encoded or decoded, never at module
level: the API lists the installed formats to build a destination's form, and
that must not load pyarrow into a process that never writes Parquet.
"""

from __future__ import annotations

import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from interloper.destination.formats import FileFormat
from interloper.schema import FieldSpec

if TYPE_CHECKING:
    import pyarrow as pa


class ParquetFormat(FileFormat):
    """Parquet via pyarrow: full type fidelity, ideal for external tables."""

    key = "parquet"
    label = "Parquet"
    extension = "parquet"
    content_type = "application/vnd.apache.parquet"

    def serialize(self, rows: list[dict[str, Any]], specs: list[FieldSpec] | None) -> bytes:
        """Serialize records as a Parquet file.

        With field specs, the Arrow schema is built from them so the file
        shape is deterministic and stable across partitions; without, pyarrow
        infers it from the data.

        Args:
            rows: The records to serialize.
            specs: The field specs the Arrow schema is built from, when given.

        Returns:
            The Parquet payload.
        """
        import pyarrow as pa
        import pyarrow.parquet as pq

        if specs is not None:
            rows = _stringify_untyped(rows, specs)
            table = pa.Table.from_pylist(rows, schema=pa.schema([_spec_to_arrow_field(spec) for spec in specs]))
        else:
            table = pa.Table.from_pylist(rows)
        buffer = pa.BufferOutputStream()
        pq.write_table(table, buffer)
        return buffer.getvalue().to_pybytes()

    def deserialize(self, payload: bytes) -> list[dict[str, Any]]:
        """Read a Parquet payload into records (types preserved).

        Args:
            payload: The Parquet payload.

        Returns:
            One dict per row.
        """
        import pyarrow as pa
        import pyarrow.parquet as pq

        return pq.read_table(pa.BufferReader(payload)).to_pylist()


def _spec_to_arrow_field(spec: FieldSpec) -> pa.Field:
    """Map a field spec to an Arrow field (nested records as structs).

    Args:
        spec: The field spec to map.

    Returns:
        The Arrow field, wrapped in ``list_`` when the spec is repeated.
    """
    import pyarrow as pa

    if spec.fields is not None:
        arrow_type: pa.DataType = pa.struct([_spec_to_arrow_field(child) for child in spec.fields])
    else:
        arrow_type = _python_type_to_arrow_type(spec.type)
    if spec.repeated:
        arrow_type = pa.list_(arrow_type)
    return pa.field(spec.name, arrow_type, nullable=spec.nullable)


def _is_concrete_type(python_type: Any) -> bool:
    """Return whether *python_type* is a real class the Arrow mapping can use.

    ``typing.Any`` is excluded explicitly: it is a class, so it passes
    ``isinstance(..., type)``, but it types nothing.

    Args:
        python_type: The declared type to test.

    Returns:
        True when the type is a concrete class.

    """
    return python_type is not Any and isinstance(python_type, type)


def _python_type_to_arrow_type(python_type: Any) -> pa.DataType:
    """Map a Python *type* (from a FieldSpec) to an Arrow type.

    Mirrors the BigQuery mapping (``Decimal`` to NUMERIC precision/scale) so
    parquet files load into BigQuery without casts.

    Args:
        python_type: The declared Python type.

    Returns:
        The Arrow type.

    """
    import pyarrow as pa

    if not _is_concrete_type(python_type):
        return pa.string()  # typing.Any or unresolvable annotations
    if issubclass(python_type, bool):
        return pa.bool_()
    if issubclass(python_type, int):
        return pa.int64()
    if issubclass(python_type, float):
        return pa.float64()
    if issubclass(python_type, Decimal):
        return pa.decimal128(38, 9)
    if issubclass(python_type, datetime.datetime):
        return pa.timestamp("us")
    if issubclass(python_type, datetime.date):
        return pa.date32()
    if issubclass(python_type, bytes):
        return pa.binary()
    return pa.string()


def _stringify_untyped(rows: list[dict[str, Any]], specs: list[FieldSpec]) -> list[dict[str, Any]]:
    """Stringify values of untyped (``Any``) scalar fields.

    Those fields map to Arrow strings, and ``from_pylist`` does not coerce
    e.g. ints into a string column, so pre-convert so the write cannot fail on
    a column the schema could not type.

    Args:
        rows: The records to rewrite.
        specs: The field specs deciding which fields are untyped.

    Returns:
        The rows, copied only when a conversion applies.
    """
    untyped = {
        spec.name for spec in specs if spec.fields is None and not spec.repeated and not _is_concrete_type(spec.type)
    }
    if not untyped:
        return rows
    return [
        {
            key: (str(value) if key in untyped and value is not None and not isinstance(value, str) else value)
            for key, value in row.items()
        }
        for row in rows
    ]
