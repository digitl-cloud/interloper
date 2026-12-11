"""DuckDB's view of interloper's field types, and how it quotes the names in them."""

from __future__ import annotations

import datetime
import json
from decimal import Decimal
from typing import Any

from interloper.schema import FieldSpec

JSON = "JSON"

# Ordered: the first base class that matches wins, so bool (a subclass of int)
# and datetime (a subclass of date) must come before their parents.
_PYTHON_TO_DUCKDB: dict[type, str] = {
    bool: "BOOLEAN",
    int: "BIGINT",
    float: "DOUBLE",
    Decimal: "DECIMAL(38,9)",
    datetime.datetime: "TIMESTAMPTZ",
    datetime.date: "DATE",
    bytes: "BLOB",
    str: "VARCHAR",
}

# Stored types a declared value type refuses to read, by declared type: the
# cast would round every stored value rather than fail. Matched on the stored
# type's name, without its parameters (``DECIMAL(18,3)``).
ROUNDING_READS: dict[str, frozenset[str]] = {
    "BIGINT": frozenset({"DOUBLE", "FLOAT", "DECIMAL"}),
}


def column_type(spec: FieldSpec) -> str:
    """Return the DuckDB column type a field is stored as.

    Nested models and repeated fields are stored as ``JSON``; anything else
    as its value type (see `value_type`).

    Args:
        spec: The field spec, from :meth:`Schema.field_specs`.

    Returns:
        A DuckDB type name.
    """
    if spec.fields is not None or spec.repeated:
        return JSON
    return value_type(spec)


def value_type(spec: FieldSpec) -> str:
    """Return the DuckDB type of a field's values, what a stored column is cast to when read.

    A nested model is a ``STRUCT`` of its fields and a repeated field a list
    of its item; a scalar maps through its Python type, and anything that is
    not a class (``typing.Any``) or that matches no known type is a
    ``VARCHAR``.

    Args:
        spec: The field spec, from :meth:`Schema.field_specs`.

    Returns:
        A DuckDB type name.
    """
    if spec.fields is not None:
        item = "STRUCT(" + ", ".join(f"{quote(child.name)} {value_type(child)}" for child in spec.fields) + ")"
    else:
        item = _scalar_type(spec.type)
    return f"{item}[]" if spec.repeated else item


def read_value(spec: FieldSpec, column: str, stored: str) -> str:
    """Return the SQL reading a stored column as its declared field's values.

    A nested or repeated field stored as JSON text is parsed leniently, so a
    model that gains or loses a field still reads: a key the stored value
    lacks is ``NULL``, one the field does not declare is ignored. A naive
    ``TIMESTAMP`` (a table interloper did not create) is read as UTC, as a
    naive datetime is, whatever the session's zone. Anything else is cast
    to its value type (see `value_type`).

    Args:
        spec: The declared field.
        column: The column, quoted.
        stored: The column's stored type, as the information schema names it.

    Returns:
        A SQL expression.
    """
    if (spec.fields is not None or spec.repeated) and stored in (JSON, "VARCHAR"):
        structure = json.dumps(_json_structure(spec)).replace("'", "''")
        return f"from_json({column}, '{structure}')"
    declared = value_type(spec)
    if stored == "TIMESTAMP" and declared == "TIMESTAMPTZ":
        return f"timezone('UTC', {column})"
    return f"CAST({column} AS {declared})"


def rounds(spec: FieldSpec, stored: str) -> bool:
    """Return whether reading a stored column as a field's values would round them (see `ROUNDING_READS`).

    Args:
        spec: The declared field.
        stored: The column's stored type, as the information schema names it.

    Returns:
        ``True`` when the stored type is fractional and the field's is not.
    """
    return stored.split("(", maxsplit=1)[0] in ROUNDING_READS.get(value_type(spec), frozenset())


def _json_structure(spec: FieldSpec) -> Any:
    """Return a field's structure as DuckDB's ``from_json`` takes it.

    Args:
        spec: The field spec.

    Returns:
        An object of the fields' structures for a nested model, a one-item
        list for a repeated field, the type name for a scalar.
    """
    if spec.fields is not None:
        item: Any = {child.name: _json_structure(child) for child in spec.fields}
    else:
        item = _scalar_type(spec.type)
    return [item] if spec.repeated else item


def _scalar_type(python_type: Any) -> str:
    """Return the DuckDB type of a scalar Python type.

    Args:
        python_type: The field's unwrapped Python type.

    Returns:
        A DuckDB type name, ``VARCHAR`` for anything unknown or not a class.
    """
    if isinstance(python_type, type):
        for base, name in _PYTHON_TO_DUCKDB.items():
            if issubclass(python_type, base):
                return name
    return "VARCHAR"


def quote(identifier: str) -> str:
    """Quote an identifier for DuckDB, escaping embedded double quotes.

    Args:
        identifier: A schema, table, column or struct field name.

    Returns:
        The double-quoted identifier.
    """
    escaped = identifier.replace('"', '""')
    return f'"{escaped}"'
