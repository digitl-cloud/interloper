"""Polars' view of interloper's field types, both ways.

The one module of the package that imports polars when imported: the rest
reaches it only where a frame is handled.
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from typing import Any

import polars as pl
from interloper.schema import FieldSpec, Schema

# Matched by exact type: bool is an int subclass.
POLARS_TYPES: dict[Any, pl.DataType] = {
    bool: pl.Boolean(),
    int: pl.Int64(),
    float: pl.Float64(),
    Decimal: pl.Decimal(38, 9),
    dt.datetime: pl.Datetime("us", "UTC"),
    dt.date: pl.Date(),
    bytes: pl.Binary(),
    str: pl.String(),
}

# What a schema inferred from a frame declares, whatever the width or zone.
PYTHON_TYPES: dict[type[pl.DataType], type] = {
    pl.Boolean: bool,
    pl.Int8: int,
    pl.Int16: int,
    pl.Int32: int,
    pl.Int64: int,
    pl.UInt8: int,
    pl.UInt16: int,
    pl.UInt32: int,
    pl.UInt64: int,
    pl.Float32: float,
    pl.Float64: float,
    pl.Decimal: Decimal,
    pl.Datetime: dt.datetime,
    pl.Date: dt.date,
    pl.Binary: bytes,
    pl.String: str,
}


def polars_type(spec: FieldSpec) -> pl.DataType:
    """Return the Polars type of a declared field.

    A nested model is a struct of its fields and a repeated field a list of
    its item; a scalar maps through `POLARS_TYPES`, anything it does not
    name (``typing.Any`` included) being a string.

    Args:
        spec: The field spec, from :meth:`Schema.field_specs`.

    Returns:
        The Polars type.
    """
    if spec.fields is not None:
        item: pl.DataType = pl.Struct({child.name: polars_type(child) for child in spec.fields})
    else:
        item = POLARS_TYPES.get(spec.type, pl.String())
    return pl.List(item) if spec.repeated else item


def polars_schema(schema: type[Schema]) -> pl.Schema:
    """Return the Polars schema of a declared schema, in declaration order.

    Args:
        schema: The schema to map.

    Returns:
        Each field's name to its Polars type (see `polars_type`).
    """
    return pl.Schema({spec.name: polars_type(spec) for spec in schema.field_specs()})


def python_type(dtype: pl.DataType) -> type:
    """Return the Python type a schema inferred from a frame declares for a Polars type.

    Args:
        dtype: A frame column's Polars type.

    Returns:
        The Python type, through `PYTHON_TYPES`; ``str`` for any type it does not name.
    """
    return PYTHON_TYPES.get(type(dtype), str)
