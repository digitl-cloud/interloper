"""Tests for ``interloper_polars.types``."""

import datetime as dt
import subprocess
import sys
from decimal import Decimal
from typing import Any

import polars as pl
import pytest
from interloper.schema import FieldSpec, Schema
from pydantic import BaseModel

from interloper_polars.types import polars_schema, polars_type


class Address(BaseModel):
    city: str | None = None


class Customer(Schema):
    name: str | None
    visits: int | None
    addresses: list[Address] | None = None


@pytest.mark.parametrize(
    ("declared", "expected"),
    [
        (bool, pl.Boolean()),
        (int, pl.Int64()),
        (float, pl.Float64()),
        (Decimal, pl.Decimal(38, 9)),
        (dt.datetime, pl.Datetime("us", "UTC")),
        (dt.date, pl.Date()),
        (bytes, pl.Binary()),
        (str, pl.String()),
    ],
)
def test_every_declared_type_maps_to_its_polars_type(declared, expected):
    assert polars_type(FieldSpec("c", declared, nullable=True)) == expected


def test_an_untyped_field_is_a_string():
    assert polars_type(FieldSpec("c", Any, nullable=True)) == pl.String()


def test_a_repeated_nested_field_is_a_list_of_structs():
    inner = (FieldSpec("city", str, nullable=True),)
    spec = FieldSpec("c", Address, nullable=True, repeated=True, fields=inner)
    assert polars_type(spec) == pl.List(pl.Struct({"city": pl.String()}))


def test_a_schema_maps_in_declaration_order():
    assert polars_schema(Customer) == pl.Schema(
        {"name": pl.String(), "visits": pl.Int64(), "addresses": pl.List(pl.Struct({"city": pl.String()}))}
    )


def test_importing_the_package_does_not_import_polars():
    probe = "import sys, interloper_polars; print('polars' in sys.modules)"
    output = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=True).stdout
    assert output.strip() == "False"
