"""Tests for ``interloper_duckdb.types``."""

import datetime
from decimal import Decimal
from typing import Any

import pytest
from interloper.schema import FieldSpec

from interloper_duckdb.types import column_type, rounds, value_type


@pytest.mark.parametrize(
    ("python_type", "expected"),
    [
        (bool, "BOOLEAN"),
        (int, "BIGINT"),
        (float, "DOUBLE"),
        (Decimal, "DECIMAL(38,9)"),
        (datetime.datetime, "TIMESTAMPTZ"),
        (datetime.date, "DATE"),
        (bytes, "BLOB"),
        (str, "VARCHAR"),
        (Any, "VARCHAR"),
    ],
)
def test_scalar_types(python_type, expected):
    assert column_type(FieldSpec("c", python_type, nullable=True)) == expected


def test_nested_is_json():
    inner = (FieldSpec("x", int, nullable=True),)
    assert column_type(FieldSpec("c", dict, nullable=True, fields=inner)) == "JSON"


def test_repeated_is_json():
    assert column_type(FieldSpec("c", int, nullable=True, repeated=True)) == "JSON"


def test_a_nested_field_is_a_struct_value():
    inner = (FieldSpec("city", str, nullable=True),)
    assert value_type(FieldSpec("c", dict, nullable=True, fields=inner)) == 'STRUCT("city" VARCHAR)'


def test_a_repeated_field_is_a_list_value():
    assert value_type(FieldSpec("c", int, nullable=True, repeated=True)) == "BIGINT[]"


def test_a_repeated_nested_field_is_a_list_of_structs():
    inner = (FieldSpec("city", str, nullable=True),)
    spec = FieldSpec("c", dict, nullable=True, repeated=True, fields=inner)
    assert value_type(spec) == 'STRUCT("city" VARCHAR)[]'


def test_a_scalar_is_stored_as_its_value_type():
    spec = FieldSpec("c", int, nullable=True)
    assert column_type(spec) == value_type(spec) == "BIGINT"


@pytest.mark.parametrize("stored", ["DOUBLE", "FLOAT", "DECIMAL(18,3)"])
def test_a_fractional_column_read_as_int_rounds(stored):
    assert rounds(FieldSpec("c", int, nullable=True), stored)


@pytest.mark.parametrize(
    ("python_type", "stored"), [(int, "BIGINT"), (int, "INTEGER"), (float, "DOUBLE"), (float, "BIGINT")]
)
def test_a_whole_or_float_read_does_not_round(python_type, stored):
    assert not rounds(FieldSpec("c", python_type, nullable=True), stored)
