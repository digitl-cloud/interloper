"""Tests for ``interloper.semantics``."""

from pydantic import Field

from interloper import Schema
from interloper.semantics import ColumnSemantics, dimension, metric, semantics_of


class Toy(Schema):
    cost: float | None = Field(default=None, json_schema_extra=metric(unit="money", comparable=True))
    status: str | None = Field(default=None, json_schema_extra=dimension(comparable=False))
    note: str | None = None


def test_semantics_of_reads_declared_columns_only():
    assert semantics_of(Toy) == {
        "cost": ColumnSemantics("metric", "money", True, "sum"),
        "status": ColumnSemantics("dimension", None, False, None),
    }


def test_declaration_reaches_the_json_schema():
    assert Toy.model_json_schema()["properties"]["cost"]["x-recipe"]["unit"] == "money"
