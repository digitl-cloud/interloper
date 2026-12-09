"""Tests for ``interloper_arrow.formats``."""

import datetime
import subprocess
import sys
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from interloper.destination.formats import FORMATS
from interloper.schema import Schema
from pydantic import Field

from interloper_arrow.formats import ParquetFormat


class _RowSchema(Schema):
    id: int | None = Field(..., description="Row id")
    cost: float | None = Field(...)
    day: datetime.date | None = Field(...)


class TestParquetFormat:
    """Parquet serialization."""

    def test_round_trip_types_preserved_with_specs(self):
        rows = [
            {"id": 1, "cost": 1.5, "day": datetime.date(2024, 1, 1)},
            {"id": None, "cost": None, "day": None},
        ]
        payload = ParquetFormat().serialize(rows, _RowSchema.field_specs())
        assert ParquetFormat().deserialize(payload) == rows

    def test_round_trip_without_specs_infers(self):
        rows = [{"id": 1, "name": "a"}]
        payload = ParquetFormat().serialize(rows, None)
        assert ParquetFormat().deserialize(payload) == rows

    def test_schema_stable_when_column_all_null(self):
        """Specs pin column types; an all-null column keeps its declared type."""
        payload = ParquetFormat().serialize([{"id": None, "cost": None, "day": None}], _RowSchema.field_specs())
        assert ParquetFormat().deserialize(payload) == [{"id": None, "cost": None, "day": None}]

    def test_untyped_field_stringified(self):
        class AnySchema(Schema):
            val: Any = Field(None)

        payload = ParquetFormat().serialize([{"val": 42}], AnySchema.field_specs())
        assert ParquetFormat().deserialize(payload) == [{"val": "42"}]

    def test_repeated_field(self):
        class TagsSchema(Schema):
            tags: list[str]

        rows = [{"tags": ["a", "b"]}]
        payload = ParquetFormat().serialize(rows, TagsSchema.field_specs())
        assert ParquetFormat().deserialize(payload) == rows

    def test_empty_with_specs(self):
        payload = ParquetFormat().serialize([], _RowSchema.field_specs())
        assert ParquetFormat().deserialize(payload) == []

    def test_declared_types_map_to_bigquery_loadable_arrow_types(self):
        class Address(Schema):
            city: str | None = Field(None)

        class TypedSchema(Schema):
            active: bool | None = Field(None)
            amount: Decimal | None = Field(None)
            seen_at: datetime.datetime | None = Field(None)
            blob: bytes | None = Field(None)
            address: Address | None = Field(None)

        rows = [
            {
                "active": True,
                "amount": Decimal("9.990000000"),
                "seen_at": datetime.datetime(2024, 1, 1, 12, 30),
                "blob": b"\x00\x01",
                "address": {"city": "Hamburg"},
            }
        ]
        payload = ParquetFormat().serialize(rows, TypedSchema.field_specs())

        schema = pq.read_schema(pa.BufferReader(payload))
        assert schema.field("active").type == pa.bool_()
        assert schema.field("amount").type == pa.decimal128(38, 9)
        assert schema.field("seen_at").type == pa.timestamp("us")
        assert schema.field("blob").type == pa.binary()
        assert schema.field("address").type == pa.struct([pa.field("city", pa.string())])
        assert ParquetFormat().deserialize(payload) == rows


class TestDeclaration:
    """Parquet is declared under its key, and listing or looking up formats loads no pyarrow."""

    def test_parquet_is_declared_under_its_key(self):
        assert FORMATS["parquet"] is ParquetFormat
        assert ParquetFormat.key == "parquet"

    def test_listing_formats_loads_no_pyarrow(self):
        code = (
            "import sys; from interloper.destination.formats import FORMATS; "
            "assert 'parquet' in dict(FORMATS.items()); assert 'pyarrow' not in sys.modules"
        )
        subprocess.run([sys.executable, "-c", code], check=True)

    def test_looking_up_jsonl_loads_no_pyarrow(self):
        code = (
            "import sys; from interloper.destination.formats import FORMATS; "
            "FORMATS['jsonl']; assert 'pyarrow' not in sys.modules"
        )
        subprocess.run([sys.executable, "-c", code], check=True)
