"""Tests for ``interloper.destination.formats``."""

import datetime
from decimal import Decimal
from typing import Any

import pytest

from interloper.destination.formats import FORMATS, CSVFormat, FileFormat, JSONLFormat, _adopt_format
from interloper.extension import MANIFESTS
from interloper.schema import FieldSpec


class TestJSONLFormat:
    """NDJSON serialization."""

    def test_round_trip(self):
        rows = [{"id": 1, "name": "a"}, {"id": 2, "name": None}]
        payload = JSONLFormat().serialize(rows, None)
        assert JSONLFormat().deserialize(payload) == rows

    def test_one_object_per_line(self):
        payload = JSONLFormat().serialize([{"a": 1}, {"a": 2}], None)
        assert payload == b'{"a": 1}\n{"a": 2}'

    def test_dates_and_decimals_serialized(self):
        rows = [{"day": datetime.date(2024, 1, 2), "cost": Decimal("9.99")}]
        assert JSONLFormat().deserialize(JSONLFormat().serialize(rows, None)) == [{"day": "2024-01-02", "cost": "9.99"}]

    def test_nan_becomes_null(self):
        payload = JSONLFormat().serialize([{"cost": float("nan")}], None)
        assert JSONLFormat().deserialize(payload) == [{"cost": None}]

    def test_empty(self):
        assert JSONLFormat().serialize([], None) == b""
        assert JSONLFormat().deserialize(b"") == []


class TestCSVFormat:
    """CSV serialization."""

    def test_round_trip_as_strings(self):
        rows = [{"id": 1, "name": "a"}]
        payload = CSVFormat().serialize(rows, None)
        assert CSVFormat().deserialize(payload) == [{"id": "1", "name": "a"}]

    def test_empty_cell_reads_as_none(self):
        payload = CSVFormat().serialize([{"id": 1, "name": None}], None)
        assert CSVFormat().deserialize(payload) == [{"id": "1", "name": None}]

    def test_empty(self):
        assert CSVFormat().serialize([], None) == b""
        assert CSVFormat().deserialize(b"") == []


class TestFormatsRegistry:
    """Core declares its text formats in its manifest, each under its own key."""

    def test_core_declares_jsonl_and_csv(self):
        declared = {entry.name for entry in MANIFESTS.entries("formats") if entry.extension == "core"}
        assert declared == {"jsonl", "csv"}

    def test_each_core_format_is_declared_under_its_key(self):
        assert FORMATS["jsonl"] is JSONLFormat
        assert JSONLFormat.key == "jsonl"
        assert FORMATS["csv"] is CSVFormat
        assert CSVFormat.key == "csv"


class TestAdoption:
    """A declared format is adopted only as a FileFormat class setting every class attribute a format sets."""

    def test_a_complete_format_keeps_its_declared_name(self):
        assert _adopt_format("jsonl", JSONLFormat) == ("jsonl", JSONLFormat)

    def test_a_format_missing_its_label_is_refused(self):
        class Unlabelled(FileFormat):
            """A format that sets everything but its label."""

            key = extension = "unlabelled"
            content_type = "text/plain"

            def serialize(self, rows: list[dict[str, Any]], specs: list[FieldSpec] | None) -> bytes:
                return b""

            def deserialize(self, payload: bytes) -> list[dict[str, Any]]:
                return []

        with pytest.raises(TypeError, match=r"'unlabelled'.*does not set label"):
            _adopt_format("unlabelled", Unlabelled)

    def test_anything_but_a_format_class_is_refused(self):
        with pytest.raises(TypeError, match=r"'jsonl'.*not a FileFormat class"):
            _adopt_format("jsonl", JSONLFormat())
