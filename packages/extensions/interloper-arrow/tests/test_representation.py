"""Tests for ``interloper_arrow.representation``."""

import datetime as dt
from typing import Any

import pandas as pd
import pyarrow as pa
import pytest
from interloper.representation import TableData
from interloper.schema import Schema
from interloper_pandas import DataFrameRepresentation

from interloper_arrow.representation import ARROW_REPRESENTATION


class Visit(Schema):
    day: dt.date | None
    count: int | None


def _refuse(*args: Any) -> Any:
    raise AssertionError("converted through rows")


def test_matches_tables_and_record_batches():
    assert ARROW_REPRESENTATION.matches(pa.table({"a": [1]}))
    assert ARROW_REPRESENTATION.matches(pa.record_batch({"a": [1]}))
    assert not ARROW_REPRESENTATION.matches([{"a": 1}])


def test_a_record_batch_is_already_arrow():
    batch = pa.record_batch({"a": [1, 2]})
    assert TableData.from_data(batch).to("arrow") is batch


def test_a_pandas_frame_imports_without_rows(monkeypatch):
    monkeypatch.setattr(DataFrameRepresentation, "to_rows", _refuse)
    table = TableData.from_data(pd.DataFrame({"a": [1, 2]})).to("arrow")
    assert table.column("a").to_pylist() == [1, 2]


def test_rows_convert_through_from_rows():
    table = TableData.from_data([{"a": 1}, {"a": 2}]).to("arrow")
    assert table.column("a").to_pylist() == [1, 2]


def test_a_filter_keeps_the_tables_types():
    table = pa.table({"day": ["a", "b"], "count": pa.array([None, 1], pa.int64())})
    kept = ARROW_REPRESENTATION.filter_eq(table, "day", "a")
    assert kept.num_rows == 1
    assert kept.schema.field("count").type == pa.int64()


def test_concat_joins_batches_and_tables():
    joined = ARROW_REPRESENTATION.concat([pa.record_batch({"a": [1]}), pa.table({"a": [2]})])
    assert joined.column("a").to_pylist() == [1, 2]


def test_concat_types_a_column_one_table_left_null_from_the_others():
    joined = ARROW_REPRESENTATION.concat([pa.table({"note": pa.array([None])}), pa.table({"note": ["x"]})])
    assert joined.schema.field("note").type == pa.string()
    assert joined.column("note").to_pylist() == [None, "x"]


def test_concat_fills_a_column_an_earlier_table_lacks():
    joined = ARROW_REPRESENTATION.concat([pa.table({"day": [1]}), pa.table({"day": [2], "note": ["x"]})])
    assert joined.column("note").to_pylist() == [None, "x"]


def test_concat_widens_integers_joined_with_floats():
    joined = ARROW_REPRESENTATION.concat([pa.table({"total": [1]}), pa.table({"total": [1.5]})])
    assert joined.column("total").to_pylist() == [1.0, 1.5]


def test_concat_refuses_columns_of_unrelated_types():
    with pytest.raises(pa.ArrowTypeError, match="total"):
        ARROW_REPRESENTATION.concat([pa.table({"total": [1]}), pa.table({"total": ["x"]})])


def test_columns_read_the_schema():
    assert ARROW_REPRESENTATION.columns(pa.record_batch({"a": [1], "b": ["x"]})) == ["a", "b"]


def test_a_range_filter_keeps_the_tables_types():
    days = [dt.date(2026, 12, 1), dt.date(2026, 12, 2)]
    table = pa.table({"day": days, "count": pa.array([None, 1], pa.int64())})
    kept = ARROW_REPRESENTATION.filter_range(table, "day", dt.date(2026, 12, 2), dt.date(2026, 12, 3))
    assert kept.column("day").to_pylist() == [dt.date(2026, 12, 2)]
    assert kept.schema == table.schema


def test_reconcile_aligns_the_rows_to_the_schema():
    table = pa.table({"count": [1], "day": [dt.date(2026, 12, 1)], "extra": ["x"]})
    reconciled = ARROW_REPRESENTATION.reconcile(table, Visit)
    assert reconciled.to_pylist() == [{"day": dt.date(2026, 12, 1), "count": 1}]


def test_infer_reads_the_rows():
    inferred = ARROW_REPRESENTATION.infer(pa.table({"day": [dt.date(2026, 12, 1)], "count": [1]}))
    assert {spec.name: spec.type for spec in inferred.field_specs()} == {"day": dt.date, "count": int}
