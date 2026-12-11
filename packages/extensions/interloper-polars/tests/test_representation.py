"""Tests for ``interloper_polars.representation``."""

import datetime as dt
from typing import Any

import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
from interloper.errors import SchemaError
from interloper.representation import TableData
from interloper.schema import Schema
from interloper_pandas import DataFrameRepresentation

from interloper_polars.representation import POLARS_REPRESENTATION


class Order(Schema):
    day: dt.date | None
    total: float | None
    at: dt.datetime | None = None
    note: str | None = None


class Required(Schema):
    day: dt.date


def _refuse(*args: Any) -> Any:
    raise AssertionError("converted through rows")


def _eager(frame: pl.DataFrame | pl.LazyFrame) -> pl.DataFrame:
    assert isinstance(frame, pl.DataFrame)
    return frame


def _orders() -> pl.DataFrame:
    return pl.DataFrame({"day": [dt.date(2026, 12, 1), dt.date(2026, 12, 2)], "total": [1, 2]})


def test_matches_eager_and_lazy_frames():
    assert POLARS_REPRESENTATION.matches(_orders())
    assert POLARS_REPRESENTATION.matches(_orders().lazy())
    assert not POLARS_REPRESENTATION.matches([{"a": 1}])


def test_a_lazy_frame_stays_lazy_through_reconcile_filters_and_concat():
    lazy = _orders().lazy()
    results = [
        POLARS_REPRESENTATION.reconcile(lazy, Order),
        POLARS_REPRESENTATION.filter_eq(lazy, "day", "2026-12-01"),
        POLARS_REPRESENTATION.filter_range(lazy, "day", dt.date(2026, 12, 1), dt.date(2026, 12, 2)),
        POLARS_REPRESENTATION.concat([lazy, lazy]),
    ]
    assert all(isinstance(result, pl.LazyFrame) for result in results)


def test_reconcile_casts_to_the_declared_types():
    reconciled = _eager(POLARS_REPRESENTATION.reconcile(_orders(), Order))
    assert reconciled.schema == pl.Schema(
        {"day": pl.Date(), "total": pl.Float64(), "at": pl.Datetime("us", "UTC"), "note": pl.String()}
    )
    assert reconciled["note"].to_list() == [None, None]


def test_reconcile_reads_a_naive_datetime_as_utc_and_keeps_an_aware_ones_instant():
    berlin = pl.Series("at", [dt.datetime(2026, 12, 1, 1)]).dt.replace_time_zone("Europe/Berlin")
    naive = pl.DataFrame({"at": [dt.datetime(2026, 12, 1, 1)]})
    expected = dt.datetime(2026, 12, 1, 0, tzinfo=dt.UTC)
    assert _eager(POLARS_REPRESENTATION.reconcile(pl.DataFrame([berlin]), Order))["at"].to_list() == [expected]
    assert _eager(POLARS_REPRESENTATION.reconcile(naive, Order))["at"].to_list() == [expected.replace(hour=1)]


def test_reconcile_drops_extra_columns_unless_strict():
    extra = _orders().with_columns(pl.lit("x").alias("extra"))
    assert "extra" not in _eager(POLARS_REPRESENTATION.reconcile(extra, Order)).columns
    with pytest.raises(SchemaError, match="extra"):
        POLARS_REPRESENTATION.reconcile(extra, Order, strict=True)


def test_reconcile_refuses_a_missing_required_column():
    with pytest.raises(SchemaError, match="day"):
        POLARS_REPRESENTATION.reconcile(pl.DataFrame({"total": [1.0]}).lazy(), Required)


def test_reconcile_refuses_nulls_in_a_non_nullable_column_of_an_eager_frame():
    frame = pl.DataFrame({"day": [dt.date(2026, 12, 1), None]})
    for strict in (False, True):
        with pytest.raises(SchemaError, match="non-nullable column 'day' contains null values"):
            POLARS_REPRESENTATION.reconcile(frame, Required, strict=strict)


def test_reconcile_fills_missing_columns_on_every_row():
    reconciled = _eager(POLARS_REPRESENTATION.reconcile(pl.DataFrame({"extra": [1, 2]}), Order))
    assert reconciled.height == 2


def test_filters_select_the_partition():
    frame = _orders()
    assert _eager(POLARS_REPRESENTATION.filter_eq(frame, "day", "2026-12-01"))["total"].to_list() == [1]
    kept = _eager(POLARS_REPRESENTATION.filter_range(frame, "day", dt.date(2026, 12, 2), dt.date(2026, 12, 3)))
    assert kept["total"].to_list() == [2]


def test_a_range_over_a_string_column_compares_iso_labels():
    frame = pl.DataFrame({"at": ["2026-12-01T10:00:00", "2026-12-02T10:00:00"]})
    kept = _eager(POLARS_REPRESENTATION.filter_range(frame, "at", dt.datetime(2026, 12, 2), dt.datetime(2026, 12, 3)))
    assert kept["at"].to_list() == ["2026-12-02T10:00:00"]


def test_collect_runs_a_lazy_frame_and_keeps_an_eager_one():
    frame = _orders()
    assert POLARS_REPRESENTATION.collect(frame) is frame
    assert POLARS_REPRESENTATION.collect(frame.lazy()).equals(frame)


def test_an_arrow_batch_and_a_pandas_frame_import_without_rows(monkeypatch):
    monkeypatch.setattr(DataFrameRepresentation, "to_rows", _refuse)
    from_arrow = TableData.from_data(pa.record_batch({"a": [1, 2]})).to("polars")
    from_pandas = TableData.from_data(pd.DataFrame({"a": [1, 2]})).to("polars")
    assert from_arrow["a"].to_list() == from_pandas["a"].to_list() == [1, 2]


def test_rows_convert_through_from_rows():
    frame = TableData.from_data([{"a": 1}, {"a": None}, {"a": 3}]).to("polars")
    assert frame["a"].to_list() == [1, None, 3]


def test_rows_and_columns_read_a_lazy_frame():
    lazy = _orders().lazy()
    assert POLARS_REPRESENTATION.columns(lazy) == ["day", "total"]
    assert POLARS_REPRESENTATION.to_rows(lazy) == [
        {"day": dt.date(2026, 12, 1), "total": 1},
        {"day": dt.date(2026, 12, 2), "total": 2},
    ]


def test_infer_reads_the_frames_types():
    frame = pl.DataFrame({"day": [dt.date(2026, 12, 1)], "count": pl.Series([1], dtype=pl.Int32), "tag": ["a"]})
    inferred = POLARS_REPRESENTATION.infer(frame.lazy())
    assert {spec.name: spec.type for spec in inferred.field_specs()} == {"day": dt.date, "count": int, "tag": str}


def test_infer_refuses_a_frame_with_no_columns():
    with pytest.raises(SchemaError, match="no columns"):
        POLARS_REPRESENTATION.infer(pl.DataFrame())
