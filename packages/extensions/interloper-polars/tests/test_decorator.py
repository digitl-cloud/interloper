"""Tests for the polars_asset decorator."""

import datetime as dt

import interloper as il
import polars as pl

from interloper_polars import Polars, polars_asset


class DayTotal(il.Schema):
    date: dt.date | None
    total: float | None


def test_polars_asset_computes_with_polars_and_stores_a_table():
    @polars_asset(schema=DayTotal, tags=["Report"])
    def totals(orders: il.Upstream) -> pl.LazyFrame:
        return orders.data

    assert totals.compute == Polars()
    assert isinstance(totals.storage, il.Table)
    assert totals.tags == ["Report"]
    assert totals.relations["orders"].key == "orders"
