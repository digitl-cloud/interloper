"""Tests for ``interloper_polars.compute``: upstreams opened lazily, the plan run in the write."""

from __future__ import annotations

import datetime as dt
from collections.abc import Generator, Iterator
from pathlib import Path
from typing import Any

import interloper as il
import polars as pl
import pytest
from interloper.errors import ConfigError
from interloper.events import Event, EventBus, EventType
from interloper.partitioning import PartitionWindow, TimePartition, TimePartitionWindow
from interloper.representation import TableData
from interloper.runner import ExecutionStatus, RunResult
from interloper_duckdb import DuckDBConnection, DuckDBDestination
from pydantic import BaseModel

from interloper_polars import polars_asset

FIRST, SECOND = dt.date(2026, 12, 1), dt.date(2026, 12, 2)


class Order(il.Schema):
    date: dt.date | None
    total: float | None
    note: str | None = None


class DayTotal(il.Schema):
    date: dt.date | None
    total: float | None


ORDERS = [
    {"date": FIRST, "total": 1.0, "note": "a"},
    {"date": FIRST, "total": 2.0, "note": "b"},
    {"date": SECOND, "total": 3.0, "note": "c"},
]


@il.source
class Shop(il.Source):
    @il.asset(schema=Order)
    def orders(self) -> list[dict[str, Any]]:
        return ORDERS


@il.source
class DailyShop(il.Source):
    @il.asset(schema=Order, partitioning=il.TimePartitionConfig(column="date", allow_window=True))
    def orders(self) -> list[dict[str, Any]]:
        return ORDERS


ORDERS_RELATION = {"orders": il.Relation("asset", "shop.orders")}
DAILY_ORDERS_RELATION = {"orders": il.Relation("asset", "daily_shop.orders")}


@polars_asset(schema=DayTotal, relations=ORDERS_RELATION)
def totals(orders: il.Upstream) -> pl.LazyFrame:
    return orders.data.group_by("date").agg(pl.col("total").sum()).sort("date")


@pytest.fixture(autouse=True)
def _clear_memory() -> Generator[None, None, None]:
    il.MemoryDestination.clear()
    yield
    il.MemoryDestination.clear()


@pytest.fixture
def events() -> Generator[list[Event], None, None]:
    captured: list[Event] = []
    EventBus.subscribe(captured.append)
    yield captured
    EventBus.unsubscribe(captured.append)


def _run(*components: il.Source | il.Asset, window: Any = None) -> RunResult:
    result = il.DAG(*components).materialize(window)
    EventBus.flush(timeout=5.0)
    return result


def _error(result: RunResult, asset: il.Asset) -> str:
    error = result.executions[asset.id].error
    assert error is not None
    return error


def _stored(destination: il.Destination, asset: il.Asset, window: Any = None) -> list[dict[str, Any]]:
    context = il.IOContext(asset=asset, window=PartitionWindow.of(window), schema=asset.schema)
    return TableData.from_data(destination.read(context)).rows


class TestOverMemory:
    def test_data_receives_a_lazy_frame_per_upstream(self):
        received: list[Any] = []

        @polars_asset(schema=DayTotal, relations=ORDERS_RELATION)
        def probe(orders: il.Upstream) -> pl.LazyFrame:
            received.append(orders.data)
            return orders.data.select("date", "total")

        memory = il.MemoryDestination()
        _run(Shop(destinations=[memory]), probe(destinations=[memory]))
        assert len(received) == 1 and isinstance(received[0], pl.LazyFrame)

    def test_a_run_writes_what_the_plan_computes(self):
        memory = il.MemoryDestination()
        asset = totals(destinations=[memory])
        result = _run(Shop(destinations=[memory]), asset)
        assert result.status is ExecutionStatus.COMPLETED
        assert _stored(memory, asset) == [{"date": FIRST, "total": 3.0}, {"date": SECOND, "total": 3.0}]

    def test_upstreams_are_read_in_the_write_with_no_read_step(self, events):
        memory = il.MemoryDestination()
        _run(Shop(destinations=[memory]), totals(destinations=[memory]))
        steps = {
            EventType.DEST_READ_STARTED,
            EventType.DEST_READ_COMPLETED,
            EventType.ASSET_DATA_STARTED,
            EventType.ASSET_DATA_COMPLETED,
            EventType.DEST_WRITE_STARTED,
            EventType.DEST_WRITE_COMPLETED,
        }
        observed = [
            event.type for event in events if event.type in steps and event.metadata.get("component_key") == "totals"
        ]
        assert observed == [
            EventType.ASSET_DATA_STARTED,
            EventType.ASSET_DATA_COMPLETED,
            EventType.DEST_WRITE_STARTED,
            EventType.DEST_WRITE_COMPLETED,
        ]

    def test_an_upstream_with_nothing_stored_fails_the_write(self):
        memory = il.MemoryDestination()
        asset = totals(destinations=[memory])
        result = _run(Shop(destinations=[memory], enabled=False), asset)
        assert "No data found in memory" in _error(result, asset)

    def test_an_upstream_without_a_destination_is_refused(self):
        asset = totals(destinations=[il.MemoryDestination()])
        result = _run(Shop(enabled=False), asset)
        assert "has no destination to read its frame from" in _error(result, asset)

    def test_an_upstream_without_a_schema_is_refused(self):
        @il.source
        class Loose(il.Source):
            @il.asset
            def orders(self) -> list[dict[str, Any]]:
                return ORDERS

        @polars_asset(schema=DayTotal, relations={"orders": il.Relation("asset", "loose.orders")})
        def probe(orders: il.Upstream) -> pl.LazyFrame:  # pragma: no cover - never reached
            return orders.data

        memory = il.MemoryDestination()
        asset = probe(destinations=[memory])
        result = _run(Loose(destinations=[memory]), asset)
        assert "declares no schema to type its frame" in _error(result, asset)

    def test_a_normalizer_is_refused(self):
        with pytest.raises(ConfigError, match="declares a normalizer"):
            il.DAG(Shop(), totals(destinations=[il.MemoryDestination()], normalizer=il.Normalizer()))

    def test_a_plan_with_other_columns_than_declared_is_refused(self):
        @polars_asset(schema=DayTotal, relations=ORDERS_RELATION)
        def probe(orders: il.Upstream) -> pl.LazyFrame:
            return orders.data.select(pl.col("date").cast(pl.String), "note")

        memory = il.MemoryDestination()
        asset = probe(destinations=[memory])
        error = _error(_run(Shop(destinations=[memory]), asset), asset)
        assert "missing ['total']" in error and "extra ['note']" in error
        assert "retyped ['date: String (declared Date)']" in error

    def test_a_result_that_is_not_a_frame_is_refused(self):
        @polars_asset(schema=DayTotal, relations=ORDERS_RELATION)
        def probe(orders: il.Upstream) -> list[dict[str, Any]]:
            return [{"date": FIRST, "total": 1.0}]

        memory = il.MemoryDestination()
        asset = probe(destinations=[memory])
        assert "not a Polars frame" in _error(_run(Shop(destinations=[memory]), asset), asset)

    def test_an_asset_without_a_schema_is_refused(self):
        @polars_asset(relations=ORDERS_RELATION)
        def untyped(orders: il.Upstream) -> pl.LazyFrame:
            return orders.data

        memory = il.MemoryDestination()
        asset = untyped(destinations=[memory])
        assert "declares no schema" in _error(_run(Shop(destinations=[memory]), asset), asset)

    def test_a_window_writes_one_slice_per_day(self):
        daily_partitioning = il.TimePartitionConfig(column="date", allow_window=True)

        @polars_asset(schema=DayTotal, relations=DAILY_ORDERS_RELATION, partitioning=daily_partitioning)
        def daily(orders: il.Upstream) -> pl.LazyFrame:
            return orders.data.group_by("date").agg(pl.col("total").sum())

        memory = il.MemoryDestination()
        asset = daily(destinations=[memory])
        result = _run(DailyShop(destinations=[memory]), asset, window=TimePartitionWindow(FIRST, SECOND))
        assert result.status is ExecutionStatus.COMPLETED, [info.error for info in result.executions.values()]
        assert _stored(memory, asset, TimePartition(FIRST)) == [{"date": FIRST, "total": 3.0}]
        assert _stored(memory, asset, TimePartition(SECOND)) == [{"date": SECOND, "total": 3.0}]


class Address(BaseModel):
    city: str | None = None


class Customer(il.Schema):
    name: str | None
    address: Address | None = None


class City(il.Schema):
    city: str | None


class Visit(il.Schema):
    at: dt.datetime | None


@il.source
class Crm(il.Source):
    @il.asset(schema=Customer)
    def customers(self) -> list[dict[str, Any]]:
        return [{"name": "Ada", "address": {"city": "Hamburg"}}]


@il.source
class Site(il.Source):
    @il.asset(schema=Visit)
    def visits(self) -> list[dict[str, Any]]:
        return [{"at": dt.datetime(2026, 10, 1, 22, 30, tzinfo=dt.UTC)}]


class TestOverDuckDB:
    @pytest.fixture
    def duckdb(self, tmp_path: Path) -> DuckDBDestination:
        connection = DuckDBConnection(id="duckdb-connection", database=str(tmp_path / "test.duckdb"))
        return DuckDBDestination(id="duckdb", connection=connection)

    @pytest.fixture
    def reads(self, monkeypatch: pytest.MonkeyPatch) -> list[tuple[list[str] | None, int | None]]:
        recorded: list[tuple[list[str] | None, int | None]] = []
        scan = DuckDBDestination.scan

        def spy(
            self: DuckDBDestination, context: il.IOContext, columns: list[str] | None, limit: int | None
        ) -> Iterator[Any]:
            recorded.append((columns, limit))
            return scan(self, context, columns, limit)

        monkeypatch.setattr(DuckDBDestination, "scan", spy)
        return recorded

    def test_only_the_used_columns_are_read(self, duckdb, reads):
        asset = totals(destinations=[il.MemoryDestination()])
        assert _run(Shop(destinations=[duckdb]), asset).status is ExecutionStatus.COMPLETED
        assert reads == [(["date", "total"], None)]

    def test_head_reads_at_most_its_rows(self, duckdb, reads):
        @polars_asset(schema=DayTotal, relations=ORDERS_RELATION)
        def first(orders: il.Upstream) -> pl.LazyFrame:
            return orders.data.select("date", "total").head(1)

        memory = il.MemoryDestination()
        asset = first(destinations=[memory])
        _run(Shop(destinations=[duckdb]), asset)
        assert reads == [(["date", "total"], 1)]
        assert len(_stored(memory, asset)) == 1

    def test_a_head_before_a_filter_keeps_the_sources_first_rows(self, duckdb):
        @polars_asset(schema=DayTotal, relations=ORDERS_RELATION)
        def early(orders: il.Upstream) -> pl.LazyFrame:
            return orders.data.head(2).filter(pl.col("total") > 1.0).select("date", "total")

        memory = il.MemoryDestination()
        asset = early(destinations=[memory])
        assert _run(Shop(destinations=[duckdb]), asset).status is ExecutionStatus.COMPLETED
        assert _stored(memory, asset) == [{"date": FIRST, "total": 2.0}]

    def test_timestamps_keep_their_instant_in_utc(self, duckdb):
        duckdb.connection.client.execute("SET GLOBAL TimeZone = 'Europe/Berlin'")
        received: list[Any] = []

        @polars_asset(schema=Visit, relations={"visits": il.Relation("asset", "site.visits")})
        def seen(visits: il.Upstream) -> pl.LazyFrame:
            received.append(visits.data.collect()["at"].to_list())
            return visits.data

        _run(Site(destinations=[duckdb]), seen(destinations=[il.MemoryDestination()]))
        assert received == [[dt.datetime(2026, 10, 1, 22, 30, tzinfo=dt.UTC)]]

    def test_nested_values_reach_data_as_structs(self, duckdb):
        @polars_asset(schema=City, relations={"customers": il.Relation("asset", "crm.customers")})
        def cities(customers: il.Upstream) -> pl.LazyFrame:
            return customers.data.select(pl.col("address").struct.field("city"))

        memory = il.MemoryDestination()
        asset = cities(destinations=[memory])
        assert _run(Crm(destinations=[duckdb]), asset).status is ExecutionStatus.COMPLETED
        assert _stored(memory, asset) == [{"city": "Hamburg"}]

    def test_a_column_the_table_lacks_fails_the_write_naming_it(self, duckdb, events):
        @polars_asset(schema=City, relations=ORDERS_RELATION)
        def notes(orders: il.Upstream) -> pl.LazyFrame:
            return orders.data.select(pl.col("note").alias("city"))

        shop = Shop(destinations=[duckdb], enabled=False)
        duckdb.write(il.IOContext(asset=shop.orders, schema=DayTotal), [{"date": FIRST, "total": 1.0}])
        asset = notes(destinations=[il.MemoryDestination()])
        result = _run(shop, asset)
        assert "note" in _error(result, asset)
        failed = [event for event in events if event.type is EventType.DEST_WRITE_FAILED]
        assert [event.metadata.get("component_key") for event in failed] == ["notes"]


class Count(il.Schema):
    n: int | None


def _holding(memory: il.MemoryDestination, asset: il.Asset, stored: Any) -> None:
    memory.write_partition(il.IOContext(asset=asset), None, stored)


class TestReadWhole:
    """An upstream on a destination that does not stream reaches the plan as its read, whole."""

    def test_an_empty_upstream_counts_no_rows(self):
        @polars_asset(schema=Count, relations=ORDERS_RELATION)
        def counted(orders: il.Upstream) -> pl.LazyFrame:
            return orders.data.select(pl.len().cast(pl.Int64).alias("n"))

        memory = il.MemoryDestination()
        shop = Shop(destinations=[memory], enabled=False)
        _holding(memory, shop.orders, [])
        asset = counted(destinations=[memory])
        assert _run(shop, asset).status is ExecutionStatus.COMPLETED
        assert _stored(memory, asset) == [{"n": 0}]

    def test_rows_lacking_a_used_column_fail_the_write_naming_it(self):
        memory = il.MemoryDestination()
        shop = Shop(destinations=[memory], enabled=False)
        _holding(memory, shop.orders, [{"date": FIRST}])
        asset = totals(destinations=[memory])
        assert "no column 'total'" in _error(_run(shop, asset), asset)

    def test_nested_values_arriving_as_text_fail_the_write_naming_the_column(self):
        @polars_asset(schema=City, relations={"customers": il.Relation("asset", "crm.customers")})
        def cities(customers: il.Upstream) -> pl.LazyFrame:
            return customers.data.select(pl.col("address").struct.field("city"))

        memory = il.MemoryDestination()
        crm = Crm(destinations=[memory], enabled=False)
        _holding(memory, crm.customers, [{"name": "Ada", "address": '{"city": "Hamburg"}'}])
        asset = cities(destinations=[memory])
        assert "column 'address' holds text" in _error(_run(crm, asset), asset)
