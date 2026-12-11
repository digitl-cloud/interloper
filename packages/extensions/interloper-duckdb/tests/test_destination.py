"""Tests for ``interloper_duckdb.destination``, against a real DuckDB file."""

import datetime
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from typing import Any

import duckdb
import interloper as il
import pandas as pd
import pyarrow as pa
import pytest
from interloper.destination import IOContext, TableReference
from interloper.errors import DataNotFoundError, SchemaError
from interloper.partitioning import (
    ListPartition,
    ListPartitionConfig,
    PartitionWindow,
    TimePartition,
    TimePartitionWindow,
)
from interloper.schema import Schema
from pydantic import BaseModel

from interloper_duckdb import DuckDBConnection, DuckDBDestination


class Point(BaseModel):
    x: int | None = None


class Everything(Schema):
    flag: bool | None
    count: int | None
    ratio: float | None
    amount: Decimal | None
    at: datetime.datetime | None
    day: datetime.date | None
    blob: bytes | None
    label: str | None
    anything: Any = None
    point: Point | None = None
    tags: list[str] | None = None


class DayRow(Schema):
    day: datetime.date | None
    value: int | None


class NotedDayRow(Schema):
    day: datetime.date | None
    value: int | None
    note: str | None


class RegionRow(Schema):
    region: str | None
    value: int | None


class Placed(Schema):
    name: str | None
    point: Point | None = None
    tags: list[str] | None = None


class LegacyPoint(BaseModel):
    x: int | None = None
    old: int | None = None


class WiderPoint(BaseModel):
    x: int | None = None
    y: int | None = None


class LegacyPlace(Schema):
    point: LegacyPoint | None = None


class WiderPlace(Schema):
    point: WiderPoint | None = None


class Total(Schema):
    total: int | None


class Visit(Schema):
    at: datetime.datetime | None


@il.asset
def plain() -> list:
    return []


@il.asset(dataset="sales")
def in_sales() -> list:
    return []


@il.asset(partitioning=il.TimePartitionConfig(column="day"))
def daily() -> list:
    return []


@il.asset(partitioning=ListPartitionConfig(column="region", values=("eu", "us", "eu-west")))
def regional() -> list:
    return []


def _ctx(asset: Any, scope: Any = None, schema: type[Schema] | None = None) -> IOContext:
    return IOContext(asset=asset, window=PartitionWindow.of(scope), schema=schema)


def _query(destination: DuckDBDestination, sql: str, parameters: list | None = None) -> list[tuple]:
    cursor = destination.connection.client.cursor()
    try:
        return cursor.execute(sql, parameters or []).fetchall()
    finally:
        cursor.close()


def _column_types(destination: DuckDBDestination, schema: str, table: str) -> dict[str, str]:
    rows = _query(
        destination,
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
        [schema, table],
    )
    return dict(rows)


def _days(start: int, end: int) -> list[dict[str, Any]]:
    return [{"day": datetime.date(2024, 1, d), "value": d} for d in range(start, end + 1)]


def _noted_days(destination: DuckDBDestination, schema: type[Schema] = NotedDayRow) -> None:
    rows = [{"day": datetime.date(2024, 1, d), "value": d, "note": str(d)} for d in range(1, 4)]
    names = set(schema.model_fields)
    destination.write(
        _ctx(daily(), TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 1, 3)), schema),
        [{name: value for name, value in row.items() if name in names} for row in rows],
    )


def _scanned_rows(batches: Any) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


class TestPlacement:
    def test_asset_without_dataset_lands_in_main(self, destination):
        destination.write(_ctx(plain()), [{"a": 1}])
        assert _query(destination, 'SELECT * FROM "main"."plain"') == [(1,)]

    def test_default_dataset_is_the_fallback(self, connection):
        destination = DuckDBDestination(id="d", connection=connection, default_dataset="staging")
        destination.write(_ctx(plain()), [{"a": 1}])
        assert _query(destination, 'SELECT * FROM "staging"."plain"') == [(1,)]

    def test_asset_dataset_wins_over_the_default(self, connection):
        destination = DuckDBDestination(id="d", connection=connection, default_dataset="staging")
        destination.write(_ctx(in_sales()), [{"a": 1}])
        assert _query(destination, 'SELECT * FROM "sales"."in_sales"') == [(1,)]

    def test_in_memory_database_is_shared_across_cursors(self):
        destination = DuckDBDestination(id="d", connection=DuckDBConnection(id="c", database=":memory:"))
        destination.write(_ctx(plain()), [{"a": 1}])
        assert destination.read(_ctx(plain()))["a"].tolist() == [1]


class TestDDL:
    def test_every_type_maps_to_its_column(self, destination):
        row = {
            "flag": True,
            "count": 1,
            "ratio": 0.5,
            "amount": Decimal("1.25"),
            "at": datetime.datetime(2024, 1, 1, 3),
            "day": datetime.date(2024, 1, 1),
            "blob": b"x",
            "label": "a",
            "anything": "free",
            "point": {"x": 1},
            "tags": ["a", "b"],
        }
        destination.write(_ctx(plain(), schema=Everything), [row])

        assert _column_types(destination, "main", "plain") == {
            "flag": "BOOLEAN",
            "count": "BIGINT",
            "ratio": "DOUBLE",
            "amount": "DECIMAL(38,9)",
            "at": "TIMESTAMP WITH TIME ZONE",
            "day": "DATE",
            "blob": "BLOB",
            "label": "VARCHAR",
            "anything": "VARCHAR",
            "point": "JSON",
            "tags": "JSON",
        }
        stored = _query(destination, 'SELECT "amount", "point", "tags" FROM "main"."plain"')
        assert stored == [(Decimal("1.250000000"), '{"x":1}', '["a","b"]')]

    def test_an_instant_converts_to_the_day_it_falls_on_in_another_zone(self, destination):
        class Scheduled(Schema):
            start_time: datetime.datetime | None

        late_evening = datetime.datetime(2026, 5, 4, 22, tzinfo=datetime.UTC)
        destination.write(_ctx(plain(), schema=Scheduled), [{"start_time": late_evening}])

        berlin_day = 'SELECT CAST("start_time" AT TIME ZONE \'Europe/Berlin\' AS DATE) FROM "main"."plain"'
        assert _query(destination, berlin_day) == [(datetime.date(2026, 5, 5),)]

    def test_without_a_schema_the_table_is_typed_from_the_data(self, destination):
        destination.write(_ctx(plain()), [{"n": 1, "day": datetime.date(2024, 1, 1)}])
        assert _column_types(destination, "main", "plain") == {"n": "BIGINT", "day": "DATE"}

    def test_non_nullable_fields_are_not_null(self, destination):
        class Strict(Schema):
            id: int

        destination.write(_ctx(plain(), schema=Strict), [{"id": 1}])
        (nullable,) = _query(
            destination,
            "SELECT is_nullable FROM information_schema.columns WHERE table_name = 'plain' AND column_name = 'id'",
        )
        assert nullable == ("NO",)

    def test_identifiers_are_quoted(self, destination):
        destination.write(_ctx(plain()), [{'odd "name"': 1, "select": 2}])
        assert _column_types(destination, "main", "plain") == {'odd "name"': "BIGINT", "select": "BIGINT"}

    def test_extra_columns_warn_and_are_dropped(self, destination):
        destination.write(_ctx(plain(), schema=DayRow), _days(1, 1))
        rows = [{"day": datetime.date(2024, 1, 2), "value": 2, "surprise": "x"}]
        with pytest.warns(UserWarning, match=r"Columns \['surprise'\] are not in the schema for 'main.plain'"):
            destination.write(_ctx(plain(), schema=DayRow), rows)
        assert _column_types(destination, "main", "plain") == {"day": "DATE", "value": "BIGINT"}
        assert _query(destination, 'SELECT "value" FROM "main"."plain"') == [(2,)]


class TestScan:
    def test_a_missing_table_fails_when_the_first_batch_is_pulled(self, destination):
        batches = destination.scan(_ctx(plain()), None, None)
        with pytest.raises(DataNotFoundError):
            next(batches)

    def test_only_the_asked_columns_are_read(self, destination):
        _noted_days(destination)
        window = TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 1, 3))
        batches = destination.scan(_ctx(daily(), window, NotedDayRow), ["day", "value"], None)
        assert [batch.schema.names for batch in batches] == [["day", "value"]]

    def test_only_the_window_is_read(self, destination):
        _noted_days(destination)
        batches = destination.scan(_ctx(daily(), TimePartition(datetime.date(2024, 1, 2)), NotedDayRow), None, None)
        assert [row["day"] for row in _scanned_rows(batches)] == [datetime.date(2024, 1, 2)]

    def test_without_columns_the_declared_ones_are_read(self, destination):
        _noted_days(destination)
        batches = destination.scan(_ctx(daily(), TimePartition(datetime.date(2024, 1, 1)), DayRow), None, None)
        assert [batch.schema.names for batch in batches] == [["day", "value"]]

    def test_a_limit_bounds_the_rows(self, destination):
        _noted_days(destination)
        window = TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 1, 3))
        batches = destination.scan(_ctx(daily(), window, NotedDayRow), ["value"], 1)
        assert sum(batch.num_rows for batch in batches) == 1

    def test_nested_and_repeated_columns_come_back_as_structs_and_lists(self, destination):
        destination.write(_ctx(plain(), schema=Placed), [{"name": "Ada", "point": {"x": 1}, "tags": ["a", "b"]}])
        batches = list(destination.scan(_ctx(plain(), schema=Placed), None, None))
        assert pa.types.is_struct(batches[0].schema.field("point").type)
        assert pa.types.is_list(batches[0].schema.field("tags").type)
        assert _scanned_rows(batches) == [{"name": "Ada", "point": {"x": 1}, "tags": ["a", "b"]}]

    def test_a_column_the_table_lacks_fails_naming_it(self, destination):
        _noted_days(destination, schema=DayRow)
        batches = destination.scan(_ctx(daily(), TimePartition(datetime.date(2024, 1, 1)), NotedDayRow), ["note"], None)
        with pytest.raises(SchemaError, match="note"):
            next(batches)

    def test_a_fractional_column_declared_int_fails_naming_it(self, destination):
        _query(destination, 'CREATE TABLE "main"."plain" ("total" DOUBLE)')
        _query(destination, 'INSERT INTO "main"."plain" VALUES (1.5)')
        batches = destination.scan(_ctx(plain(), schema=Total), None, None)
        with pytest.raises(SchemaError, match=r"'total' \(DOUBLE\)"):
            next(batches)

    def test_batches_are_read_on_another_thread(self, destination):
        _noted_days(destination)
        window = TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 1, 3))
        batches = destination.scan(_ctx(daily(), window, NotedDayRow), None, None)
        with ThreadPoolExecutor(1) as pool:
            assert pool.submit(lambda: len(_scanned_rows(batches))).result() == 3

    def test_a_nested_field_gaining_or_losing_a_key_still_reads(self, destination):
        destination.write(_ctx(plain(), schema=LegacyPlace), [{"point": {"x": 1, "old": 2}}])
        batches = destination.scan(_ctx(plain(), schema=WiderPlace), None, None)
        assert _scanned_rows(batches) == [{"point": {"x": 1, "y": None}}]

    def test_a_naive_timestamp_is_read_as_utc(self, destination):
        _query(destination, "SET GLOBAL TimeZone = 'Europe/Berlin'")
        _query(destination, 'CREATE TABLE "main"."plain" ("at" TIMESTAMP)')
        _query(destination, """INSERT INTO "main"."plain" VALUES (TIMESTAMP '2026-10-01 22:30:00')""")
        [row] = _scanned_rows(destination.scan(_ctx(plain(), schema=Visit), None, None))
        assert row["at"] == datetime.datetime(2026, 10, 1, 22, 30, tzinfo=datetime.UTC)


class TestWrite:
    def test_whole_table_is_replaced(self, destination):
        destination.write(_ctx(plain()), [{"a": 1}, {"a": 2}])
        destination.write(_ctx(plain()), [{"a": 3}])
        assert _query(destination, 'SELECT "a" FROM "main"."plain"') == [(3,)]

    def test_time_partition_replaces_only_its_bounds(self, destination):
        destination.write(
            _ctx(daily(), TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 1, 3))), _days(1, 3)
        )
        destination.write(
            _ctx(daily(), TimePartition(datetime.date(2024, 1, 2))),
            [{"day": datetime.date(2024, 1, 2), "value": 20}],
        )
        rows = _query(destination, 'SELECT "day", "value" FROM "main"."daily" ORDER BY "day"')
        assert [value for _, value in rows] == [1, 20, 3]

    def test_an_empty_write_creates_the_table_and_clears_its_partition(self, destination):
        destination.write(_ctx(daily(), TimePartition(datetime.date(2024, 1, 5)), DayRow), [])
        assert _column_types(destination, "main", "daily") == {"day": "DATE", "value": "BIGINT"}
        destination.write(_ctx(daily(), TimePartition(datetime.date(2024, 1, 5)), DayRow), _days(5, 5))
        destination.write(_ctx(daily(), TimePartition(datetime.date(2024, 1, 5)), DayRow), [])
        assert _query(destination, 'SELECT count(*) FROM "main"."daily"') == [(0,)]

    def test_monthly_partition_bounds_cover_daily_rows(self, destination):
        @il.asset(partitioning=il.TimePartitionConfig(column="day", granularity=il.TimeGranularity.MONTH))
        def monthly() -> list:
            return []

        destination.write(_ctx(monthly()), [*_days(1, 3), {"day": datetime.date(2024, 2, 1), "value": 99}])
        month = TimePartition(datetime.date(2024, 1, 1), il.TimeGranularity.MONTH)
        destination.write(_ctx(monthly(), month), [{"day": datetime.date(2024, 1, 15), "value": 15}])
        rows = _query(destination, 'SELECT "value" FROM "main"."monthly" ORDER BY "day"')
        assert rows == [(15,), (99,)]

    def test_hourly_bounds_compare_as_iso_on_a_varchar_column(self, destination):
        class HourRow(Schema):
            hour: str | None
            value: int | None

        @il.asset(partitioning=il.TimePartitionConfig(column="hour", granularity=il.TimeGranularity.HOUR))
        def hourly() -> list:
            return []

        rows = [{"hour": f"2024-01-01T{h:02d}:00:00", "value": h} for h in (2, 3, 4)]
        destination.write(_ctx(hourly(), schema=HourRow), rows)
        partition = TimePartition(datetime.datetime(2024, 1, 1, 3), il.TimeGranularity.HOUR)
        destination.write(_ctx(hourly(), partition, HourRow), [{"hour": "2024-01-01T03:30:00", "value": 30}])

        assert _query(destination, 'SELECT "value" FROM "main"."hourly" ORDER BY "hour"') == [(2,), (30,), (4,)]
        assert destination.read(_ctx(hourly(), partition))["value"].tolist() == [30]

    def test_non_time_partition_replaces_by_equality(self, destination):
        rows = [{"region": "eu", "value": 1}, {"region": "us", "value": 2}]
        destination.write(_ctx(regional(), schema=RegionRow), rows)
        destination.write(_ctx(regional(), ListPartition("eu"), RegionRow), [{"region": "eu", "value": 10}])
        stored = _query(destination, 'SELECT "region", "value" FROM "main"."regional" ORDER BY "region"')
        assert stored == [("eu", 10), ("us", 2)]

    def test_string_id_matches_a_date_column(self, destination):
        @il.asset(partitioning=ListPartitionConfig(column="day", values=("2024-01-01", "2024-01-02", "2024-01-03")))
        def by_day_id() -> list:
            return []

        destination.write(_ctx(by_day_id()), _days(1, 2))
        rows = [{"day": datetime.date(2024, 1, 1), "value": 10}]
        destination.write(_ctx(by_day_id(), ListPartition("2024-01-01")), rows)
        rows = _query(destination, 'SELECT "value" FROM "main"."by_day_id" ORDER BY "day"')
        assert rows == [(10,), (2,)]

    def test_window_is_written_as_one_batch(self, destination):
        inserts: list[int] = []
        original = DuckDBDestination.insert

        def counting(self, table, dataset, data, context):
            inserts.append(len(data))
            return original(self, table, dataset, data, context)

        destination.write(_ctx(daily()), _days(1, 5))
        window = TimePartitionWindow(datetime.date(2024, 1, 2), datetime.date(2024, 1, 4))
        replacement = [{"day": datetime.date(2024, 1, d), "value": d * 10} for d in (2, 3, 4)]
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(DuckDBDestination, "insert", counting)
            destination.write(_ctx(daily(), window), replacement)

        assert inserts == [3]
        rows = _query(destination, 'SELECT "value" FROM "main"."daily" ORDER BY "day"')
        assert rows == [(1,), (20,), (30,), (40,), (5,)]

    def test_dataframe_input_is_inserted(self, destination):
        frame = pd.DataFrame({"day": [datetime.date(2024, 1, 1)], "value": [7]})
        destination.write(_ctx(plain(), schema=DayRow), frame)
        assert _query(destination, 'SELECT "value" FROM "main"."plain"') == [(7,)]


class TestTransaction:
    def test_a_failed_insert_rolls_the_delete_back(self, destination):
        destination.write(_ctx(daily(), schema=DayRow), _days(1, 2))

        def failing(*args, **kwargs):
            raise RuntimeError("insert failed")

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(DuckDBDestination, "insert", failing)
            with pytest.raises(RuntimeError, match="insert failed"):
                destination.write(_ctx(daily(), TimePartition(datetime.date(2024, 1, 1)), DayRow), _days(1, 1))

        assert _query(destination, 'SELECT "value" FROM "main"."daily" ORDER BY "day"') == [(1,), (2,)]

    def test_a_database_error_in_insert_rolls_back(self, destination):
        class Strict(Schema):
            day: datetime.date | None
            value: int

        destination.write(_ctx(daily(), schema=Strict), _days(1, 2))
        with pytest.raises(Exception, match="NOT NULL"):
            destination.write(
                _ctx(daily(), TimePartition(datetime.date(2024, 1, 1)), Strict),
                [{"day": datetime.date(2024, 1, 1), "value": None}],
            )
        assert _query(destination, 'SELECT "value" FROM "main"."daily" ORDER BY "day"') == [(1,), (2,)]
        assert destination._transactions == {}

    def test_concurrent_writes_to_a_new_schema_all_land(self, connection):
        destination = DuckDBDestination(id="d", connection=connection, default_dataset="fresh")

        def write(n: int) -> None:
            @il.asset(key=f"t{n}")
            def numbered() -> list:
                return []

            destination.write(_ctx(numbered()), [{"n": n}])

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(write, range(8)))

        tables = _query(destination, "SELECT table_name FROM information_schema.tables WHERE table_schema = 'fresh'")
        assert len(tables) == 8

    def test_concurrent_partitions_of_a_new_table_all_land(self, destination):
        def write(day: int) -> None:
            destination.write(_ctx(daily(), TimePartition(datetime.date(2024, 1, day))), _days(day, day))

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(write, range(1, 9)))

        assert _query(destination, 'SELECT COUNT(*) FROM "main"."daily"') == [(8,)]


class TestRead:
    def test_reads_back_a_dataframe(self, destination):
        destination.write(_ctx(plain(), schema=DayRow), _days(1, 2))
        frame = destination.read(_ctx(plain()))
        assert isinstance(frame, pd.DataFrame)
        assert list(frame.columns) == ["day", "value"]
        assert frame["value"].tolist() == [1, 2]

    def test_reads_one_time_partition(self, destination):
        destination.write(_ctx(daily()), _days(1, 3))
        frame = destination.read(_ctx(daily(), TimePartition(datetime.date(2024, 1, 2))))
        assert frame["value"].tolist() == [2]

    def test_reads_one_non_time_partition(self, destination):
        destination.write(_ctx(regional()), [{"region": "eu", "value": 1}, {"region": "us", "value": 2}])
        frame = destination.read(_ctx(regional(), ListPartition("us")))
        assert frame["value"].tolist() == [2]

    def test_missing_table_raises(self, destination):
        with pytest.raises(DataNotFoundError, match=r"Table 'main.plain' does not exist. Has the asset been"):
            destination.read(_ctx(plain()))

    def test_delete_on_a_missing_table_is_a_noop(self, destination):
        destination.delete("absent", None, None)


class TestHead:
    def test_selects_at_most_the_limit(self, destination):
        destination.write(_ctx(plain(), schema=DayRow), _days(1, 5))
        frame = destination.head(_ctx(plain()), 2)
        assert isinstance(frame, pd.DataFrame)
        assert list(frame.columns) == ["day", "value"]
        assert len(frame) == 2

    def test_a_limit_beyond_the_table_returns_every_row(self, destination):
        destination.write(_ctx(plain(), schema=DayRow), _days(1, 3))
        assert sorted(destination.head(_ctx(plain()), 10)["value"].tolist()) == [1, 2, 3]

    def test_reads_a_view(self, destination):
        @il.asset(dataset="reporting")
        def totals() -> list:
            return []

        destination.connection.client.execute("CREATE SCHEMA shop; CREATE TABLE shop.orders AS SELECT 1 AS total")
        destination.replace_view("totals", "reporting", 'SELECT total FROM "shop"."orders"')
        assert destination.head(_ctx(totals()), 5).to_dict("records") == [{"total": 1}]

    def test_reads_only_the_window(self, destination):
        destination.write(_ctx(daily()), _days(1, 4))
        window = TimePartitionWindow(datetime.date(2024, 1, 2), datetime.date(2024, 1, 3))
        assert destination.head(_ctx(daily(), window), 1)["value"].tolist() == [2]

    def test_missing_table_raises(self, destination):
        with pytest.raises(DataNotFoundError, match=r"Table 'main.plain' does not exist"):
            destination.head(_ctx(plain()), 5)

    def test_an_empty_table_is_no_rows(self, destination):
        destination.write(_ctx(plain(), schema=DayRow), [])
        frame = destination.head(_ctx(plain()), 5)
        assert frame.empty
        assert list(frame.columns) == ["day", "value"]


class TestCount:
    def test_counts_rows_per_partition_value(self, destination):
        destination.write(_ctx(daily()), [*_days(1, 2), {"day": datetime.date(2024, 1, 2), "value": 3}])
        assert destination.partition_row_counts(_ctx(daily())) == {"2024-01-01": 1, "2024-01-02": 2}

    def test_missing_table_raises(self, destination):
        with pytest.raises(DataNotFoundError):
            destination.partition_row_counts(_ctx(daily()))


class TestViews:
    """Views are created under the asset's schema and read like tables."""

    def test_reference_quotes_schema_and_table(self, destination):
        @il.asset(dataset="shop")
        def orders() -> list:
            return []

        destination.connection.client.execute("CREATE SCHEMA shop; CREATE TABLE shop.orders AS SELECT 1 AS total")
        assert destination.reference(orders(destinations=[destination])) == TableReference(
            name='"shop"."orders"', parts=("shop", "orders"), schema=None
        )

    def test_replace_view_creates_the_schema_and_the_view(self, destination):
        destination.connection.client.execute("CREATE SCHEMA shop; CREATE TABLE shop.orders AS SELECT 1 AS total")
        destination.replace_view("totals", "reporting", 'SELECT SUM(total) AS total FROM "shop"."orders"')
        destination.replace_view("totals", "reporting", 'SELECT SUM(total) * 2 AS total FROM "shop"."orders"')
        assert destination.select("totals", "reporting", None).to_dict("records") == [{"total": 2}]

    def test_reaches_the_same_database_only(self, destination, tmp_path):
        same = DuckDBDestination(id="other", connection=destination.connection)
        elsewhere = DuckDBDestination(
            id="elsewhere", connection=DuckDBConnection(id="x", database=str(tmp_path / "other.duckdb"))
        )
        assert destination.reaches(same)
        assert not destination.reaches(elsewhere)
        assert DuckDBDestination.dialect == "duckdb"

    def test_in_memory_databases_reach_only_through_a_shared_connection(self):
        first = DuckDBDestination(id="first", connection=DuckDBConnection(id="a", database=":memory:"))
        second = DuckDBDestination(id="second", connection=DuckDBConnection(id="b", database=":memory:"))
        sharing = DuckDBDestination(id="sharing", connection=first.connection)
        assert not first.reaches(second)
        assert not second.reaches(first)
        assert first.reaches(sharing)

    def test_reaches_only_duckdb_destinations(self, destination):
        assert not destination.reaches(il.MemoryDestination(id="memory"))


class TestQuery:
    """A query's result is run into a table typed by the declared schema."""

    def test_a_query_written_table_keeps_the_declared_schema(self, destination):
        destination.write_query(_ctx(plain(), schema=DayRow), "SELECT 7 AS value, DATE '2024-01-01' AS day")
        assert _column_types(destination, "main", "plain") == {"day": "DATE", "value": "BIGINT"}
        assert _query(destination, 'SELECT * FROM "main"."plain"') == [(datetime.date(2024, 1, 1), 7)]

    def test_an_unpartitioned_query_replaces_every_row(self, destination):
        destination.write_query(_ctx(plain(), schema=DayRow), "SELECT DATE '2024-01-01' AS day, 1 AS value")
        destination.write_query(_ctx(plain(), schema=DayRow), "SELECT DATE '2024-01-02' AS day, 2 AS value")
        assert _query(destination, 'SELECT * FROM "main"."plain"') == [(datetime.date(2024, 1, 2), 2)]

    def test_a_windowed_query_replaces_only_its_window(self, destination):
        destination.write(_ctx(daily(), schema=DayRow), _days(1, 2))
        destination.write_query(
            _ctx(daily(), TimePartition(datetime.date(2024, 1, 1)), DayRow),
            "SELECT DATE '2024-01-01' AS day, 10 AS value",
        )
        assert _query(destination, 'SELECT "value" FROM "main"."daily" ORDER BY "day"') == [(10,), (2,)]

    def test_a_query_replaces_a_view_of_the_same_name(self, destination):
        destination.replace_view("plain", None, "SELECT DATE '2024-01-01' AS day, 1 AS value")
        destination.write_query(_ctx(plain(), schema=DayRow), "SELECT DATE '2024-01-02' AS day, 2 AS value")
        assert _query(
            destination,
            "SELECT table_type FROM information_schema.tables WHERE table_schema = 'main' AND table_name = 'plain'",
        ) == [("BASE TABLE",)]
        assert _query(destination, 'SELECT * FROM "main"."plain"') == [(datetime.date(2024, 1, 2), 2)]

    def test_a_query_adds_the_declared_columns_the_table_lacks(self, destination):
        destination.write_query(_ctx(plain(), schema=DayRow), "SELECT DATE '2024-01-01' AS day, 1 AS value")
        destination.write_query(
            _ctx(plain(), schema=NotedDayRow), "SELECT DATE '2024-01-02' AS day, 2 AS value, 'new' AS note"
        )
        assert _column_types(destination, "main", "plain") == {"day": "DATE", "value": "BIGINT", "note": "VARCHAR"}
        assert _query(destination, 'SELECT * FROM "main"."plain"') == [(datetime.date(2024, 1, 2), 2, "new")]

    def test_a_failed_query_keeps_the_previous_rows(self, destination):
        destination.write_query(_ctx(plain(), schema=DayRow), "SELECT DATE '2024-01-01' AS day, 1 AS value")
        with pytest.raises(duckdb.Error):
            destination.write_query(_ctx(plain(), schema=DayRow), "SELECT day, value FROM missing")
        assert _query(destination, 'SELECT * FROM "main"."plain"') == [(datetime.date(2024, 1, 1), 1)]


class TestHasTable:
    def test_has_table_is_false_before_the_first_write_and_true_after(self, destination):
        assert destination.has_table("plain", None) is False
        destination.write(_ctx(plain()), [{"a": 1}])
        assert destination.has_table("plain", None) is True


class TestIncrementalTable:
    def test_builds_each_partition_with_its_own_query(self, destination):
        @il.source(dataset="shop")
        class Shop(il.Source):
            @il.asset(partitioning=il.TimePartitionConfig(column="day"))
            def orders(self, context: il.ExecutionContext) -> list[dict[str, Any]]:
                return [{"day": context.partition_date, "value": 1}, {"day": context.partition_date, "value": 2}]

        @il.source(dataset="reporting")
        class Reporting(il.Source):
            @il.sql_asset(
                storage=il.Table(incremental=True),
                schema=DayRow,
                partitioning=il.TimePartitionConfig(column="day", allow_window=True),
                relations={"orders": il.Relation("asset", "shop.orders")},
            )
            def daily_totals(self, context: il.ExecutionContext, orders: il.Upstream) -> str:
                day = context.partition_date.isoformat()
                return f"SELECT day, SUM(value) AS value FROM {orders.data.name} WHERE day = DATE '{day}' GROUP BY day"

        shop, reporting = Shop(destinations=[destination]), Reporting(destinations=[destination])
        reporting.daily_totals.bind("orders", shop.orders)
        window = TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2))
        for day in window.partitions:
            il.DAG(shop).materialize(day)
        built = il.run(reporting.daily_totals.materialize_async(window, il.DAG(reporting), {}))

        assert built == ["2024-01-01", "2024-01-02"]
        assert destination.select("daily_totals", "reporting", None)["value"].tolist() == [3, 3]
