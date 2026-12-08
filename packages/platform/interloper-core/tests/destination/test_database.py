"""Tests for ``interloper.destination.database``."""

import datetime
from typing import Any, ClassVar

import pytest

import interloper as il
from interloper.destination import DatabaseDestination, IOContext, TableReference
from interloper.errors import ConfigError, DataNotFoundError, RepresentationError
from interloper.partitioning import (
    ListPartition,
    ListPartitionConfig,
    ListPartitionWindow,
    PartitionFilter,
    PartitionWindow,
    TimePartition,
    TimePartitionWindow,
)
from interloper.representation import TableData


class RecordingDatabase(DatabaseDestination):
    """Database destination capturing every hook call."""

    dialect: ClassVar[str | None] = "duckdb"
    calls: ClassVar[list[tuple[str, Any]]] = []

    def model_post_init(self, context: Any) -> None:
        super().model_post_init(context)
        object.__setattr__(self, "calls", [])  # noqa: PLC2801 - bypasses pydantic's __setattr__

    def insert(self, table, dataset, data, context):
        self.calls.append(("insert", (table, dataset, TableData.from_data(data).rows)))

    def delete(self, table, dataset, where):
        self.calls.append(("delete", (table, dataset, where)))

    def select(self, table, dataset, where):
        self.calls.append(("select", (table, dataset, where)))
        return []

    def count(self, table, dataset, column):
        return {}

    def has_table(self, table, dataset):
        return True

    def table_parts(self, table, dataset):
        return (dataset or "main", table)

    def replace_view(self, table, dataset, sql):
        self.calls.append(("replace_view", (table, dataset, sql)))

    def insert_query(self, table, dataset, sql, context):
        self.calls.append(("insert_query", (table, dataset, sql)))


class TablelessDatabase(RecordingDatabase):
    """Database destination holding no table at all."""

    def has_table(self, table, dataset):
        return False


class ViewlessDatabase(RecordingDatabase):
    """Database destination that implements no view hook."""

    dialect: ClassVar[str | None] = None

    def table_parts(self, table, dataset):
        return DatabaseDestination.table_parts(self, table, dataset)

    def replace_view(self, table, dataset, sql):
        DatabaseDestination.replace_view(self, table, dataset, sql)


class QuerylessDatabase(RecordingDatabase):
    """Database destination that implements no query hook."""

    def insert_query(self, table, dataset, sql, context):
        DatabaseDestination.insert_query(self, table, dataset, sql, context)


class OpenDatabase(RecordingDatabase):
    """Database destination that reaches every recording database and names tables by its own id."""

    def reaches(self, other):
        return isinstance(other, RecordingDatabase)

    def table_parts(self, table, dataset):
        return (self.id, table)


class OtherOpenDatabase(OpenDatabase):
    """A second backend, so the two carry distinct destination keys."""


@il.asset(partitioning=il.TimePartitionConfig(column="date"))
def partitioned_asset(context: il.ExecutionContext) -> list:
    return []


@il.asset
def plain_asset() -> list:
    return []


class DiscriminatedSource(il.Source):
    """Source whose assets materialize under instance-suffixed table names."""

    account_id: str = il.InputField(default="", discriminator=True)

    class DiscriminatedRows(il.Asset):
        """Asset carrying the instance discriminator in its table name."""


def make_io_context(asset: il.Asset, window=None, schema=None) -> IOContext:
    return IOContext(asset=asset, window=PartitionWindow.of(window), schema=schema)


class TestHookDirection:
    """A database's contract is the window methods; the per-partition hooks derive from them."""

    def test_overriding_only_a_partition_hook_is_refused(self):
        with pytest.raises(TypeError, match=r"overrides read_partition but not read"):

            class Partitionwise(RecordingDatabase):
                def read_partition(self, context, partition):
                    return []

    def test_overriding_a_partition_hook_with_its_window_method_is_accepted(self):
        class Batched(RecordingDatabase):
            def write(self, context, data):
                return None

            def write_partition(self, context, partition, data):
                return None

        assert Batched.write_partition is not DatabaseDestination.write_partition


class TestWrite:
    """Partition-aware write dispatch."""

    def test_replace_without_partition_deletes_all_then_inserts(self):
        destination = RecordingDatabase(id="db")
        rows = [{"a": 1}]
        destination.write(make_io_context(plain_asset()), rows)
        assert destination.calls == [("delete", ("plain_asset", None, None)), ("insert", ("plain_asset", None, rows))]

    def test_single_time_partition_deletes_its_bounds(self):
        # A time partition's rows may carry any value inside the period, so
        # replacement deletes by half-open bounds rather than id equality.
        destination = RecordingDatabase(id="db")
        partition = TimePartition(datetime.date(2024, 1, 1))
        destination.write(make_io_context(partitioned_asset(), partition), [{"date": "2024-01-01"}])
        where = PartitionFilter("date", bounds=(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2)))
        assert destination.calls[0] == ("delete", ("partitioned_asset", None, where))
        assert destination.calls[1][0] == "insert"

    def test_non_time_partition_deletes_by_id(self):
        @il.asset(partitioning=ListPartitionConfig(column="region", values=("eu", "us")))
        def regional(context: il.ExecutionContext) -> list:
            return []

        destination = RecordingDatabase(id="db")
        destination.write(make_io_context(regional(), ListPartition("eu")), [{"region": "eu"}])
        assert destination.calls[0] == ("delete", ("regional", None, PartitionFilter("region", values=("eu",))))

    def test_window_deletes_each_partition_inserts_once(self):
        destination = RecordingDatabase(id="db")
        window = TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 1, 3))
        rows = [{"date": "2024-01-01"}, {"date": "2024-01-02"}, {"date": "2024-01-03"}]
        destination.write(make_io_context(partitioned_asset(), window), rows)
        deletes = [c for c in destination.calls if c[0] == "delete"]
        inserts = [c for c in destination.calls if c[0] == "insert"]
        assert len(deletes) == 3
        assert len(inserts) == 1

    def test_monthly_partition_bounds_span_the_month(self):
        @il.asset(partitioning=il.TimePartitionConfig(column="date", granularity=il.TimeGranularity.MONTH))
        def monthly(context: il.ExecutionContext) -> list:
            return []

        destination = RecordingDatabase(id="db")
        partition = TimePartition(datetime.date(2024, 2, 10), il.TimeGranularity.MONTH)
        destination.write(make_io_context(monthly(), partition), [{"date": "2024-02-10"}])
        where = PartitionFilter("date", bounds=(datetime.date(2024, 2, 1), datetime.date(2024, 3, 1)))
        assert destination.calls[0] == ("delete", ("monthly", None, where))

    def test_time_partition_reads_by_bounds(self):
        destination = RecordingDatabase(id="db")
        partition = TimePartition(datetime.date(2024, 1, 1))
        destination.read(make_io_context(partitioned_asset(), partition))
        where = PartitionFilter("date", bounds=(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2)))
        assert destination.calls[0] == ("select", ("partitioned_asset", None, where))

    def test_empty_data_without_a_schema_is_a_noop(self):
        destination = RecordingDatabase(id="db")
        destination.write(make_io_context(plain_asset()), [])
        assert destination.calls == []

    def test_empty_data_with_a_schema_clears_the_window_and_creates_the_table(self):
        destination = RecordingDatabase(id="db")
        partition = TimePartition(datetime.date(2024, 1, 1))
        destination.write(make_io_context(partitioned_asset(), partition, schema=DateSchema), [])
        where = PartitionFilter("date", bounds=(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2)))
        assert destination.calls == [
            ("delete", ("partitioned_asset", None, where)),
            ("insert", ("partitioned_asset", None, [])),
        ]

    def test_write_targets_instance_aliased_table(self):
        source = DiscriminatedSource(account_id="42")
        (asset,) = source.assets
        destination = RecordingDatabase(id="db")
        rows = [{"a": 1}]
        destination.write(make_io_context(asset), rows)
        assert destination.calls == [
            ("delete", ("discriminated_rows__42", "discriminated_source", None)),
            ("insert", ("discriminated_rows__42", "discriminated_source", rows)),
        ]

    def test_another_table_type_is_inserted_as_rows(self, columnar):
        destination = RecordingDatabase(id="db")
        destination.write(make_io_context(plain_asset()), columnar({"a": [1], "b": [None]}))
        inserted = next(c for c in destination.calls if c[0] == "insert")[1][2]
        assert inserted == [{"a": 1, "b": None}]

    def test_missing_partition_column_warns(self):
        destination = RecordingDatabase(id="db")
        partition = TimePartition(datetime.date(2024, 1, 1))
        with pytest.warns(UserWarning, match="Partition column 'date' not found"):
            destination.write(make_io_context(partitioned_asset(), partition), [{"other": 1}])


class TestWriteQuery:
    """A query is written by running it into the table, after the window's rows are deleted."""

    def test_a_query_replaces_the_window_then_inserts_its_result(self):
        destination = RecordingDatabase(id="db")
        partition = TimePartition(datetime.date(2024, 1, 1))
        destination.write_query(make_io_context(partitioned_asset(), partition, schema=DateSchema), "SELECT 1")
        where = PartitionFilter("date", bounds=(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2)))
        assert destination.calls == [
            ("delete", ("partitioned_asset", None, where)),
            ("insert_query", ("partitioned_asset", None, "SELECT 1")),
        ]

    def test_a_compilable_is_compiled_for_the_dialect(self):
        class Definition:
            def compile(self, dialect: str) -> str:
                return f"SELECT '{dialect}' AS dialect"

        destination = RecordingDatabase(id="db")
        destination.write_query(make_io_context(plain_asset()), Definition())
        assert destination.calls == [
            ("delete", ("plain_asset", None, None)),
            ("insert_query", ("plain_asset", None, "SELECT 'duckdb' AS dialect")),
        ]

    def test_a_backend_that_runs_no_queries_refuses_one(self):
        destination = QuerylessDatabase(id="db")
        with pytest.raises(ConfigError, match="cannot store a query's result"):
            destination.write_query(make_io_context(plain_asset()), "SELECT 1")

    def test_a_destination_that_holds_no_tables_refuses_one(self):
        destination = il.MemoryDestination(id="memory")
        with pytest.raises(ConfigError, match="cannot store a query's result"):
            destination.write_query(make_io_context(plain_asset()), "SELECT 1")

    def test_text_written_as_data_is_never_run(self):
        destination = RecordingDatabase(id="db")
        with pytest.raises(RepresentationError, match="No representation matches str"):
            destination.write(make_io_context(plain_asset()), "SELECT 1")
        assert ("insert_query", ("plain_asset", None, "SELECT 1")) not in destination.calls


class TestInsertDataHook:
    """The insert hook receives the data natively, with the effective schema on the context."""

    def test_override_receives_native_data(self):
        captured: dict[str, Any] = {}

        class NativeDatabase(RecordingDatabase):
            def insert(self, table, dataset, data, context):
                captured["data"] = data
                captured["schema"] = context.schema

        class MySchema(il.Schema):
            a: int | None

        destination = NativeDatabase(id="db")
        sentinel = object()
        destination.write(make_io_context(plain_asset(), schema=MySchema), [sentinel])
        assert captured["data"] == [sentinel]
        assert captured["schema"] is MySchema

    def test_window_reads_as_one_bounded_select(self):
        destination = RecordingDatabase(id="db")
        window = TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 1, 3))
        destination.read(make_io_context(partitioned_asset(), window))
        where = PartitionFilter("date", bounds=(datetime.date(2024, 1, 1), datetime.date(2024, 1, 4)))
        assert destination.calls == [("select", ("partitioned_asset", None, where))]

    def test_a_list_window_reads_by_membership(self):
        @il.asset(partitioning=ListPartitionConfig(column="region", values=("eu", "us", "apac"), allow_window=True))
        def regional(context: il.ExecutionContext) -> list:
            return []

        destination = RecordingDatabase(id="db")
        window = ListPartitionWindow("eu", "us", ("eu", "us", "apac"))
        destination.read(make_io_context(regional(), window))
        assert destination.calls == [("select", ("regional", None, PartitionFilter("region", values=("eu", "us"))))]

    def test_read_partition_is_read_over_the_partitions_window(self):
        destination = RecordingDatabase(id="db")
        partition = TimePartition(datetime.date(2024, 1, 1))
        destination.read_partition(make_io_context(partitioned_asset()), partition)
        where = PartitionFilter("date", bounds=(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2)))
        assert destination.calls == [("select", ("partitioned_asset", None, where))]

    def test_write_partition_replaces_that_partition(self):
        destination = RecordingDatabase(id="db")
        partition = TimePartition(datetime.date(2024, 1, 1))
        destination.write_partition(make_io_context(partitioned_asset()), partition, [{"date": "2024-01-01"}])
        where = PartitionFilter("date", bounds=(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2)))
        assert destination.calls == [
            ("delete", ("partitioned_asset", None, where)),
            ("insert", ("partitioned_asset", None, [{"date": "2024-01-01"}])),
        ]


class TestPartitionFilter:
    """The base resolves a partition into the filter a backend renders."""

    def test_the_whole_table_is_no_filter(self):
        assert RecordingDatabase(id="db")._filter(make_io_context(plain_asset()), None) is None

    def test_a_time_partition_filters_by_half_open_bounds(self):
        partition = TimePartition(datetime.date(2024, 1, 1))
        where = RecordingDatabase(id="db")._filter(make_io_context(partitioned_asset(), partition), partition)
        assert where == PartitionFilter("date", bounds=(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2)))

    def test_a_list_partition_filters_by_membership(self):
        @il.asset(partitioning=ListPartitionConfig(column="region", values=("eu", "us")))
        def regional(context: il.ExecutionContext) -> list:
            return []

        where = RecordingDatabase(id="db")._filter(make_io_context(regional()), ListPartition("eu"))
        assert where == PartitionFilter("region", values=("eu",))


class TestNativeReads:
    """A read hands back whatever the backend returns; the base converts nothing."""

    def test_read_returns_the_select_result_as_is(self):
        class FrameDatabase(RecordingDatabase):
            def select(self, table, dataset, where):
                return {"native": (table, where)}

        result = FrameDatabase(id="db").read(make_io_context(plain_asset()))
        assert result == {"native": ("plain_asset", None)}


class TestHead:
    """A database holds a table whole: previewing it is a backend's own query, refused by default."""

    @pytest.mark.parametrize("window", [None, TimePartition(datetime.date(2024, 1, 1))])
    def test_a_backend_without_a_limited_query_refuses(self, window):
        database = RecordingDatabase(id="db")

        with pytest.raises(ConfigError, match="Destination 'recording_database' cannot preview rows"):
            database.head(make_io_context(partitioned_asset(), window), 5)
        assert database.calls == []

    def test_the_window_is_one_filter_and_the_whole_table_none(self):
        database = RecordingDatabase(id="db")
        day = TimePartition(datetime.date(2024, 1, 1))

        assert database._where(make_io_context(partitioned_asset())) is None
        assert database._where(make_io_context(partitioned_asset(), day)) == day.filter("date")


class DateSchema(il.Schema):
    """Schema with a date field, mirroring API rows that carry ISO strings."""

    name: str | None = None
    day: datetime.date | None = None


class TestWriteTrustsConformedData:
    """Conform already shaped the data; a destination never re-conforms it."""

    def test_rows_reach_insert_untouched(self):
        destination = RecordingDatabase(id="db")
        rows = [{"name": "a", "day": "2026-07-13"}]
        destination.write(make_io_context(plain_asset(), schema=DateSchema), rows)
        assert destination.calls[-1][1][2] == rows

    def test_no_strategy_in_the_config_schema(self):
        assert "materialization_strategy" not in RecordingDatabase.config_schema().get("properties", {})


class TestReference:
    """A table reference names the asset's table where this destination can query it."""

    def test_reference_quotes_the_parts(self):
        destination = RecordingDatabase(id="db")
        asset = plain_asset(destinations=[destination])
        reference = destination.reference(asset)
        assert reference == TableReference(name='"main"."plain_asset"', parts=("main", "plain_asset"), schema=None)

    def test_reference_carries_the_declared_schema(self):
        class Rows(il.Schema):
            a: int

        @il.asset(schema=Rows)
        def typed_asset() -> list:
            return []

        destination = RecordingDatabase(id="db")
        reference = destination.reference(typed_asset(destinations=[destination]))
        assert reference.schema is Rows

    def test_reference_prefers_the_default_destination(self):
        here = OpenDatabase(id="here")
        there = OtherOpenDatabase(id="there")
        asset = plain_asset(destinations=[there, here], default_destination_key=here.key)
        assert here.reference(asset).parts == ("here", "plain_asset")

    def test_reference_without_a_default_takes_the_first_reachable(self):
        here = OpenDatabase(id="here")
        there = OtherOpenDatabase(id="there")
        unreachable = il.MemoryDestination(id="memory")
        asset = plain_asset(destinations=[unreachable, there, here])
        assert here.reference(asset).parts == ("there", "plain_asset")

    def test_reference_raises_data_not_found_for_an_unreachable_destination(self):
        here = RecordingDatabase(id="here")
        elsewhere = RecordingDatabase(id="elsewhere")
        with pytest.raises(DataNotFoundError, match="cannot query asset 'plain_asset'"):
            here.reference(plain_asset(destinations=[elsewhere]))

    def test_reference_raises_data_not_found_for_an_asset_without_destination(self):
        with pytest.raises(DataNotFoundError, match="'plain_asset' has no destination"):
            RecordingDatabase(id="db").reference(plain_asset())

    def test_reference_raises_data_not_found_for_a_missing_table(self):
        destination = TablelessDatabase(id="db")
        with pytest.raises(DataNotFoundError, match="'plain_asset' has no table"):
            destination.reference(plain_asset(destinations=[destination]))

    def test_a_backend_without_view_hooks_refuses(self):
        destination = ViewlessDatabase(id="db")
        with pytest.raises(ConfigError, match="does not support views"):
            destination.reference(plain_asset(destinations=[destination]))


class TestReaches:
    """A destination reaches itself, and another only when it can be told apart by id."""

    def test_an_id_less_destination_reaches_only_itself(self):
        here = RecordingDatabase()
        there = RecordingDatabase()
        here.id = there.id = ""
        assert here.reaches(here)
        assert not here.reaches(there)

    def test_destinations_sharing_an_id_reach_each_other(self):
        assert RecordingDatabase(id="db").reaches(RecordingDatabase(id="db"))


class TestCreateView:
    """A definition is SQL text, or something that compiles to it for the dialect."""

    def test_a_backend_without_view_hooks_refuses_to_create(self):
        destination = ViewlessDatabase(id="db")
        with pytest.raises(ConfigError, match="does not support views"):
            destination.create_view(plain_asset(destinations=[destination]), "SELECT 1 AS a")

    def test_sql_text_is_passed_through(self):
        destination = RecordingDatabase(id="db")
        destination.create_view(plain_asset(destinations=[destination]), "SELECT 1 AS a")
        assert destination.calls == [("replace_view", ("plain_asset", None, "SELECT 1 AS a"))]

    def test_a_compilable_is_compiled_for_the_dialect(self):
        class Definition:
            def compile(self, dialect: str) -> str:
                return f"SELECT '{dialect}' AS dialect"

        destination = RecordingDatabase(id="db")
        destination.create_view(plain_asset(destinations=[destination]), Definition())
        assert destination.calls == [("replace_view", ("plain_asset", None, "SELECT 'duckdb' AS dialect"))]

    def test_a_compilable_needs_a_dialect(self):
        class Definition:
            def compile(self, dialect: str) -> str:
                return "SELECT 1"

        destination = ViewlessDatabase(id="db")
        with pytest.raises(ConfigError, match="declares no dialect"):
            destination.create_view(plain_asset(destinations=[destination]), Definition())
