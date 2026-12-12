"""Tests for storages: what a run writes an asset's output as, or that it writes nothing."""

from __future__ import annotations

import datetime as dt
from typing import ClassVar

import pytest

import interloper as il
from interloper.events import Event, EventBus, EventType
from interloper.runner import ExecutionStatus
from tests.conftest import LazyCollection

from .test_compute import RecordingWarehouse, Reporting, Shop


class Events(il.Schema):
    event_date: str
    event_name: str


class Total(il.Schema):
    total: int | None


@il.source
class Rollup(il.Source):
    @il.asset(
        compute=il.Sql(),
        schema=Total,
        relations={"orders": il.Relation("asset", "shop.orders", many=True, optional=True)},
    )
    def totals(self, orders: list[il.Upstream]) -> str:
        return " UNION ALL ".join(f"SELECT total FROM {upstream.data.name}" for upstream in orders)


@il.source
class Export(il.Source):
    property_id: str = il.InputField(default="", discriminator=True)

    @il.reference(table="events_*", schema=Events, tags=["Event"])
    def events(self) -> None: ...


class TestDeclaration:
    def test_a_table_nothing_computes_is_refused(self):
        with pytest.raises(TypeError, match="nothing computes"):

            class Orphan(il.Asset):
                compute = None

    def test_a_query_table_without_a_schema_is_refused(self):
        with pytest.raises(TypeError, match="declares no schema"):

            class Totals(il.Asset):
                compute = il.Sql()

    def test_a_view_needs_a_query_compute(self):
        with pytest.raises(TypeError, match="query"):

            class Rows(il.Asset):
                storage = il.View()


class QueryWarehouse(RecordingWarehouse):
    """Warehouse double recording the queries it runs into tables."""

    queries: ClassVar[list[tuple[str, str | None, str]]] = []

    def insert_query(self, table, dataset, sql, context):
        self.queries.append((table, dataset, sql))


class TestTable:
    def test_a_query_is_not_reported_empty(self):
        @il.asset(compute=il.Sql(), schema=Total)
        def totals() -> str:
            return "SELECT 1 AS total"

        captured: list[Event] = []
        EventBus.subscribe(captured.append)
        try:
            totals(destinations=[QueryWarehouse(id="warehouse")]).materialize()
            EventBus.flush(timeout=5.0)
        finally:
            EventBus.unsubscribe(captured.append)

        assert QueryWarehouse.queries == [("totals", None, "SELECT 1 AS total")]
        assert not [event for event in captured if "produced no data" in (event.metadata.get("message") or "")]
        written = [event for event in captured if event.type is EventType.DEST_WRITE_COMPLETED]
        assert [event.metadata.get("rows") for event in written] == [None]

    def test_a_query_reads_the_upstreams_its_collection_loads(self):
        warehouse = QueryWarehouse(id="warehouse")
        shop_a = Shop(id="a", destinations=[warehouse])
        shop_b = Shop(id="b", destinations=[warehouse])
        collection = LazyCollection(shop_a, shop_b)

        il.DAG(Rollup(destinations=[warehouse]), collection=collection).materialize()

        assert QueryWarehouse.queries == [
            ("totals", "rollup", 'SELECT total FROM "shop"."orders" UNION ALL SELECT total FROM "shop"."orders"')
        ]
        assert collection.loads == [(shop_a.orders.id, shop_b.orders.id)]

    def test_a_lazy_output_reaches_each_destination_collected(self, deferred):
        plan = deferred(rows=[{"total": 1}, {"total": 2}])

        @il.asset(schema=Total)
        def totals():
            return plan

        first, second = il.MemoryDestination(), il.MemoryDestination()
        instance = totals(destinations=[first, second])
        instance.materialize()

        context = il.IOContext(asset=instance)
        assert plan.runs == 2
        assert first.read(context) == second.read(context) == [{"total": 1}, {"total": 2}]

    def test_the_write_step_runs_the_plan_and_records_its_rows(self, deferred):
        plan = deferred(rows=[{"total": 1}, {"total": 2}])

        @il.asset(schema=Total)
        def totals():
            return plan

        captured: list[Event] = []
        EventBus.subscribe(captured.append)
        try:
            totals(destinations=[il.MemoryDestination()]).materialize()
            EventBus.flush(timeout=5.0)
        finally:
            EventBus.unsubscribe(captured.append)

        started = [event for event in captured if event.type is EventType.DEST_WRITE_STARTED]
        completed = [event for event in captured if event.type is EventType.DEST_WRITE_COMPLETED]
        assert plan.collected_at is not None
        assert started[0].timestamp <= plan.collected_at <= completed[0].timestamp
        assert [event.metadata.get("rows") for event in completed] == [2]
        assert not [event for event in captured if "produced no data" in (event.metadata.get("message") or "")]


class TestView:
    def test_a_run_hands_data_references_and_creates_the_view(self):
        warehouse = RecordingWarehouse(id="warehouse")
        shop_a = Shop(id="a", destinations=[warehouse], enabled=False)
        shop_b = Shop(id="b", destinations=[warehouse], enabled=False)
        reporting = Reporting(destinations=[warehouse])

        il.DAG(shop_a, shop_b, reporting).materialize()

        assert RecordingWarehouse.views == [
            (
                "order_totals",
                "reporting",
                'SELECT date, total FROM "shop"."orders" UNION ALL SELECT date, total FROM "shop"."orders"',
            ),
            (
                "daily_totals",
                "reporting",
                'SELECT date, SUM(total) AS total FROM "reporting"."order_totals" GROUP BY date',
            ),
        ]

    def test_a_partitioned_run_recreates_the_same_view(self):
        warehouse = RecordingWarehouse(id="warehouse")
        reporting = Reporting(destinations=[warehouse])
        shop = Shop(destinations=[warehouse], enabled=False)
        dag = il.DAG(shop, reporting)
        dag.materialize(il.TimePartition(dt.date(2026, 1, 1)))
        dag.materialize(il.TimePartition(dt.date(2026, 1, 2)))
        created = [sql for table, _, sql in RecordingWarehouse.views if table == "order_totals"]
        assert len(created) == 2 and created[0] == created[1]

    def test_a_failed_creation_fails_the_view(self):
        class Refusing(RecordingWarehouse):
            def replace_view(self, table, dataset, sql):
                raise RuntimeError("column date not found")

        warehouse = Refusing(id="warehouse")
        reporting = Reporting(destinations=[warehouse])
        shop = Shop(destinations=[warehouse], enabled=False)
        result = il.DAG(shop, reporting).materialize()
        assert result.status is ExecutionStatus.FAILED
        assert result.executions[reporting.order_totals.id].error == "RuntimeError: column date not found"
        assert result.executions[reporting.daily_totals.id].status is ExecutionStatus.CANCELED

    def test_a_disabled_view_creates_nothing(self):
        warehouse = RecordingWarehouse(id="warehouse")
        reporting = Reporting(destinations=[warehouse], enabled=False)
        assert il.run(reporting.order_totals.materialize_async(None, None, {})) is None
        assert RecordingWarehouse.views == []


class TestExternal:
    def test_an_external_asset_is_an_asset_that_reads_no_upstream_data(self):
        assert Export.events.compute is None
        assert isinstance(Export.events.storage, il.External)
        assert Export().events.reads_upstream_data is False
        assert Export.events.kind == "asset"

    def test_the_table_is_the_given_name_as_written(self):
        assert Export(property_id="123").events.table == "events_*"

        @il.source
        class Dated(il.Source):
            @il.reference(table="events-2026")
            def events(self) -> None: ...

        assert Dated().events.table == "events-2026"

    def test_without_a_table_name_a_reference_is_named_like_any_asset(self):
        @il.source
        class Plain(il.Source):
            property_id: str = il.InputField(default="", discriminator=True)

            class Events(il.Asset):
                compute = None
                storage = il.External()

        assert Plain(property_id="123").events.table == "events__123"

    def test_the_dataset_is_the_sources(self):
        source = Export(property_id="123", dataset="analytics_123")
        assert source.events.dataset == "analytics_123"

    def test_the_dataset_can_be_the_references_own(self):
        @il.source
        class Exported(il.Source):
            @il.reference(table="events_*", dataset="exports")
            def events(self) -> None: ...

        assert Exported().events.dataset == "exports"

    def test_the_table_and_the_dataset_name_the_sources_fields(self):
        @il.source
        class Sharded(il.Source):
            property_id: str = il.InputField(default="", discriminator=True)

            @il.reference(table="events_{property_id}", dataset="analytics_{property_id}")  # noqa: RUF027
            def events(self) -> None: ...

        source = Sharded(property_id="123")
        assert source.events.table == "events_123"
        assert source.events.dataset == "analytics_123"

    def test_a_placeholder_that_is_not_a_field_is_a_config_error(self):
        @il.source
        class Sharded(il.Source):
            @il.reference(table="events_*", dataset="analytics_{property_id}")
            def events(self) -> None: ...

        with pytest.raises(ValueError, match=r"Source 'sharded'.*property_id"):
            Sharded()

    def test_the_decorator_routes_overrides(self):
        events = Export.asset_types[0]
        assert events.schema is Events
        assert events.tags == ["Event"]
        assert events.key == "events"

    def test_materializing_does_nothing(self):
        memory = il.MemoryDestination()
        source = Export(property_id="123", destinations=[memory])
        il.DAG(source).materialize(il.TimePartition(dt.date(2026, 1, 1)))
        assert memory._storage == {}

    def test_a_reference_is_read_like_any_asset(self):
        memory = il.MemoryDestination()
        source = Export(property_id="123", destinations=[memory])
        context = il.IOContext(asset=source.events)
        memory.write(context, [{"event_date": "20260101", "event_name": "page_view"}])
        assert memory.read(context) == [{"event_date": "20260101", "event_name": "page_view"}]

    def test_the_decorator_needs_no_table(self):
        @il.source
        class Plain(il.Source):
            property_id: str = il.InputField(default="", discriminator=True)

            @il.reference(schema=Events)
            def events(self) -> None: ...

        assert Plain(property_id="123").events.table == "events__123"


class Bucket(il.Schema):
    bucket_id: str
    name: str


@il.source
class Matcher(il.Source):
    @il.reference(editable=True, schema=Bucket)
    def buckets(self) -> None:
        """The buckets people sort campaigns into."""

    @il.asset
    def matches(self, buckets: il.Upstream | None = None) -> list:
        return buckets.data if buckets is not None else []


class TestEditable:
    def test_editable_is_a_class_attribute(self):
        assert Matcher.buckets.storage.editable is True
        assert Export.events.storage.editable is False

    def test_the_definition_says_which_assets_are_editable(self):
        editable = {asset.key: asset.editable for asset in Matcher.definition().assets}
        assert editable == {"buckets": True, "matches": False}

    def test_an_editable_reference_without_a_schema_is_refused(self):
        with pytest.raises(TypeError, match="Editable reference 'notes' declares no schema"):

            @il.reference(editable=True)
            def notes() -> None: ...

    def test_a_partitioned_editable_reference_is_refused(self):
        with pytest.raises(TypeError, match="Editable reference 'notes' declares a partitioning"):

            @il.reference(editable=True, schema=Bucket, partitioning=il.TimePartitionConfig(column="date"))
            def notes() -> None: ...

    def test_a_subclass_is_checked_too(self):
        with pytest.raises(TypeError, match="declares no schema"):

            class Notes(il.Asset):
                compute = None
                storage = il.External(editable=True)

    def test_a_run_writes_nothing_and_downstream_reads_the_rows(self):
        memory = il.MemoryDestination()
        source = Matcher(destinations=[memory])
        memory.write_partition(il.IOContext(asset=source.buckets), None, [{"bucket_id": "b1", "name": "Sale"}])
        il.DAG(source).materialize()
        assert memory.read(il.IOContext(asset=source.matches)) == [{"bucket_id": "b1", "name": "Sale"}]

    def test_a_table_never_written_reads_as_no_data(self):
        memory = il.MemoryDestination()
        source = Matcher(destinations=[memory])
        il.DAG(source).materialize()
        assert memory._storage == {}


@pytest.fixture(autouse=True)
def _reset() -> None:
    QueryWarehouse.queries.clear()
    RecordingWarehouse.views.clear()
    il.MemoryDestination.clear()


class ModifiedWarehouse(QueryWarehouse):
    """Warehouse double that knows when each table or partition last changed."""

    tracks_modification: ClassVar[bool] = True
    modified: ClassVar[dict[tuple[str, str | None], dt.datetime]] = {}
    reshaped: ClassVar[bool] = False

    def partition_modified(self, parts, partition):
        return self.modified.get((parts[-1], partition.key if partition is not None else None))

    def stored_otherwise(self, asset):
        return self.reshaped

    def insert_query(self, table, dataset, sql, context):
        super().insert_query(table, dataset, sql, context)
        key = context.window.partitions[0].key if context.window is not None else None
        self.modified[(table, key)] = dt.datetime(2026, 1, 10, tzinfo=dt.UTC)


@il.source
class Sessions(il.Source):
    @il.sql_asset(
        storage=il.Table(incremental=True, input_offsets=(0, 1)),
        schema=Total,
        partitioning=il.TimePartitionConfig(column="date", allow_window=True),
        relations={"orders": il.Relation("asset", "shop.orders")},
    )
    def sessions(self, context: il.ExecutionContext, orders: il.Upstream) -> str:
        return f"SELECT 1 AS total FROM {orders.data.name} WHERE date = '{context.partition_date}'"

    @il.sql_asset(
        storage=il.Table(incremental=True), schema=Total, relations={"orders": il.Relation("asset", "shop.orders")}
    )
    def users(self, context: il.ExecutionContext, orders: il.Upstream) -> str:
        return "FULL" if context.metadata.get("force") else f"MERGE WITH {orders.data.name}"


class TestIncremental:
    @pytest.fixture(autouse=True)
    def _clear(self) -> None:
        ModifiedWarehouse.modified.clear()
        ModifiedWarehouse.reshaped = False

    @staticmethod
    def _source() -> Sessions:
        warehouse = ModifiedWarehouse(id="warehouse")
        shop = Shop(destinations=[warehouse], enabled=False)
        source = Sessions(destinations=[warehouse])
        source.sessions.bind("orders", shop.orders)
        source.users.bind("orders", shop.orders)
        return source

    def test_only_a_query_computes_an_incremental_table(self):
        with pytest.raises(TypeError, match="only a query computes"):

            @il.asset(storage=il.Table(incremental=True))
            def rows() -> list:
                return []

    def test_builds_every_partition_of_the_window_once(self):
        view = self._source().sessions
        window = il.TimePartitionWindow(dt.date(2026, 1, 1), dt.date(2026, 1, 3))
        built = il.run(view.materialize_async(window, il.DAG(view), {}))
        assert built == ["2026-01-01", "2026-01-02", "2026-01-03"]
        assert len(QueryWarehouse.queries) == 3

    def test_skips_a_partition_newer_than_every_input(self):
        view = self._source().sessions
        early = dt.datetime(2026, 1, 5, tzinfo=dt.UTC)
        ModifiedWarehouse.modified.update(
            {
                ("sessions", "2026-01-01"): dt.datetime(2026, 1, 6, tzinfo=dt.UTC),
                ("orders", "2026-01-01"): early,
                ("orders", "2026-01-02"): early,
            }
        )
        assert il.run(view.materialize_async(il.TimePartition(dt.date(2026, 1, 1)), il.DAG(view), {})) == []
        assert QueryWarehouse.queries == []

    def test_rebuilds_when_an_offset_input_changed_after_it(self):
        view = self._source().sessions
        ModifiedWarehouse.modified.update(
            {
                ("sessions", "2026-01-01"): dt.datetime(2026, 1, 6, tzinfo=dt.UTC),
                ("orders", "2026-01-01"): dt.datetime(2026, 1, 5, tzinfo=dt.UTC),
                ("orders", "2026-01-02"): dt.datetime(2026, 1, 7, tzinfo=dt.UTC),
            }
        )
        built = il.run(view.materialize_async(il.TimePartition(dt.date(2026, 1, 1)), il.DAG(view), {}))
        assert built == ["2026-01-01"]

    def test_force_rebuilds_an_unchanged_partition(self):
        view = self._source().sessions
        ModifiedWarehouse.modified[("sessions", "2026-01-01")] = dt.datetime(2026, 1, 6, tzinfo=dt.UTC)
        built = il.run(view.materialize_async(il.TimePartition(dt.date(2026, 1, 1)), il.DAG(view), {"force": True}))
        assert built == ["2026-01-01"]

    def test_a_whole_table_stored_otherwise_is_built_from_scratch(self):
        ModifiedWarehouse.reshaped = True
        view = self._source().users
        assert il.run(view.materialize_async(None, il.DAG(view), {})) == ["*"]
        assert [sql for _, _, sql in QueryWarehouse.queries] == ["FULL"]

    def test_a_source_may_extend_the_schema_an_asset_writes(self):
        @il.source
        class Wide(il.Source):
            def asset_schema(self, asset):
                return Events

            @il.sql_asset(schema=Total)
            def totals(self) -> str:
                return "SELECT 1"

        assert Wide().totals.effective_schema() is Events
        assert Rollup().totals.effective_schema() is Total
