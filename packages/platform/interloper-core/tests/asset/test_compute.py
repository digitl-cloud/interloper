"""Tests for computes: how an asset refers to its upstreams and what its run returns."""

from __future__ import annotations

import datetime as dt
import time
from typing import Any, ClassVar

import pytest

import interloper as il
from interloper.destination import DatabaseDestination, TableReference
from interloper.errors import ConfigError
from interloper.runner import ExecutionStatus


class RecordingWarehouse(DatabaseDestination):
    """Warehouse double recording the views it is asked to create."""

    dialect: ClassVar[str | None] = "duckdb"
    views: ClassVar[list[tuple[str, str | None, str]]] = []

    def insert(self, table, dataset, data, context):
        pass

    def delete(self, table, dataset, where):
        pass

    def select(self, table, dataset, where):
        return []

    def count(self, table, dataset, column):
        return {}

    def has_table(self, table, dataset):
        return True

    def table_parts(self, table, dataset):
        return (dataset or "main", table)

    def replace_view(self, table, dataset, sql):
        self.views.append((table, dataset, sql))


class TrackingWarehouse(RecordingWarehouse):
    """Warehouse double holding exactly the tables written to it."""

    tables: ClassVar[set[tuple[str | None, str]]] = set()

    def insert(self, table, dataset, data, context):
        self.tables.add((dataset, table))

    def has_table(self, table, dataset):
        return (dataset, table) in self.tables


class BigQueryLike(RecordingWarehouse):
    """Warehouse double of another dialect."""

    dialect: ClassVar[str | None] = "bigquery"


@il.source
class Shop(il.Source):
    @il.asset(partitioning=il.TimePartitionConfig(column="date"))
    def orders(self, context: il.ExecutionContext) -> list[dict[str, Any]]:
        return [{"date": context.partition_date, "total": 1.0}]


@il.source
class Reporting(il.Source):
    @il.sql_view(relations={"orders": il.Relation("asset", "shop.orders", many=True)})
    def order_totals(self, orders: list[il.Upstream]) -> str:
        return " UNION ALL ".join(f"SELECT date, total FROM {upstream.data.name}" for upstream in orders)

    @il.sql_view
    def daily_totals(self, order_totals: il.Upstream) -> str:
        return f"SELECT date, SUM(total) AS total FROM {order_totals.data.name} GROUP BY date"


class EchoCompute(il.Python):
    """Python compute recording what its ``output`` hook receives."""

    received: ClassVar[list[Any]] = []

    def output(self, asset, result):
        self.received.append(result)
        return super().output(asset, result)


@pytest.fixture(autouse=True)
def _reset() -> None:
    RecordingWarehouse.views.clear()
    TrackingWarehouse.tables.clear()
    EchoCompute.received.clear()
    il.MemoryDestination.clear()


class TestDefinition:
    def test_a_view_is_an_asset_that_reads_no_upstream_data(self):
        assert isinstance(Reporting.order_totals.storage, il.View)
        assert Reporting().order_totals.reads_upstream_data is False
        assert Reporting.order_totals.kind == "asset"
        assert Reporting.order_totals.compute == il.Sql()

    def test_upstream_relations_are_inferred_as_for_assets(self):
        relation = Reporting.daily_totals.relations["order_totals"]
        assert (relation.kind, relation.key, relation.many) == ("asset", "order_totals", False)


class TestRun:
    def test_a_view_references_an_upstream_absent_from_the_dag(self):
        @il.asset
        def unrelated() -> list[dict[str, Any]]:
            return []

        warehouse = RecordingWarehouse(id="warehouse")
        shop = Shop(destinations=[warehouse], enabled=False)
        reporting = Reporting(destinations=[warehouse])
        reporting.order_totals.bind("orders", shop.orders)
        definition = il.run(reporting.order_totals.run_async(None, il.DAG(unrelated()), {}))
        assert '"orders"' in definition

    def test_upstream_data_is_the_destinations_reference(self):
        warehouse = RecordingWarehouse(id="warehouse")
        reporting = Reporting(destinations=[warehouse])
        seen: list[Any] = []

        @il.sql_view(relations={"order_totals": il.Relation("asset", "reporting.order_totals")})
        def probe(order_totals: il.Upstream) -> str:
            seen.append(order_totals.data)
            return "SELECT 1"

        view = probe(destinations=[warehouse])
        view.bind("order_totals", reporting.order_totals)
        il.DAG(view).materialize()
        assert seen == [
            TableReference(name='"reporting"."order_totals"', parts=("reporting", "order_totals"), schema=None)
        ]

    def test_a_view_skips_an_upstream_it_cannot_reference(self):
        warehouse = RecordingWarehouse(id="warehouse")
        reachable = Shop(id="a", destinations=[warehouse], enabled=False)
        unreachable = Shop(id="b", destinations=[RecordingWarehouse(id="elsewhere")], enabled=False)
        reporting = Reporting(destinations=[warehouse])

        result = il.DAG(reachable, unreachable, reporting).materialize()

        assert result.status is ExecutionStatus.COMPLETED
        created = [sql for table, _, sql in RecordingWarehouse.views if table == "order_totals"]
        assert created == ['SELECT date, total FROM "shop"."orders"']

    def test_a_view_reads_an_upstream_materialized_earlier_in_the_same_run(self):
        warehouse = TrackingWarehouse(id="warehouse")
        shop = Shop(destinations=[warehouse])
        reporting = Reporting(destinations=[warehouse])

        il.DAG(shop, reporting).materialize(il.TimePartition(dt.date(2026, 1, 1)))

        created = [sql for table, _, sql in RecordingWarehouse.views if table == "order_totals"]
        assert created == ['SELECT date, total FROM "shop"."orders"']

    def test_a_required_single_valued_upstream_with_nothing_to_refer_to_fails_clearly(self):
        warehouse = TrackingWarehouse(id="warehouse")
        reporting = Reporting(destinations=[warehouse])

        @il.sql_view(relations={"order_totals": il.Relation("asset", "reporting.order_totals")})
        def probe(order_totals: il.Upstream) -> str:
            return f"SELECT * FROM {order_totals.data.name}"

        view = probe(destinations=[warehouse])
        view.bind("order_totals", reporting.order_totals)
        result = il.DAG(view).materialize()
        error = result.executions[view.id].error
        assert error is not None and "'order_totals' has no readable upstream" in error

    def test_a_view_refers_to_its_upstreams_concurrently(self):
        class SlowWarehouse(RecordingWarehouse):
            def has_table(self, table, dataset):
                time.sleep(0.3)
                return True

        warehouse = SlowWarehouse(id="warehouse")
        shops = [Shop(id=str(i), destinations=[warehouse], enabled=False) for i in range(4)]
        reporting = Reporting(destinations=[warehouse])
        dag = il.DAG(*shops, reporting.order_totals)

        started = time.monotonic()
        dag.materialize()
        assert time.monotonic() - started < 0.9

    def test_a_run_without_exactly_one_destination_is_a_config_error(self):
        @il.sql_view
        def constant() -> str:
            return "SELECT 1"

        with pytest.raises(ConfigError, match="needs exactly one destination, has 0"):
            il.run(constant().materialize_async(None, None, {}))


class TestValidation:
    def test_validate_relations_no_longer_references_upstreams(self):
        here = RecordingWarehouse(id="here")
        unreachable = Shop(id="a", destinations=[RecordingWarehouse(id="elsewhere")])
        viewless = Shop(id="b", destinations=[il.MemoryDestination(id="memory")])
        undestined = Shop(id="c")
        il.DAG(unreachable, viewless, undestined, Reporting(destinations=[here]))

    def test_a_view_needs_exactly_one_destination(self):
        shop = Shop(destinations=[RecordingWarehouse(id="a")])
        with pytest.raises(ConfigError, match="exactly one destination"):
            il.DAG(shop, Reporting(destinations=[RecordingWarehouse(id="a"), RecordingWarehouse(id="b")]))
        with pytest.raises(ConfigError, match="exactly one destination"):
            il.DAG(shop, Reporting())

    def test_a_raw_ibis_view_must_match_its_destinations_dialect(self):
        @il.sql_view(compute=il.Sql("bigquery"))
        def sharded() -> str:
            return "SELECT * FROM `p.d.events_*`"

        with pytest.raises(ConfigError, match="dialect 'bigquery'"):
            il.DAG(sharded(destinations=[RecordingWarehouse(id="duck")]))
        il.DAG(sharded(destinations=[BigQueryLike(id="bq")]))

    def test_a_query_needs_a_destination_that_runs_queries(self):
        @il.sql_view
        def constant() -> str:
            return "SELECT 1"

        with pytest.raises(ConfigError, match="destination 'memory_destination' runs no queries"):
            il.DAG(constant(destinations=[il.MemoryDestination(id="memory")]))

    def test_a_view_source_round_trips_through_specs_without_a_destination(self):
        reporting = Reporting()
        rebuilt = il.Component.from_spec(reporting.to_spec())
        assert isinstance(rebuilt, Reporting)
        assert isinstance(rebuilt.order_totals.storage, il.View)


class TestOutputHook:
    def test_a_compute_receives_what_data_returned(self):
        @il.asset(compute=EchoCompute())
        def one() -> dict[str, int]:
            return {"value": 1}

        one().materialize()

        assert EchoCompute.received == [{"value": 1}]

    def test_a_generator_is_consumed_before_the_compute_sees_it(self):
        @il.asset(compute=EchoCompute())
        def counted():
            yield {"value": 1}
            yield {"value": 2}

        counted().materialize()

        assert EchoCompute.received == [[{"value": 1}, {"value": 2}]]
