"""Tests for ``interloper.destination.base``."""

# Note: no ``from __future__ import annotations``: an annotation naming a
# component class declares a relation, and the collector needs it as a real
# class, not a lazy string.

import datetime
import importlib
from dataclasses import dataclass
from typing import Any, ClassVar

import pytest

import interloper as il
from interloper.destination import IOContext
from interloper.errors import ConfigError, DataNotFoundError
from interloper.partitioning import Partition, PartitionWindow, TimePartition, TimePartitionWindow


class FakeConnection(il.Connection):
    """Connection fixture used as a destination's relation target."""

    token: str = il.SecretField(default="")

    @il.fetch_field_provider
    def datasets(self) -> list[dict[str, str]]:
        """List the datasets the credentials can reach.

        Returns:
            One entry per dataset, as the fetch field's option payload.
        """
        return [{"id": "one", "name": "One"}]

    def not_a_provider(self) -> list[dict[str, str]]:
        """Look like a provider without being marked as one.

        Returns:
            An empty option list.
        """
        return []


class FakeDestination(il.MemoryDestination):
    """Destination fixture declaring its connection as an annotation."""

    connection: FakeConnection


class TestDefinition:
    def test_kind_and_registration(self):
        assert il.Destination.kind == "destination"
        assert il.KINDS.get("destination") is il.Destination

    def test_definition_is_the_plain_component_definition(self):
        # A destination adds nothing to what every component describes.
        assert type(FakeDestination.definition()) is il.ComponentDefinition
        assert not hasattr(il, "DestinationDefinition")

    def test_anchor_declares_no_relation(self):
        assert il.Destination.relations == {}

    def test_annotation_declares_a_relation(self):
        relation = FakeDestination.relations["connection"]
        assert (relation.kind, relation.key, relation.target) == ("connection", "fake_connection", FakeConnection)

    def test_relations_reach_the_definition(self):
        assert FakeDestination.definition().relations["connection"].target is FakeConnection

    def test_a_relation_is_not_a_config_field(self):
        assert "connection" not in FakeDestination.definition().config_schema.get("properties", {})


class TestFetchProviderValidation:
    """``FetchField(provider=...)`` resolves through the declared relations."""

    def test_provider_on_a_declared_relation_is_accepted(self):
        class Valid(il.MemoryDestination):
            connection: FakeConnection
            dataset: str = il.FetchField(provider="connection.datasets", value_key="id")

        fetch = Valid.definition().config_schema["properties"]["dataset"]["x-fetch"]
        assert fetch["provider"] == "connection.datasets"

    def test_provider_on_an_undeclared_relation_is_rejected(self):
        class Undeclared(il.MemoryDestination):
            connection: FakeConnection
            dataset: str = il.FetchField(provider="other.datasets")

        with pytest.raises(TypeError, match="not declared"):
            Undeclared.definition()

    def test_provider_naming_an_unmarked_method_is_rejected(self):
        class Unmarked(il.MemoryDestination):
            connection: FakeConnection
            dataset: str = il.FetchField(provider="connection.not_a_provider")

        with pytest.raises(TypeError, match="not a @fetch_field_provider"):
            Unmarked.definition()


# -- Partition dispatch ----------------------------------------------------------


class RecordingPartitions(il.Destination):
    """Destination capturing every partition-hook call."""

    calls: ClassVar[list[tuple[str, Any, Any]]] = []

    def model_post_init(self, context: Any) -> None:
        super().model_post_init(context)
        object.__setattr__(self, "calls", [])  # noqa: PLC2801 - bypasses pydantic's __setattr__

    def write_partition(self, context: IOContext, partition: Partition | None, data: Any) -> None:
        self.calls.append(("write", partition.key if partition else None, data))

    def read_partition(self, context: IOContext, partition: Partition | None) -> Any:
        self.calls.append(("read", partition.key if partition else None, None))
        return {"partition": partition.key if partition else None}

    def partition_row_counts(self, context: IOContext) -> dict[str, int]:
        return {}


@il.asset(partitioning=il.TimePartitionConfig(column="date"))
def partitioned_asset(context: il.ExecutionContext) -> list:
    return []


@il.asset
def plain_asset() -> list:
    return []


def io_context(asset: il.Asset, window=None) -> IOContext:
    return IOContext(asset=asset, window=PartitionWindow.of(window))


class TestWriteDispatch:
    """The three-way write dispatch with window splitting."""

    def test_unpartitioned_write_is_one_call(self):
        destination = RecordingPartitions(id="d")
        destination.write(io_context(plain_asset()), [{"a": 1}])
        assert destination.calls == [("write", None, [{"a": 1}])]

    def test_partition_write_passes_data_unsplit(self):
        destination = RecordingPartitions(id="d")
        rows = [{"date": "2024-01-01"}, {"date": "2024-01-02"}]
        destination.write(io_context(partitioned_asset(), TimePartition(datetime.date(2024, 1, 1))), rows)
        assert destination.calls == [("write", "2024-01-01", rows)]

    def test_window_write_splits_per_partition(self):
        destination = RecordingPartitions(id="d")
        rows = [
            {"date": "2024-01-01", "v": 1},
            {"date": "2024-01-02", "v": 2},
            {"date": "2024-01-02", "v": 3},
        ]
        window = TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2))
        destination.write(io_context(partitioned_asset(), window), rows)
        by_partition = {partition: data for kind, partition, data in destination.calls}
        assert by_partition["2024-01-01"] == [{"date": "2024-01-01", "v": 1}]
        assert by_partition["2024-01-02"] == [{"date": "2024-01-02", "v": 2}, {"date": "2024-01-02", "v": 3}]

    def test_monthly_window_slices_rows_by_period(self):
        # Rows carry daily dates; each monthly partition's slice is its whole
        # month, which id equality on the period start would miss entirely.
        @il.asset(partitioning=il.TimePartitionConfig(column="date", granularity=il.TimeGranularity.MONTH))
        def monthly(context: il.ExecutionContext) -> list:
            return []

        destination = RecordingPartitions(id="d")
        rows = [
            {"date": "2024-01-15", "v": 1},
            {"date": "2024-02-10", "v": 2},
            {"date": "2024-02-20", "v": 3},
        ]
        window = TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 2, 1), il.TimeGranularity.MONTH)
        destination.write(io_context(monthly(), window), rows)
        by_partition = {partition: data for kind, partition, data in destination.calls}
        assert by_partition["2024-01"] == [{"date": "2024-01-15", "v": 1}]
        assert by_partition["2024-02"] == [{"date": "2024-02-10", "v": 2}, {"date": "2024-02-20", "v": 3}]

    def test_window_write_splits_another_table_type_in_its_own_type(self, columnar):
        destination = RecordingPartitions(id="d")
        table = columnar({"date": ["2024-01-01", "2024-01-02"], "v": [1, 2]})
        window = TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2))
        destination.write(io_context(partitioned_asset(), window), table)
        assert [data for _, _, data in destination.calls] == [
            columnar({"date": ["2024-01-01"], "v": [1]}),
            columnar({"date": ["2024-01-02"], "v": [2]}),
        ]

    def test_window_write_refuses_unsplittable_data(self):
        from interloper.errors import RepresentationError

        destination = RecordingPartitions(id="d")
        window = TimePartitionWindow(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2))
        with pytest.raises(RepresentationError, match="object"):
            destination.write(io_context(partitioned_asset(), window), object())
        assert destination.calls == []


class TestReadDispatch:
    """The three-way read dispatch."""

    def test_unpartitioned_read(self):
        assert RecordingPartitions(id="d").read(io_context(plain_asset())) == {"partition": None}

    def test_partition_read(self):
        partition = TimePartition(datetime.date(2024, 1, 2))
        result = RecordingPartitions(id="d").read(io_context(partitioned_asset(), partition))
        assert result == {"partition": "2024-01-02"}

    def test_window_read_returns_one_table_in_window_order(self):
        il.MemoryDestination.clear()
        destination = il.MemoryDestination()
        asset = partitioned_asset()
        for day in (7, 8, 9):
            partition = TimePartition(datetime.date(2026, 9, day))
            destination.write(IOContext(asset=asset, window=partition.window), [{"date": f"2026-09-0{day}"}])
        window = TimePartitionWindow(datetime.date(2026, 9, 7), datetime.date(2026, 9, 9))

        assert destination.read(IOContext(asset=asset, window=window)) == [
            {"date": "2026-09-07"},
            {"date": "2026-09-08"},
            {"date": "2026-09-09"},
        ]

    def test_a_window_of_non_tabular_data_reads_as_one_value_per_partition(self):
        @dataclass(frozen=True)
        class Box:
            key: str

        class Opaque(il.Destination):
            def write_partition(self, context, partition, data):
                return None

            def read_partition(self, context, partition):
                return Box(partition.key)

            def partition_row_counts(self, context):
                return {}

        window = TimePartitionWindow(datetime.date(2026, 9, 7), datetime.date(2026, 9, 8))
        result = Opaque().read(IOContext(asset=partitioned_asset(), window=window))

        assert result == [Box("2026-09-07"), Box("2026-09-08")]


class PartitionReadingMemory(il.MemoryDestination):
    """Memory destination recording the partitions it reads, in order."""

    partitions_read: ClassVar[list[str | None]] = []

    def model_post_init(self, context: Any) -> None:
        super().model_post_init(context)
        object.__setattr__(self, "partitions_read", [])  # noqa: PLC2801 - bypasses pydantic's __setattr__

    def read_partition(self, context: IOContext, partition: Partition | None) -> Any:
        self.partitions_read.append(partition.key if partition else None)
        return super().read_partition(context, partition)


class TestScan:
    """``scan`` yields the data a context covers when pulled; by default the read, whole."""

    def test_the_default_scan_yields_the_read_whole(self):
        destination = il.MemoryDestination()
        context = io_context(plain_asset())
        destination.write(context, [{"a": 1}, {"a": 2}])
        assert list(destination.scan(context, ["a"], 1)) == [destination.read(context)]

    def test_the_default_scan_reads_only_when_pulled(self):
        @il.asset
        def never_written() -> list:
            return []

        batches = il.MemoryDestination().scan(io_context(never_written()), None, None)
        with pytest.raises(DataNotFoundError):
            next(batches)


class TestHead:
    """``head`` reads the first rows through ``read`` unless a backend stops early."""

    def test_keeps_the_first_rows(self):
        il.MemoryDestination.clear()
        destination = il.MemoryDestination()
        context = io_context(plain_asset())
        destination.write(context, [{"v": 1}, {"v": 2}, {"v": 3}])

        assert destination.head(context, 2) == [{"v": 1}, {"v": 2}]
        assert destination.head(context, 10) == [{"v": 1}, {"v": 2}, {"v": 3}]

    def test_keeps_the_destinations_own_representation(self, columnar):
        il.MemoryDestination.clear()
        destination = il.MemoryDestination()
        context = io_context(plain_asset())
        destination.write(context, columnar({"v": [1, 2, 3]}))

        assert destination.head(context, 2) == columnar({"v": [1, 2]})

    def test_reads_the_window_the_context_covers(self):
        il.MemoryDestination.clear()
        destination = il.MemoryDestination()
        asset = partitioned_asset()
        for day in (7, 8):
            partition = TimePartition(datetime.date(2026, 9, day))
            destination.write(IOContext(asset=asset, window=partition.window), [{"date": f"2026-09-0{day}"}] * 2)
        window = TimePartitionWindow(datetime.date(2026, 9, 7), datetime.date(2026, 9, 8))

        assert destination.head(IOContext(asset=asset, window=window), 3) == [
            {"date": "2026-09-07"},
            {"date": "2026-09-07"},
            {"date": "2026-09-08"},
        ]

    def test_data_never_written_is_not_found(self):
        il.MemoryDestination.clear()
        with pytest.raises(DataNotFoundError):
            il.MemoryDestination().head(io_context(plain_asset()), 5)

    def test_a_partitioned_asset_reads_its_partitions_newest_first_up_to_the_limit(self):
        il.MemoryDestination.clear()
        destination = PartitionReadingMemory()
        asset = partitioned_asset()
        for day in (7, 9, 8):
            partition = TimePartition(datetime.date(2026, 9, day))
            rows = [{"date": f"2026-09-0{day}", "n": n} for n in range(2)]
            destination.write(IOContext(asset=asset, window=partition.window), rows)

        head = destination.head(IOContext(asset=asset), 3)

        assert head == [
            {"date": "2026-09-09", "n": 0},
            {"date": "2026-09-09", "n": 1},
            {"date": "2026-09-08", "n": 0},
        ]
        assert destination.partitions_read == ["2026-09-09", "2026-09-08"]

    def test_a_partitioned_asset_keeps_the_destinations_own_representation(self, columnar):
        il.MemoryDestination.clear()
        destination = il.MemoryDestination()
        asset = partitioned_asset()
        for day in (7, 8):
            partition = TimePartition(datetime.date(2026, 9, day))
            destination.write(IOContext(asset=asset, window=partition.window), columnar({"v": [day]}))

        assert destination.head(IOContext(asset=asset), 5) == columnar({"v": [8, 7]})

    def test_a_partitioned_asset_with_no_partition_written_is_not_found(self):
        il.MemoryDestination.clear()
        with pytest.raises(DataNotFoundError, match="No partition of asset 'partitioned_asset' has been written"):
            il.MemoryDestination().head(IOContext(asset=partitioned_asset()), 5)


class TestHookContract:
    """The three partition hooks are the contract, enforced at instantiation."""

    def test_a_destination_without_the_hooks_cannot_be_instantiated(self):
        class Bare(il.Destination):
            pass

        with pytest.raises(TypeError, match=r"abstract.*(partition_row_counts|read_partition|write_partition)"):
            Bare(id="b")  # ty: ignore[abstract-class-instantiation]

    def test_the_three_hooks_are_the_whole_contract(self):
        class Minimal(il.Destination):
            def write_partition(self, context: IOContext, partition: Partition | None, data: Any) -> None:
                pass

            def read_partition(self, context: IOContext, partition: Partition | None) -> Any:
                return []

            def partition_row_counts(self, context: IOContext) -> dict[str, int]:
                return {}

        assert Minimal(id="m").read(io_context(plain_asset())) == []


class TestViewHooks:
    """``reference`` and ``create_view`` refuse unless a destination implements them."""

    def test_reference_refuses_by_default(self):
        with pytest.raises(ConfigError, match="cannot reference"):
            RecordingPartitions(id="r").reference(plain_asset())

    def test_create_view_refuses_by_default(self):
        with pytest.raises(ConfigError, match="does not support views"):
            RecordingPartitions(id="r").create_view(plain_asset(), "SELECT 1")


def test_partition_filter_has_one_home():
    """``PartitionFilter`` lives in ``interloper.partitioning`` only; ``Compilable`` is internal."""
    package = importlib.import_module("interloper.destination")

    assert not hasattr(package, "PartitionFilter")
    assert not hasattr(package, "Compilable")
