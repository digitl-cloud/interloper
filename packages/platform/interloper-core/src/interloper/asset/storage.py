"""Storage: what a run writes an asset's output as in its destinations, or that it writes nothing."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sized
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from interloper.asset.compute import Sql
from interloper.asset.upstream import Upstream
from interloper.destination import IOContext
from interloper.destination.database import DatabaseDestination
from interloper.errors import ConfigError
from interloper.events import EventBus, EventType, Step, StepKind
from interloper.partitioning import TimePartition
from interloper.utils.concurrency import invoke
from interloper.utils.data import is_empty

if TYPE_CHECKING:
    from interloper.asset.base import Asset
    from interloper.asset.output import Output
    from interloper.dag import DAG
    from interloper.destination import Destination
    from interloper.partitioning import Partition, PartitionWindow


class Storage(ABC):
    """What a run writes an asset's output as: a table, a view, or nothing.

    An asset declares one as its ``storage`` class attribute, `Table` by
    default.
    """

    @property
    def table(self) -> str | None:
        """The table's name as written, for a table no run writes (see `External`).

        Either it or the asset's ``dataset`` may name a field of the owning
        source in braces (``"analytics_{property_id}"``), filled by
        `Source.format`.

        Returns:
            The name, or ``None`` to name the table as any asset's.
        """
        return None

    @property
    def editable(self) -> bool:
        """Whether the app rewrites the table's rows whole through the asset's destinations.

        Such an asset declares a schema, the contract every write is checked
        against, and no partitioning, since it is only ever written whole.

        Returns:
            ``False`` unless the storage says otherwise.
        """
        return False

    def check(self, asset: type[Asset]) -> None:  # noqa: B027 - an optional hook, no-op by default
        """Check what this storage needs of the asset class; nothing by default.

        Called as the asset class is created.

        Args:
            asset: The asset class declaring this storage.
        """

    async def materialize(
        self, asset: Asset, window: PartitionWindow | None, dag: DAG | None, metadata: dict[str, Any]
    ) -> Any:
        """Run the asset over its window and write what it produced: once, by default.

        Args:
            asset: The asset being materialized.
            window: The window the run covers, already narrowed.
            dag: DAG the upstream assets are looked up in.
            metadata: Run-level metadata carried onto the emitted events.

        Returns:
            What ``data()`` returned, as the output holds it.
        """
        output = await asset._produce(window, dag, metadata)
        await self.write(asset, output, window, metadata)
        return output.data

    @abstractmethod
    async def write(
        self, asset: Asset, output: Output, window: PartitionWindow | None, metadata: dict[str, Any]
    ) -> None:
        """Write a run's output to the asset's destinations.

        Args:
            asset: The asset that ran.
            output: The run's output.
            window: The window the asset consumed, ``None`` for an unpartitioned asset.
            metadata: Run-level metadata carried onto the emitted events.
        """


@dataclass(frozen=True)
class Table(Storage):
    """Store the output as a table, written to every destination.

    A table a query computes may be ``incremental``: the run builds its window
    one partition at a time, its query selecting only that partition's rows,
    and skips a partition the destination can tell is newer than every input
    it reads (each upstream at ``input_offsets`` partitions from it: ``(0, 1)``
    for a session that may cross midnight). Run metadata ``force`` rebuilds
    regardless. An unpartitioned one is rebuilt whole, skipped when no input
    changed after it. ``cluster_by`` names the clustering columns, and
    ``partition_by`` a date column a table rebuilt whole is still stored
    partitioned on, so queries filtering it read only its days.

    Attributes:
        incremental: Whether a run skips what did not change, building one partition at a time.
        input_offsets: The partitions of each upstream, from the built one, a partition reads.
        cluster_by: The table's clustering columns.
        partition_by: For an unpartitioned asset, the date column its table is partitioned on.
    """

    incremental: bool = False
    input_offsets: tuple[int, ...] = (0,)
    cluster_by: tuple[str, ...] = ()
    partition_by: str | None = None

    def check(self, asset: type[Asset]) -> None:
        """Refuse a table nothing computes, or a query's table whose columns nothing declares.

        Args:
            asset: The asset class declaring this storage.

        Raises:
            TypeError: If the asset declares no compute, or a query compute
                and no schema to create its table from.
        """
        if asset.compute is None:
            raise TypeError(f"Asset '{asset.key}' stores a table nothing computes: declare storage=il.External()")
        if isinstance(asset.compute, Sql) and asset.schema is None:
            raise TypeError(f"Asset '{asset.key}' stores a query's result but declares no schema to create its table")
        if self.incremental and not isinstance(asset.compute, Sql):
            raise TypeError(f"Asset '{asset.key}' is an incremental table, which only a query computes")

    async def materialize(
        self, asset: Asset, window: PartitionWindow | None, dag: DAG | None, metadata: dict[str, Any]
    ) -> Any:
        """Run the asset over its window; an incremental table one stale partition at a time.

        Args:
            asset: The asset being materialized.
            window: The window the run covers, already narrowed.
            dag: DAG the upstream assets are looked up in.
            metadata: Run-level metadata carried onto the emitted events.

        Returns:
            What ``data()`` returned; for an incremental table, the keys of the partitions built.

        Raises:
            ConfigError: If an incremental table's destination stores no tables.
        """
        if not self.incremental:
            return await super().materialize(asset, window, dag, metadata)
        destination = asset.default_destination
        if not isinstance(destination, DatabaseDestination):
            raise ConfigError(f"Asset '{asset.qualified_key}': destination '{destination.key}' stores no tables")
        partitions: list[Partition | None] = (
            list(window.partitions) if window is not None and asset.partitioning is not None else [None]
        )
        built: list[str] = []
        for partition in partitions:
            scope = partition.window if partition is not None else None
            run = metadata
            if partition is None and destination.stored_otherwise(asset):
                # the table is about to be replaced, so the query must not read it: build from scratch
                run = {**metadata, "force": True}
            kwargs = await asset._inputs(scope, dag, run)
            label = partition.key if partition is not None else "the table"
            if not run.get("force") and self._unchanged(asset, destination, partition, kwargs):
                _log(asset, run, scope, f"Asset '{asset.key}': {label} is newer than its inputs; skipped")
                continue
            output = await asset._call(kwargs, scope, run)
            await self.write(asset, output, scope, run)
            built.append(partition.key if partition is not None else "*")
        return built

    def _unchanged(
        self, asset: Asset, destination: DatabaseDestination, partition: Partition | None, kwargs: dict[str, Any]
    ) -> bool:
        """Whether the stored partition, or table, is newer than every input it reads.

        Unknown is changed: a destination that cannot tell modification times
        never skips, and nor does a partition not stored yet. An input that
        does not exist (the export of a day still to come) cannot make the
        partition stale; when it appears it is newer, and the next run rebuilds.

        Args:
            asset: The asset.
            destination: Its destination.
            partition: The partition about to be built, ``None`` for the whole table.
            kwargs: The keyword arguments ``data()`` will get; its upstreams carry their table references.

        Returns:
            True when the partition can be skipped.
        """
        if not destination.tracks_modification:
            return False
        built = destination.partition_modified(destination.table_parts(asset.table, asset.dataset or None), partition)
        if built is None:
            return False
        for upstream in _upstreams(kwargs):
            for offset in self.input_offsets:
                modified = destination.partition_modified(upstream.data.parts, _shift(partition, offset))
                if modified is not None and modified > built:
                    return False
        return True

    async def write(
        self, asset: Asset, output: Output, window: PartitionWindow | None, metadata: dict[str, Any]
    ) -> None:
        """Write the output to every destination, one observed step each.

        An empty output is still handed to each destination, with a warning:
        it is this run's answer, and a destination that keeps tables clears
        the run's partitions and creates the table (see
        `DatabaseDestination.write`). A query compute's output goes to
        `Destination.write_query` instead, which runs it into the table: it
        is never empty and counts no rows. Any other output is collected
        inside each write step (see `Output.collect`), so a lazy one runs
        there, once per destination as a query does, and a destination only
        ever receives data with nothing left to run.

        Args:
            asset: The asset that ran.
            output: The run's output.
            window: The window the asset consumed, ``None`` for an unpartitioned asset.
            metadata: Run-level metadata carried onto the emitted events.
        """
        destinations: list[Destination] = asset.destinations
        if not destinations:
            return
        query = isinstance(asset.compute, Sql)
        if not query and is_empty(output.data):
            EventBus.emit(
                EventType.LOG,
                metadata=asset.event_metadata(
                    metadata,
                    window,
                    level="WARNING",
                    message=f"Asset '{asset.key}' produced no data; its destinations keep no rows for this run",
                ),
            )
        context = IOContext(
            asset=asset, window=window, metadata=metadata, schema=output.schema or asset.effective_schema()
        )
        for destination in destinations:
            step = Step(
                StepKind.DEST_WRITE,
                asset.event_metadata(metadata, window, destination_key=destination.key),
                subject=f"'{asset.key}'",
            )
            with step:
                if query:
                    await invoke(destination.write_query, context, output.data)
                    step.record(rows=None)
                    continue
                data = await invoke(output.collect)
                await invoke(destination.write, context, data)
                step.record(rows=len(data) if isinstance(data, Sized) else None)


@dataclass(frozen=True)
class View(Storage):
    """Store the output, a query, as a view in the asset's one destination.

    A run, for whatever partition, builds the same query and recreates the
    view, cheaply and idempotently, so the view matches the wiring as of its
    last run.
    """

    def check(self, asset: type[Asset]) -> None:
        """Refuse a view whose compute is not a query.

        Args:
            asset: The asset class declaring this storage.

        Raises:
            TypeError: If the asset's compute is not a `Sql`.
        """
        if not isinstance(asset.compute, Sql):
            raise TypeError(
                f"Asset '{asset.key}' is stored as a view but its compute is not a query: declare compute=il.Sql()"
            )

    async def write(
        self, asset: Asset, output: Output, window: PartitionWindow | None, metadata: dict[str, Any]
    ) -> None:
        """Create or replace the view in the asset's one destination, as an observed write.

        Args:
            asset: The asset that ran.
            output: The run's output, its data the query.
            window: The run's window; a view is unpartitioned, so ``None``.
            metadata: Run-level metadata carried onto the emitted events.
        """
        destination = asset.default_destination
        step = Step(
            StepKind.DEST_WRITE,
            asset.event_metadata(metadata, window, destination_key=destination.key),
            subject=f"view '{asset.key}'",
        )
        with step:
            await invoke(destination.create_view, asset, output.data)


@dataclass(frozen=True)
class External(Storage):
    """A table no run writes: one that exists already, or whose rows people decide.

    Downstream assets read it like any other asset, and views build on it
    like any other table. Its asset declares no compute.

    Attributes:
        table: The table's name as written, ``None`` naming it as any asset's table.
        editable: Whether the app rewrites the table's rows whole.
    """

    table: str | None = None
    editable: bool = False

    def check(self, asset: type[Asset]) -> None:
        """Refuse an editable table without a schema or with a partitioning.

        Args:
            asset: The asset class declaring this storage.

        Raises:
            TypeError: If the table is editable and the asset declares no
                schema, or declares a partitioning.
        """
        if not self.editable:
            return
        if asset.schema is None:
            raise TypeError(f"Editable reference '{asset.key}' declares no schema: its rows are checked against one")
        if asset.partitioning is not None:
            raise TypeError(f"Editable reference '{asset.key}' declares a partitioning: it is only ever written whole")

    async def write(
        self, asset: Asset, output: Output, window: PartitionWindow | None, metadata: dict[str, Any]
    ) -> None:
        """Do nothing: no run writes the table.

        Args:
            asset: The asset that ran.
            output: The run's output, empty.
            window: The run's window.
            metadata: Run-level metadata.
        """


def _upstreams(kwargs: dict[str, Any]) -> list[Upstream]:
    """Every upstream among ``data()``'s keyword arguments, many-valued relations flattened.

    Args:
        kwargs: The keyword arguments ``data()`` gets.

    Returns:
        The upstreams that carry a reference.
    """
    values = [item for value in kwargs.values() for item in (value if isinstance(value, list) else [value])]
    return [item for item in values if isinstance(item, Upstream) and item.data is not None]


def _shift(partition: Partition | None, offset: int) -> Partition | None:
    """The time partition *offset* periods from *partition*; other kinds are not shifted.

    Args:
        partition: The partition, or ``None``.
        offset: Periods to move, negative for earlier.

    Returns:
        The shifted partition.
    """
    if offset == 0 or not isinstance(partition, TimePartition):
        return partition
    return TimePartition(partition.granularity.advance(partition.value, offset), partition.granularity)


def _log(asset: Asset, metadata: dict[str, Any], window: PartitionWindow | None, message: str) -> None:
    """Emit an informational log event for the asset.

    Args:
        asset: The asset the message is about.
        metadata: Run-level metadata carried onto the event.
        window: The window the message concerns.
        message: The message.
    """
    EventBus.emit(EventType.LOG, metadata=asset.event_metadata(metadata, window, level="INFO", message=message))
