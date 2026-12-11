"""Storage: what a run writes an asset's output as in its destinations, or that it writes nothing."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sized
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from interloper.asset.compute import Sql
from interloper.destination import IOContext
from interloper.events import EventBus, EventType, Step, StepKind
from interloper.utils.concurrency import invoke
from interloper.utils.data import is_empty

if TYPE_CHECKING:
    from interloper.asset.base import Asset
    from interloper.asset.output import Output
    from interloper.destination import Destination
    from interloper.partitioning import PartitionWindow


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
    """Store the output as a table, written to every destination."""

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
        context = IOContext(asset=asset, window=window, metadata=metadata, schema=output.schema or asset.schema)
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
