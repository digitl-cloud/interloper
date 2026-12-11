"""Compute: how an asset's ``data()`` sees its upstreams, and what its result is.

`Python` hands ``data()`` each upstream's data and shapes the result into
rows. `Sql` hands it each upstream's reference instead (a table reference on
a SQL warehouse) and keeps the result, a query, as it is: an asset computed
by a query reads no data, so it runs where its one destination is.
"""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, cast

from interloper.asset.output import Output
from interloper.asset.upstream import Upstream
from interloper.errors import ConfigError
from interloper.events import EventBus, EventType

if TYPE_CHECKING:
    from interloper.asset.base import Asset
    from interloper.dag import DAG
    from interloper.destination import Destination
    from interloper.partitioning import PartitionWindow


class Compute(ABC):
    """How an asset computes: what each upstream is to ``data()``, and what its result is.

    An asset declares one as its ``compute`` class attribute, `Python` by
    default, or ``None`` when no run computes it (see `External`).

    Attributes:
        reads_upstream_data: Whether ``data()`` receives each upstream's data
            (``True``) or the destination's reference to it (``False``).
    """

    reads_upstream_data: ClassVar[bool] = True

    @abstractmethod
    async def upstreams(
        self,
        reader: Asset,
        name: str,
        targets: list[Asset],
        dag: DAG | None,
        window: PartitionWindow | None,
        metadata: dict[str, Any],
    ) -> list[Upstream]:
        """Hand every upstream bound to one relation to ``data()``.

        Args:
            reader: The asset whose ``data()`` receives the upstreams.
            name: The ``data()`` parameter the upstreams are for.
            targets: The bound upstream assets.
            dag: The DAG the upstreams are looked up in, ``None`` when the run
                was given none.
            window: The run's window.
            metadata: Run-level metadata carried onto the emitted events.

        Returns:
            One `Upstream` per upstream handed over, in binding order.
        """

    @abstractmethod
    def output(self, asset: Asset, result: Any) -> Output:
        """Shape what ``data()`` returned into the asset's output.

        Args:
            asset: The asset that ran.
            result: The value ``data()`` returned, as returned; a generator
                arrives consumed, as a list.

        Returns:
            The output.
        """

    def check(self, asset: Asset) -> None:  # noqa: B027 - an optional hook, no-op by default
        """Check what this compute needs of the asset's wiring; nothing by default.

        Called at graph build and at the start of every run.

        Args:
            asset: The asset declaring this compute.
        """


@dataclass(frozen=True)
class Python(Compute):
    """Compute in Python: ``data()`` reads each upstream's data and returns rows."""

    async def upstreams(
        self,
        reader: Asset,
        name: str,
        targets: list[Asset],
        dag: DAG | None,
        window: PartitionWindow | None,
        metadata: dict[str, Any],
    ) -> list[Upstream]:
        """Read every upstream bound to one relation, in order, through the DAG's own nodes (see `_nodes`).

        Args:
            reader: The asset whose ``data()`` receives the upstreams.
            name: The ``data()`` parameter the upstreams are for.
            targets: The bound upstream assets.
            dag: The DAG the upstreams are looked up in, ``None`` when the run
                was given none.
            window: The run's window.
            metadata: Run-level metadata carried onto the emitted events.

        Returns:
            One `Upstream` per upstream in the DAG, in binding order.
        """
        nodes = self._nodes(reader, name, targets, dag, window, metadata)
        return [await Upstream.read(node, reader, window, metadata, parameter=name) for node in nodes]

    def _nodes(
        self,
        reader: Asset,
        name: str,
        targets: list[Asset],
        dag: DAG | None,
        window: PartitionWindow | None,
        metadata: dict[str, Any],
    ) -> list[Asset]:
        """Look up every upstream bound to one relation among the DAG's own nodes, in binding order.

        DAG membership is by id: for a mini-DAG the node is a read-only copy
        of the binding. One absent from the DAG is left out with a warning,
        since there is no run to read it for.

        Args:
            reader: The asset whose ``data()`` receives the upstreams.
            name: The ``data()`` parameter the upstreams are for.
            targets: The bound upstream assets.
            dag: The DAG the upstreams are looked up in, ``None`` when the run
                was given none (each target is then its own node).
            window: The run's window, carried onto the warning.
            metadata: Run-level metadata carried onto the warning.

        Returns:
            The upstreams' nodes in the DAG.
        """
        nodes: list[Asset] = []
        for target in targets:
            node = dag.operation_map.get(target.id) if dag is not None else target
            if node is None:
                EventBus.emit(
                    EventType.LOG,
                    metadata=reader.event_metadata(
                        metadata,
                        window,
                        level="WARNING",
                        message=(
                            f"Asset '{reader.key}' upstream '{target.qualified_key}' for parameter '{name}' "
                            "is not in the DAG; it is skipped"
                        ),
                    ),
                )
                continue
            nodes.append(cast("Asset", node))
        return nodes

    def output(self, asset: Asset, result: Any) -> Output:
        """Shape the rows ``data()`` returned (see `Output.from_result`).

        Args:
            asset: The asset that ran.
            result: The value ``data()`` returned.

        Returns:
            The output.
        """
        return Output.from_result(result, asset)


@dataclass(frozen=True)
class Sql(Compute):
    """Compute as a query: ``data()`` refers to its upstreams and returns the query over them.

    Each ``il.Upstream`` carries the destination's reference to that upstream
    in ``data``, and the result is SQL text or a definition that renders
    itself for a dialect. The asset has exactly one destination, where the
    query runs.

    Attributes:
        dialect: The dialect raw SQL is written in, which the destination must
            speak; ``None`` leaves the SQL unchecked, the author's assertion
            that it is portable.
    """

    reads_upstream_data: ClassVar[bool] = False
    dialect: str | None = None

    async def upstreams(
        self,
        reader: Asset,
        name: str,
        targets: list[Asset],
        dag: DAG | None,
        window: PartitionWindow | None,
        metadata: dict[str, Any],
    ) -> list[Upstream]:
        """Refer to every upstream bound to one relation, all at once.

        Each upstream is taken as the DAG's node when there is one, else the
        binding itself: a reference needs no run. Each answer is a metadata
        call, so they are asked concurrently, and an upstream the destination
        holds nothing for is dropped (its warning is already out), so
        ``data()`` only ever sees upstreams it can query.

        Args:
            reader: The asset whose ``data()`` receives the upstreams.
            name: The ``data()`` parameter the upstreams are for.
            targets: The bound upstream assets.
            dag: The DAG the upstreams are looked up in, ``None`` when the run
                was given none.
            window: The run's window.
            metadata: Run-level metadata carried onto the emitted events.

        Returns:
            One `Upstream` per upstream the destination can refer to, in binding order.
        """
        operations = dag.operation_map if dag is not None else {}
        nodes = [cast("Asset", operations.get(target.id, target)) for target in targets]
        referred = await asyncio.gather(
            *(Upstream.reference(node, reader, window, metadata, parameter=name) for node in nodes)
        )
        return [upstream for upstream in referred if upstream.data is not None]

    def output(self, asset: Asset, result: Any) -> Output:
        """Keep the query as it is: it is not data.

        Args:
            asset: The asset that ran.
            result: The value ``data()`` returned.

        Returns:
            The query as the output's data, without a schema.
        """
        return Output(result)

    def check(self, asset: Asset) -> None:
        """Check the asset has one destination that runs queries, in this compute's dialect when one is declared.

        A destination runs queries when it speaks a dialect, so a query asset
        over one that does not is refused here, before any run reaches it.

        Args:
            asset: The asset declaring this compute.

        Raises:
            ConfigError: If the asset does not have exactly one destination,
                that destination runs no queries, or it speaks another dialect
                than the one declared.
        """
        destinations: list[Destination] = asset.destinations
        if len(destinations) != 1:
            raise ConfigError(f"Asset '{asset.qualified_key}' needs exactly one destination, has {len(destinations)}")
        destination = destinations[0]
        declared = getattr(destination, "dialect", None)
        if declared is None:
            raise ConfigError(
                f"Asset '{asset.qualified_key}' is a query, but destination '{destination.key}' runs no queries"
            )
        if self.dialect is not None and declared != self.dialect:
            raise ConfigError(
                f"Asset '{asset.qualified_key}' is written in dialect '{self.dialect}' "
                f"but destination '{destination.key}' speaks {declared!r}"
            )
