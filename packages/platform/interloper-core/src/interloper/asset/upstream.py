"""What ``data()`` receives for each upstream: the upstream asset and what its destination holds."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from interloper.destination.context import IOContext
from interloper.errors import AssetError, DataNotFoundError, format_exception
from interloper.events import EventBus, EventType, Step, StepKind
from interloper.representation import TableData
from interloper.telemetry import attributes as telemetry_attributes
from interloper.utils.concurrency import invoke

if TYPE_CHECKING:
    from interloper.asset.base import Asset
    from interloper.partitioning import PartitionWindow


@dataclass(frozen=True)
class Upstream:
    """One upstream asset as handed to ``data()``, with what its destination holds for the run.

    Attributes:
        asset: The upstream asset the data was read from; its ``source``,
            ``identity`` and ``id`` tell the upstreams apart.
        data: The data read from the upstream's destination for the run's
            partition, in whatever representation that destination holds
            natively (rows from a file destination, a DataFrame from
            BigQuery). ``None`` when the upstream has nothing materialized
            where the destination looks (no table or object for that
            partition at all); a ``LOG`` warning names the upstream. An existing
            but empty partition is not this case: it arrives as whatever the
            destination returns for an empty read (an empty list or frame),
            not ``None``. For an asset computed by a query (see `Sql`), the
            destination's reference to the upstream (a `TableReference` on a
            SQL warehouse) rather than data: a query reads nothing.
    """

    asset: Asset
    data: Any

    @property
    def rows(self) -> list[dict[str, Any]]:
        """The data as rows, whatever representation the destination handed back.

        The one line a consumer needs to be indifferent to where its upstream
        is stored: a DataFrame and a list of rows both come out as
        ``list[dict]``, and an upstream with nothing materialized comes out empty.

        Returns:
            One mapping per row; ``[]`` when `data` is ``None``.
        """
        if self.data is None:
            return []
        return TableData.from_data(self.data).rows

    @classmethod
    async def read(
        cls,
        upstream: Asset,
        reader: Asset,
        window: PartitionWindow | None,
        metadata: dict[str, Any],
        *,
        parameter: str,
    ) -> Upstream:
        """Read an upstream's data from its default destination for the window it consumes.

        Nothing materialized where the destination looks, or no destination to
        look in, is not a failure: the upstream is handed over with
        ``data=None`` and a warning event, and the reader decides what that
        means. Any other failure fails the reader.

        Args:
            upstream: The asset whose data is read.
            reader: The asset reading it, whose identity the events carry.
            window: The window the reader consumes. A partitioned upstream is read for it as is,
                since the DAG only joins partitionings that accept the same windows (a snapshot
                reads its upstream snapshot's observation); an unpartitioned one is read whole.
            metadata: Run-level metadata carried onto the emitted events.
            parameter: The reader's ``data()`` parameter the upstream is bound
                to, which the missing-data warning names.

        Returns:
            The upstream with its data.

        Raises:
            AssetError: If the read fails for any reason other than missing data.
        """
        if not upstream.destinations:
            return cls._missing(
                upstream, reader, window, metadata, message=cls._no_data(upstream, reader, window, parameter)
            )
        destination = upstream.default_destination
        window = window if upstream.partitioning is not None else None
        context = IOContext(asset=upstream, window=window, metadata=metadata, schema=upstream.schema)
        step = Step(
            StepKind.DEST_READ,
            reader.event_metadata(metadata, window, destination_key=destination.key),
            subject=f"'{upstream.key}'",
            attributes={telemetry_attributes.UPSTREAM_KEY: upstream.key},
        )
        data: Any = None
        try:
            with step:
                data = await invoke(destination.read, context)
        except DataNotFoundError:
            return cls._missing(
                upstream, reader, window, metadata, message=cls._no_data(upstream, reader, window, parameter)
            )
        except Exception as error:
            raise AssetError(
                f"Failed to load data from upstream asset '{upstream.key}': {format_exception(error)}"
            ) from error
        return cls(asset=upstream, data=data)

    @classmethod
    async def reference(
        cls,
        upstream: Asset,
        reader: Asset,
        window: PartitionWindow | None,
        metadata: dict[str, Any],
        *,
        parameter: str,
    ) -> Upstream:
        """Refer to an upstream's table instead of reading it, for an asset computed by a query.

        The reference comes from the reader's own destination, which is where
        the reader's definition will query it. An upstream that destination
        holds nothing for (no table yet, no destination, none it reaches) is
        handed over with ``data=None`` and a warning saying why, which the
        reader then leaves out.

        Args:
            upstream: The asset referred to.
            reader: The asset referring to it; its default destination makes the reference.
            window: The reader's window, which the warning names.
            metadata: Run-level metadata carried onto the emitted events.
            parameter: The reader's ``data()`` parameter the upstream is bound
                to, which the warning names.

        Returns:
            The upstream with the destination's reference as its data.
        """
        try:
            data = await invoke(reader.default_destination.reference, upstream)
        except DataNotFoundError as error:
            message = (
                f"Asset '{reader.key}' left out upstream '{upstream.qualified_key}' "
                f"for parameter '{parameter}': {format_exception(error)}"
            )
            return cls._missing(upstream, reader, window, metadata, message=message)
        return cls(asset=upstream, data=data)

    @staticmethod
    def _no_data(upstream: Asset, reader: Asset, window: PartitionWindow | None, parameter: str) -> str:
        """Word the warning of a read that found nothing.

        Args:
            upstream: The upstream with nothing to give.
            reader: The asset reading it.
            window: The reader's window.
            parameter: The reader's ``data()`` parameter the upstream is bound to.

        Returns:
            The warning's message.
        """
        return (
            f"Asset '{reader.key}' found no data in upstream '{upstream.qualified_key}' "
            f"for parameter '{parameter}' at {window}; it is passed with data=None"
        )

    @classmethod
    def _missing(
        cls,
        upstream: Asset,
        reader: Asset,
        window: PartitionWindow | None,
        metadata: dict[str, Any],
        *,
        message: str,
    ) -> Upstream:
        """Hand over an upstream the reader can get nothing from, and say so.

        Args:
            upstream: The upstream with nothing to give.
            reader: The asset it is handed to, whose identity the event carries.
            window: The reader's window, carried onto the event.
            metadata: Run-level metadata carried onto the emitted event.
            message: The warning, naming the upstream and why it gives nothing.

        Returns:
            The upstream with ``data=None``.
        """
        EventBus.emit(EventType.LOG, metadata=reader.event_metadata(metadata, window, level="WARNING", message=message))
        return cls(asset=upstream, data=None)
