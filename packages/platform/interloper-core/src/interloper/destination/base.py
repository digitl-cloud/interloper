"""Destination: the IO component for reading and writing asset data."""

from __future__ import annotations

from abc import abstractmethod
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any, ClassVar

from interloper.component import Component
from interloper.destination.context import IOContext
from interloper.errors import ConfigError, DataNotFoundError, RepresentationError
from interloper.partitioning.base import Partition
from interloper.representation import TableData
from interloper.utils.data import is_empty

if TYPE_CHECKING:
    from interloper.asset.base import Asset


class Destination(Component):
    """A component that reads and writes asset data, one partition at a time.

    A destination stores data per **partition**, ``None`` standing for the
    whole of an unpartitioned asset. The contract is three hooks:
    `write_partition` and `read_partition` for a single
    partition, and `partition_row_counts` for the coverage view.
    `write` and `read` own the rest, splitting a window write into
    one call per partition and joining a window read into one table, so a
    destination is partition-correct by construction, and `head` reads the
    first rows through `read` unless the backend can stop early. A
    backend that does not store per partition (a database that clears each
    partition and inserts a window in one batch) overrides `write` or
    `read` instead. Two more hooks, `reference` and `create_view`, serve
    views; a destination that holds no views leaves them refusing.

    The hooks may be plain sync methods (the common case: most warehouse and
    file clients are sync) or ``async def`` for native async I/O. The engine
    is async-native: it awaits async implementations directly and offloads
    sync ones to a worker thread, so a destination never blocks the event
    loop either way. An annotation naming a component class declares a
    relation, which the destination resolves by name:

    ```py
    class JSONDestination(Destination):
        connection: BucketConnection

        def write_partition(self, context: IOContext, partition: Partition | None, data: Any) -> None:
            self.connection.put(self._path(context, partition), json.dumps(data, default=str))

        def read_partition(self, context: IOContext, partition: Partition | None) -> Any:
            return json.loads(self.connection.get(self._path(context, partition)))
    ```
    """

    tags: ClassVar[list[str]] = []

    @abstractmethod
    def write_partition(self, context: IOContext, partition: Partition | None, data: Any) -> None:
        """Store *data* for one partition.

        Args:
            context: IO context carrying the target asset and the effective schema.
            partition: The partition being stored, or ``None`` for the
                unpartitioned whole.
            data: The partition's slice of the data to store.
        """

    @abstractmethod
    def read_partition(self, context: IOContext, partition: Partition | None) -> Any:
        """Load one partition.

        Args:
            context: IO context carrying the target asset and the effective schema.
            partition: The partition to load, or ``None`` for the unpartitioned
                whole.
        """

    def write(self, context: IOContext, data: Any) -> None:
        """Write data, one partition at a time.

        A window is split into one `write_partition` call per partition,
        each receiving its slice of the data; a single partition or the
        unpartitioned whole is one call receiving the data as is. Empty data
        writes nothing.

        Args:
            context: IO context carrying the target asset, the window,
                and the effective schema.
            data: The data to write, in its native representation.
        """
        if is_empty(data):
            return
        for partition, chunk in context.slices(data):
            self.write_partition(context, partition, chunk)

    def read(self, context: IOContext) -> Any:
        """Read the data the context covers, a window of tables as one table.

        Every partition in ``context.partitions`` is read through `read_partition`; several are
        joined through the data's representation, so a window comes back as one table in whatever
        type the destination holds natively. Data no representation recognises (objects a file
        destination pickled) cannot be joined, and comes back as one value per partition.

        Args:
            context: IO context carrying the target asset, the window and the effective schema.

        Returns:
            One table, whatever the window; a list of the partitions' values, in window order, for
            a window of non-tabular data.
        """
        parts = [self.read_partition(context, partition) for partition in context.partitions]
        if len(parts) == 1:
            return parts[0]
        try:
            table = TableData.from_data(parts[0])
        except RepresentationError:
            return parts
        return table.concat(parts[1:])

    def scan(self, context: IOContext, columns: list[str] | None, limit: int | None) -> Iterator[Any]:
        """Yield the data the context covers in batches, read when they are pulled.

        For a compute that reads its upstreams when its plan runs. The default
        yields what `read` returns, whole: every destination can be scanned. A
        destination that streams overrides it to read only the columns and rows
        asked for, a batch at a time. Each batch is a table in a registered
        representation whose columns carry their declared fields' values (a
        struct, a list, a timestamp), never an encoding such as JSON text.

        Args:
            context: IO context carrying the target asset, the window and the effective schema.
            columns: The columns the consumer reads; ``None`` for all. A scan may
                yield more, never fewer.
            limit: The most rows the consumer reads from the start; ``None`` for all.
                A scan may yield more.

        Yields:
            The data, one table per batch. Nothing stored raises `DataNotFoundError`
            when the first batch is pulled, as `read` does.
        """
        yield self.read(context)

    def head(self, context: IOContext, limit: int) -> Any:
        """Read at most *limit* rows of the data the context covers.

        A window, or an unpartitioned asset, is read through `read` and its
        first rows kept. A partitioned asset read without a window has no
        whole to read here, since this destination stores it per partition:
        the partitions `partition_row_counts` lists are read newest first,
        through `read_partition`, until *limit* rows are gathered. A backend
        that can stop early (a ``LIMIT``, a paged listing) overrides this.

        Args:
            context: IO context carrying the target asset, the window and the effective schema.
            limit: The most rows to return.

        Returns:
            The first *limit* rows, in the representation `read` returns them in.

        Raises:
            DataNotFoundError: If no partition of a partitioned asset was
                written; `read` raises it for the rest.
        """
        partitioning = context.asset.partitioning
        if context.window is not None or partitioning is None:
            table = TableData.from_data(self.read(context))
            return table.representation.from_rows(table.rows[:limit])
        tables: list[TableData] = []
        rows: list[dict[str, Any]] = []
        for key in sorted(self.partition_row_counts(context), reverse=True):
            if len(rows) >= limit:
                break
            tables.append(TableData.from_data(self.read_partition(context, partitioning.partition(key))))
            rows.extend(tables[-1].rows)
        if not tables:
            raise DataNotFoundError(f"No partition of asset '{context.asset.key}' has been written")
        return tables[0].representation.from_rows(rows[:limit])

    @abstractmethod
    def partition_row_counts(self, context: IOContext) -> dict[str, int]:
        """Return row counts grouped by the asset's partition column.

        The partition column is read from ``context.asset.partitioning.column``.
        Each key in the returned dict is the string representation of a partition
        value; each value is the number of rows in that partition.

        Args:
            context: Destination context (uses ``asset.table``, ``asset.dataset``,
                and ``asset.partitioning``).

        Returns:
            Mapping from partition value (as string) to row count.
        """

    # -- Views -----------------------------------------------------------------

    def reference(self, asset: Asset) -> Any:
        """This destination's handle on an asset's data, for a view to build on.

        What a reference is depends on the destination: a SQL warehouse hands
        out a table reference, and a destination that holds no views refuses,
        as this default does.

        Args:
            asset: The asset a view wants to build on.

        Raises:
            ConfigError: Always; this destination holds no views.
        """
        raise ConfigError(f"Destination '{self.key}' cannot reference asset '{asset.qualified_key}': it holds no views")

    def create_view(self, asset: Asset, definition: Any) -> None:
        """Materialize a view's definition under the asset's table.

        Args:
            asset: The view being materialized; its ``table`` and ``dataset``
                name the view.
            definition: Whatever the view's ``data()`` returned, in this
                destination's own terms.

        Raises:
            ConfigError: Always; this destination holds no views.
        """
        raise ConfigError(f"Destination '{self.key}' does not support views")

    def write_query(self, context: IOContext, query: Any) -> None:
        """Replace the rows the context covers with a query's result, run where the data lives.

        Args:
            context: IO context carrying the target asset, the window and the declared schema.
            query: Whatever a query compute's ``data()`` returned, in this
                destination's own terms.

        Raises:
            ConfigError: Always; this destination runs no queries.
        """
        raise ConfigError(f"Destination '{self.key}' cannot store a query's result")
