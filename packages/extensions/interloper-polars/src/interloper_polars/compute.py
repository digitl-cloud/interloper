"""Polars: an asset computed by a lazy Polars plan over its upstreams, run when it is written.

Each upstream is handed to ``data()`` as a lazy frame over its destination's
`Destination.scan`; ``data()`` builds the plan, and each write step runs it
(see `Table.write`), reading only the columns and rows the plan needs.
polars is imported where a frame is handled (see the package docstring).
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any

from interloper.asset import Output, Python, Upstream
from interloper.destination import IOContext
from interloper.errors import ConfigError, SchemaError
from interloper.representation import TableData

if TYPE_CHECKING:
    import polars as pl
    from interloper.asset import Asset
    from interloper.dag import DAG
    from interloper.destination import Destination
    from interloper.partitioning import PartitionWindow


@dataclass(frozen=True)
class Polars(Python):
    """Compute as a lazy Polars plan: ``data()`` receives lazy frames and returns one.

    Each upstream's ``data`` is a ``pl.LazyFrame`` typed from the upstream's
    declared schema, read from its default destination when the plan runs,
    so an upstream with nothing stored fails the write that runs it. The
    result must carry the asset's declared columns with their declared
    types; it is not collected until each destination writes it.
    """

    async def upstreams(
        self,
        reader: Asset,
        name: str,
        targets: list[Asset],
        dag: DAG | None,
        window: PartitionWindow | None,
        metadata: dict[str, Any],
    ) -> list[Upstream]:
        """Hand every upstream bound to one relation, in order, as a typed lazy frame, reading nothing.

        Args:
            reader: The asset whose ``data()`` receives the upstreams.
            name: The ``data()`` parameter the upstreams are for.
            targets: The bound upstream assets.
            dag: The DAG the upstreams are looked up in, ``None`` when the run
                was given none.
            window: The run's window.
            metadata: Run-level metadata, carried onto each upstream's read.

        Returns:
            One `Upstream` per upstream in the DAG, in binding order, its ``data`` a ``pl.LazyFrame``.

        Raises:
            ConfigError: If an upstream declares no schema to type its frame, or
                has no destination to read it from.
        """
        from polars.io.plugins import register_io_source

        from interloper_polars.types import polars_schema

        handed: list[Upstream] = []
        for node in self._nodes(reader, name, targets, dag, window, metadata):
            if node.schema is None:
                raise ConfigError(f"Upstream '{node.qualified_key}' declares no schema to type its frame")
            if not node.destinations:
                raise ConfigError(f"Upstream '{node.qualified_key}' has no destination to read its frame from")
            schema = polars_schema(node.schema)
            context = IOContext.from_upstream(node, window, metadata)
            source = partial(self._batches, node.default_destination, context, schema)
            handed.append(Upstream(asset=node, data=register_io_source(source, schema=schema)))
        return handed

    def output(self, asset: Asset, result: Any) -> Output:
        """Check the plan's columns against the declared schema, without running it.

        Types must match exactly, with no widening: a count from ``pl.len()``
        is ``UInt32`` and a declared ``int`` is ``Int64``, so the plan casts it.

        Args:
            asset: The asset that ran.
            result: The value ``data()`` returned.

        Returns:
            The output, its data the frame with the declared columns in order.

        Raises:
            ConfigError: If the result is not a Polars frame, the asset declares
                no schema, or the plan's columns differ from the declared ones.
        """
        import polars as pl

        from interloper_polars.types import polars_schema

        if not isinstance(result, (pl.LazyFrame, pl.DataFrame)):
            raise ConfigError(f"Asset '{asset.qualified_key}' returned {type(result).__name__}, not a Polars frame")
        if asset.schema is None:
            raise ConfigError(f"Asset '{asset.qualified_key}' declares no schema")
        declared = dict(polars_schema(asset.schema))
        produced = dict(result.collect_schema())
        if declared != produced:
            missing = sorted(set(declared) - set(produced))
            extra = sorted(set(produced) - set(declared))
            retyped = [
                f"{name}: {produced[name]} (declared {declared[name]})"
                for name in sorted(declared.keys() & produced.keys())
                if declared[name] != produced[name]
            ]
            raise ConfigError(
                f"Asset '{asset.qualified_key}' declares columns its plan does not produce: "
                f"missing {missing}, extra {extra}, retyped {retyped}"
            )
        return Output(result.select(list(declared)), asset.schema)

    def check(self, asset: Asset) -> None:
        """Refuse a normalizer: a Polars plan reshapes its own output.

        Args:
            asset: The asset declaring this compute.

        Raises:
            ConfigError: If the asset declares a normalizer.
        """
        if asset.normalizer is not None:
            raise ConfigError(
                f"Asset '{asset.qualified_key}' declares a normalizer; a Polars asset reshapes in its plan"
            )

    def _batches(
        self,
        destination: Destination,
        context: IOContext,
        schema: pl.Schema,
        with_columns: list[str] | None,
        predicate: pl.Expr | None,
        n_rows: int | None,
        batch_size: int | None,
    ) -> Iterator[pl.DataFrame]:
        """Yield an upstream's rows as frames, as Polars asks for them: the IO source of its lazy frame.

        Polars counts *n_rows* from the start of the source, before the
        predicate, so they bound the scan and are cut before filtering.

        Args:
            destination: The upstream's default destination.
            context: The upstream's read context (see `IOContext.from_upstream`).
            schema: The upstream's declared schema, as Polars types; every frame
                yielded is cast to it.
            with_columns: The columns the plan reads; ``None`` for every declared one.
            predicate: The rows the plan keeps, ``None`` for all.
            n_rows: The most rows to read from the start of the source; ``None`` for all.
            batch_size: Polars' preferred rows per frame; the destination batches as it streams.

        Yields:
            The rows, one frame per batch the destination yields, in the declared types.
        """
        import polars as pl

        columns = with_columns if with_columns is not None else schema.names()
        types = pl.Schema({name: schema[name] for name in columns})
        remaining = n_rows
        for batch in destination.scan(context, columns, n_rows):
            frame = self._frame(batch, types)
            if remaining is not None:
                frame = frame.head(remaining)
                remaining -= frame.height
            if predicate is not None:
                frame = frame.filter(predicate)
            yield frame
            if remaining == 0:
                return

    @staticmethod
    def _frame(batch: Any, types: pl.Schema) -> pl.DataFrame:
        """Convert one scanned batch to a frame holding exactly the asked columns, in their declared types.

        An empty batch may carry no columns at all (rows), so it becomes an
        empty frame of the asked types.

        Args:
            batch: One table the scan yielded, in any registered representation.
            types: The asked columns and their declared Polars types, in order.

        Returns:
            The frame.

        Raises:
            SchemaError: If a batch holding rows lacks an asked column, or holds
                text where a nested or repeated field is declared.
        """
        import polars as pl

        frame = TableData.from_data(batch).to("polars")
        if frame.height == 0:
            return pl.DataFrame(schema=types)
        missing = [name for name in types if name not in frame.columns]
        if missing:
            raise SchemaError(f"The upstream's rows have no column {', '.join(repr(name) for name in missing)}.")
        # a String cast to a one-field Struct would put the whole JSON text in that field
        text = [
            name
            for name, dtype in types.items()
            if isinstance(dtype, (pl.Struct, pl.List)) and frame.schema[name] == pl.String
        ]
        if text:
            raise SchemaError(
                f"The upstream's column {', '.join(repr(name) for name in text)} holds text, not the nested "
                "values it declares: its destination reads them as JSON text, which a Polars asset cannot scan."
            )
        return frame.select(types.names()).cast(dict(types), strict=True)
