"""Ibis: a query authored as an Ibis expression over its upstreams' declared schemas."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import ibis
from interloper.asset import Output, Sql, Upstream
from interloper.destination import TableReference
from interloper.errors import ConfigError

from interloper_sql.query.types import IBIS_DIALECTS, ibis_schema

if TYPE_CHECKING:
    from interloper.asset import Asset
    from interloper.dag import DAG
    from interloper.partitioning import PartitionWindow


class IbisDefinition:
    """A query definition that compiles an Ibis expression for a dialect."""

    def __init__(self, expression: ibis.Table) -> None:
        """Wrap an expression.

        Args:
            expression: The query as an Ibis table expression.
        """
        self.expression = expression

    def compile(self, dialect: str) -> str:
        """Render the expression as SQL for a warehouse dialect.

        Args:
            dialect: The destination's dialect name.

        Returns:
            The SQL text.

        Raises:
            ConfigError: If the dialect has no Ibis counterpart.
        """
        if dialect not in IBIS_DIALECTS:
            raise ConfigError(f"No Ibis dialect for '{dialect}'")
        return str(ibis.to_sql(self.expression, dialect=IBIS_DIALECTS[dialect]))


@dataclass(frozen=True)
class Ibis(Sql):
    """Compute as an Ibis expression: ``data()`` receives Ibis tables and returns an Ibis expression.

    Each upstream's ``data`` is an ``ibis.Table`` named after the table the
    destination references and typed from the upstream's declared schema,
    so the expression is checked as it is built. The result must carry the
    asset's declared columns with their declared types; the destination then
    compiles it for its own dialect.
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
        """Refer to every upstream bound to one relation, each as a typed Ibis table.

        Args:
            reader: The asset whose ``data()`` receives the upstreams.
            name: The ``data()`` parameter the upstreams are for.
            targets: The bound upstream assets.
            dag: The DAG the upstreams are looked up in, ``None`` when the run
                was given none.
            window: The run's window.
            metadata: Run-level metadata carried onto the emitted events.

        Returns:
            One `Upstream` per upstream the destination can refer to, its
            ``data`` an ``ibis.Table``, in binding order.
        """
        referred = await super().upstreams(reader, name, targets, dag, window, metadata)
        return [self._typed(upstream) for upstream in referred]

    def output(self, asset: Asset, result: Any) -> Output:
        """Check the expression against the declared schema and wrap it.

        Args:
            asset: The asset that ran.
            result: The value ``data()`` returned.

        Returns:
            The output, its data the compilable definition.

        Raises:
            ConfigError: If the result is not an Ibis table, the asset
                declares no schema, or the expression's columns differ from
                the declared ones.
        """
        if not isinstance(result, ibis.Table):
            raise ConfigError(f"Asset '{asset.qualified_key}' returned {type(result).__name__}, not an Ibis table")
        if asset.schema is None:
            raise ConfigError(f"Asset '{asset.qualified_key}' declares no schema")
        declared = {name: str(dtype) for name, dtype in ibis_schema(asset.schema).items()}
        produced = {name: str(dtype) for name, dtype in result.schema().items()}
        if declared != produced:
            missing = sorted(set(declared) - set(produced))
            extra = sorted(set(produced) - set(declared))
            retyped = sorted(name for name in declared.keys() & produced.keys() if declared[name] != produced[name])
            raise ConfigError(
                f"Asset '{asset.qualified_key}' declares columns its expression does not produce: "
                f"missing {missing}, extra {extra}, retyped {retyped}"
            )
        return Output(IbisDefinition(result))

    def _typed(self, upstream: Upstream) -> Upstream:
        """Turn the upstream's table reference into a typed Ibis table.

        Args:
            upstream: The upstream, its ``data`` the destination's reference to it.

        Returns:
            The upstream, its ``data`` an ``ibis.Table``.

        Raises:
            ConfigError: If the upstream declares no schema, or its reference is not a table.
        """
        reference = upstream.data
        if not isinstance(reference, TableReference):
            raise ConfigError(f"Upstream '{upstream.asset.qualified_key}' is not a table: {reference!r}")
        if reference.schema is None:
            raise ConfigError(f"Upstream '{upstream.asset.qualified_key}' declares no schema to type its table")
        *outer, table = reference.parts
        location = {}
        if outer:
            location["database"] = outer[-1]
        if len(outer) > 1:
            location["catalog"] = outer[-2]
        return Upstream(asset=upstream.asset, data=ibis.table(ibis_schema(reference.schema), name=table, **location))


def union(upstreams: Sequence[Upstream], *columns: str, **stamps: Callable[[Upstream], Any]) -> ibis.Table:
    """The UNION ALL of every upstream's table, optionally stamping a column per upstream.

    Each table is projected to *columns*, or to every declared column, before
    the union, so the branches line up by name: a bare ``SELECT *`` unions by
    position, and two accounts' tables created at different times need not
    share a column order.

    Args:
        upstreams: The readable upstreams of a many-valued relation, each carrying an ``ibis.Table``.
        *columns: The columns to keep from every table, in this order; every declared column by default.
        **stamps: Column name to a function of the upstream giving that
            upstream's constant value, such as the account it came from.

    Returns:
        One table over every upstream.

    Raises:
        ConfigError: If no upstream is left; a view over nothing has no columns.
    """
    if not upstreams:
        raise ConfigError("no readable upstream: a view needs at least one")
    names = list(columns or upstreams[0].data.columns)
    tables = []
    for upstream in upstreams:
        # a projection keeping every column in order compiles to SELECT *, which unions by
        # position; selecting in reverse forces the column list, and the outer select restores it
        table = upstream.data.select(*reversed(names))
        values = {}
        for name, stamp in stamps.items():
            stamped = stamp(upstream)
            is_integer = isinstance(stamped, int) and not isinstance(stamped, bool)
            values[name] = ibis.literal(stamped, type="int64") if is_integer else ibis.literal(stamped)
        tables.append(table.mutate(**values))
    return ibis.union(*tables, distinct=False).select(*names, *stamps)


def latest(rows: ibis.Table, key: str, *order: ibis.Expr) -> ibis.Table:
    """One row per *key*, the first in *order*: the dimension pattern over candidate rows.

    A row whose key is NULL is dropped: it identifies nothing, joins nothing,
    and every such row would otherwise collapse into one NULL-keyed row.

    Args:
        rows: Candidate rows, several per key.
        key: The column one row is kept per value of.
        *order: The sort that puts the row to keep first, such as a source
            tier then the latest date.

    Returns:
        The kept rows, without the ranking column.
    """
    rows = rows.filter(rows[key].notnull())
    ranked = rows.mutate(rank=ibis.row_number().over(group_by=key, order_by=list(order)))
    return ranked.filter(ranked["rank"] == 0).drop("rank")
