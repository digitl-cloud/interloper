"""The asset decorators: an Asset subclass from a decorated function, computed and stored as each says."""

from __future__ import annotations

from typing import Any

from interloper.asset.base import Asset
from interloper.asset.compute import Sql
from interloper.asset.storage import External, Table, View
from interloper.component.decorator import Decorator


class AssetDecorator(Decorator[Asset]):
    """Create an Asset subclass from a decorated function.

    The decorated function may be sync or ``async``. Sync functions are offloaded to
    a worker thread at materialization time; ``async`` functions are awaited
    natively on the event loop:

    ```py
    @asset
    def users(**kwargs):
        return fetch_users()

    @asset
    async def events(**kwargs):
        return await fetch_events()

    @asset(tags=["Report"], schema=UsersStats, relations={"destinations": [BigQueryDestination]})
    def users_stats(config: MyConfig, connection: MyConn) -> Any:
        return fetch_stats()
    ```

    Every parameter of the decorated function declares a relation, inferred from its
    annotation; ``relations`` is for the declarations an annotation cannot express,
    such as a cross-source or many-valued upstream. It maps a ``data()`` parameter
    name to a `Relation`, a component class (the shorthand for a relation on it), or
    a list of component classes narrowing the relation `Asset` declares under that
    name; explicit declarations win over the inferred ones.

    Every other keyword is definition metadata or behaviour: the public ClassVars and
    field defaults `Asset` declares (``key``, ``name``, ``icon``, ``tags``,
    ``schema``, ``partitioning``, ``dataset``, ``normalizer``,
    ``materialization_strategy``, ``compute``, ``storage``, ...). An unknown name
    is a ``TypeError`` at decoration. The result is an Asset subclass with the
    function as its ``data()``.

    The presets are named compute first, then storage, ``asset`` standing for
    the default table. ``sql_view`` is this decorator computing by query and
    storing a view: the function returns SQL text in the destination's
    dialect, or anything the destination compiles, and each upstream parameter
    receives the destination's reference to that upstream in ``data``.
    ``compute=il.Sql("bigquery")`` pins raw SQL to one warehouse dialect:

    ```py
    @il.sql_view(relations={"orders": il.Relation("asset", "shop.orders", many=True)})
    def order_totals(orders: list[il.Upstream]) -> str:
        return " UNION ALL ".join(f"SELECT date, total FROM {upstream.data.name}" for upstream in orders)
    ```

    ``sql_asset`` runs the same query into a table created from the declared
    ``schema``, which it therefore needs.
    """


asset = AssetDecorator(Asset)
sql_asset = AssetDecorator(Asset, compute=Sql(), storage=Table())
sql_view = AssetDecorator(Asset, compute=Sql(), storage=View())


def reference(*, table: str | None = None, editable: bool = False, **overrides: Any) -> Decorator[Asset]:
    """Create an Asset subclass from a decorated function: an asset over a table no run computes.

    Like ``il.asset``, but the function has nothing to compute: its name is
    the asset key and its docstring the description, and its body stays
    empty, since a reference is never run. The table and the dataset may
    name a field of the owning source in braces, filled per instance.

    ```py
    @il.source
    class Export(il.Source):
        property_id: str = il.InputField(discriminator=True)

        @il.reference(table="events_*", dataset="analytics_{property_id}", schema=Events)
        def events(self) -> None:
            \"\"\"The property's raw export, read and never written.\"\"\"
    ```

    Without a ``table``, the reference refers to its own table, named as any
    asset's is. ``editable=True`` lets the app rewrite its rows whole
    through the asset's destinations; downstream assets read them like any
    upstream. An editable reference declares a ``schema`` and no
    ``partitioning``:

    ```py
    @il.reference(editable=True, schema=Buckets)
    def buckets(self) -> None:
        \"\"\"The buckets campaigns are sorted into.\"\"\"
    ```

    Args:
        table: The physical table name, used as written, wildcard and all;
            ``None`` names it as any asset's table.
        editable: Whether the app may rewrite the table whole; defaults
            to ``False``.
        **overrides: Definition metadata and behaviour as for `asset`
            (``schema``, ``tags``, ``dataset``, ``partitioning``, ...).

    Returns:
        A decorator turning the function into an Asset subclass nothing
        computes, stored as an `External` table.
    """
    return AssetDecorator(Asset, compute=None, storage=External(table, editable), **overrides)
