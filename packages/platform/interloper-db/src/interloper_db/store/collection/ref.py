"""ComponentRef: a stored component named without being built."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING, Any

import interloper as il
from sqlmodel import col

from interloper_db.models import Component
from interloper_db.store.components.base import ComponentStatus

if TYPE_CHECKING:
    from interloper_db.store.collection.base import Collection


@dataclass(frozen=True, slots=True, repr=False)
class ComponentRef(il.ComponentRef):
    """What the platform knows of a stored component before building it.

    Beside what core's ref carries, it holds what a listing reads off the
    row without its payload. Every one belongs to the `Collection` that read
    it. Its ids are the rows' UUIDs as canonical text (``str(UUID)``), one
    spelling per component.

    Attributes:
        status: What the key tells (`ComponentStatus.of_key`): ``OK``,
            ``DISABLED`` or ``MISSING``. Never ``UNREADABLE``, which only a
            payload read can tell.
        name: The component's name, ``None`` when it has none.
        start: The first day its partitions are owed: its own ``start``,
            else its source's; ``None`` when neither sets one.
    """

    status: ComponentStatus
    name: str | None
    start: date | None

    @staticmethod
    def columns(component: type[Component], parent: type[Component]) -> tuple[Any, ...]:
        """The columns a ref is read from, which `from_rows` takes in this order.

        Args:
            component: The component table, or an alias of it, read.
            parent: An alias of the component table, outer-joined as the
                component's parent.

        Returns:
            The id, kind, parent id, enabled flag, owning source's key, key,
            name, and the component's and its source's ``start``.
        """
        return (
            col(component.id),
            col(component.kind),
            col(component.parent_id),
            col(component.config)["enabled"].as_boolean().is_not(False),
            col(parent.key),
            col(component.key),
            col(component.name),
            col(component.config)["start"].as_string(),
            col(parent.config)["start"].as_string(),
        )

    @classmethod
    def from_rows(cls, rows: Iterable[Sequence[Any]], collection: Collection) -> list[ComponentRef]:
        """Name the rows read through `columns`, reading no payload.

        The status is the catalog's answer for the qualified key, resolved
        once per identity however many rows instantiate it.

        Args:
            rows: The rows, each holding the values `columns` reads, in its order.
            collection: The collection the refs belong to, whose catalog the
                keys resolve against.

        Returns:
            One ref per row, in the rows' order.
        """
        statuses: dict[il.ComponentIdentity, ComponentStatus] = {}
        refs = []
        for row_id, kind, parent_id, enabled, source_key, key, name, own_start, source_start in rows:
            identity = il.ComponentIdentity(source_key, key)
            if identity not in statuses:
                statuses[identity] = ComponentStatus.of_key(str(identity), collection.catalog)
            start = own_start or source_start
            refs.append(
                cls(
                    id=str(row_id),
                    kind=kind,
                    key=key,
                    source_key=source_key,
                    parent_id=str(parent_id) if parent_id is not None else None,
                    enabled=enabled,
                    collection=collection,
                    status=statuses[identity],
                    name=name,
                    start=date.fromisoformat(start) if start else None,
                )
            )
        return refs
