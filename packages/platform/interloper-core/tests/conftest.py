"""Shared test fixtures."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

import pytest

import interloper as il
from interloper.representation import REPRESENTATIONS, Representation, RowsRepresentation
from interloper.schema import Schema


@dataclass
class Columnar:
    """A table held column by column, the table type core's tests give a representation of their own."""

    data: dict[str, list[Any]] = field(default_factory=dict)


class ColumnarRepresentation(Representation):
    """The representation of `Columnar` tables: each operation goes through rows."""

    key = "columnar"
    _rows = RowsRepresentation()

    def matches(self, data: Any) -> bool:
        return isinstance(data, Columnar)

    def to_rows(self, data: Columnar) -> list[dict[str, Any]]:
        return [dict(zip(data.data, values, strict=True)) for values in zip(*data.data.values(), strict=True)]

    def from_rows(self, rows: list[dict[str, Any]]) -> Columnar:
        return Columnar({name: [row.get(name) for row in rows] for name in self._rows.columns(rows)})

    def columns(self, data: Columnar) -> list[str]:
        return list(data.data)

    def filter_eq(self, data: Columnar, column: str, value: Any) -> Columnar:
        return self.from_rows(self._rows.filter_eq(self.to_rows(data), column, value))

    def filter_range(self, data: Columnar, column: str, start: Any, end: Any) -> Columnar:
        return self.from_rows(self._rows.filter_range(self.to_rows(data), column, start, end))

    def reconcile(self, data: Columnar, schema: type[Schema], *, strict: bool = False) -> Columnar:
        return self.from_rows(self._rows.reconcile(self.to_rows(data), schema, strict=strict))

    def infer(self, data: Columnar) -> type[Schema]:
        return self._rows.infer(self.to_rows(data))


@pytest.fixture
def columnar(monkeypatch: pytest.MonkeyPatch) -> type[Columnar]:
    """Register the columnar representation for one test.

    Core ships one representation, rows; this one stands in for every table
    type an installed package registers (a pandas DataFrame, say), so the
    machinery that handles them is tested without any of them installed.

    Args:
        monkeypatch: Removes the registration once the test finishes.

    Returns:
        The table type the representation recognises.
    """
    monkeypatch.setitem(REPRESENTATIONS._entries, ColumnarRepresentation.key, ColumnarRepresentation())
    return Columnar


class LazyCollection(il.Collection):
    """A collection answering refs, as one over a database does: `load` is the only build, and it is recorded."""

    def __init__(self, *components: il.Component) -> None:
        """Hold *components* as `il.Collection` does, with no load recorded yet.

        Args:
            *components: The components to hold, answered as refs until loaded.
        """
        super().__init__(*components)
        self.loads: list[tuple[str, ...]] = []

    def _ref(self, component: il.Component) -> il.ComponentRef:
        """The ref this collection answers for one held component.

        Args:
            component: The held component.

        Returns:
            A ref carrying the component's ids, kind and key, made by this collection.
        """
        return il.ComponentRef(
            id=component.id,
            kind=component.kind,
            key=component.key,
            source_key=component.identity.source_key,
            parent_id=component.parent_id,
            enabled=getattr(component, "enabled", True),
            collection=self,
        )

    def get(self, component_id: str) -> il.Component | il.ComponentRef | None:
        """Look one component up as a ref, building nothing.

        Args:
            component_id: The component's id.

        Returns:
            A ref to the held component, ``None`` when none is held under the id.
        """
        held = self._held.get(component_id)
        return self._ref(held) if held is not None else None

    def __iter__(self) -> Iterator[il.Component | il.ComponentRef]:
        """Iterate a ref per held component.

        Yields:
            A ref for each held component.
        """
        for component in list(self._held.values()):
            yield self._ref(component)

    def load(self, *component_ids: str) -> list[il.Component]:
        """Record the load, then return the held components.

        Args:
            *component_ids: The ids to load.

        Returns:
            The held components, in argument order.
        """
        self.loads.append(component_ids)
        return [self._held[component_id] for component_id in component_ids]
