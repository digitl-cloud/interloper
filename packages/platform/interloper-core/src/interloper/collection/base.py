"""Collection: the components of an organisation, held by id.

`Catalog` holds component definitions by key; a `Collection` holds component
instances by id. A collection answers ``get`` with what it holds, which a
caller may find as a `ComponentRef` when the instance is not built yet, and
builds only on ``load``.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping

from interloper.component.base import Component
from interloper.component.ref import ComponentRef
from interloper.component.relation import ComponentIdentity
from interloper.errors import ConfigError


class Collection:
    """Component instances by id, optionally layered over an inner collection.

    Each component given is held with what it owns and what owns it (adding
    none of that owner's other children), the first seen under an id winning.
    An id held here shadows the same id in the inner collection, which
    answers for every id this one does not hold.
    """

    def __init__(self, *components: Component, collection: Collection | None = None) -> None:
        """Hold *components*, and whatever they own or are owned by.

        Args:
            *components: The components to hold.
            collection: The inner collection answering for ids not held here.
        """
        self._held: dict[str, Component] = {}
        self._inner = collection
        self._assets_by_identity: dict[ComponentIdentity, list[tuple[int, Component | ComponentRef]]] | None = None
        for component in components:
            self._hold(component)
            for child in component.owned:
                self._hold(child)
            if component.parent is not None:
                self._hold(component.parent)

    def _hold(self, component: Component) -> None:
        """Hold one component unless its id is already held.

        Args:
            component: The component to hold.
        """
        self._held.setdefault(component.id, component)

    def get(self, component_id: str) -> Component | ComponentRef | None:
        """Look one component up without building it.

        Args:
            component_id: The component's id.

        Returns:
            The held component, else the inner collection's answer, else ``None``.
        """
        held = self._held.get(component_id)
        if held is not None:
            return held
        return self._inner.get(component_id) if self._inner is not None else None

    def __iter__(self) -> Iterator[Component | ComponentRef]:
        """Iterate the members.

        Yields:
            The held components, then the inner collection's members whose id is not held.
        """
        yield from self._held.values()
        if self._inner is not None:
            for member in self._inner:
                if member.id not in self._held:
                    yield member

    def load(self, *component_ids: str) -> list[Component]:
        """Build components by id.

        Args:
            *component_ids: The ids to load.

        Returns:
            The components, in argument order; the ones not held here come
            from the inner collection in one call.

        Raises:
            ConfigError: If an id is held by neither this collection nor the inner one.
        """
        inner_ids = [component_id for component_id in component_ids if component_id not in self._held]
        loaded: dict[str, Component] = {}
        if inner_ids:
            if self._inner is None:
                raise ConfigError(f"no component with id {', '.join(inner_ids)} in this collection")
            loaded = {component.id: component for component in self._inner.load(*inner_ids)}
        return [
            self._held[component_id] if component_id in self._held else loaded[component_id]
            for component_id in component_ids
        ]

    def bound_ids(self, component_id: str, relation: str) -> list[str]:
        """The ids bound to one relation of one member, building nothing.

        Args:
            component_id: The member's id.
            relation: The relation name.

        Returns:
            The member's `Component.bound_ids` when held here, else the inner
            collection's answer; empty when no collection holds it.
        """
        held = self._held.get(component_id)
        if held is not None:
            return held.bound_ids(relation)
        return self._inner.bound_ids(component_id, relation) if self._inner is not None else []

    def assets_by_identity(self) -> Mapping[ComponentIdentity, list[tuple[int, Component | ComponentRef]]]:
        """The asset members grouped by identity, each with its position, the pool `Relation.matches` reads.

        Many members share one identity (every instance of a source owns an
        asset of the same key), so a rule deciding by identity decides once
        per group; the positions put what it keeps from several groups back
        in iteration order. Grouped on the first call, building nothing, and
        kept for the collection's lifetime.

        Returns:
            Each identity mapped to its asset members, each paired with its
            position in the iteration; identities in the order the iteration
            first yields them and members in iteration order.
        """
        if self._assets_by_identity is None:
            grouped: dict[ComponentIdentity, list[tuple[int, Component | ComponentRef]]] = {}
            for position, member in enumerate(self):
                if member.kind == "asset":
                    grouped.setdefault(member.identity, []).append((position, member))
            self._assets_by_identity = grouped
        return self._assets_by_identity
