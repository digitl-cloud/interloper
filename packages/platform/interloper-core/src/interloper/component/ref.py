"""ComponentRef: a component named without being built."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Self

from interloper.component.relation import ComponentIdentity

if TYPE_CHECKING:
    from interloper.collection import Collection


@dataclass(frozen=True, slots=True)
class ComponentRef:
    """What a collection knows of a component before building it.

    A ref carries what relation matching and listing read (its id, kind, key,
    owner and whether it is enabled) and the collection that can build it,
    so a caller reads what it needs and loads only what it uses.

    Attributes:
        id: The component's id.
        kind: The component's kind.
        key: The component's own key.
        source_key: The key of the owning source, ``None`` when it has no owner.
        parent_id: The id of the owning component, ``None`` when it has none.
        enabled: Whether the component is enabled.
        collection: The collection that holds the component.
    """

    id: str
    kind: str
    key: str
    source_key: str | None
    parent_id: str | None
    enabled: bool
    collection: Collection = field(compare=False, repr=False)

    @property
    def identity(self) -> ComponentIdentity:
        """What the component is for relation matching: its owner's key and its own."""
        return ComponentIdentity(self.source_key, self.key)

    @property
    def qualified_key(self) -> str:
        """The component's key, qualified by its owner's key when it has an owner."""
        return str(self.identity)

    def __repr__(self) -> str:
        """Name the ref by its qualified key and the start of its id.

        Returns:
            E.g. ``ComponentRef(shop.orders#1a2b3c4d)``.
        """
        return f"ComponentRef({self.qualified_key}#{self.id[:8]})"

    def __copy__(self) -> Self:
        """Return the ref itself: it is immutable.

        Returns:
            This ref.
        """
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> Self:
        """Return the ref itself, so copying a component never copies its collection.

        Args:
            memo: The copy memo, unused.

        Returns:
            This ref.
        """
        return self
