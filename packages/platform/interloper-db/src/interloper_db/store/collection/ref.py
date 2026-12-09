"""ComponentRef: a stored component named without being built, and its wire shape."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING, Any

import interloper as il
from pydantic import GetCoreSchemaHandler, GetJsonSchemaHandler
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import CoreSchema, core_schema
from sqlmodel import col

from interloper_db.models import Component
from interloper_db.store.collection.status import ComponentStatus

if TYPE_CHECKING:
    from interloper_db.store.collection.base import Collection

_WIRE_FIELDS = ("id", "kind", "key", "source_key", "parent_id", "name")
_NULLABLE_WIRE_FIELDS = frozenset({"source_key", "parent_id", "name"})


@dataclass(frozen=True, slots=True, repr=False)
class ComponentRef(il.ComponentRef):
    """What the platform knows of a stored component before building it.

    Beside what core's ref carries, it holds what a listing reads off the
    row without its payload. Every one belongs to the `Collection` that read
    it. Its ids are the rows' UUIDs as canonical text (``str(UUID)``), one
    spelling per component.

    A pydantic field typed with it serializes it as its wire fields, ``id``,
    ``kind``, ``key``, ``source_key``, ``parent_id`` and ``name``, every one
    present, under one schema named ``ComponentRef``; its status, enabled
    flag, start and collection never cross. Such a field validates nothing
    but a ref, kept as is: a ref is read from a collection, never parsed, and
    its wire fields alone could not rebuild one, so a dict or JSON where a
    ref is declared is an error.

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

    @classmethod
    def from_row(cls, row: Component, collection: Collection) -> ComponentRef:
        """Name a loaded row as its collection names it.

        The owner's key and start are read off the row's loaded ``parent``,
        so a row as the store hands it out (``get``, ``list``, ``create`` and
        ``update`` load the parent with it) reads no statement.

        Args:
            row: The component row, its parent loaded when it has one.
            collection: The collection the ref belongs to, whose catalog the
                row's key resolves against.

        Returns:
            The ref, equal to the one the collection reads for the row's id.
        """
        return cls(
            id=str(row.id),
            kind=row.kind,
            key=row.key,
            source_key=row.identity.source_key,
            parent_id=str(row.parent_id) if row.parent_id is not None else None,
            enabled=row.enabled,
            collection=collection,
            status=ComponentStatus.of_key(row.qualified_key, collection.catalog),
            name=row.name,
            start=row.start,
        )

    @classmethod
    def __get_pydantic_core_schema__(cls, source: Any, handler: GetCoreSchemaHandler) -> CoreSchema:
        """Accept a ref alone, and serialize it as its wire fields.

        Args:
            source: The annotated type, this class.
            handler: Pydantic's schema generator, unused: nothing of the
                dataclass's own schema is kept.

        Returns:
            An instance check named ``ComponentRef``, serializing through the
            wire schema so a dump's options (``exclude_none``) reach its fields.
        """
        return core_schema.is_instance_schema(
            cls,
            serialization=core_schema.plain_serializer_function_ser_schema(
                cls._wire_fields, return_schema=cls._wire_schema()
            ),
            ref=cls.__name__,
        )

    @classmethod
    def __get_pydantic_json_schema__(cls, schema: CoreSchema, handler: GetJsonSchemaHandler) -> JsonSchemaValue:
        """Describe a ref as its wire fields, the same in validation and serialization.

        Args:
            schema: The instance check `__get_pydantic_core_schema__` returned,
                which has no JSON schema of its own.
            handler: Pydantic's JSON schema generator, in the mode it runs in.

        Returns:
            The wire schema, titled ``ComponentRef`` and described by the
            class's summary.
        """
        json_schema = handler(cls._wire_schema())
        json_schema["title"] = cls.__name__
        json_schema["description"] = (cls.__doc__ or "").partition("\n")[0]
        return json_schema

    @classmethod
    def _wire_schema(cls) -> core_schema.TypedDictSchema:
        """The wire fields' schema, each required, the optional ones nullable.

        Returns:
            A typed dict schema of the wire fields, in their order.
        """
        text = core_schema.typed_dict_field(core_schema.str_schema())
        nullable_text = core_schema.typed_dict_field(core_schema.nullable_schema(core_schema.str_schema()))
        return core_schema.typed_dict_schema(
            {name: nullable_text if name in _NULLABLE_WIRE_FIELDS else text for name in _WIRE_FIELDS}
        )

    def _wire_fields(self) -> dict[str, str | None]:
        """The ref's wire fields, in the wire schema's order.

        Returns:
            The wire fields by name, the empty ones ``None``.
        """
        return {name: getattr(self, name) for name in _WIRE_FIELDS}
