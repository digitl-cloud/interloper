"""Tests for ``interloper_db.store.collection.ref``: a stored component named from its row, and its wire shape."""

from __future__ import annotations

import datetime as dt
from typing import Any
from uuid import uuid4

import interloper as il
import pytest
from cryptography.fernet import InvalidToken
from pydantic import BaseModel, TypeAdapter, ValidationError
from pydantic.json_schema import JsonSchemaMode
from sqlalchemy import Engine, event
from sqlmodel import Session

from interloper_db.models import Component
from interloper_db.store import ComponentRef, Store
from interloper_db.store.components import ComponentStatus

_ORG = uuid4()
_WIRE_FIELDS = ["id", "kind", "key", "source_key", "parent_id", "name"]


class DemoSource(il.Source):
    """A source of one asset, which the tests' catalog exposes."""

    @il.asset
    def a(self) -> list[dict]:
        return []


class HiddenSource(il.Source):
    """A source the installed code declares and the tests' catalog does not expose."""

    @il.asset
    def b(self) -> list[dict]:
        return []


class SealedConnection(il.Connection):
    """A connection whose payload is stored encrypted."""

    api_key: str = il.SecretField()


class Held(BaseModel):
    """A result holding a ref, as an API or tool result does."""

    component: ComponentRef


@pytest.fixture
def store(component_db: Engine) -> Store:
    """A store whose catalog exposes the demo source alone.

    Returns:
        A store reading and writing the fixture database.
    """
    return Store(catalog=il.Catalog.from_assets([DemoSource]))


@pytest.fixture
def installed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Hold the installed code to both sources, of which the tests' catalog exposes one."""
    code = il.Catalog.from_assets([DemoSource, HiddenSource])
    monkeypatch.setattr(il.Catalog, "discover", classmethod(lambda cls: code))


@pytest.fixture
def source(store: Store) -> Component:
    """A stored demo source with its asset, which reads its start from the source.

    Returns:
        The source row, as the store hands it out.
    """
    return store.components.create(_ORG, kind="source", key="demo_source", config={"start": "2026-01-01"})


@pytest.fixture
def asset(store: Store, source: Component) -> Component:
    """The demo source's asset, read as the store hands a row out, its owner loaded with it.

    Returns:
        The asset row.
    """
    (child,) = source.children
    return store.components.get(child.id)


class TestFromRows:
    """A row read through ``columns`` reads as its ref, its status what its key tells."""

    def test_a_row_reads_as_its_ref(self, store: Store):
        collection = store.collection(_ORG)
        row_id, source_id = uuid4(), uuid4()

        (ref,) = ComponentRef.from_rows(
            [(row_id, "asset", source_id, True, "demo_source", "a", "Daily rows", None, "2026-01-01")], collection
        )

        assert (ref.id, ref.parent_id, ref.qualified_key) == (str(row_id), str(source_id), "demo_source.a")
        assert (ref.kind, ref.enabled, ref.status) == ("asset", True, ComponentStatus.OK)
        assert (ref.name, ref.start) == ("Daily rows", dt.date(2026, 1, 1))
        assert ref.collection is collection

    def test_status_is_what_the_key_tells(self, store: Store, component_db: Engine, installed: None):
        live = Component(org_id=_ORG, kind="source", key="demo_source")
        rows = [
            live,
            Component(org_id=_ORG, kind="asset", key="a", parent=live),
            Component(org_id=_ORG, kind="asset", key="renamed_away", parent=live),
            Component(org_id=_ORG, kind="source", key="hidden_source"),
            Component(org_id=_ORG, kind="source", key="gone_source"),
        ]
        with Session(component_db) as session:
            session.add_all(rows)
            session.commit()

        statuses = {ref.qualified_key: ref.status for ref in store.collection(_ORG).refs()}

        assert statuses == {
            "demo_source": ComponentStatus.OK,
            "demo_source.a": ComponentStatus.OK,
            "demo_source.renamed_away": ComponentStatus.MISSING,
            "hidden_source": ComponentStatus.DISABLED,
            "gone_source": ComponentStatus.MISSING,
        }

    def test_enabled_and_start_read_as_the_row_reads_them(self, store: Store, component_db: Engine):
        live = Component(org_id=_ORG, kind="source", key="demo_source", config={"start": "2026-01-01"})
        twin = Component(org_id=_ORG, kind="source", key="demo_source", config={"enabled": False})
        rows = [
            live,
            twin,
            Component(org_id=_ORG, kind="asset", key="a", parent=live, config={"enabled": True}),
            Component(org_id=_ORG, kind="asset", key="a", parent=twin, config={"enabled": None}),
            Component(org_id=_ORG, kind="asset", key="renamed_away", parent=live, config={"start": "2026-03-01"}),
        ]
        with Session(component_db, expire_on_commit=False) as session:
            session.add_all(rows)
            session.commit()

        read = {ref.id: (ref.enabled, ref.start) for ref in store.collection(_ORG).refs()}

        assert (
            [read[str(row.id)] for row in rows]
            == [(row.enabled, row.start) for row in rows]
            == [
                (True, dt.date(2026, 1, 1)),
                (False, None),
                (True, dt.date(2026, 1, 1)),
                (True, None),
                (True, dt.date(2026, 3, 1)),
            ]
        )

    def test_the_catalog_resolves_each_definition_once(
        self, store: Store, component_db: Engine, monkeypatch: pytest.MonkeyPatch
    ):
        with Session(component_db) as session:
            for _ in range(3):
                source = Component(org_id=_ORG, kind="source", key="demo_source")
                session.add_all([source, Component(org_id=_ORG, kind="asset", key="a", parent=source)])
            session.commit()
        resolved: list[str] = []
        lookup = il.Catalog.get

        def _get(catalog: il.Catalog, key: str) -> Any:
            resolved.append(key)
            return lookup(catalog, key)

        monkeypatch.setattr(il.Catalog, "get", _get)

        refs = store.collection(_ORG).refs()

        assert len(refs) == 6
        assert sorted(resolved) == ["demo_source", "demo_source.a"]

    def test_a_ref_never_reads_a_payload(self, component_db: Engine):
        catalog = il.Catalog.from_assets([SealedConnection])
        written = Store(catalog=catalog, encrypt=lambda payload: payload[::-1], decrypt=lambda payload: payload[::-1])
        row = written.components.create(_ORG, kind="connection", key="sealed_connection", config={"api_key": "s3cret"})
        assert row.encrypted
        decrypted: list[bytes] = []

        def rotated_key(payload: bytes) -> bytes:
            decrypted.append(payload)
            raise InvalidToken

        rotated = Store(catalog=catalog, encrypt=lambda payload: payload[::-1], decrypt=rotated_key)

        refs = rotated.collection(_ORG).refs()

        assert [(ref.id, ref.status) for ref in refs] == [(str(row.id), ComponentStatus.OK)]
        assert decrypted == []


class TestWire:
    """A ref crosses a seam as its six wire fields, and is read from a collection, never parsed."""

    def test_a_ref_serializes_as_its_wire_fields(self, store: Store, source: Component, asset: Component):
        (asset_ref,) = store.collection(_ORG).refs([str(asset.id)])

        wire = TypeAdapter(ComponentRef).dump_python(asset_ref, mode="json")

        assert wire == {
            "id": str(asset.id),
            "kind": "asset",
            "key": asset.key,
            "source_key": source.key,
            "parent_id": str(source.id),
            "name": None,
        }
        assert list(wire) == _WIRE_FIELDS

    @pytest.mark.parametrize("mode", ["validation", "serialization"])
    def test_a_ref_is_one_named_schema_in_both_modes(self, mode: JsonSchemaMode):
        schema = TypeAdapter(list[ComponentRef]).json_schema(mode=mode)

        assert schema["items"] == {"$ref": "#/$defs/ComponentRef"}
        assert schema["$defs"]["ComponentRef"]["required"] == _WIRE_FIELDS
        properties = schema["$defs"]["ComponentRef"]["properties"]
        nullable_text = [{"type": "string"}, {"type": "null"}]
        assert [properties[field]["anyOf"] for field in ("source_key", "parent_id", "name")] == [nullable_text] * 3

    def test_a_ref_validates_only_as_a_ref(self, store: Store, asset: Component):
        (ref,) = store.collection(_ORG).refs([str(asset.id)])
        adapter = TypeAdapter(ComponentRef)
        wire = adapter.dump_python(ref, mode="json")

        assert adapter.validate_python(ref) is ref
        with pytest.raises(ValidationError):
            adapter.validate_python(wire)
        with pytest.raises(ValidationError):
            adapter.validate_json(adapter.dump_json(ref))

    def test_null_fields_drop_when_nulls_are_excluded(self, store: Store, component_db: Engine):
        nameless = Component(org_id=_ORG, kind="source", key="demo_source")
        with Session(component_db, expire_on_commit=False) as session:
            session.add(nameless)
            session.commit()
        (source_ref,) = store.collection(_ORG).refs([str(nameless.id)])

        dumped = Held(component=source_ref).model_dump(mode="json", exclude_none=True)

        assert dumped == {"component": {"id": str(nameless.id), "kind": "source", "key": "demo_source"}}

    def test_from_row_matches_the_collections_ref(self, store: Store, source: Component, asset: Component):
        collection = store.collection(_ORG)

        for row in (source, asset):
            assert ComponentRef.from_row(row, collection) == collection.get(str(row.id))
        asset_ref = ComponentRef.from_row(asset, collection)
        assert asset_ref.status is ComponentStatus.OK
        assert asset_ref.start == dt.date(2026, 1, 1)

    def test_from_row_reads_no_statement(self, store: Store, asset: Component):
        collection = store.collection(_ORG)
        sent: list[str] = []

        def record(_connection: Any, _cursor: Any, statement: str, *_: Any) -> None:
            sent.append(statement)

        event.listen(store.engine, "before_cursor_execute", record)
        try:
            ref = ComponentRef.from_row(asset, collection)
        finally:
            event.remove(store.engine, "before_cursor_execute", record)

        assert ref.qualified_key == "demo_source.a"
        assert sent == []
