"""Tests for ``interloper_db.store.collection.ref``: a stored component named from its row, reading no payload."""

from __future__ import annotations

import datetime as dt
from typing import Any
from uuid import uuid4

import interloper as il
import pytest
from cryptography.fernet import InvalidToken
from sqlalchemy import Engine
from sqlmodel import Session

from interloper_db.models import Component
from interloper_db.store import ComponentRef, Store
from interloper_db.store.components import ComponentStatus

_ORG = uuid4()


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
