"""Tests for the shared session policy (``interloper_db.store.base``)."""

from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace
from uuid import uuid4

import interloper as il
import pytest
from cryptography.fernet import Fernet
from interloper.errors import ConfigError
from sqlalchemy import Engine, event
from sqlmodel import Session, select

from interloper_db import NotFoundError
from interloper_db.models import Component
from interloper_db.settings import EncryptionSettings
from interloper_db.store import Store
from interloper_db.store import base as base_module

_ORG = uuid4()


@pytest.fixture
def store(component_db: Engine) -> Store:
    """A store over the in-memory database.

    Returns:
        A store with an empty catalog, reading and writing the fixture database.
    """
    return Store(catalog=il.Catalog(components={}))


def _count(engine: Engine) -> int:
    """Count the component rows visible to a fresh session.

    Args:
        engine: The engine to read through.

    Returns:
        The number of committed component rows.
    """
    with Session(engine) as session:
        return len(session.exec(select(Component)).all())


def _make(store: Store, key: str) -> Component:
    """Create a plaintext connection component.

    Args:
        store: The store to create through.
        key: The component key.

    Returns:
        The created row.
    """
    return store.components.create(org_id=_ORG, kind="connection", key=key, config={}, encrypted=False)


class TestTransaction:
    """Atomicity is asserted through rollback, not through durability.

    The fixture database is in-memory SQLite behind a ``StaticPool``, so every
    session shares one connection and an uncommitted write is already visible
    to the next reader. What a transaction guarantees here is that a failed
    block leaves nothing behind.
    """

    def test_call_outside_a_transaction_commits_on_its_own(self, store: Store, component_db: Engine):
        _make(store, "a")
        assert _count(component_db) == 1

    def test_completed_block_commits_every_call(self, store: Store, component_db: Engine):
        with store.transaction():
            _make(store, "a")
            _make(store, "b")
        assert _count(component_db) == 2

    def test_error_rolls_back_the_whole_block(self, store: Store, component_db: Engine):
        with pytest.raises(RuntimeError), store.transaction():  # noqa: PT012 - the block is the transaction under test
            _make(store, "a")
            _make(store, "b")
            raise RuntimeError("boom")
        assert _count(component_db) == 0

    def test_reads_see_writes_made_earlier_in_the_block(self, store: Store):
        with store.transaction():
            created = _make(store, "a")
            assert store.components.get(created.id).key == "a"

    def test_nested_block_joins_the_outer_one(self, store: Store, component_db: Engine):
        # An inner block must not commit: the outermost one owns the outcome.
        with pytest.raises(RuntimeError), store.transaction():  # noqa: PT012 - the block is the transaction under test
            _make(store, "a")
            with store.transaction():
                _make(store, "b")
            raise RuntimeError("boom")
        assert _count(component_db) == 0


class TestSharedSession:
    """Store calls in the block share one transaction, each still committing its own writes."""

    def test_reads_share_one_transaction(self, store: Store, component_db: Engine):
        created = _make(store, "a")
        begun: list[object] = []
        event.listen(component_db, "begin", begun.append)

        with store.shared_session():
            store.components.get(created.id)
            store.components.get(created.id)

        assert len(begun) == 1

    def test_a_write_survives_a_later_call_failing(self, store: Store, component_db: Engine):
        with store.shared_session():
            _make(store, "a")
            with pytest.raises(NotFoundError):
                store.components.get(uuid4())

        assert _count(component_db) == 1


class TestFromSettings:
    """The canonical constructor every long-lived process uses."""

    @pytest.fixture
    def settings(self, monkeypatch: pytest.MonkeyPatch, component_db: Engine):
        """Wire settings and the process engine for ``from_settings``.

        The settings carry only the sections the database package reads, so
        a read of any other one, ``auth`` among them, fails the test.

        Args:
            monkeypatch: Fixture used to swap the settings and engine lookups.
            component_db: The in-memory engine ``from_settings`` should find.

        Returns:
            A callable taking the encryption key, ``None`` turning encryption
            off, and returning the quota settings object it installed.
        """

        def install(encryption_key: str | None):
            quota = SimpleNamespace(max_sources=7)
            encryption = EncryptionSettings(enabled=encryption_key is not None, key=encryption_key or "")
            monkeypatch.setattr("interloper_db.settings.EncryptionSettings.get", classmethod(lambda cls: encryption))
            monkeypatch.setattr("interloper_db.settings.QuotaSettings.get", classmethod(lambda cls: quota))
            monkeypatch.setattr(base_module, "engine_from_settings", lambda: component_db)
            monkeypatch.setattr(il.Catalog, "from_settings", classmethod(lambda cls: il.Catalog(components={})))
            return quota

        return install

    def test_a_configured_key_attaches_the_cipher(self, settings) -> None:
        settings(Fernet.generate_key().decode())

        store = Store.from_settings()

        assert store._encrypt is not None
        assert store._decrypt is not None

    def test_the_cipher_round_trips(self, settings) -> None:
        settings(Fernet.generate_key().decode())

        store = Store.from_settings()

        encrypt, decrypt = store._encrypt, store._decrypt
        assert encrypt is not None
        assert decrypt is not None
        assert decrypt(encrypt(b"secret")) == b"secret"

    def test_encryption_off_leaves_the_store_without_a_cipher(self, settings) -> None:
        settings(None)

        store = Store.from_settings()

        assert store._encrypt is None
        assert store._decrypt is None

    def test_encryption_on_without_a_key_refuses(self, settings) -> None:
        settings("")

        with pytest.raises(ConfigError, match=r"encryption\.enabled is on, which needs encryption\.key"):
            Store.from_settings()

    def test_the_quota_defaults_are_carried_through(self, settings) -> None:
        quota = settings(Fernet.generate_key().decode())

        assert Store.from_settings()._quota_defaults is quota

    def test_the_quota_defaults_are_carried_through_with_encryption_off(self, settings) -> None:
        quota = settings(None)

        assert Store.from_settings()._quota_defaults is quota

    @pytest.mark.parametrize("keyed", [True, False])
    def test_the_given_token_lifetimes_reach_the_facets_that_issue_tokens(self, settings, keyed: bool) -> None:
        settings(Fernet.generate_key().decode() if keyed else None)

        store = Store.from_settings(
            session_expiry=timedelta(days=2),
            access_token_expiry=timedelta(minutes=15),
            refresh_token_expiry=timedelta(days=7),
        )

        assert store.tokens._session_expiry == timedelta(days=2)
        assert store.tokens._access_token_expiry == timedelta(minutes=15)
        assert store.oauth._refresh_token_expiry == timedelta(days=7)

    @pytest.mark.parametrize("keyed", [True, False])
    def test_without_token_lifetimes_the_constructor_defaults_apply(self, settings, keyed: bool) -> None:
        settings(Fernet.generate_key().decode() if keyed else None)

        store = Store.from_settings()

        assert store.tokens._session_expiry == timedelta(days=30)
        assert store.tokens._access_token_expiry == timedelta(minutes=60)
        assert store.oauth._refresh_token_expiry == timedelta(days=30)

    def test_the_engine_comes_from_the_process(self, settings, component_db: Engine) -> None:
        settings(None)

        assert Store.from_settings().engine is component_db

    def test_an_explicit_catalog_wins_over_the_configured_one(self, settings) -> None:
        settings(None)
        catalog = il.Catalog(components={})

        assert Store.from_settings(catalog=catalog)._catalog is catalog

    def test_without_one_the_configured_catalog_is_used(self, settings, monkeypatch: pytest.MonkeyPatch) -> None:
        settings(None)
        configured = il.Catalog(components={})
        monkeypatch.setattr(il.Catalog, "from_settings", classmethod(lambda cls: configured))

        assert Store.from_settings()._catalog is configured


class TestEngineProperty:
    """The engine is exposed so co-located SQL runs against the same one."""

    def test_it_reports_the_stores_engine(self, store: Store, component_db: Engine) -> None:
        assert store.engine is component_db

    def test_an_explicit_engine_wins_over_the_process_one(self, component_db: Engine) -> None:
        store = Store(catalog=il.Catalog(components={}), engine=component_db)

        assert store.engine is component_db


class TestFacets:
    """Every documented facet is wired at construction."""

    FACETS = (
        "profiles",
        "organisations",
        "members",
        "invitations",
        "tokens",
        "oauth",
        "conversations",
        "components",
        "relations",
        "runs",
        "backfills",
        "events",
        "executions",
        "quotas",
        "usage",
    )

    @pytest.mark.parametrize("facet", FACETS)
    def test_the_facet_is_present(self, store: Store, facet: str) -> None:
        assert getattr(store, facet) is not None

    def test_every_facet_shares_the_stores_engine(self, store: Store, component_db: Engine) -> None:
        # Otherwise a facet would read a different database than its siblings.
        for facet in self.FACETS:
            assert getattr(store, facet)._engine is component_db
