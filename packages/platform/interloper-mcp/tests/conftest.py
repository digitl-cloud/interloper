"""Shared fixtures: a seeded in-memory database behind a real Store.

SQLite stands in for Postgres as in the interloper-db tests; the tables
created are exactly those the toolkit and the token verifier touch.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any
from uuid import uuid4

import interloper as il
import pytest
from interloper.settings import ServerSettings
from interloper_db import engine as engine_module
from interloper_db.models import (
    Backfill,
    Component,
    ComponentRelation,
    Execution,
    Identity,
    Organisation,
    Profile,
    Run,
    Token,
    UserOrganisation,
    table_of,
)
from interloper_db.store import Store
from sqlalchemy import Engine, event
from sqlalchemy.pool import StaticPool
from sqlmodel import Session

from interloper_mcp import context as mcp_context


@pytest.fixture
def mcp_db() -> Iterator[Engine]:
    """A fresh in-memory database with auth, token, component, run and execution tables.

    Yields:
        The engine bound to that database, disposed once the test finishes.
    """
    eng = engine_module.init_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(eng, "connect")
    def _configure_connection(dbapi_connection: Any, _record: Any) -> None:
        dbapi_connection.execute("PRAGMA foreign_keys=ON")
        dbapi_connection.create_function("gen_random_uuid", 0, lambda: uuid4().hex)

    for model in (
        Profile,
        Identity,
        Organisation,
        UserOrganisation,
        Token,
        Component,
        ComponentRelation,
        Backfill,
        Run,
        Execution,
    ):
        table_of(model).create(eng)
    try:
        yield eng
    finally:
        eng.dispose()
        engine_module._engine = None


class SetupConnection(il.Connection):
    """The connection the setup tests ask the user for, keyed ``setup_connection``."""


@pytest.fixture
def catalog() -> il.Catalog:
    return il.Catalog(components={})


@pytest.fixture
def setup_catalog() -> il.Catalog:
    return il.Catalog().including([SetupConnection])


@pytest.fixture
def external_url(request: pytest.FixtureRequest) -> Iterator[str]:
    """Activate settings whose public app URL is the parametrised value, ``https://app.example.com`` by default.

    Yields:
        The URL the settings carry.
    """
    url = getattr(request, "param", "https://app.example.com")
    ServerSettings.activate(ServerSettings(external_url=url))
    try:
        yield url
    finally:
        ServerSettings.clear_active()


@pytest.fixture
def store(mcp_db: Engine, catalog: il.Catalog) -> Store:
    return Store(catalog=catalog)


@pytest.fixture
def seeded(store: Store) -> dict[str, Any]:
    """An org with one member (its admin), a valid PAT, one job component, and one run.

    Returns:
        The seeded ids and the raw token, keyed for the tests to read.
    """
    profile = store.profiles.upsert(
        issuer="https://accounts.google.com", subject="g-user", email="user@example.com", name="User"
    )
    org = store.organisations.create(name="Acme", creator_id=profile.id)
    _, raw_token = store.tokens.create_personal(profile.id, "test")

    job = Component(org_id=org.id, kind="job", key="daily_sync", name="Daily sync", config={"enabled": True})
    run = Run(id=uuid4(), org_id=org.id, component_id=job.id, status="success")
    other_org_job = Component(org_id=uuid4(), kind="job", key="other_org_job")
    with Session(engine_module.get_engine()) as session:
        session.add_all([job, run, other_org_job])
        session.commit()
        session.refresh(job)

    return {"profile": profile, "org": org, "token": raw_token, "job_id": job.id}


@pytest.fixture(autouse=True)
def reset_mcp_context() -> Iterator[None]:
    """Keep the module-level MCP context from leaking between tests."""
    yield
    mcp_context._store = None
    mcp_context._catalog_dump = None
    mcp_context._static_user.set(None)
