"""Tests for ``interloper_api.routes.dashboards``: a real store over in-memory SQLite."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

import interloper as il
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from interloper_db import engine as engine_module
from interloper_db.models import (
    Dashboard,
    Identity,
    OAuthClient,
    Organisation,
    Profile,
    Token,
    UserOrganisation,
    table_of,
)
from interloper_db.store import Store
from sqlalchemy import Engine, event
from sqlalchemy.pool import StaticPool

from interloper_api.app import ORG_PREFIX, install_error_handlers
from interloper_api.dependencies import get_catalog, get_store
from interloper_api.routes import dashboards as dashboards_module

RECIPE: dict[str, Any] = {
    "metrics": ["cost"],
    "dimensions": ["date"],
    "date_range": {"relative": "last_7_days"},
}


@pytest.fixture
def dashboards_db() -> Iterator[Engine]:
    """A fresh in-memory database with the tables the routes touch.

    Yields:
        The engine, disposed once the test finishes.
    """
    eng = engine_module.init_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)

    @event.listens_for(eng, "connect")
    def _configure_connection(dbapi_connection: Any, _record: Any) -> None:
        dbapi_connection.execute("PRAGMA foreign_keys=ON")
        dbapi_connection.create_function("gen_random_uuid", 0, lambda: uuid4().hex)

    for model in (Profile, Identity, Organisation, UserOrganisation, Token, OAuthClient, Dashboard):
        table_of(model).create(eng)
    try:
        yield eng
    finally:
        eng.dispose()
        engine_module._engine = None


@pytest.fixture
def store(dashboards_db: Engine) -> Store:
    return Store(catalog=il.Catalog(components={}))


@dataclass(frozen=True)
class Member:
    """A profile and the organisation it acts in."""

    profile: Profile
    org_id: UUID


@pytest.fixture
def member(store: Store) -> Member:
    profile = store.profiles.upsert(
        issuer="https://accounts.google.com", subject="g-1", email="ada@example.com", name="Ada"
    )
    org = store.organisations.create(name="Acme", creator_id=profile.id)
    return Member(profile=profile, org_id=org.id)


def _client(store: Store, member: Member, org_id: UUID | None = None) -> TestClient:
    app = FastAPI()
    install_error_handlers(app)
    app.include_router(dashboards_module.org_router, prefix=ORG_PREFIX)
    app.dependency_overrides[get_store] = lambda: store
    app.dependency_overrides[get_catalog] = lambda: il.Catalog(components={})
    client = TestClient(app, base_url=f"http://testserver/organisations/{org_id or member.org_id}")
    client.cookies.set("session_token", store.tokens.create_session(member.profile.id))
    return client


class TestDashboards:
    def test_create_list_get_rename_delete(self, store: Store, member: Member):
        client = _client(store, member)

        created = client.post("/dashboards", json={"name": "Paid media"})
        dashboard_id = created.json()["id"]
        listed = client.get("/dashboards")
        fetched = client.get(f"/dashboards/{dashboard_id}")
        renamed = client.patch(f"/dashboards/{dashboard_id}", json={"name": "Paid"})
        deleted = client.delete(f"/dashboards/{dashboard_id}")

        assert created.status_code == 201
        assert created.json()["name"] == "Paid media"
        assert created.json()["widgets"] == []
        assert created.json()["created_by"] == str(member.profile.id)
        assert set(created.json()) == {"id", "name", "widgets", "created_by", "created_at", "updated_at"}
        assert [row["id"] for row in listed.json()] == [dashboard_id]
        assert fetched.json()["id"] == dashboard_id
        assert renamed.json()["name"] == "Paid"
        assert deleted.status_code == 204
        assert client.get("/dashboards").json() == []
        assert client.get(f"/dashboards/{dashboard_id}").status_code == 404

    def test_widgets_are_added_and_removed(self, store: Store, member: Member):
        client = _client(store, member)
        dashboard_id = client.post("/dashboards", json={"name": "D"}).json()["id"]

        client.post(f"/dashboards/{dashboard_id}/widgets", json={"title": "Cost", "chart": "kpi", "recipe": RECIPE})
        added = client.post(
            f"/dashboards/{dashboard_id}/widgets", json={"title": "Trend", "chart": "line", "recipe": RECIPE}
        )

        widgets = added.json()["widgets"]
        assert added.status_code == 200
        assert [w["title"] for w in widgets] == ["Cost", "Trend"]
        assert set(widgets[0]) == {"id", "title", "chart", "recipe"}
        assert widgets[0]["recipe"] == RECIPE

        removed = client.delete(f"/dashboards/{dashboard_id}/widgets/{widgets[0]['id']}")

        assert [w["title"] for w in removed.json()["widgets"]] == ["Trend"]
        assert client.delete(f"/dashboards/{dashboard_id}/widgets/nope").status_code == 404

    def test_an_invalid_recipe_or_chart_is_a_422(self, store: Store, member: Member):
        client = _client(store, member)
        dashboard_id = client.post("/dashboards", json={"name": "D"}).json()["id"]
        path = f"/dashboards/{dashboard_id}/widgets"

        bad_recipe = client.post(path, json={"title": "t", "chart": "kpi", "recipe": {"metrics": ["cost"]}})
        bad_chart = client.post(path, json={"title": "t", "chart": "pie", "recipe": RECIPE})

        assert bad_recipe.status_code == 422
        assert "date_range" in str(bad_recipe.json()["detail"])
        assert bad_chart.status_code == 422
        assert client.get(f"/dashboards/{dashboard_id}").json()["widgets"] == []

    def test_a_lineage_widget_explains_its_recipes_one_metric(self, store: Store, member: Member):
        client = _client(store, member)
        dashboard_id = client.post("/dashboards", json={"name": "D"}).json()["id"]
        path = f"/dashboards/{dashboard_id}/widgets"
        two_metrics = {**RECIPE, "metrics": ["cost", "clicks"]}

        refused = client.post(path, json={"title": "t", "chart": "lineage", "recipe": two_metrics})
        added = client.post(path, json={"title": "How cost is built", "chart": "lineage", "recipe": RECIPE})

        assert refused.status_code == 422
        assert "exactly one metric" in str(refused.json()["detail"])
        assert added.status_code == 200
        assert added.json()["widgets"][0]["chart"] == "lineage"

    def test_another_organisation_gets_404(self, store: Store, member: Member):
        dashboard_id = _client(store, member).post("/dashboards", json={"name": "D"}).json()["id"]
        other_org = store.organisations.create(name="Other", creator_id=member.profile.id)
        client = _client(store, member, org_id=other_org.id)

        assert client.get("/dashboards").json() == []
        assert client.get(f"/dashboards/{dashboard_id}").status_code == 404
        assert client.patch(f"/dashboards/{dashboard_id}", json={"name": "x"}).status_code == 404
        assert client.delete(f"/dashboards/{dashboard_id}").status_code == 404
        widget = {"title": "t", "chart": "kpi", "recipe": RECIPE}
        assert client.post(f"/dashboards/{dashboard_id}/widgets", json=widget).status_code == 404

    def test_a_viewer_reads_but_cannot_write(self, store: Store, member: Member):
        client = _client(store, member)
        dashboard_id = client.post("/dashboards", json={"name": "D"}).json()["id"]
        store.members.update(member.org_id, member.profile.id, "viewer")

        assert client.get("/dashboards").status_code == 200
        assert client.get(f"/dashboards/{dashboard_id}").status_code == 200
        assert client.post("/dashboards", json={"name": "x"}).status_code == 403
        assert client.patch(f"/dashboards/{dashboard_id}", json={"name": "x"}).status_code == 403
        assert client.delete(f"/dashboards/{dashboard_id}").status_code == 403
        widget = {"title": "t", "chart": "kpi", "recipe": RECIPE}
        assert client.post(f"/dashboards/{dashboard_id}/widgets", json=widget).status_code == 403
        assert client.delete(f"/dashboards/{dashboard_id}/widgets/w").status_code == 403
