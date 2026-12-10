"""Tests for ``interloper_api.routes.recipes``: the route hands the recipe to the toolkit and shapes its answer."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from typing import Any
from uuid import uuid4

import interloper as il
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from interloper_db import engine as engine_module
from interloper_db.models import Identity, OAuthClient, Organisation, Profile, Token, UserOrganisation, table_of
from interloper_db.store import Store
from interloper_toolkit import ToolkitContext
from interloper_toolkit.models import (
    MetricMappingDescription,
    SkippedDefinitionDescription,
    ToolError,
    VocabularyDescription,
)
from interloper_toolkit.recipe import LineageNode, MetricLineage, Recipe, RecipeResult
from interloper_toolkit.recipe.result import ColumnMeta
from sqlalchemy import event
from sqlalchemy.pool import StaticPool

from interloper_api.app import ORG_PREFIX, install_error_handlers
from interloper_api.dependencies import get_catalog, get_store
from interloper_api.routes import recipes as recipes_module

RECIPE: dict[str, Any] = {
    "metrics": ["cost"],
    "dimensions": ["date"],
    "date_range": {"relative": "last_7_days"},
}


@pytest.fixture
def client_and_org(monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[TestClient, Store, Any]]:
    eng = engine_module.init_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)

    @event.listens_for(eng, "connect")
    def _configure_connection(dbapi_connection: Any, _record: Any) -> None:
        dbapi_connection.execute("PRAGMA foreign_keys=ON")
        dbapi_connection.create_function("gen_random_uuid", 0, lambda: uuid4().hex)

    for model in (Profile, Identity, Organisation, UserOrganisation, Token, OAuthClient):
        table_of(model).create(eng)
    store = Store(catalog=il.Catalog(components={}))
    profile = store.profiles.upsert(
        issuer="https://accounts.google.com", subject="g-1", email="ada@example.com", name="Ada"
    )
    org = store.organisations.create(name="Acme", creator_id=profile.id)
    store.members.update(org.id, profile.id, "viewer")
    app = FastAPI()
    install_error_handlers(app)
    app.include_router(recipes_module.org_router, prefix=ORG_PREFIX)
    app.dependency_overrides[get_store] = lambda: store
    app.dependency_overrides[get_catalog] = lambda: il.Catalog(components={})
    client = TestClient(app, base_url=f"http://testserver/organisations/{org.id}")
    client.cookies.set("session_token", store.tokens.create_session(profile.id))
    try:
        yield client, store, org
    finally:
        eng.dispose()
        engine_module._engine = None


class TestRunRecipe:
    def test_a_viewer_runs_a_recipe_and_gets_the_result_as_json(
        self, client_and_org: tuple[TestClient, Store, Any], monkeypatch: pytest.MonkeyPatch
    ):
        client, _, org = client_and_org
        calls: list[tuple[ToolkitContext, Recipe]] = []
        fake = RecipeResult(
            columns=[
                ColumnMeta(name="date", label="Date", role="dimension", unit=None, unavailable_on=[]),
                ColumnMeta(
                    name="cost", label="Cost", role="metric", unit="currency", unavailable_on=[], currency="EUR"
                ),
            ],
            rows=[{"date": date(2026, 12, 1), "cost": 12.5}],
            start=date(2026, 11, 26),
            end=date(2026, 12, 2),
            platforms=["facebook_ads"],
            recipe=Recipe.model_validate(RECIPE),
            truncated=False,
        )

        def fake_run(context: ToolkitContext, recipe: Recipe) -> RecipeResult:
            calls.append((context, recipe))
            return fake

        monkeypatch.setattr(recipes_module, "run_recipe", fake_run)

        response = client.post("/recipes/run", json={"recipe": RECIPE})

        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "success"
        assert body["rows"] == [{"date": "2026-12-01", "cost": 12.5}]
        assert body["start"] == "2026-11-26"
        assert body["truncated"] is False
        assert [column["name"] for column in body["columns"]] == ["date", "cost"]
        context, recipe = calls[0]
        assert context.org_id == org.id
        assert context.role == "viewer"
        assert recipe.metrics == ["cost"]

    def test_a_tool_error_is_a_422_with_its_text(
        self, client_and_org: tuple[TestClient, Store, Any], monkeypatch: pytest.MonkeyPatch
    ):
        client, _, _ = client_and_org
        monkeypatch.setattr(
            recipes_module, "run_recipe", lambda context, recipe: ToolError(error="unknown metric 'cots'")
        )

        response = client.post("/recipes/run", json={"recipe": RECIPE})

        assert response.status_code == 422
        assert response.json() == {"detail": "unknown metric 'cots'"}

    def test_an_invalid_recipe_is_a_422(self, client_and_org: tuple[TestClient, Store, Any]):
        client, _, _ = client_and_org

        assert client.post("/recipes/run", json={"recipe": {"metrics": ["cost"]}}).status_code == 422


class TestExplainMetric:
    def test_a_viewer_gets_the_lineage_scoped_by_the_recipe(
        self, client_and_org: tuple[TestClient, Store, Any], monkeypatch: pytest.MonkeyPatch
    ):
        client, _, org = client_and_org
        calls: list[tuple[ToolkitContext, str, dict[str, Any]]] = []
        scope = {
            "platforms": ["facebook_ads"],
            "metrics": ["ignored"],
            "filters": [{"dimension": "currency", "op": "eq", "value": "EUR"}],
            "date_range": {"relative": "last_30_days"},
        }
        leaf = LineageNode(
            name="facebook_ads", label="facebook_ads", kind="platform", unit="money", value=12.5, provenance="native"
        )
        fake = MetricLineage(
            metric="cost",
            root=LineageNode(name="cost", label="Cost", kind="metric", unit="money", value=12.5, children=[leaf]),
            start=date(2026, 11, 1),
            end=date(2026, 11, 30),
            platforms=["facebook_ads"],
            recipe=Recipe.model_validate({**scope, "metrics": ["cost"]}),
            organisation_definitions=[],
        )

        def fake_explain(context: ToolkitContext, metric: str, date_range: Any, **scoping: Any) -> MetricLineage:
            calls.append((context, metric, {"date_range": date_range, **scoping}))
            return fake

        monkeypatch.setattr(recipes_module, "explain_metric", fake_explain)

        response = client.post("/recipes/lineage", json={"metric": "cost", "recipe": scope})

        assert response.status_code == 200
        body = response.json()
        assert (body["status"], body["metric"], body["start"]) == ("success", "cost", "2026-11-01")
        assert body["root"]["children"][0]["provenance"] == "native"
        context, metric, scoping = calls[0]
        assert (context.org_id, context.role, metric) == (org.id, "viewer", "cost")
        assert scoping["date_range"].relative == "last_30_days"
        assert scoping["platforms"] == ["facebook_ads"]
        assert [recipe_filter.value for recipe_filter in scoping["filters"]] == ["EUR"]

    def test_a_tool_error_is_a_422_with_its_text(
        self, client_and_org: tuple[TestClient, Store, Any], monkeypatch: pytest.MonkeyPatch
    ):
        client, _, _ = client_and_org
        refusal = ToolError(error="cost mixes CHF and EUR; add 'currency' as a dimension")
        monkeypatch.setattr(recipes_module, "explain_metric", lambda *args, **kwargs: refusal)

        response = client.post("/recipes/lineage", json={"metric": "cost", "recipe": RECIPE})

        assert response.status_code == 422
        assert response.json() == {"detail": refusal.error}

    def test_an_invalid_body_is_a_422(self, client_and_org: tuple[TestClient, Store, Any]):
        client, _, _ = client_and_org

        assert client.post("/recipes/lineage", json={"recipe": RECIPE}).status_code == 422


class TestDescribeVocabulary:
    def test_a_viewer_gets_the_vocabulary_with_the_organisations_definitions(
        self, client_and_org: tuple[TestClient, Store, Any], monkeypatch: pytest.MonkeyPatch
    ):
        client, _, org = client_and_org
        contexts: list[ToolkitContext] = []
        fake = VocabularyDescription(
            platforms=[],
            timezone="Europe/Berlin",
            relative_ranges=["last_7_days"],
            max_days=400,
            metric_mappings=[
                MetricMappingDescription(
                    platform="bing_ads", source_metric="conversions", metric="purchases", description=None
                )
            ],
            skipped_definitions=[
                SkippedDefinitionDescription(definition="metric cpc", reason="taken", description=None)
            ],
        )

        def fake_describe(context: ToolkitContext) -> VocabularyDescription:
            contexts.append(context)
            return fake

        monkeypatch.setattr(recipes_module, "describe_vocabulary", fake_describe)

        response = client.get("/recipes/vocabulary")

        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "success"
        assert body["timezone"] == "Europe/Berlin"
        assert body["metric_mappings"][0]["metric"] == "purchases"
        assert body["skipped_definitions"] == [{"definition": "metric cpc", "reason": "taken", "description": None}]
        assert contexts[0].org_id == org.id
        assert contexts[0].role == "viewer"

    def test_a_tool_error_is_a_422_with_its_text(
        self, client_and_org: tuple[TestClient, Store, Any], monkeypatch: pytest.MonkeyPatch
    ):
        client, _, _ = client_and_org
        monkeypatch.setattr(recipes_module, "describe_vocabulary", lambda context: ToolError(error="no star schema"))

        response = client.get("/recipes/vocabulary")

        assert response.status_code == 422
        assert response.json() == {"detail": "no star schema"}
