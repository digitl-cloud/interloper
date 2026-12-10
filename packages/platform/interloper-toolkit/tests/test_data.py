"""Tests for ``interloper_toolkit.data``: recipes over real star schema sources materialized in DuckDB.

Facebook's star schema is discriminated by account (its views are ``<view>__<account>``), Bing's is not. The
extension packages are reached through ``pytest.importorskip``: the toolkit never imports them by name.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import json
from collections.abc import Sequence
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar, cast
from uuid import UUID

import interloper as il
import pytest
from interloper.errors import QueryLimitError
from interloper_db import HydrationError
from interloper_db.store import Store
from pydantic import BaseModel, ValidationError
from sqlalchemy import Engine

from interloper_toolkit import ToolkitContext
from interloper_toolkit.data import _StarSchemaInstance, describe_vocabulary, explain_metric, run_recipe
from interloper_toolkit.models import ToolError, VocabularyDescription
from interloper_toolkit.recipe import DateRange, Filter, LineageNode, MetricLineage, Recipe, RecipeResult, today_in

duckdb = pytest.importorskip("duckdb")
facebook = pytest.importorskip("interloper_assets.facebook_ads.star_schema.source")
bing = pytest.importorskip("interloper_assets.bing_ads.star_schema.source")
semantic_layer = pytest.importorskip("interloper_assets.campaign.semantic_layer.source")
duckdb_extension = pytest.importorskip("interloper_duckdb")

TODAY = today_in("Europe/Berlin")
YESTERDAY = TODAY - dt.timedelta(days=1)
BEFORE = TODAY - dt.timedelta(days=2)
DUCKDB_TYPES = {
    str: "VARCHAR",
    int: "BIGINT",
    float: "DOUBLE",
    dt.date: "DATE",
    dt.datetime: "TIMESTAMP",
}


class Warehouse:
    """An organisation's star schema sources in the store, and the DuckDB file their views live in."""

    def __init__(self, store: Store, org_id: UUID, path: Path) -> None:
        self.store = store
        self.org_id = org_id
        self.path = path
        self.destination = self.add_destination(path)

    def add_destination(self, path: Path) -> UUID:
        connection = self.store.components.create(
            self.org_id, kind="connection", key="duckdb_connection", config={"database": str(path)}, encrypted=False
        )
        return self.store.components.create(
            self.org_id, kind="destination", key="duckdb_destination", relations={"connection": [connection.id]}
        ).id

    def add_star(
        self,
        key: str,
        config: dict[str, Any] | None = None,
        destination: UUID | None = None,
        children: list[str] | None = None,
    ) -> UUID:
        return self.store.components.create(
            self.org_id,
            kind="source",
            key=key,
            config=config,
            children=children,
            relations={"destinations": [destination or self.destination]},
        ).id

    def seed(self, dataset: str, source: type[il.Source], view: str, table: str, rows: list[dict[str, Any]]) -> None:
        schema = getattr(source, view).schema
        columns = {spec.name: DUCKDB_TYPES.get(spec.type, "VARCHAR") for spec in schema.field_specs()}
        with duckdb.connect(str(self.path)) as connection:
            connection.execute(f'CREATE SCHEMA IF NOT EXISTS "{dataset}"')
            definition = ", ".join(f'"{name}" {kind}' for name, kind in columns.items())
            connection.execute(f'CREATE TABLE "{dataset}"."{table}" ({definition})')
            for row in rows:
                values = [row.get(name) for name in columns]
                placeholders = ", ".join("?" for _ in columns)
                connection.execute(f'INSERT INTO "{dataset}"."{table}" VALUES ({placeholders})', values)


def _fact(day: dt.date, account: str, campaign: str, cost: float, clicks: int, **extra: Any) -> dict[str, Any]:
    return {
        "date": day,
        "account_id": account,
        "campaign_id": campaign,
        "impressions": clicks * 10,
        "clicks": clicks,
        "cost": cost,
        "currency": "EUR",
        **extra,
    }


def _seed_facebook(warehouse: Warehouse, account: str, cost: float) -> None:
    source = facebook.FacebookAdsStarSchema
    warehouse.seed(
        "facebook_ads",
        source,
        "fact_campaign_performance",
        f"fact_campaign_performance__{account}",
        [
            _fact(YESTERDAY, account, f"fb-{account}", cost, 10, purchases=2, revenue=cost * 3),
            _fact(BEFORE, account, f"fb-{account}", cost, 10, purchases=1, revenue=cost),
        ],
    )
    warehouse.seed(
        "facebook_ads",
        source,
        "dim_campaigns",
        f"dim_campaigns__{account}",
        [{"campaign_id": f"fb-{account}", "account_id": account, "campaign_name": f"Summer {account}"}],
    )
    warehouse.seed(
        "facebook_ads",
        source,
        "dim_accounts",
        f"dim_accounts__{account}",
        [{"account_id": account, "account_name": f"Shop {account}", "currency": "EUR"}],
    )


def _seed_bing(warehouse: Warehouse) -> None:
    source = bing.BingAdsStarSchema
    warehouse.seed(
        "bing_ads",
        source,
        "fact_campaign_performance",
        "fact_campaign_performance",
        [_fact(YESTERDAY, "C", "bing-1", 20.0, 5, conversions=1, conversion_value=40.0)],
    )
    warehouse.seed(
        "bing_ads",
        source,
        "dim_campaigns",
        "dim_campaigns",
        [{"campaign_id": "bing-1", "account_id": "C", "campaign_name": "Search"}],
    )
    warehouse.seed("bing_ads", source, "dim_accounts", "dim_accounts", [{"account_id": "C", "account_name": "Bing C"}])


@pytest.fixture
def store(toolkit_db: Engine) -> Store:
    catalog = il.Catalog.from_assets(
        [
            facebook.FacebookAdsStarSchema,
            bing.BingAdsStarSchema,
            semantic_layer.CampaignSemanticLayer,
            duckdb_extension.DuckDBDestination,
            duckdb_extension.DuckDBConnection,
        ]
    )
    return Store(catalog=catalog, encrypt=lambda b: b, decrypt=lambda b: b)


@pytest.fixture
def ctx(store: Store) -> ToolkitContext:
    organisation = store.organisations.create("Acme")
    return ToolkitContext(store=store, catalog={}, org_id=organisation.id, role="editor")


@pytest.fixture
def warehouse(store: Store, ctx: ToolkitContext, tmp_path: Path) -> Warehouse:
    return Warehouse(store, ctx.org_id, tmp_path / "warehouse.duckdb")


@pytest.fixture
def seeded(warehouse: Warehouse) -> Warehouse:
    warehouse.add_star("facebook_ads_star_schema", {"account_id": "111"})
    warehouse.add_star("bing_ads_star_schema")
    _seed_facebook(warehouse, "111", 100.0)
    _seed_bing(warehouse)
    return warehouse


def _seed_layer(warehouse: Warehouse, rows: Sequence[dict[str, Any]]) -> None:
    source = semantic_layer.CampaignSemanticLayer
    warehouse.seed("campaign", source, "metric_definitions", "metric_definitions", list(rows))


def _recipe(**fields: Any) -> Recipe:
    fields.setdefault("date_range", {"relative": "last_7_days"})
    return Recipe.model_validate(fields)


def _ok(result: RecipeResult | ToolError) -> RecipeResult:
    assert isinstance(result, RecipeResult), result
    return result


def _error(result: BaseModel) -> str:
    assert isinstance(result, ToolError), result
    return result.error


class TestDescribeVocabulary:
    def test_describe_vocabulary_lists_platforms_and_rules(self, ctx: ToolkitContext, seeded: Warehouse):
        result = describe_vocabulary(ctx)

        assert isinstance(result, VocabularyDescription)
        assert result.timezone == "Europe/Berlin"
        assert "last_7_days" in result.relative_ranges and "yesterday" in result.relative_ranges
        platforms = {p.platform: p for p in result.platforms}
        assert set(platforms) == {"facebook_ads", "bing_ads"}
        fb_metrics = {m.name: m for m in platforms["facebook_ads"].metrics}
        assert {"cost", "purchases", "revenue"} <= set(fb_metrics)
        assert fb_metrics["cost"].unit == "money" and fb_metrics["cost"].label == "Cost"
        bing_metrics = {m.name: m for m in platforms["bing_ads"].metrics}
        assert bing_metrics["conversions"].comparable is False
        assert "purchases" not in bing_metrics
        assert {"ctr", "cpc", "roas"} <= set(platforms["facebook_ads"].derived_metrics)
        assert "roas" not in platforms["bing_ads"].derived_metrics
        assert "conversion_roas" in platforms["bing_ads"].derived_metrics
        assert "conversion_roas" not in platforms["facebook_ads"].derived_metrics
        fb_dimensions = {d.name: d.comparable for d in platforms["facebook_ads"].dimensions}
        assert fb_dimensions["campaign_name"] is True and fb_dimensions["status"] is False
        assert "today" in (describe_vocabulary.__doc__ or "")

    def test_without_a_star_schema_it_refuses(self, ctx: ToolkitContext):
        assert "no star schema" in _error(describe_vocabulary(ctx))


class TestRunRecipe:
    def test_run_recipe_cross_platform_cost(self, ctx: ToolkitContext, seeded: Warehouse):
        result = _ok(run_recipe(ctx, _recipe(metrics=["cost", "clicks"], dimensions=["platform"])))

        assert {row["platform"]: row["cost"] for row in result.rows} == {"facebook_ads": 200.0, "bing_ads": 20.0}
        assert result.platforms == ["bing_ads", "facebook_ads"]
        total = _ok(run_recipe(ctx, _recipe(metrics=["cost"])))
        assert total.rows == [{"cost": 220.0}]
        assert next(c for c in total.columns if c.name == "cost").currency == "EUR"

    def test_joins_the_discriminated_dimensions_and_serialises_dates(self, ctx: ToolkitContext, seeded: Warehouse):
        result = _ok(
            run_recipe(ctx, _recipe(platforms=["facebook_ads"], metrics=["cost"], dimensions=["date", "campaign_name"]))
        )

        assert result.rows == [
            {"date": BEFORE.isoformat(), "campaign_name": "Summer 111", "cost": 100.0},
            {"date": YESTERDAY.isoformat(), "campaign_name": "Summer 111", "cost": 100.0},
        ]
        json.dumps(result.model_dump(mode="json"))

    def test_unions_every_instance_of_a_platform(self, ctx: ToolkitContext, seeded: Warehouse):
        seeded.add_star("facebook_ads_star_schema", {"account_id": "222"})
        _seed_facebook(seeded, "222", 50.0)

        result = _ok(run_recipe(ctx, _recipe(platforms=["facebook_ads"], metrics=["cost"])))

        assert result.rows == [{"cost": 300.0}]

    def test_refuses_instances_that_count_one_account_twice(self, ctx: ToolkitContext, seeded: Warehouse):
        seeded.add_star("facebook_ads_star_schema", children=["fact_campaign_performance"])
        seeded.seed(
            "facebook_ads",
            facebook.FacebookAdsStarSchema,
            "fact_campaign_performance",
            "fact_campaign_performance",
            [_fact(YESTERDAY, "111", "fb-111", 100.0, 10)],
        )

        error = _error(run_recipe(ctx, _recipe(metrics=["cost"], dimensions=["campaign_id"])))

        assert "star schemas overlap" in error and "facebook_ads account 111" in error

    def test_skips_an_instance_without_a_campaign_fact(self, ctx: ToolkitContext, seeded: Warehouse):
        seeded.add_star("facebook_ads_star_schema", {"account_id": "222"}, children=["fact_ad_performance"])

        assert _ok(run_recipe(ctx, _recipe(metrics=["cost"]))).rows == [{"cost": 220.0}]

    def test_an_instance_without_a_campaign_fact_is_skipped_before_its_dimensions_are_checked(self):
        dimension = SimpleNamespace(key="dim_campaigns", destinations=[], default_destination_key=None)
        source = cast(il.Source, SimpleNamespace(assets=[dimension]))

        assert _StarSchemaInstance.from_source("facebook_ads", "dimensions only", source) is None

    def test_an_unexpected_error_is_logged_and_never_forwarded(
        self, ctx: ToolkitContext, seeded: Warehouse, monkeypatch, caplog
    ):
        def unreachable(org_id: UUID) -> Any:
            raise RuntimeError("could not connect to postgresql://admin:s3cr3t@db.internal")

        monkeypatch.setattr(ctx.store.organisations, "get", unreachable)

        for error in (_error(run_recipe(ctx, _recipe(metrics=["cost"]))), _error(describe_vocabulary(ctx))):
            assert "s3cr3t" not in error and "db.internal" not in error
            assert "RuntimeError" in error
        assert "s3cr3t" in caplog.text

    def test_decimals_come_back_as_floats(self, ctx: ToolkitContext, seeded: Warehouse, monkeypatch):
        original = duckdb_extension.DuckDBDestination.query

        def numeric(self: Any, sql: str, *, max_bytes_billed: int | None = None) -> list[dict[str, Any]]:
            rows = original(self, sql, max_bytes_billed=max_bytes_billed)
            return [{k: Decimal(str(v)) if k == "cost" else v for k, v in row.items()} for row in rows]

        monkeypatch.setattr(duckdb_extension.DuckDBDestination, "query", numeric)

        result = _ok(run_recipe(ctx, _recipe(metrics=["cost"])))

        assert result.rows == [{"cost": 220.0}]
        assert type(result.rows[0]["cost"]) is float
        json.dumps(result.rows)

    def test_run_recipe_refuses_invalid_recipe_as_tool_error(self, ctx: ToolkitContext, seeded: Warehouse):
        misspelt = run_recipe(ctx, {"metrix": ["cost"], "date_range": {"relative": "yesterday"}})  # ty: ignore[invalid-argument-type]
        unknown = run_recipe(ctx, _recipe(metrics=["spend"]))
        platform_only = run_recipe(ctx, _recipe(metrics=["conversions"]))

        assert "metrix" in _error(misspelt) and "metrics" in _error(misspelt)
        assert "unknown metric 'spend'" in _error(unknown) and "cost" in _error(unknown)
        assert "platform-only" in _error(platform_only)

    def test_run_recipe_other_org_sees_nothing(self, store: Store, seeded: Warehouse, ctx: ToolkitContext):
        other = dataclasses.replace(ctx, org_id=store.organisations.create("Other").id)

        result = run_recipe(other, _recipe(metrics=["cost"]))

        assert "no star schema" in _error(result)

    def test_run_recipe_without_star_schema(self, ctx: ToolkitContext, warehouse: Warehouse):
        assert "no star schema" in _error(run_recipe(ctx, _recipe(metrics=["cost"])))

    def test_run_recipe_view_not_materialized(self, ctx: ToolkitContext, warehouse: Warehouse):
        warehouse.add_star("facebook_ads_star_schema", {"account_id": "111"})

        error = _error(run_recipe(ctx, _recipe(metrics=["cost"])))

        assert "facebook_ads.fact_campaign_performance__111" in error
        assert "not materialized" in error
        assert "Catalog Error" not in error

    def test_an_unmaterialized_dimension_blocks_only_the_recipes_that_join_it(
        self, ctx: ToolkitContext, warehouse: Warehouse
    ):
        warehouse.add_star("bing_ads_star_schema")
        warehouse.seed(
            "bing_ads",
            bing.BingAdsStarSchema,
            "fact_campaign_performance",
            "fact_campaign_performance",
            [_fact(YESTERDAY, "C", "bing-1", 20.0, 5)],
        )

        by_date = run_recipe(ctx, _recipe(metrics=["cost"], dimensions=["date", "platform"]))
        by_campaign = run_recipe(ctx, _recipe(metrics=["cost"], dimensions=["campaign_name"]))
        by_account = run_recipe(
            ctx, _recipe(metrics=["cost"], filters=[{"dimension": "account_name", "op": "eq", "value": "Bing C"}])
        )

        assert _ok(by_date).rows == [{"date": YESTERDAY.isoformat(), "platform": "bing_ads", "cost": 20.0}]
        assert "bing_ads.dim_campaigns not materialized" in _error(by_campaign)
        assert "dim_accounts" not in _error(by_campaign)
        assert "bing_ads.dim_accounts not materialized" in _error(by_account)

    def test_an_instance_without_a_dimension_view_contributes_null(self, ctx: ToolkitContext, seeded: Warehouse):
        seeded.add_star(
            "facebook_ads_star_schema",
            {"account_id": "222"},
            children=["fact_campaign_performance", "dim_accounts"],
        )
        _seed_facebook(seeded, "222", 50.0)

        result = _ok(
            run_recipe(ctx, _recipe(platforms=["facebook_ads"], metrics=["cost"], dimensions=["campaign_name"]))
        )

        assert sorted(result.rows, key=lambda row: str(row["campaign_name"])) == [
            {"campaign_name": None, "cost": 100.0},
            {"campaign_name": "Summer 111", "cost": 200.0},
        ]

    def test_a_failing_existence_check_never_forwards_the_backend_message(
        self, ctx: ToolkitContext, seeded: Warehouse, monkeypatch
    ):
        def unreachable(self: Any, table: str, dataset: str | None) -> bool:
            raise ConnectionError("login failed for user admin:s3cr3t@warehouse.internal")

        monkeypatch.setattr(duckdb_extension.DuckDBDestination, "has_table", unreachable)

        error = _error(run_recipe(ctx, _recipe(metrics=["cost"])))

        assert "s3cr3t" not in error and "warehouse.internal" not in error
        assert "duckdb_destination" in error and "ConnectionError" in error
        assert "fact_campaign_performance" in error

    def test_refuses_views_its_destination_cannot_reach(self, ctx: ToolkitContext, seeded: Warehouse, tmp_path: Path):
        elsewhere = seeded.add_destination(tmp_path / "elsewhere.duckdb")
        seeded.add_star("facebook_ads_star_schema", {"account_id": "333"}, destination=elsewhere)

        assert "cannot be queried together" in _error(run_recipe(ctx, _recipe(metrics=["cost"])))

    def test_viewer_role_can_run_recipes(self, ctx: ToolkitContext, seeded: Warehouse):
        viewer = dataclasses.replace(ctx, role="viewer")

        assert _ok(run_recipe(viewer, _recipe(metrics=["cost"]))).rows == [{"cost": 220.0}]
        assert isinstance(describe_vocabulary(viewer), VocabularyDescription)

    def test_query_limit_becomes_a_tool_error(self, ctx: ToolkitContext, seeded: Warehouse, monkeypatch):
        limits: list[int | None] = []

        def refuse(self: Any, sql: str, *, max_bytes_billed: int | None = None) -> list[dict[str, Any]]:
            limits.append(max_bytes_billed)
            raise QueryLimitError("the query would scan more than 10 GB")

        monkeypatch.setattr(duckdb_extension.DuckDBDestination, "query", refuse)

        error = _error(run_recipe(ctx, _recipe(metrics=["cost"])))

        assert "10 GB" in error
        assert limits == [10_000_000_000]

    def test_hydration_errors_never_forward_the_stored_values(
        self, ctx: ToolkitContext, seeded: Warehouse, monkeypatch
    ):
        def broken(component_id: UUID) -> il.Component:
            try:
                Recipe.model_validate({"metrics": "s3cr3t", "date_range": {"relative": "yesterday"}})
            except ValidationError as cause:
                raise HydrationError("could not rebuild: s3cr3t") from cause
            raise AssertionError

        monkeypatch.setattr(ctx.store.components, "load", broken)

        error = _error(run_recipe(ctx, _recipe(metrics=["cost"])))

        assert "s3cr3t" not in error
        assert "invalid fields: metrics" in error


class TestSemanticLayer:
    MAPPINGS = (
        {"kind": "mapping", "platform": "bing_ads", "source_metric": "conversions", "metric": "purchases"},
        {"kind": "mapping", "platform": "bing_ads", "source_metric": "conversion_value", "metric": "revenue"},
    )
    COST_PER_ORDER: ClassVar[dict[str, str]] = {
        "kind": "metric",
        "metric": "cost_per_order",
        "label": "Cost per order",
        "numerator": "cost",
        "denominator": "purchases",
        "description": "What one online order costs us",
    }

    def test_definitions_apply_to_every_recipe(self, ctx: ToolkitContext, seeded: Warehouse):
        seeded.add_star("campaign_semantic_layer")
        _seed_layer(seeded, [*self.MAPPINGS, self.COST_PER_ORDER, {}])

        result = _ok(run_recipe(ctx, _recipe(metrics=["roas", "cost_per_order"])))

        assert result.rows == [{"roas": 2.0, "cost_per_order": 55.0}]
        roas, cost_per_order = result.columns
        assert roas.organisation_definitions == ["bing_ads: conversion_value counted as revenue"]
        assert cost_per_order.organisation_definitions == [
            "Cost per order = cost / purchases (organisation metric)",
            "bing_ads: conversions counted as purchases",
        ]

    def test_describe_lists_the_definitions_and_the_skipped_rows(self, ctx: ToolkitContext, seeded: Warehouse):
        seeded.add_star("campaign_semantic_layer")
        invalid = {**self.MAPPINGS[0], "metric": "revenue", "description": "Orders are revenue"}
        _seed_layer(seeded, [self.MAPPINGS[0], self.COST_PER_ORDER, invalid])

        result = describe_vocabulary(ctx)

        assert isinstance(result, VocabularyDescription)
        [metric] = result.organisation_metrics
        assert (metric.name, metric.label, metric.formula, metric.unit, metric.description) == (
            "cost_per_order",
            "Cost per order",
            "cost / purchases",
            "money",
            "What one online order costs us",
        )
        assert [(mapping.platform, mapping.source_metric, mapping.metric) for mapping in result.metric_mappings] == [
            ("bing_ads", "conversions", "purchases")
        ]
        [skipped] = result.skipped_definitions
        assert skipped.description == "Orders are revenue" and "a mapping keeps the unit" in skipped.reason
        bing = next(platform for platform in result.platforms if platform.platform == "bing_ads")
        purchases = next(entry for entry in bing.metrics if entry.name == "purchases")
        assert purchases.mapped_from == "conversions" and purchases.comparable
        assert "cost_per_order" in bing.derived_metrics and "cpa" in bing.derived_metrics

    def test_an_unmaterialized_layer_changes_nothing(self, ctx: ToolkitContext, seeded: Warehouse):
        seeded.add_star("campaign_semantic_layer")

        result = _ok(run_recipe(ctx, _recipe(metrics=["cost"])))
        description = describe_vocabulary(ctx)

        assert result.rows == [{"cost": 220.0}] and result.columns[0].organisation_definitions == []
        assert isinstance(description, VocabularyDescription)
        assert description.organisation_metrics == description.metric_mappings == description.skipped_definitions == []
        assert "does not publish" in _error(run_recipe(ctx, _recipe(metrics=["roas"])))

    def test_a_layer_on_an_unreachable_destination_is_left_out(
        self, ctx: ToolkitContext, seeded: Warehouse, tmp_path: Path
    ):
        elsewhere = Warehouse(seeded.store, seeded.org_id, tmp_path / "elsewhere.duckdb")
        elsewhere.add_star("campaign_semantic_layer")
        _seed_layer(elsewhere, self.MAPPINGS)

        assert "does not publish" in _error(run_recipe(ctx, _recipe(metrics=["roas"])))


def _lineage(result: MetricLineage | ToolError) -> MetricLineage:
    assert isinstance(result, MetricLineage), result
    return result


def _leaves(node: LineageNode) -> dict[str, tuple[Any, str | None]]:
    return {child.name: (child.value, child.provenance) for child in node.children}


class TestExplainMetric:
    LAST_7_DAYS = DateRange(relative="last_7_days")

    def test_a_built_in_derived_metric_shows_its_formula_inputs_and_platforms(
        self, ctx: ToolkitContext, seeded: Warehouse
    ):
        lineage = _lineage(explain_metric(ctx, "roas", self.LAST_7_DAYS, platforms=["facebook_ads"]))

        root = lineage.root
        assert (root.label, root.unit, root.value, root.formula) == ("ROAS", "ratio", 2.0, "revenue / cost")
        revenue, cost = root.children
        assert (revenue.name, revenue.value, revenue.currency) == ("revenue", 400.0, "EUR")
        assert (cost.name, cost.value) == ("cost", 200.0)
        assert _leaves(cost) == {"facebook_ads": (200.0, "native")}
        assert lineage.platforms == ["facebook_ads"]
        assert lineage.recipe.metrics == ["roas"]
        assert lineage.organisation_definitions == []
        json.dumps(lineage.model_dump(mode="json"))

    def test_an_organisation_kpi_follows_a_mapped_input_to_its_platform_column(
        self, ctx: ToolkitContext, seeded: Warehouse
    ):
        seeded.add_star("campaign_semantic_layer")
        _seed_layer(seeded, [*TestSemanticLayer.MAPPINGS, TestSemanticLayer.COST_PER_ORDER])

        lineage = _lineage(explain_metric(ctx, "cost_per_order", self.LAST_7_DAYS))

        root = lineage.root
        assert (root.label, root.unit, root.currency, root.formula) == (
            "Cost per order",
            "money",
            "EUR",
            "cost / purchases",
        )
        cost, purchases = root.children
        assert (root.value, cost.value, purchases.value) == (55.0, 220.0, 4)
        assert _leaves(cost) == {"bing_ads": (20.0, "native"), "facebook_ads": (200.0, "native")}
        assert _leaves(purchases) == {"bing_ads": (1, "mapped from conversions"), "facebook_ads": (3, "native")}
        assert purchases.children[0].source_metric == "conversions"
        assert lineage.organisation_definitions == [
            "Cost per order = cost / purchases (organisation metric)",
            "bing_ads: conversions counted as purchases",
        ]

    def test_a_base_metric_has_one_leaf_per_platform_and_says_where_it_is_not_published(
        self, ctx: ToolkitContext, seeded: Warehouse
    ):
        lineage = _lineage(explain_metric(ctx, "cost", self.LAST_7_DAYS))

        assert (lineage.root.value, lineage.root.formula) == (220.0, None)
        assert _leaves(lineage.root) == {"bing_ads": (20.0, "native"), "facebook_ads": (200.0, "native")}

        purchases = _lineage(explain_metric(ctx, "purchases", self.LAST_7_DAYS)).root
        assert purchases.value == 3
        assert _leaves(purchases) == {"bing_ads": (None, "not published"), "facebook_ads": (3, "native")}

    def test_money_in_several_currencies_is_refused_unless_filtered(self, ctx: ToolkitContext, seeded: Warehouse):
        seeded.add_star("facebook_ads_star_schema", {"account_id": "222"})
        seeded.seed(
            "facebook_ads",
            facebook.FacebookAdsStarSchema,
            "fact_campaign_performance",
            "fact_campaign_performance__222",
            [_fact(YESTERDAY, "222", "fb-222", 10.0, 1, currency="CHF")],
        )

        assert "add 'currency' as a dimension" in _error(explain_metric(ctx, "cost", self.LAST_7_DAYS))
        filtered = explain_metric(
            ctx, "cost", self.LAST_7_DAYS, filters=[Filter(dimension="currency", op="eq", value="CHF")]
        )
        assert _lineage(filtered).root.value == 10.0

    def test_a_platform_only_metric_across_platforms_is_refused(self, ctx: ToolkitContext, seeded: Warehouse):
        assert "platform-only" in _error(explain_metric(ctx, "conversions", self.LAST_7_DAYS))

    def test_an_unknown_metric_or_an_invalid_scope_is_a_tool_error(self, ctx: ToolkitContext, seeded: Warehouse):
        assert "unknown metric 'cots'" in _error(explain_metric(ctx, "cots", self.LAST_7_DAYS))
        invalid = explain_metric(ctx, "cost", cast(Any, {"relative": "forever"}))
        assert _error(invalid).startswith("invalid recipe (date_range.relative")
