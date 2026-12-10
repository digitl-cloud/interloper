"""A DuckDB warehouse holding Facebook-like and Bing-like star schema views, for compiling and running recipes.

Facebook publishes ``purchases`` and ``revenue``, Bing ``conversions`` and ``conversion_value``, as their real star
schemas do. Facebook has two accounts (A, B) and a zero-volume campaign c4; Bing one account (C) and no
``dim_accounts``.
"""

from __future__ import annotations

import datetime as dt
from typing import Any, Literal

import ibis
import pytest
from interloper import Schema
from interloper.destination import TableReference
from interloper.semantics import dimension, metric, semantics_of
from pydantic import Field

from interloper_toolkit.recipe import (
    DateRange,
    PlatformViews,
    Recipe,
    RecipeQuery,
    RecipeResult,
    SemanticLayer,
    ValidatedRecipe,
    Vocabulary,
)

TODAY = dt.date(2026, 12, 7)
RANGE = DateRange(start=dt.date(2026, 11, 1), end=dt.date(2026, 11, 2))


def _dim(comparable: bool = True):
    return Field(default=None, json_schema_extra=dimension(comparable=comparable))


def _metric(unit: Literal["count", "money"], comparable: bool = True):
    return Field(default=None, json_schema_extra=metric(unit=unit, comparable=comparable))


class FacebookFact(Schema):
    date: dt.date | None = _dim()
    account_id: str | None = _dim()
    campaign_id: str | None = _dim()
    impressions: int | None = _metric("count")
    clicks: int | None = _metric("count")
    cost: float | None = _metric("money")
    currency: str | None = _dim()
    purchases: int | None = _metric("count")
    revenue: float | None = _metric("money")


class BingFact(Schema):
    date: dt.date | None = _dim()
    account_id: str | None = _dim()
    campaign_id: str | None = _dim()
    impressions: int | None = _metric("count")
    clicks: int | None = _metric("count")
    cost: float | None = _metric("money")
    currency: str | None = _dim()
    conversions: int | None = _metric("count", comparable=False)
    conversion_value: float | None = _metric("money", comparable=False)


class DimCampaigns(Schema):
    campaign_id: str | None = _dim()
    account_id: str | None = _dim()
    campaign_name: str | None = _dim()
    status: str | None = _dim(comparable=False)


class DimAccounts(Schema):
    account_id: str | None = _dim()
    account_name: str | None = _dim()
    currency: str | None = _dim()


FB_ROWS = [
    # date, account, campaign, impressions, clicks, cost, purchases, revenue
    ("2026-11-01", "A", "c1", 1000, 10, 100.0, 2, 300.0),
    ("2026-11-02", "A", "c1", 1000, 30, 100.0, 1, 100.0),
    ("2026-11-01", "B", "c2", 100, 50, 50.0, 3, 150.0),
    ("2026-11-02", "B", "c2", 100, 10, 50.0, 0, 0.0),
    ("2026-11-02", "A", "c4", 0, 0, 0.0, 0, 0.0),
    ("2026-10-01", "A", "c1", 9999, 999, 999.0, 99, 999.0),
]
BING_ROWS = [
    ("2026-11-01", "C", "c3", 500, 5, 20.0, 1, 40.0),
    ("2026-11-02", "C", "c3", 500, 15, 30.0, 2, 60.0),
]


def _reference(schema: str, table: str, cls: type[Schema]) -> TableReference:
    return TableReference(name=f'"{schema}"."{table}"', parts=(schema, table), schema=cls)


class Warehouse:
    """A DuckDB connection holding the seeded views, and the ``PlatformViews`` over them."""

    def __init__(self, connection: Any, currencies: dict[str, str | None], bing_rows: list) -> None:
        self.connection = connection
        self.views = [
            PlatformViews(
                platform="facebook_ads",
                fact=self.add_fact("facebook_ads", FacebookFact, FB_ROWS, currencies),
                campaigns=self._campaigns(
                    "facebook_ads", {"c1": ("A", "Summer Sale"), "c2": ("B", "Brand"), "c4": ("A", "Zero")}
                ),
                accounts=self._accounts("facebook_ads", {"A": "Shop DE", "B": "Shop CH"}, currencies),
            ),
            PlatformViews(
                platform="bing_ads",
                fact=self.add_fact("bing_ads", BingFact, bing_rows, currencies),
                campaigns=self._campaigns("bing_ads", {"c3": ("C", "SUMMER Search")}),
                accounts=None,
            ),
        ]

    def add_fact(self, schema: str, cls: type[Schema], rows: list, currencies: dict[str, str | None]) -> TableReference:
        self.connection.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        extra_count, extra_money = (
            ("purchases", "revenue") if cls is FacebookFact else ("conversions", "conversion_value")
        )
        self.connection.execute(
            f"CREATE TABLE {schema}.fact_campaign_performance (date DATE, account_id VARCHAR, campaign_id VARCHAR, "
            f"impressions BIGINT, clicks BIGINT, cost DOUBLE, currency VARCHAR, {extra_count} BIGINT, "
            f"{extra_money} DOUBLE)"
        )
        for day, account, campaign, impressions, clicks, cost, count, money in rows:
            self.connection.execute(
                f"INSERT INTO {schema}.fact_campaign_performance VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [day, account, campaign, impressions, clicks, cost, currencies[account], count, money],
            )
        return _reference(schema, "fact_campaign_performance", cls)

    def add_facebook_instance(self, schema: str, rows: list, currencies: dict[str, str | None]) -> None:
        fact = self.add_fact(schema, FacebookFact, rows, currencies)
        self.views.append(PlatformViews(platform="facebook_ads", fact=fact, campaigns=None, accounts=None))

    def _campaigns(self, schema: str, names: dict[str, tuple[str, str]]) -> TableReference:
        self.connection.execute(
            f"CREATE TABLE {schema}.dim_campaigns (campaign_id VARCHAR, account_id VARCHAR, campaign_name VARCHAR, "
            "status VARCHAR)"
        )
        for campaign, (account, name) in names.items():
            self.connection.execute(
                f"INSERT INTO {schema}.dim_campaigns VALUES (?, ?, ?, 'ACTIVE')", [campaign, account, name]
            )
        return _reference(schema, "dim_campaigns", DimCampaigns)

    def _accounts(self, schema: str, names: dict[str, str], currencies: dict[str, str | None]) -> TableReference:
        self.connection.execute(
            f"CREATE TABLE {schema}.dim_accounts (account_id VARCHAR, account_name VARCHAR, currency VARCHAR)"
        )
        for account, name in names.items():
            self.connection.execute(
                f"INSERT INTO {schema}.dim_accounts VALUES (?, ?, ?)", [account, name, currencies[account]]
            )
        return _reference(schema, "dim_accounts", DimAccounts)

    def native(self) -> dict:
        platforms: dict = {}
        for views in self.views:
            merged = platforms.setdefault(views.platform, {})
            for reference in (views.fact, views.campaigns, views.accounts):
                if reference is not None and reference.schema is not None:
                    merged.update(semantics_of(reference.schema))
        return platforms

    def layer(self, *rows: dict[str, Any]) -> SemanticLayer:
        return SemanticLayer.from_rows(list(rows), self.native())

    def vocabulary(self, layer: SemanticLayer | None = None) -> Vocabulary:
        return Vocabulary(platforms=self.native(), layer=layer or SemanticLayer())

    def query(self, max_rows: int = 100, layer: SemanticLayer | None = None, **recipe: Any) -> RecipeQuery:
        recipe.setdefault("date_range", RANGE)
        validated = ValidatedRecipe.from_recipe(
            Recipe(**recipe), vocabulary=self.vocabulary(layer), max_days=400, today=TODAY
        )
        return RecipeQuery.from_views(validated, self.views, max_rows, layer)

    def expression(self, max_rows: int = 100, layer: SemanticLayer | None = None, **recipe: Any) -> ibis.Table:
        return self.query(max_rows, layer, **recipe).expression()

    def run(self, max_rows: int = 100, layer: SemanticLayer | None = None, **recipe: Any) -> RecipeResult:
        query = self.query(max_rows, layer, **recipe)
        expression = query.expression()
        # every recipe must also compile for BigQuery
        ibis.to_sql(expression, dialect="bigquery")
        cursor = self.connection.execute(str(ibis.to_sql(expression, dialect="duckdb")))
        names = [column[0] for column in cursor.description]
        rows = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
        return RecipeResult.from_rows(query, rows)


@pytest.fixture
def warehouse():
    duckdb = pytest.importorskip("duckdb")

    def seed(b_currency: str | None = "EUR", bing_rows: list = BING_ROWS) -> Warehouse:
        return Warehouse(duckdb.connect(), {"A": "EUR", "B": b_currency, "C": "EUR"}, bing_rows)

    return seed
