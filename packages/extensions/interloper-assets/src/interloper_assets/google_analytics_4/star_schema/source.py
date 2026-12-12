"""GA4 star schema: one property's export materialized as facts and dimensions.

A prototype of the GA4 Dataform template (ga4_core 0.8.0) on Interloper's
materialized views: every table is stored and built inside BigQuery; a day is
rebuilt only when the export shard (or the ``fact_events`` days) it reads
changed after it was built, and a whole table only when its input changed.
"""

from __future__ import annotations

import re
from typing import Any, Literal

import interloper as il
from interloper.destination import DatabaseDestination
from interloper.errors import ConfigError
from interloper.schema import Schema
from pydantic import BaseModel, Field, create_model, field_validator

from interloper_assets.google_analytics_4.star_schema import schemas
from interloper_assets.google_analytics_4.star_schema.queries import (
    dim_properties_sql,
    dim_users_sql,
    fact_events_sql,
    fact_items_sql,
    fact_page_views_sql,
    fact_refunds_sql,
    fact_sessions_sql,
    fact_transactions_sql,
    quality_daily_sql,
)

PYTHON_TYPE: dict[str, type] = {"string": str, "int": int, "float": float, "bool": bool}
NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,250}$")
# fact_transactions reads the purchases of this many days around the day it builds: the diagnostics count
# a resend within it, and a key bought in the days before opens no row even before those days are stored.
RESEND_WINDOW_DAYS = 7
RESEND_OFFSETS = tuple(range(-RESEND_WINDOW_DAYS, RESEND_WINDOW_DAYS + 1))


class Parameter(BaseModel):
    """An event parameter or user property promoted to a typed column of ``fact_events``."""

    name: str = Field(description="The parameter key as GA4 exports it.")
    type: Literal["string", "int", "float", "bool"] = Field(default="string", description="The column type.")

    @field_validator("name")
    @classmethod
    def _column_name(cls, value: str) -> str:
        if not NAME.match(value):
            raise ValueError(f"'{value}' cannot be a column name")
        return value


def _property(upstream: il.Upstream) -> str:
    """The GA4 property an upstream belongs to: its export source's discriminator.

    Args:
        upstream: The bound ``events`` reference.

    Returns:
        The property id.

    Raises:
        ConfigError: If the upstream belongs to no property.
    """
    source = upstream.asset.source
    property_id = source.discriminator if source is not None else None
    if property_id is None:
        raise ConfigError(f"Upstream '{upstream.asset.key}' belongs to no GA4 property")
    return property_id


def _warehouse(asset: il.Asset) -> DatabaseDestination:
    """The warehouse an asset of this source is stored in; ``dim_users`` and ``dim_properties`` read it.

    Args:
        asset: One of this source's assets.

    Returns:
        Its destination.

    Raises:
        ConfigError: If the destination is not a warehouse.
    """
    destination = asset.default_destination
    if not isinstance(destination, DatabaseDestination):
        raise ConfigError(f"Asset '{asset.key}' needs a warehouse destination, not '{destination.key}'")
    return destination


@il.source(
    tags=["Analytics"],
    icon="logos:google-analytics",
    maturity="alpha",
    group="google_analytics4_export",
    dataset="google_analytics_4",
)
class GoogleAnalytics4StarSchema(il.Source):
    """One GA4 property's export as stored, day-partitioned fact tables.

    Bind it to one ``google_analytics4_export`` source and set ``property_id``
    to the same property, so its tables are ``fact_events__<property_id>`` and
    several properties share the dataset. ``fact_events`` reads the export
    shard of its day; ``fact_sessions`` reads ``fact_events`` on its day and
    the next, since a session belongs to the day it started. Queries read the
    stored tables, never the export.
    """

    property_id: str | None = il.InputField(
        default=None,
        discriminator=True,
        description="The GA4 property this star schema covers: its tables are written as <table>__<property_id>",
    )
    timezone: str | None = il.InputField(
        default=None,
        description="IANA time zone of the property's reports, for event_at_local; NULL without it",
    )
    event_parameters: list[Parameter] = il.JsonField(
        default_factory=list,
        description="Event parameters promoted to typed columns ep_<name> of fact_events",
    )
    user_properties: list[Parameter] = il.JsonField(
        default_factory=list,
        description="User properties promoted to typed columns up_<name> of fact_events",
    )

    def asset_schema(self, asset: il.Asset) -> type[Schema] | None:
        """The schema an asset publishes: ``fact_events`` gains a column per promoted parameter.

        Args:
            asset: One of this source's assets.

        Returns:
            The asset's schema, extended for ``fact_events``.
        """
        declared = type(asset).schema
        if asset.key != "fact_events" or declared is None:
            return declared
        columns: dict[str, Any] = {}
        for prefix, scope, parameters in (
            ("ep", "Event parameter", self.event_parameters),
            ("up", "User property", self.user_properties),
        ):
            for parameter in parameters:
                description = f'{scope} "{parameter.name}", as {parameter.type}; configured on the star schema.'
                columns[f"{prefix}_{parameter.name}"] = (
                    PYTHON_TYPE[parameter.type] | None,
                    Field(default=None, description=description),
                )
        return create_model(f"FactEvents{self.property_id or ''}", __base__=declared, **columns)

    @il.sql_asset(
        compute=il.Sql("bigquery"),
        storage=il.Table(incremental=True, cluster_by=("event_name",)),
        schema=schemas.FactEvents,
        tags=["Fact"],
        partitioning=il.TimePartitionConfig(column="event_date", allow_window=True),
        relations={"events": il.Relation("asset", "google_analytics4_export.events")},
    )
    def fact_events(self, context: il.ExecutionContext, events: il.Upstream) -> str:
        """Events of one property, one row per event, built from the export shard of each day.

        Key: event_key.
        """
        return fact_events_sql(
            events.data.name,
            _property(events),
            context.partition_date,
            self.timezone,
            [(p.name, p.type) for p in self.event_parameters],
            [(p.name, p.type) for p in self.user_properties],
        )

    @il.sql_asset(
        compute=il.Sql("bigquery"),
        storage=il.Table(incremental=True, cluster_by=("session_key",), input_offsets=(-1, 0, 1)),
        schema=schemas.FactSessions,
        tags=["Fact"],
        partitioning=il.TimePartitionConfig(column="session_start_date", allow_window=True),
    )
    def fact_sessions(self, context: il.ExecutionContext, fact_events: il.Upstream) -> str:
        """Sessions of one property, one row per session under the day of its first event.

        Key: session_key.
        """
        return fact_sessions_sql(fact_events.data.name, context.partition_date, self.timezone)

    @il.sql_asset(
        compute=il.Sql("bigquery"),
        storage=il.Table(incremental=True, cluster_by=("page_path",), input_offsets=(-1, 0, 1)),
        schema=schemas.FactPageViews,
        tags=["Fact"],
        partitioning=il.TimePartitionConfig(column="event_date", allow_window=True),
    )
    def fact_page_views(self, context: il.ExecutionContext, fact_events: il.Upstream) -> str:
        """Page and screen views of one property, with the previous and next page of their session.

        Key: event_key.
        """
        return fact_page_views_sql(fact_events.data.name, context.partition_date)

    @il.sql_asset(
        compute=il.Sql("bigquery"),
        storage=il.Table(incremental=True, cluster_by=("event_name",)),
        schema=schemas.FactItems,
        tags=["Fact"],
        partitioning=il.TimePartitionConfig(column="event_date", allow_window=True),
    )
    def fact_items(self, context: il.ExecutionContext, fact_events: il.Upstream) -> str:
        """Items of one property's events, one row per event and entry of its items array.

        Key: event_key, item_index.
        """
        return fact_items_sql(fact_events.data.name, context.partition_date)

    @il.sql_asset(
        compute=il.Sql("bigquery"),
        storage=il.Table(
            incremental=True,
            cluster_by=("transaction_key",),
            input_offsets=RESEND_OFFSETS,
        ),
        schema=schemas.FactTransactions,
        tags=["Fact"],
        partitioning=il.TimePartitionConfig(column="transaction_date", allow_window=True),
    )
    def fact_transactions(self, context: il.ExecutionContext, fact_events: il.Upstream) -> str:
        """Transactions of one property, one row per transaction under the day of its first purchase.

        A transaction id sent again later keeps its first day: a key already stored on an earlier day, or
        bought in the week before, opens no row. Refunds are in fact_refunds, joined on transaction_key.
        Key: transaction_key.
        """
        asset = self.fact_transactions
        destination = _warehouse(asset)
        table, dataset = asset.table, asset.dataset or None
        stored = destination.qualified_name(table, dataset) if destination.has_table(table, dataset) else None
        return fact_transactions_sql(fact_events.data.name, context.partition_date, RESEND_WINDOW_DAYS, stored)

    @il.sql_asset(
        compute=il.Sql("bigquery"),
        storage=il.Table(incremental=True, cluster_by=("transaction_key",)),
        schema=schemas.FactRefunds,
        tags=["Fact"],
        partitioning=il.TimePartitionConfig(column="event_date", allow_window=True),
    )
    def fact_refunds(self, context: il.ExecutionContext, fact_events: il.Upstream) -> str:
        """Refunds of one property, one row per refund event on the day it happened.

        Net revenue of a transaction is its fact_transactions revenue minus the sum of its refund_value here.
        Key: event_key.
        """
        return fact_refunds_sql(fact_events.data.name, context.partition_date)

    @il.sql_asset(
        compute=il.Sql("bigquery"),
        storage=il.Table(incremental=True, cluster_by=("user_key",), partition_by="first_touch_date"),
        schema=schemas.DimUsers,
        tags=["Dimension"],
    )
    def dim_users(self, context: il.ExecutionContext, fact_events: il.Upstream) -> str:
        """Users of one property with first touch, first seen date and first-user source; no counts.

        Stored partitioned by first_touch_date. The last day seen and the last user id of a user are in
        fact_sessions (MAX(session_start_date), the latest last_user_id).

        Key: user_key.
        """
        asset = self.dim_users
        destination = _warehouse(asset)
        table, dataset = asset.table, asset.dataset or None
        built = destination.partition_modified(destination.table_parts(table, dataset), None)
        if context.metadata.get("force") or built is None:
            return dim_users_sql(fact_events.data.name, None, None, self.timezone)
        days = destination.changed_days(fact_events.data.parts, built)
        stored = destination.qualified_name(table, dataset)
        return dim_users_sql(fact_events.data.name, stored if days is not None else None, days, self.timezone)

    @il.sql_view(
        compute=il.Sql("bigquery"),
        schema=schemas.DimProperties,
        tags=["Dimension"],
        relations={"events": il.Relation("asset", "google_analytics4_export.events")},
    )
    def dim_properties(self, events: il.Upstream) -> str:
        """The property this star schema covers, as configured.

        Key: property_id.
        """
        asset = self.dim_properties
        project, dataset, _ = _warehouse(asset).table_parts(asset.table, asset.dataset or None)
        raw_project, raw_dataset, _ = events.data.parts
        return dim_properties_sql(
            _property(events), f"{raw_project}.{raw_dataset}", self.timezone, self.start, f"{project}.{dataset}"
        )

    @il.sql_asset(
        compute=il.Sql("bigquery"),
        storage=il.Table(incremental=True),
        schema=schemas.QualityDaily,
        tags=["Fact"],
        partitioning=il.TimePartitionConfig(column="event_date", allow_window=True),
    )
    def quality_daily(self, context: il.ExecutionContext, fact_events: il.Upstream) -> str:
        """Daily volumes and personal-data counts of one property's events, one row per day with events.

        Key: event_date.
        """
        return quality_daily_sql(fact_events.data.name, context.partition_date)
