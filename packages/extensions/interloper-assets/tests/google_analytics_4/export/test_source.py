"""Tests for the GA4 export source: a reference to the export, bound to BigQuery only."""

from __future__ import annotations

from typing import ClassVar

import interloper as il
import pytest
from interloper.destination import DatabaseDestination
from interloper.errors import ConfigError

from interloper_assets.google_analytics_4.export.source import GoogleAnalytics4Export


class RecordingWarehouse(DatabaseDestination):
    key: ClassVar[str] = "bigquery_destination"
    dialect: ClassVar[str | None] = "bigquery"

    def insert(self, table, dataset, data, context):
        pass

    def delete(self, table, dataset, where):
        pass

    def select(self, table, dataset, where):
        return []

    def count(self, table, dataset, column):
        return {}

    def has_table(self, table, dataset):
        return True

    def table_parts(self, table, dataset):
        return ("proj", dataset or "main", table)

    def qualified_name(self, table, dataset):
        return f"`{'.'.join(self.table_parts(table, dataset))}`"


class DuckLike(RecordingWarehouse):
    dialect: ClassVar[str | None] = "duckdb"


def test_the_events_reference_lives_in_the_property_dataset():
    source = GoogleAnalytics4Export(property_id="123")
    assert source.events.table == "events_*"
    assert source.events.dataset == "analytics_123"
    assert isinstance(source.events.storage, il.External)


def test_the_source_binds_bigquery_destinations_only():
    assert GoogleAnalytics4Export.relations["destinations"].keys == ["bigquery_destination"]
    with pytest.raises(ConfigError, match="does not accept"):
        GoogleAnalytics4Export(property_id="123", destinations=[DuckLike(id="duck")])
