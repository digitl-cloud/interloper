"""Tests for the campaign semantic layer: one editable reference the app writes and the recipe engine reads."""

from __future__ import annotations

from pathlib import Path

import interloper as il
import pytest

from interloper_assets.campaign.semantic_layer.schemas import MetricDefinitions
from interloper_assets.campaign.semantic_layer.source import CampaignSemanticLayer


def test_key_and_dataset() -> None:
    source = CampaignSemanticLayer()
    assert CampaignSemanticLayer.key == "campaign_semantic_layer"
    assert [(asset.key, asset.dataset) for asset in source.assets] == [("metric_definitions", "campaign")]


def test_metric_definitions_is_an_editable_reference_with_described_fields() -> None:
    asset = CampaignSemanticLayer.metric_definitions
    assert asset.editable and asset.schema is MetricDefinitions and asset.partitioning is None
    fields = MetricDefinitions.model_fields
    assert list(fields) == [
        "kind",
        "platform",
        "source_metric",
        "metric",
        "label",
        "numerator",
        "denominator",
        "scale",
        "description",
    ]
    assert all(field.description for field in fields.values())
    assert {spec.name: spec.type for spec in MetricDefinitions.field_specs()}["scale"] is float


def test_a_run_creates_no_table(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("interloper_duckdb")
    warehouse = duckdb.DuckDBDestination(
        id="warehouse", connection=duckdb.DuckDBConnection(id="duckdb", database=str(tmp_path / "test.duckdb"))
    )
    source = CampaignSemanticLayer(destinations=[warehouse])

    il.DAG(source).materialize()

    assert not warehouse.has_table("metric_definitions", "campaign")
