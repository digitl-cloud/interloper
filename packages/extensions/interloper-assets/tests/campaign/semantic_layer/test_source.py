"""Tests for the campaign semantic layer: one editable reference the app writes and the recipe engine reads."""

from __future__ import annotations

from pathlib import Path

import interloper as il
import pytest

from interloper_assets.campaign.semantic_layer.schemas import CampaignGroups
from interloper_assets.campaign.semantic_layer.source import CampaignSemanticLayer


def test_key_and_dataset() -> None:
    source = CampaignSemanticLayer()
    assert CampaignSemanticLayer.key == "campaign_semantic_layer"
    assert [(asset.key, asset.dataset) for asset in source.assets] == [("campaign_groups", "campaign")]


def test_campaign_groups_is_an_editable_reference_with_described_fields() -> None:
    asset = CampaignSemanticLayer.campaign_groups
    assert asset.editable and asset.schema is CampaignGroups and asset.partitioning is None
    fields = CampaignGroups.model_fields
    assert list(fields) == ["pattern", "campaign_group", "exclude", "priority"]
    assert all(field.description for field in fields.values())


def test_a_run_creates_no_table(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("interloper_duckdb")
    warehouse = duckdb.DuckDBDestination(
        id="warehouse", connection=duckdb.DuckDBConnection(id="duckdb", database=str(tmp_path / "test.duckdb"))
    )
    source = CampaignSemanticLayer(destinations=[warehouse])

    il.DAG(source).materialize()

    assert not warehouse.has_table("campaign_groups", "campaign")
