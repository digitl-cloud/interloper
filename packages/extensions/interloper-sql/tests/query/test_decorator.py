"""Tests for the ibis_view and ibis_asset decorators."""

from __future__ import annotations

import ibis
import interloper as il

from interloper_sql import Ibis, ibis_asset, ibis_view


def test_ibis_view_builds_an_ibis_view_with_the_function_as_data():
    @ibis_view(tags=["Fact"])
    def totals(orders: il.Upstream) -> ibis.Table:
        return orders.data

    assert totals.compute == Ibis() and isinstance(totals.storage, il.View)
    assert totals.key == "totals"
    assert totals.tags == ["Fact"]
    assert totals.relations["orders"].key == "orders"


def test_the_bare_form_builds_an_ibis_view_too():
    @ibis_view
    def totals(orders: il.Upstream) -> ibis.Table:
        return orders.data

    assert totals.compute == Ibis() and isinstance(totals.storage, il.View)
    assert totals.key == "totals"


class Campaign(il.Schema):
    campaign_id: str | None


def test_ibis_asset_is_an_ibis_query_stored_as_a_table():
    @ibis_asset(schema=Campaign, tags=["Dimension"])
    def campaigns(rows: il.Upstream) -> ibis.Table:
        return rows.data

    assert campaigns.compute == Ibis()
    assert isinstance(campaigns.storage, il.Table)
    assert campaigns.tags == ["Dimension"]
