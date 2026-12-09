"""Tests for ``interloper_toolkit.lineage``."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

import pytest
from interloper_db import engine as engine_module
from interloper_db.models import Component, ComponentRelation
from interloper_db.store import Store
from sqlalchemy import event
from sqlmodel import Session

from interloper_toolkit import ToolkitContext, lineage


def _seed_chain(org_id: UUID) -> dict[str, Any]:
    """Seed source→assets a→b→c (b depends on a, c depends on b).

    Returns:
        The seeded component ids, keyed by asset key.

    """
    source = Component(org_id=org_id, kind="source", key="facebook_ads")
    a = Component(org_id=org_id, kind="asset", key="a", parent_id=source.id)
    b = Component(org_id=org_id, kind="asset", key="b", parent_id=source.id)
    c = Component(org_id=org_id, kind="asset", key="c", parent_id=source.id)
    deps = [
        ComponentRelation(from_id=b.id, to_id=a.id, relation="a", org_id=org_id, from_kind="asset", to_kind="asset"),
        ComponentRelation(from_id=c.id, to_id=b.id, relation="b", org_id=org_id, from_kind="asset", to_kind="asset"),
    ]
    ids = {"source": source.id, "a": a.id, "b": b.id, "c": c.id}
    with Session(engine_module.get_engine()) as session:
        session.add_all([source, a, b, c, *deps])
        session.commit()
    return ids


class TestLineage:
    def test_full_upstream_lineage_walks_the_chain(self, ctx: ToolkitContext):
        ids = _seed_chain(ctx.org_id)

        result = lineage.get_full_lineage(ctx, str(ids["c"]), direction="upstream")

        assert result.status == "success"
        assert result.lineage_count == 2
        assert [(item.asset_key, item.depth) for item in result.lineage] == [("b", 1), ("a", 2)]

    def test_impact_analysis_groups_downstream_by_source(self, ctx: ToolkitContext):
        ids = _seed_chain(ctx.org_id)

        result = lineage.impact_analysis(ctx, str(ids["a"]))

        assert result.status == "success"
        assert result.total_affected == 2
        assert {i.asset_key for i in result.by_source["facebook_ads"]} == {"b", "c"}

    @pytest.mark.parametrize(
        "call",
        [
            lambda ctx, aid: lineage.get_upstream(ctx, aid),
            lambda ctx, aid: lineage.get_downstream(ctx, aid),
            lambda ctx, aid: lineage.get_full_lineage(ctx, aid),
            lambda ctx, aid: lineage.impact_analysis(ctx, aid),
        ],
    )
    def test_another_orgs_asset_is_not_found(self, ctx: ToolkitContext, call: Any):
        ids = _seed_chain(org_id=uuid4())

        result = call(ctx, str(ids["c"]))

        assert result.status == "error"
        assert result.error == f"Asset {ids['c']} not found"

    def test_an_id_that_is_no_uuid_is_not_found(self, ctx: ToolkitContext):
        _seed_chain(ctx.org_id)

        result = lineage.get_upstream(ctx, "nope")

        assert result.status == "error"
        assert result.error == "Asset nope not found"

    def test_get_upstream_reports_relation_name(
        self, ctx: ToolkitContext, store: Store, create_source: Callable[[UUID, str], Component]
    ):
        shop = create_source(ctx.org_id, "shop_source")
        finance = create_source(ctx.org_id, "finance_source")
        orders = next(child for child in shop.children if child.key == "orders")
        revenue = next(child for child in finance.children if child.key == "revenue")
        store.relations.add(revenue.id, relation="orders", to_id=orders.id)

        result = lineage.get_upstream(ctx, str(revenue.id))

        assert result.status == "success"
        assert [(edge.relation, edge.asset_id) for edge in result.upstream] == [("orders", str(orders.id))]

    def test_get_downstream_reports_the_relation_it_is_read_through(
        self, ctx: ToolkitContext, store: Store, create_source: Callable[[UUID, str], Component]
    ):
        shop = create_source(ctx.org_id, "shop_source")
        finance = create_source(ctx.org_id, "finance_source")
        orders = next(child for child in shop.children if child.key == "orders")
        revenue = next(child for child in finance.children if child.key == "revenue")
        store.relations.add(revenue.id, relation="orders", to_id=orders.id)

        result = lineage.get_downstream(ctx, str(orders.id))

        assert result.status == "success"
        edge = next(edge for edge in result.downstream if edge.asset_id == str(revenue.id))
        assert (edge.relation, edge.asset_key, edge.source_id) == ("orders", "revenue", str(finance.id))

    def test_get_upstream_follows_automatic_edges(
        self, ctx: ToolkitContext, create_source: Callable[[UUID, str], Component]
    ):
        shop = create_source(ctx.org_id, "shop_source")
        finance = create_source(ctx.org_id, "finance_source")
        orders = next(child for child in shop.children if child.key == "orders")
        revenue = next(child for child in finance.children if child.key == "revenue")

        result = lineage.get_upstream(ctx, str(revenue.id))

        assert result.status == "success"
        assert [(edge.relation, edge.asset_id) for edge in result.upstream] == [("orders", str(orders.id))]

    def test_cross_source_dependencies_counts_automatic_edges(
        self, ctx: ToolkitContext, create_source: Callable[[UUID, str], Component]
    ):
        create_source(ctx.org_id, "shop_source")
        create_source(ctx.org_id, "finance_source")

        result = lineage.cross_source_dependencies(ctx)

        assert result.status == "success"
        assert result.cross_source_count == 1

    def test_lineage_ignores_non_asset_relations(
        self, ctx: ToolkitContext, store: Store, create_source: Callable[[UUID, str], Component]
    ):
        shop = create_source(ctx.org_id, "shop_source")
        finance = create_source(ctx.org_id, "finance_source")
        orders = next(child for child in shop.children if child.key == "orders")
        revenue = next(child for child in finance.children if child.key == "revenue")
        bq = store.components.create(ctx.org_id, kind="destination", key="bq")
        store.relations.add(revenue.id, relation="orders", to_id=orders.id)
        store.relations.add(finance.id, relation="destinations", to_id=bq.id)

        result = lineage.get_full_lineage(ctx, str(revenue.id), direction="upstream")

        assert result.status == "success"
        assert result.lineage_count == 1
        assert all(item.asset_key for item in result.lineage)


def test_lineage_outputs_keep_their_shape(ctx: ToolkitContext):
    ids = _seed_chain(ctx.org_id)
    solo = Component(org_id=ctx.org_id, kind="asset", key="solo")
    solo_id = str(solo.id)
    reads_solo = ComponentRelation(
        from_id=ids["a"], to_id=solo.id, relation="solo", org_id=ctx.org_id, from_kind="asset", to_kind="asset"
    )
    with Session(engine_module.get_engine()) as session:
        session.add_all([solo, reads_solo])
        session.commit()
    source_id = str(ids["source"])

    upstream = lineage.get_upstream(ctx, str(ids["a"]))
    full = lineage.get_full_lineage(ctx, str(ids["c"]), "upstream")
    crossing = lineage.cross_source_dependencies(ctx)

    assert upstream.model_dump() == {
        "status": "success",
        "asset_id": str(ids["a"]),
        "upstream": [{"asset_id": solo_id, "relation": "solo", "asset_key": "solo", "source_id": "None"}],
    }
    assert full.status == "success"
    assert crossing.status == "success"
    assert [item.model_dump() for item in full.lineage] == [
        {"asset_id": str(ids["b"]), "depth": 1, "asset_key": "b", "source_id": source_id, "source_key": "facebook_ads"},
        {"asset_id": str(ids["a"]), "depth": 2, "asset_key": "a", "source_id": source_id, "source_key": "facebook_ads"},
        {"asset_id": solo_id, "depth": 3, "asset_key": "solo", "source_id": "", "source_key": ""},
    ]
    assert crossing.cross_source_count == 0


def test_lineage_statements_do_not_grow_with_edges(ctx: ToolkitContext):
    sent: list[str] = []

    def record(_connection: Any, _cursor: Any, statement: str, *_: Any) -> None:
        sent.append(statement)

    def statements_for_upstream_chain(length: int) -> int:
        org_id = uuid4()
        source = Component(org_id=org_id, kind="source", key="facebook_ads")
        assets = [Component(org_id=org_id, kind="asset", key=f"a{i}", parent_id=source.id) for i in range(length + 1)]
        edges = [
            ComponentRelation(
                from_id=assets[i].id,
                to_id=assets[i + 1].id,
                relation="up",
                org_id=org_id,
                from_kind="asset",
                to_kind="asset",
            )
            for i in range(length)
        ]
        with Session(engine_module.get_engine()) as session:
            session.add_all([source, *assets, *edges])
            session.commit()
            first_id = assets[0].id
        sent.clear()
        engine = engine_module.get_engine()
        event.listen(engine, "before_cursor_execute", record)
        try:
            result = lineage.get_full_lineage(dataclasses.replace(ctx, org_id=org_id), str(first_id))
        finally:
            event.remove(engine, "before_cursor_execute", record)
        assert result.status == "success"
        assert result.lineage_count == length
        return len(sent)

    assert statements_for_upstream_chain(2) == statements_for_upstream_chain(6)
