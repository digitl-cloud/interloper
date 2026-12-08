"""Tests for ``interloper.collection.base``."""

from __future__ import annotations

from typing import Any

import pytest

import interloper as il
from interloper.errors import ConfigError


class Shop(il.Source):
    """Source with two assets."""

    class Orders(il.Asset):
        """One order row."""

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return []

    class Refunds(il.Asset):
        """One refund row."""

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return []


class Fb(il.Source):
    """Source read by a star."""


class Star(il.Source):
    """Source whose asset reads campaigns, so it carries the upstream relation."""

    class Totals(il.Asset):
        """Totals over every campaigns asset."""

        campaigns: list[il.Asset] = il.Relation("asset", "*.campaigns", many=True, optional=True)

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return []


def test_a_collection_holds_its_components_and_what_they_own() -> None:
    source = Shop()
    collection = il.Collection(source)
    for component in (source, *source.assets):
        assert collection.get(component.id) is component
    assert {member.id for member in collection} == {source.id, *(asset.id for asset in source.assets)}


def test_a_collection_of_an_asset_reaches_its_source_but_not_its_siblings() -> None:
    source = Shop()
    collection = il.Collection(source.assets[0])
    assert collection.get(source.id) is source
    assert collection.get(source.assets[1].id) is None


def test_load_returns_the_held_components_in_argument_order() -> None:
    source = Shop()
    orders, refunds = source.assets
    assert il.Collection(source).load(refunds.id, orders.id) == [refunds, orders]


def test_load_refuses_an_id_it_does_not_hold() -> None:
    with pytest.raises(ConfigError, match="missing-id"):
        il.Collection(Shop()).load("missing-id")


def test_held_components_shadow_the_inner_collection() -> None:
    original = Shop()
    replica = original.model_copy()
    collection = il.Collection(replica, collection=il.Collection(original))
    assert collection.get(original.id) is replica
    assert [member.id for member in collection].count(original.id) == 1


def test_the_inner_collection_answers_what_the_outer_does_not_hold() -> None:
    inner_source, outer_source = Shop(), Fb()
    star = Star()
    star.bind(il.UPSTREAM, inner_source)
    collection = il.Collection(outer_source, collection=il.Collection(star, inner_source))
    assert collection.get(star.id) is star
    assert collection.load(star.id, outer_source.id) == [star, outer_source]
    assert collection.bound_ids(star.id, il.UPSTREAM) == [inner_source.id]


def test_bound_ids_reads_a_members_binding() -> None:
    fb, star = Fb(), Star()
    star.bind(il.UPSTREAM, fb)
    collection = il.Collection(star)
    assert collection.bound_ids(star.id, il.UPSTREAM) == [fb.id]
    assert collection.bound_ids("unknown", il.UPSTREAM) == []


def test_assets_by_identity_groups_the_asset_members_once() -> None:
    shop_one, star, shop_two = Shop(), Star(), Shop()
    collection = il.Collection(shop_one, star, shop_two)
    grouped = collection.assets_by_identity()
    assert [(str(identity), [member.id for _, member in members]) for identity, members in grouped.items()] == [
        ("shop.orders", [shop_one.orders.id, shop_two.orders.id]),
        ("shop.refunds", [shop_one.refunds.id, shop_two.refunds.id]),
        ("star.totals", [star.totals.id]),
    ]
    members = list(collection)
    assert all(members[position] is member for group in grouped.values() for position, member in group)
    assert collection.assets_by_identity() is grouped
