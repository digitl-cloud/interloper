"""Tests for ``interloper.component.ref``."""

from __future__ import annotations

import copy
from typing import Any

import interloper as il
from tests.conftest import LazyCollection


class Shop(il.Source):
    """Source with one asset."""

    class Orders(il.Asset):
        """One order row."""

        def data(self, context: il.ExecutionContext) -> Any:  # pragma: no cover
            return []


def _ref(component: il.Component) -> il.ComponentRef:
    ref = LazyCollection(component).get(component.id)
    assert isinstance(ref, il.ComponentRef)
    return ref


def test_a_ref_answers_identity_like_the_component() -> None:
    source = Shop()
    asset = source.assets[0]
    assert _ref(asset).identity == asset.identity
    assert _ref(asset).qualified_key == asset.qualified_key
    assert _ref(source).identity.source_key is None


def test_a_ref_names_its_qualified_key_and_id() -> None:
    asset = Shop().assets[0]
    assert repr(_ref(asset)) == f"ComponentRef({asset.qualified_key}#{asset.id[:8]})"


def test_copying_a_ref_returns_it() -> None:
    ref = _ref(Shop())
    assert copy.copy(ref) is ref
    assert copy.deepcopy(ref) is ref
