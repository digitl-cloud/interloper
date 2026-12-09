"""Tests for ``interloper_db.store.insights.health``."""

from __future__ import annotations

from uuid import uuid4

import interloper as il

from interloper_db.store import ComponentRef
from interloper_db.store.components import ComponentStatus
from interloper_db.store.insights.health import Attention, KindInventory


def _ref(
    kind: str, *, parent_id: str | None = None, enabled: bool = True, status: ComponentStatus = ComponentStatus.OK
) -> ComponentRef:
    """Build a ref with the given facts.

    Args:
        kind: The component kind.
        parent_id: The id of the source owning it.
        enabled: Whether it is enabled.
        status: Its status.

    Returns:
        The ref, under a fresh id.
    """
    return ComponentRef(
        id=str(uuid4()),
        kind=kind,
        key=kind,
        source_key=None,
        parent_id=parent_id,
        enabled=enabled,
        collection=il.Collection(),
        status=status,
        name=None,
        start=None,
    )


class TestAttention:
    def test_a_drifted_source_covers_its_assets_and_a_stray_asset_stands_alone(self):
        gone = _ref("source", status=ComponentStatus.MISSING)
        live = _ref("source")
        covered = _ref("asset", parent_id=gone.id, status=ComponentStatus.MISSING)
        stray = _ref("asset", parent_id=live.id, status=ComponentStatus.DISABLED)
        fine = _ref("asset", parent_id=live.id)

        drifted = Attention.drifted([gone, live, covered, stray, fine], set())

        assert drifted == {gone.id: ComponentStatus.MISSING, stray.id: ComponentStatus.DISABLED}

    def test_an_unreadable_payload_drifts_though_its_ref_says_ok(self):
        connection = _ref("connection")

        assert Attention.drifted([connection], {connection.id}) == {connection.id: ComponentStatus.UNREADABLE}


class TestKindInventory:
    def test_each_kind_counts_by_state_and_unlisted_kinds_stay_out(self):
        failing = _ref("job")
        refs = [
            _ref("job"),
            failing,
            _ref("job", status=ComponentStatus.MISSING),
            _ref("job", enabled=False),
            _ref("matcher"),
        ]

        inventory = {row.kind: row for row in KindInventory.from_refs(refs, {failing.id}, set())}

        assert "matcher" not in inventory
        job = inventory["job"]
        assert (job.total, job.healthy, job.failing, job.attention, job.disabled) == (4, 1, 1, 1, 1)

    def test_an_unreadable_component_needs_attention(self):
        connection = _ref("connection")

        inventory = {row.kind: row for row in KindInventory.from_refs([connection], set(), {connection.id})}

        counted = inventory["connection"]
        assert (counted.total, counted.healthy, counted.attention) == (1, 0, 1)
