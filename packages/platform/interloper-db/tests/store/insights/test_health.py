"""Tests for ``interloper_db.store.insights.health``."""

from __future__ import annotations

import datetime as dt
from uuid import UUID, uuid4

import interloper as il
from sqlalchemy import create_engine

from interloper_db.models import Component
from interloper_db.store import ComponentRef
from interloper_db.store.collection import Collection
from interloper_db.store.components import ComponentStatus
from interloper_db.store.insights.failures import ErrorGroup
from interloper_db.store.insights.health import Attention, JobHealth, KindInventory

_NOW = dt.datetime(2026, 6, 4, 12, tzinfo=dt.UTC)
_COLLECTION = Collection(create_engine("sqlite://"), il.Catalog.from_assets([]), uuid4())


def _ref(
    kind: str,
    *,
    key: str | None = None,
    parent_id: str | None = None,
    enabled: bool = True,
    status: ComponentStatus = ComponentStatus.OK,
) -> ComponentRef:
    """Build a ref with the given facts.

    Args:
        kind: The component kind.
        key: Its key; the kind when left out.
        parent_id: The id of the source owning it.
        enabled: Whether it is enabled.
        status: Its status.

    Returns:
        The ref, under a fresh id.
    """
    return ComponentRef(
        id=str(uuid4()),
        kind=kind,
        key=key or kind,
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

    def test_attention_names_its_component_by_reference(self):
        connection, job = _ref("connection"), _ref("job")
        row = Component(
            id=UUID(connection.id),
            org_id=uuid4(),
            kind="connection",
            key="connection",
            state={"last_renewal_error": "token revoked\nmore"},
        )
        on_job = ErrorGroup(UUID(job.id), None, None, _NOW, _NOW, uuid4(), "boom", terminal_failures=1)
        on_asset = ErrorGroup(None, "orders", None, _NOW, _NOW, uuid4(), "boom", terminal_failures=1)
        overdue = JobHealth(job, True, None, None, _NOW, True, None)

        [renewal] = Attention.from_connections([row], _COLLECTION)
        grouped = Attention.from_error_groups([on_job, on_asset], {job.id: job})
        [late] = Attention.from_overdue([overdue])

        assert renewal.component is not None
        assert renewal.component.id == connection.id
        assert [item.component for item in grouped] == [job, None]
        assert late.component is job

    def test_drift_items_come_in_qualified_key_order(self):
        zeta, alpha = _ref("source", key="zeta"), _ref("source", key="alpha")
        statuses = {zeta.id: ComponentStatus.MISSING, alpha.id: ComponentStatus.DISABLED}

        items = Attention.from_drift(statuses, {zeta.id: zeta, alpha.id: alpha})

        assert [(item.component, item.status) for item in items] == [
            (alpha, ComponentStatus.DISABLED),
            (zeta, ComponentStatus.MISSING),
        ]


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
