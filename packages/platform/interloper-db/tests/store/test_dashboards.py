"""Tests for ``interloper_db.store.dashboards``."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from sqlmodel import Session

from interloper_db import NotFoundError
from interloper_db.models import Dashboard
from interloper_db.store import Store

RECIPE = {"metrics": ["cost"], "dimensions": ["date"]}


def _member(store: Store) -> tuple[UUID, UUID]:
    profile = store.profiles.upsert(
        issuer="https://accounts.google.com", subject=f"g-{uuid4().hex}", email=f"{uuid4().hex}@example.com", name="U"
    )
    org = store.organisations.create(name="Acme", creator_id=profile.id)
    return org.id, profile.id


class TestDashboards:
    def test_create_list_and_get_newest_updated_first(self, store: Store):
        org_id, user_id = _member(store)
        first = store.dashboards.create(org_id, "First", user_id)
        second = store.dashboards.create(org_id, "Second")
        with Session(store.engine) as session:
            for row_id, moment in (
                (first.id, datetime(2026, 1, 1, tzinfo=UTC)),
                (second.id, datetime(2026, 1, 2, tzinfo=UTC)),
            ):
                row = session.get(Dashboard, row_id)
                assert row is not None
                row.updated_at = moment
                session.add(row)
            session.commit()

        assert [d.id for d in store.dashboards.list(org_id)] == [second.id, first.id]
        assert store.dashboards.get(first.id, org_id).created_by == user_id
        assert store.dashboards.get(first.id, org_id).widgets == []

    def test_another_organisation_reads_it_as_missing(self, store: Store):
        org_id, _ = _member(store)
        other_org, _ = _member(store)
        row = store.dashboards.create(org_id, "Mine")

        with pytest.raises(NotFoundError, match=f"{row.id} not found"):
            store.dashboards.get(row.id, other_org)
        with pytest.raises(NotFoundError):
            store.dashboards.rename(row.id, other_org, "x")
        with pytest.raises(NotFoundError):
            store.dashboards.delete(row.id, other_org)
        with pytest.raises(NotFoundError):
            store.dashboards.add_widget(row.id, other_org, "t", "kpi", RECIPE)
        assert store.dashboards.list(other_org) == []

    def test_rename(self, store: Store):
        org_id, _ = _member(store)
        row = store.dashboards.create(org_id, "Old")

        assert store.dashboards.rename(row.id, org_id, "New").name == "New"

    def test_widgets_are_added_with_ids_and_removed(self, store: Store):
        org_id, _ = _member(store)
        row = store.dashboards.create(org_id, "D")

        store.dashboards.add_widget(row.id, org_id, "Cost", "kpi", RECIPE)
        saved = store.dashboards.add_widget(row.id, org_id, "Trend", "line", RECIPE)

        assert [w["title"] for w in saved.widgets] == ["Cost", "Trend"]
        assert saved.widgets[0]["id"] != saved.widgets[1]["id"]
        assert saved.widgets[1] == {"id": saved.widgets[1]["id"], "title": "Trend", "chart": "line", "recipe": RECIPE}

        left = store.dashboards.remove_widget(row.id, org_id, saved.widgets[0]["id"])

        assert [w["title"] for w in left.widgets] == ["Trend"]
        with pytest.raises(NotFoundError, match="Widget nope not found"):
            store.dashboards.remove_widget(row.id, org_id, "nope")

    def test_delete(self, store: Store):
        org_id, _ = _member(store)
        row = store.dashboards.create(org_id, "D")

        store.dashboards.delete(row.id, org_id)

        with pytest.raises(NotFoundError):
            store.dashboards.get(row.id, org_id)
