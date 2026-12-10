"""Dashboards: create, read back, rename, add and remove widgets, delete.

A dashboard belongs to an organisation; every read takes it, and a row of
another organisation reads as missing, the store's idiom for keeping ids from
acting as oracles.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import Engine
from sqlmodel import col, select

from interloper_db.errors import NotFoundError
from interloper_db.models import Dashboard
from interloper_db.session import commit, save, session_scope


class DashboardStore:
    """Store methods for dashboards."""

    def __init__(self, engine: Engine) -> None:
        """Bind the facet to what it works through.

        Args:
            engine: Engine the facet opens its sessions on.
        """
        self._engine = engine

    def list(self, org_id: UUID) -> Sequence[Dashboard]:
        """An organisation's dashboards, most recently updated first.

        Args:
            org_id: Organisation UUID.

        Returns:
            The dashboards.
        """
        statement = (
            select(Dashboard)
            .where(Dashboard.org_id == org_id)
            .order_by(col(Dashboard.updated_at).desc(), col(Dashboard.created_at).desc(), col(Dashboard.id))
        )
        with session_scope(self._engine) as session:
            return list(session.exec(statement).all())

    def get(self, dashboard_id: UUID, org_id: UUID) -> Dashboard:
        """Load one of an organisation's dashboards.

        Args:
            dashboard_id: The dashboard UUID.
            org_id: Organisation the dashboard must belong to.

        Returns:
            The row.

        Raises:
            NotFoundError: If no dashboard with this id belongs to that organisation.
        """
        with session_scope(self._engine) as session:
            row = session.get(Dashboard, dashboard_id)
            if row is None or row.org_id != org_id:
                raise NotFoundError(f"Dashboard {dashboard_id} not found")
            return row

    def create(self, org_id: UUID, name: str, created_by: UUID | None = None) -> Dashboard:
        """Create an empty dashboard.

        Args:
            org_id: Organisation the dashboard belongs to.
            name: Its name.
            created_by: Profile UUID of the member creating it, if known.

        Returns:
            The created row.
        """
        with session_scope(self._engine) as session:
            row = Dashboard(org_id=org_id, name=name, created_by=created_by)
            save(session, row)
            return row

    def rename(self, dashboard_id: UUID, org_id: UUID, name: str) -> Dashboard:
        """Rename a dashboard.

        Args:
            dashboard_id: The dashboard UUID.
            org_id: Organisation the dashboard must belong to.
            name: The new name.

        Returns:
            The updated row.
        """
        with session_scope(self._engine) as session:
            row = self._lock(session, dashboard_id, org_id)
            row.name = name
            save(session, row)
            return row

    def delete(self, dashboard_id: UUID, org_id: UUID) -> None:
        """Delete a dashboard.

        Args:
            dashboard_id: The dashboard UUID.
            org_id: Organisation the dashboard must belong to.
        """
        with session_scope(self._engine) as session:
            session.delete(self._lock(session, dashboard_id, org_id))
            commit(session)

    def add_widget(self, dashboard_id: UUID, org_id: UUID, title: str, chart: str, recipe: dict[str, Any]) -> Dashboard:
        """Append a widget to a dashboard.

        Args:
            dashboard_id: The dashboard UUID.
            org_id: Organisation the dashboard must belong to.
            title: The widget's title.
            chart: How the widget is drawn: ``kpi``, ``line``, ``bar``, ``table`` or ``lineage``.
            recipe: The recipe the widget runs, as a JSON object.

        Returns:
            The updated row; the new widget is its last, with a generated id.
        """
        widget = {"id": uuid4().hex, "title": title, "chart": chart, "recipe": recipe}
        with session_scope(self._engine) as session:
            row = self._lock(session, dashboard_id, org_id)
            row.widgets = [*row.widgets, widget]
            save(session, row)
            return row

    def remove_widget(self, dashboard_id: UUID, org_id: UUID, widget_id: str) -> Dashboard:
        """Remove a widget from a dashboard.

        Args:
            dashboard_id: The dashboard UUID.
            org_id: Organisation the dashboard must belong to.
            widget_id: The widget's id.

        Returns:
            The updated row.

        Raises:
            NotFoundError: If the dashboard has no such widget.
        """
        with session_scope(self._engine) as session:
            row = self._lock(session, dashboard_id, org_id)
            remaining = [widget for widget in row.widgets if widget["id"] != widget_id]
            if len(remaining) == len(row.widgets):
                raise NotFoundError(f"Widget {widget_id} not found")
            row.widgets = remaining
            save(session, row)
            return row

    @staticmethod
    def _lock(session: Any, dashboard_id: UUID, org_id: UUID) -> Dashboard:
        """Load a dashboard for a write, holding its row for the rest of the transaction.

        Args:
            session: The open session.
            dashboard_id: The dashboard UUID.
            org_id: Organisation the dashboard must belong to.

        Returns:
            The row.

        Raises:
            NotFoundError: If no dashboard with this id belongs to that organisation.
        """
        row = session.get(Dashboard, dashboard_id, with_for_update=True)
        if row is None or row.org_id != org_id:
            raise NotFoundError(f"Dashboard {dashboard_id} not found")
        return row
