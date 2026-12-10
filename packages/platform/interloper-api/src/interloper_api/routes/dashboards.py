"""Dashboards API: an organisation's named sets of widgets, each a chart over a recipe.

Reading needs the viewer role, writing the editor role. A widget's recipe is
validated when it is added; it is run through ``/recipes/run``, a ``lineage``
widget's through ``/recipes/lineage``, which explains the recipe's one metric.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, Response
from interloper_db.models import Dashboard
from interloper_toolkit.recipe import Recipe
from pydantic import BaseModel, field_validator, model_validator

from interloper_api.dependencies import EditorDep, StoreDep, ViewerDep

org_router = APIRouter(prefix="/dashboards", tags=["dashboards"])


# -- Request/Response models ---------------------------------------------------


class WidgetResponse(BaseModel):
    """A widget as a client draws it."""

    id: str
    title: str
    chart: Literal["kpi", "line", "bar", "table", "lineage"]
    recipe: dict[str, Any]


class DashboardResponse(BaseModel):
    """A dashboard with its widgets."""

    id: UUID
    name: str
    widgets: list[WidgetResponse]
    created_by: UUID | None
    created_at: datetime | None
    updated_at: datetime | None

    @classmethod
    def from_dashboard(cls, dashboard: Dashboard) -> DashboardResponse:
        """Project a dashboard row.

        Args:
            dashboard: The row.

        Returns:
            The response model.
        """
        return cls(
            id=dashboard.id,
            name=dashboard.name,
            widgets=[WidgetResponse(**widget) for widget in dashboard.widgets],
            created_by=dashboard.created_by,
            created_at=dashboard.created_at,
            updated_at=dashboard.updated_at,
        )


class DashboardRequest(BaseModel):
    """A dashboard's name, to create or rename one."""

    name: str


class WidgetRequest(BaseModel):
    """A widget to add: a title, how to draw it, and the recipe it runs."""

    title: str
    chart: Literal["kpi", "line", "bar", "table", "lineage"]
    recipe: dict[str, Any]

    @field_validator("recipe")
    @classmethod
    def _valid_recipe(cls, value: dict[str, Any]) -> dict[str, Any]:
        """Check the recipe is one the toolkit accepts.

        Args:
            value: The recipe as sent.

        Returns:
            The recipe, unchanged.
        """
        Recipe.model_validate(value)
        return value

    @model_validator(mode="after")
    def _one_metric_to_explain(self) -> WidgetRequest:
        """Check a lineage widget's recipe names the one metric it explains.

        Returns:
            The request, unchanged.

        Raises:
            ValueError: A lineage widget's recipe names no metric or several.
        """
        if self.chart == "lineage" and len(self.recipe.get("metrics", [])) != 1:
            raise ValueError("a lineage widget's recipe names exactly one metric, the one it explains")
        return self


# -- Routes --------------------------------------------------------------------


@org_router.get("")
def list_dashboards(scope: ViewerDep, store: StoreDep) -> list[DashboardResponse]:
    """List the organisation's dashboards, most recently updated first.

    Args:
        scope: The caller and the organisation the path names, the caller at least a viewer there.
        store: The Store instance.

    Returns:
        The dashboards.
    """
    return [DashboardResponse.from_dashboard(row) for row in store.dashboards.list(scope.organisation.id)]


@org_router.post("", status_code=201)
def create_dashboard(body: DashboardRequest, scope: EditorDep, store: StoreDep) -> DashboardResponse:
    """Create an empty dashboard.

    Args:
        body: The new dashboard's name.
        scope: The caller and the organisation the path names, the caller at least an editor there.
        store: The Store instance.

    Returns:
        The new dashboard.
    """
    row = store.dashboards.create(scope.organisation.id, body.name, scope.credential.user.id)
    return DashboardResponse.from_dashboard(row)


@org_router.get("/{dashboard_id}")
def get_dashboard(dashboard_id: UUID, scope: ViewerDep, store: StoreDep) -> DashboardResponse:
    """Read one dashboard.

    Args:
        dashboard_id: The dashboard UUID; one of another organisation reads as missing.
        scope: The caller and the organisation the path names, the caller at least a viewer there.
        store: The Store instance.

    Returns:
        The dashboard.
    """
    return DashboardResponse.from_dashboard(store.dashboards.get(dashboard_id, scope.organisation.id))


@org_router.patch("/{dashboard_id}")
def rename_dashboard(
    dashboard_id: UUID, body: DashboardRequest, scope: EditorDep, store: StoreDep
) -> DashboardResponse:
    """Rename a dashboard.

    Args:
        dashboard_id: The dashboard UUID; one of another organisation reads as missing.
        body: The new name.
        scope: The caller and the organisation the path names, the caller at least an editor there.
        store: The Store instance.

    Returns:
        The dashboard.
    """
    return DashboardResponse.from_dashboard(store.dashboards.rename(dashboard_id, scope.organisation.id, body.name))


@org_router.delete("/{dashboard_id}", status_code=204)
def delete_dashboard(dashboard_id: UUID, scope: EditorDep, store: StoreDep) -> Response:
    """Delete a dashboard.

    Args:
        dashboard_id: The dashboard UUID; one of another organisation reads as missing.
        scope: The caller and the organisation the path names, the caller at least an editor there.
        store: The Store instance.

    Returns:
        An empty response.
    """
    store.dashboards.delete(dashboard_id, scope.organisation.id)
    return Response(status_code=204)


@org_router.post("/{dashboard_id}/widgets")
def add_widget(dashboard_id: UUID, body: WidgetRequest, scope: EditorDep, store: StoreDep) -> DashboardResponse:
    """Add a widget to a dashboard.

    Args:
        dashboard_id: The dashboard UUID; one of another organisation reads as missing.
        body: The widget; its recipe must validate, else 422.
        scope: The caller and the organisation the path names, the caller at least an editor there.
        store: The Store instance.

    Returns:
        The dashboard, the new widget last.
    """
    row = store.dashboards.add_widget(dashboard_id, scope.organisation.id, body.title, body.chart, body.recipe)
    return DashboardResponse.from_dashboard(row)


@org_router.delete("/{dashboard_id}/widgets/{widget_id}")
def remove_widget(dashboard_id: UUID, widget_id: str, scope: EditorDep, store: StoreDep) -> DashboardResponse:
    """Remove a widget from a dashboard.

    Args:
        dashboard_id: The dashboard UUID; one of another organisation reads as missing.
        widget_id: The widget's id; one the dashboard lacks reads as missing.
        scope: The caller and the organisation the path names, the caller at least an editor there.
        store: The Store instance.

    Returns:
        The dashboard without the widget.
    """
    return DashboardResponse.from_dashboard(
        store.dashboards.remove_widget(dashboard_id, scope.organisation.id, widget_id)
    )
