"""Recipes API: describe what the organisation's star schema views can answer, run one recipe, or explain a metric."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException
from interloper_toolkit import ToolkitContext
from interloper_toolkit.context import serialize
from interloper_toolkit.data import describe_vocabulary, explain_metric, run_recipe
from interloper_toolkit.models import ToolError
from interloper_toolkit.recipe import Recipe
from pydantic import BaseModel

from interloper_api.dependencies import CatalogDep, StoreDep, ViewerDep

org_router = APIRouter(prefix="/recipes", tags=["recipes"])


class RecipeRunRequest(BaseModel):
    """A recipe to run."""

    recipe: Recipe


class LineageRequest(BaseModel):
    """A metric to explain, and the recipe whose platforms, filters and date range scope it.

    The recipe's metrics, dimensions, sort and limit are ignored: a lineage widget stores its recipe with the
    explained metric as its one metric, so the dashboard reruns it like any other widget.
    """

    metric: str
    recipe: Recipe


@org_router.get("/vocabulary")
def describe_vocabulary_route(scope: ViewerDep, store: StoreDep, catalog: CatalogDep) -> Any:
    """Describe the organisation's vocabulary: each platform's metrics, and its own definitions in effect or skipped.

    Args:
        scope: The caller and the organisation the path names, the caller at least a viewer there.
        store: The Store instance.
        catalog: The Catalog instance.

    Returns:
        The vocabulary description, JSON-safe.

    Raises:
        HTTPException: 422 with the tool's error text when the vocabulary cannot be read.
    """
    context = ToolkitContext(store=store, catalog=catalog.dump(), org_id=scope.organisation.id, role=scope.role)
    result = describe_vocabulary(context)
    if isinstance(result, ToolError):
        raise HTTPException(status_code=422, detail=result.error)
    return serialize(result)


@org_router.post("/run")
def run_recipe_route(body: RecipeRunRequest, scope: ViewerDep, store: StoreDep, catalog: CatalogDep) -> Any:
    """Run a recipe and return its result.

    Args:
        body: The recipe; an invalid one is a 422.
        scope: The caller and the organisation the path names, the caller at least a viewer there.
        store: The Store instance.
        catalog: The Catalog instance.

    Returns:
        The recipe result, JSON-safe.

    Raises:
        HTTPException: 422 with the tool's error text when the recipe is refused or fails.
    """
    context = ToolkitContext(store=store, catalog=catalog.dump(), org_id=scope.organisation.id, role=scope.role)
    result = run_recipe(context, body.recipe)
    if isinstance(result, ToolError):
        raise HTTPException(status_code=422, detail=result.error)
    return serialize(result)


@org_router.post("/lineage")
def explain_metric_route(body: LineageRequest, scope: ViewerDep, store: StoreDep, catalog: CatalogDep) -> Any:
    """Explain how a metric is built over the recipe's scope: its formula, inputs and each platform's part.

    Args:
        body: The metric and the scoping recipe; an invalid one is a 422.
        scope: The caller and the organisation the path names, the caller at least a viewer there.
        store: The Store instance.
        catalog: The Catalog instance.

    Returns:
        The metric's lineage tree, JSON-safe.

    Raises:
        HTTPException: 422 with the tool's error text when the metric or its scope is refused or fails.
    """
    context = ToolkitContext(store=store, catalog=catalog.dump(), org_id=scope.organisation.id, role=scope.role)
    recipe = body.recipe
    result = explain_metric(context, body.metric, recipe.date_range, platforms=recipe.platforms, filters=recipe.filters)
    if isinstance(result, ToolError):
        raise HTTPException(status_code=422, detail=result.error)
    return serialize(result)
