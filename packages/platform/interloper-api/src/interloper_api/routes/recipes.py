"""Recipes API: run one recipe over the organisation's star schema views."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException
from interloper_toolkit import ToolkitContext
from interloper_toolkit.context import serialize
from interloper_toolkit.data import run_recipe
from interloper_toolkit.models import ToolError
from interloper_toolkit.recipe import Recipe
from pydantic import BaseModel

from interloper_api.dependencies import CatalogDep, StoreDep, ViewerDep

org_router = APIRouter(prefix="/recipes", tags=["recipes"])


class RecipeRunRequest(BaseModel):
    """A recipe to run."""

    recipe: Recipe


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
