"""Relations API: the edges between an organisation's components, org-wide.

One component's edges are written through its own routes
(``/components/{id}/relations``); this router reads them across the whole
organisation, the way the graph and the dependency views need them.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Query
from interloper_db import Edge, Page, RelationQuery

from interloper_api.dependencies import CollectionDep, ViewerDep

org_router = APIRouter(prefix="/relations", tags=["relations"])


@org_router.get("")
def list_relations(
    scope: ViewerDep,
    collection: CollectionDep,
    query: Annotated[RelationQuery, Query()],
) -> Page[Edge]:
    """List the organisation's relation rows, optionally filtered by relation and endpoint kinds.

    Args:
        scope: The organisation the path names, the caller at least a viewer there.
        collection: The organisation's components, read through this request's collection.
        query: The relation, the from and to kinds, and the window to read.

    Returns:
        The page of relations.
    """
    return collection.edges(query)
