"""The collection a request reads the organisation's components through."""

from __future__ import annotations

from typing import Annotated

from fastapi import Depends
from interloper_db.store import Collection

from interloper_api.dependencies.auth import OrgDep
from interloper_api.dependencies.state import StoreDep


async def get_collection(scope: OrgDep, store: StoreDep) -> Collection:
    """Take a new collection over the organisation the request acts in.

    FastAPI resolves a dependency once per request, so every read of the
    request shares this collection and none outlives it.

    Args:
        scope: The organisation the path names and the caller's role there.
        store: The store the collection reads rows through.

    Returns:
        A collection reading the organisation afresh.
    """
    return store.collection(scope.organisation.id)


CollectionDep = Annotated[Collection, Depends(get_collection)]
