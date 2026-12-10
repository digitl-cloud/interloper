"""Backfills API: queue, inspect, and cancel backfills."""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query
from interloper_db import BackfillQuery, BackfillResponse, Page
from pydantic import BaseModel

from interloper_api.dependencies import (
    CollectionDep,
    OrgDep,
    StoreDep,
    ViewerDep,
    load_authorized,
)

org_router = APIRouter(prefix="/backfills", tags=["backfills"])


# -- Request / response models -------------------------------------------------


class BackfillCreateRequest(BaseModel):
    """Request body for queuing a backfill."""

    component_id: UUID
    start_key: str
    end_key: str
    concurrency: int = 1
    fail_fast: bool = False


# -- Endpoints -----------------------------------------------------------------


@org_router.get("")
def list_backfills(
    scope: ViewerDep,
    store: StoreDep,
    collection: CollectionDep,
    query: Annotated[BackfillQuery, Query()],
) -> Page[BackfillResponse]:
    """List the organisation's backfills, newest first.

    Args:
        scope: The organisation the path names, the caller at least a viewer there.
        store: The Store instance.
        collection: The collection the response's job reference belongs to.
        query: The statuses to keep (``status=queued&status=running`` for the
            active ones) and the window to read.

    Returns:
        The page of backfills, each with its partitions per status.
    """
    backfills = store.backfills.list(scope.organisation.id, query)
    counts = store.backfills.run_counts([backfill.id for backfill in backfills.items])
    return backfills.map(lambda backfill: BackfillResponse.from_backfill(backfill, collection, counts.get(backfill.id)))


@org_router.post("", status_code=201)
def create_backfill(
    body: BackfillCreateRequest,
    scope: OrgDep,
    store: StoreDep,
    collection: CollectionDep,
) -> BackfillResponse:
    """Queue a backfill for a job over a partition-key range.

    Args:
        body: The target job, the inclusive partition-key range, and the
            concurrency and fail-fast settings.
        scope: The organisation the path names and the caller's role there.
        store: The Store instance.
        collection: The collection the response's job reference belongs to.

    Returns:
        The queued backfill, as a response model.
    """
    job = load_authorized(
        lambda i: store.components.get(i, kind="job"), body.component_id, scope, label="Job", minimum="editor"
    )
    backfill = store.backfills.create(
        job.org_id,
        component_id=body.component_id,
        start_key=body.start_key,
        end_key=body.end_key,
        concurrency=body.concurrency,
        fail_fast=body.fail_fast,
    )
    return BackfillResponse.from_backfill(
        backfill, collection, store.backfills.run_counts([backfill.id]).get(backfill.id)
    )


@org_router.get("/{backfill_id}")
def get_backfill(
    backfill_id: UUID,
    scope: OrgDep,
    store: StoreDep,
    collection: CollectionDep,
) -> BackfillResponse:
    """Get a single backfill by ID. It must belong to the path's organisation.

    Args:
        backfill_id: The backfill UUID.
        scope: The organisation the path names and the caller's role there.
        store: The Store instance.
        collection: The collection the response's job reference belongs to.

    Returns:
        The backfill, as a response model.
    """
    backfill = load_authorized(store.backfills.get, backfill_id, scope, label="Backfill")
    return BackfillResponse.from_backfill(
        backfill, collection, store.backfills.run_counts([backfill_id]).get(backfill_id)
    )


@org_router.post("/{backfill_id}/cancel")
def cancel_backfill(
    backfill_id: UUID,
    scope: OrgDep,
    store: StoreDep,
    collection: CollectionDep,
) -> BackfillResponse:
    """Cancel a backfill and every run of it that has not ended; executing runs stop on their next heartbeat.

    A backfill already terminal answers 409.

    Args:
        backfill_id: The backfill UUID.
        scope: The organisation the path names and the caller's role there.
        store: The Store instance.
        collection: The collection the response's job reference belongs to.

    Returns:
        The cancelled backfill, as a response model, with its partitions per status.
    """
    load_authorized(store.backfills.get, backfill_id, scope, label="Backfill", minimum="editor")
    backfill = store.backfills.cancel(backfill_id)
    return BackfillResponse.from_backfill(
        backfill, collection, store.backfills.run_counts([backfill_id]).get(backfill_id)
    )
