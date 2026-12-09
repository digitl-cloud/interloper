"""Overview API: the landing page's health, attention, schedule and inventory in one read.

``store.insights`` decides what the data means (failing, overdue, covered);
this module words it for the page. Each section of the response is built from
an insight fact by its own model's ``from_*`` constructor, so every tile and
list on the page shares one vocabulary (see
``docs/superpowers/specs/2026-09-30-overview-page-design.md``).
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from interloper.utils import assume_utc
from interloper_db import ComponentStatus
from interloper_db.store import insights
from pydantic import BaseModel

from interloper_api.dependencies import StoreDep, ViewerDep
from interloper_api.routes.runs import RunResponse
from interloper_api.utils import format_duration

org_router = APIRouter(prefix="/overview", tags=["overview"])

RECENT_LIMIT = 5
MAX_COVERAGE_SPAN_DAYS = 400
DRIFT_TITLES = {
    ComponentStatus.MISSING: "{name} is missing from the catalog",
    ComponentStatus.DISABLED: "{name} is disabled in this deployment",
    ComponentStatus.UNREADABLE: "{name} has an unreadable config",
}


# -- Response models -----------------------------------------------------------


class JobsSummary(BaseModel):
    """Enabled jobs, and how many of them last ended in failure."""

    enabled: int
    failing: int

    @classmethod
    def from_jobs(cls, jobs: list[insights.JobHealth]) -> JobsSummary:
        """Count the enabled jobs and the failing ones.

        Args:
            jobs: Every job's health.

        Returns:
            The two counts.
        """
        return cls(enabled=sum(job.job.enabled for job in jobs), failing=sum(job.failing for job in jobs))


class AttentionItem(BaseModel):
    """One thing that needs a person, with what to open to act on it."""

    kind: Literal["error_group", "connection", "run_stack", "drift", "overdue"]
    severity: Literal["error", "warning"]
    title: str
    target: str | None = None
    since: dt.datetime | None = None
    component_id: UUID | None = None
    component_kind: str | None = None
    run_id: UUID | None = None

    @classmethod
    def from_attention(cls, item: insights.Attention, now: dt.datetime) -> AttentionItem:
        """Word an attention fact for the page.

        Args:
            item: The insight attention fact.
            now: The reference instant an overdue job's lateness is measured to.

        Returns:
            The response model.
        """
        component = item.component
        name = (component.name or component.key) if component else None
        identity = {
            "since": item.since,
            "component_id": component.id if component else None,
            "component_kind": component.kind if component else None,
            "run_id": item.run_id,
        }
        if item.kind == "error_group" and item.error_group is not None:
            group = item.error_group
            count = len(group.runs)
            summary = group.cause.summary if group.cause else group.sample
            title = f"{count} run{'s' if count != 1 else ''} failed: {summary}"
            return cls(kind="error_group", severity="error", title=title, target=name, **identity)
        if item.kind == "renewal_error":
            title = f"{name} connection needs re-authorisation"
            return cls(kind="connection", severity="error", title=title, target=item.detail, **identity)
        if item.kind == "still_failing":
            target = f"{name} · {item.partition_key}" if item.partition_key else name
            title = f"Still failing after {item.attempt} attempts"
            return cls(kind="run_stack", severity="error", title=title, target=target, **identity)
        if item.kind == "drift" and item.status is not None and component is not None:
            title = DRIFT_TITLES[item.status].format(name=name)
            return cls(kind="drift", severity="warning", title=title, target=component.key, **identity)
        late = format_duration(now - item.since) if item.since else "some time"
        title = f"Scheduled run is {late} overdue"
        return cls(kind="overdue", severity="warning", title=title, target=name, **identity)


class UpcomingRun(BaseModel):
    """A job's next firing and the partition window it will cover."""

    job_id: UUID
    job_name: str
    next_run_at: dt.datetime
    start_key: str | None = None
    end_key: str | None = None

    @classmethod
    def from_jobs(cls, jobs: list[insights.JobHealth]) -> list[UpcomingRun]:
        """List the enabled jobs by their next firing, each with the window that firing covers.

        Args:
            jobs: Every job's health.

        Returns:
            Upcoming firings, soonest first; jobs without a stored next slot are absent.
        """
        upcoming = [
            cls(
                job_id=job.job.id,
                job_name=job.job.name or job.job.key,
                next_run_at=job.next_run_at,
                start_key=job.window.granularity.format(job.window.start) if job.window else None,
                end_key=job.window.granularity.format(job.window.end) if job.window else None,
            )
            for job in jobs
            if job.job.enabled and job.next_run_at is not None
        ]
        return sorted(upcoming, key=lambda run: run.next_run_at)


class OverviewResponse(BaseModel):
    """Everything the overview page draws, except the coverage calendar."""

    generated_at: dt.datetime
    runs: insights.FinishedRuns
    activity: insights.InFlight
    backfills: insights.BackfillProgress
    jobs: JobsSummary
    attention: list[AttentionItem]
    upcoming: list[UpcomingRun]
    recent: list[RunResponse]
    components: list[insights.KindInventory]


class CoverageSource(BaseModel):
    """A calendar group, a source with its assets or a standalone asset, with its days.

    The arrays run from :attr:`start` to the group's last day in the window
    with partitions: index ``i`` is the day ``start + i``, and a day inside
    that run without any is a zero in every array. A day's partitions are its
    ``successful``, ``failed`` and ``missing`` ones; ``missed`` counts the
    snapshot periods that ended without a success, which are not among them.
    """

    id: UUID
    key: str
    name: str
    kind: Literal["source", "asset"]
    start: dt.date
    successful: list[int]
    failed: list[int]
    missing: list[int]
    missed: list[int]
    failed_run_ids: dict[int, UUID]

    @classmethod
    def from_group(cls, group: insights.GroupCoverage) -> CoverageSource:
        """Name a calendar group after its source or standalone asset, with its definition key, and attach its days.

        Args:
            group: The insight coverage group, holding its source's or standalone asset's ref.

        Returns:
            The group, named by that component's name or else its key.
        """
        component, days = group.component, group.days
        return cls(
            id=component.id,
            key=component.key,
            name=component.name or component.key,
            kind="source" if component.kind == "source" else "asset",
            start=days.start,
            successful=days.successful,
            failed=days.failed,
            missing=days.missing,
            missed=days.missed,
            failed_run_ids=days.failed_run_ids,
        )


class CoverageType(BaseModel):
    """A type on the calendar, the sources of one definition or its standalone assets, with their days summed.

    The arrays read as a source's do (see :class:`CoverageSource`), summed
    over the type's sources: they run from the earliest source's first day
    to the latest source's last. ``sources`` counts them, and ``troubled``
    those with a missing or failed partition in the window.
    """

    key: str
    start: dt.date
    successful: list[int]
    failed: list[int]
    missing: list[int]
    missed: list[int]
    sources: int
    troubled: int

    @classmethod
    def from_type(cls, coverage: insights.TypeCoverage) -> CoverageType:
        """Word a type of the calendar, its groups counted as sources.

        Args:
            coverage: The insight type coverage.

        Returns:
            The type, with its summed days.
        """
        days = coverage.days
        return cls(
            key=coverage.key,
            start=days.start,
            successful=days.successful,
            failed=days.failed,
            missing=days.missing,
            missed=days.missed,
            sources=coverage.groups,
            troubled=coverage.troubled,
        )


class CoverageResponse(BaseModel):
    """The coverage calendar's types over a window of days."""

    since: dt.date
    until: dt.date
    types: list[CoverageType]


class CoverageSourcesResponse(BaseModel):
    """The sources of one type of the coverage calendar over a window of days."""

    since: dt.date
    until: dt.date
    sources: list[CoverageSource]


# -- Query ---------------------------------------------------------------------


@dataclass(frozen=True)
class CoverageWindow:
    """The days a coverage read spans, and the instant it reads them at.

    Attributes:
        since: First day of the window.
        until: Last day of the window, inclusive.
        now: The reference instant, aware UTC, which decides which periods
            have closed and how much of today counts.
    """

    since: dt.date
    until: dt.date
    now: dt.datetime

    @classmethod
    def from_query(
        cls,
        since: dt.date,
        until: dt.date,
        now: Annotated[
            dt.datetime | None,
            Query(description="Reference instant, a test seam for reproducible reads; defaults to the current time"),
        ] = None,
    ) -> CoverageWindow:
        """Read a window of at most :data:`MAX_COVERAGE_SPAN_DAYS` days from the query.

        Args:
            since: First day of the window.
            until: Last day of the window, inclusive.
            now: Reference instant. A test seam: tests pin it; clients omit it.

        Returns:
            The window, its instant the current time when *now* is left out.

        Raises:
            HTTPException: 422 when the window is empty or spans more than :data:`MAX_COVERAGE_SPAN_DAYS` days.
        """
        if until < since or (until - since).days + 1 > MAX_COVERAGE_SPAN_DAYS:
            raise HTTPException(status_code=422, detail=f"The window must span 1 to {MAX_COVERAGE_SPAN_DAYS} days")
        return cls(since, until, assume_utc(now or dt.datetime.now(dt.UTC)).astimezone(dt.UTC))


CoverageWindowDep = Annotated[CoverageWindow, Depends(CoverageWindow.from_query)]


# -- Endpoints -----------------------------------------------------------------


@org_router.get("")
def get_overview(
    scope: ViewerDep,
    store: StoreDep,
    now: Annotated[
        dt.datetime | None,
        Query(description="Reference instant, a test seam for reproducible reads; defaults to the current time"),
    ] = None,
) -> OverviewResponse:
    """Compose the overview page's data for the current organisation.

    Args:
        scope: The organisation the path names, the caller at least a viewer there.
        store: The Store instance.
        now: Reference instant. A test seam: tests pin it so every window and
            "overdue" reading is deterministic; clients omit it.

    Returns:
        The overview.
    """
    org_id = scope.organisation.id
    now = assume_utc(now or dt.datetime.now(dt.UTC)).astimezone(dt.UTC)
    health = store.insights.health(org_id, now=now)
    activity = store.insights.activity(org_id, now=now)
    attention = [AttentionItem.from_attention(item, now) for item in health.attention]
    attention.sort(key=lambda item: (item.severity != "error", -(item.since.timestamp() if item.since else 0)))
    recent = store.runs.recent(org_id, until=now, limit=RECENT_LIMIT)
    return OverviewResponse(
        generated_at=now,
        runs=activity.runs,
        activity=activity.in_flight,
        backfills=activity.backfills,
        jobs=JobsSummary.from_jobs(health.jobs),
        attention=attention,
        upcoming=UpcomingRun.from_jobs(health.jobs),
        recent=[RunResponse.from_run(run) for run in recent],
        components=health.inventory,
    )


@org_router.get("/coverage")
def get_coverage(scope: ViewerDep, store: StoreDep, window: CoverageWindowDep) -> CoverageResponse:
    """Read per type and day coverage over a window, each type's days summed over its sources.

    Args:
        scope: The organisation the path names, the caller at least a viewer there.
        store: The Store instance.
        window: The days to read, and the instant to read them at.

    Returns:
        The calendar's types, by key.
    """
    groups = store.insights.coverage_by_day(
        scope.organisation.id, since=window.since, until=window.until, now=window.now
    )
    types = [CoverageType.from_type(coverage) for coverage in insights.TypeCoverage.from_groups(groups)]
    return CoverageResponse(since=window.since, until=window.until, types=types)


@org_router.get("/coverage/{key}")
def get_coverage_sources(
    scope: ViewerDep, store: StoreDep, key: str, window: CoverageWindowDep
) -> CoverageSourcesResponse:
    """Read per source and day coverage of one type over a window.

    A key with no source in the window, unknown ones included, reads as no
    sources: the type may have left the window since the types were read.

    Args:
        scope: The organisation the path names, the caller at least a viewer there.
        store: The Store instance.
        key: The type's key, the definition key its sources share.
        window: The days to read, and the instant to read them at.

    Returns:
        The type's sources, by name.
    """
    groups = store.insights.coverage_by_day(
        scope.organisation.id, since=window.since, until=window.until, now=window.now, key=key
    )
    return CoverageSourcesResponse(
        since=window.since, until=window.until, sources=[CoverageSource.from_group(group) for group in groups]
    )
