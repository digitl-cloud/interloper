"""Run persistence: every state transition a run takes, and its listings.

A run is one *attempt*; the attempts of one unit of work form a stack rooted
at ``root_run_id``. Listings read each stack's latest attempt unless told
otherwise, so a retried failure reads as whatever its last attempt became.
Backfill batches are :mod:`~interloper_db.store.backfills`, which a run's
completion advances in the same transaction.

The lifecycle is ``pending`` (a backfill's runs beyond its concurrency) →
``queued`` → ``dispatched`` (:meth:`RunStore.claim_next`) → ``running``
(its pod's ``run_started``, :meth:`RunStore.ingest`) → ``success`` (its
``run_completed``, or :meth:`RunStore.complete`) or ``failed`` (its ``run_failed``,
or :meth:`RunStore.fail`, :meth:`RunStore.reap`), or ``canceled`` from any open
state (:meth:`RunStore.cancel`). Every ending goes through one finishing step,
so quota, retries, the backfill and the run's open operations settle the same
way however the run ended.

A run executing reports everything through :meth:`RunStore.ingest`: its
events, the start and verdict they fold into, its effects, and its proof of
life, since every batch renews ``heartbeat_at`` and answers whether the run
should still be running. The reaper fails the runs :meth:`RunStore.overdue`
names.

A run whose verdict will never reach hooks, canceled or failed and retried,
is stamped ``hooks_evaluated_at`` at that transition, so ``hooks_pending`` lists
exactly the verdicts hooks still owe a reaction (:meth:`RunStore.hooks_pending`).
"""

from __future__ import annotations

import builtins
import logging
import secrets
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from datetime import UTC, date, datetime, time, timedelta
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

import interloper as il
from interloper.errors import ConfigError
from interloper.partitioning import TimeGranularity, TimePartition
from interloper.runner.spec import RunSpec
from pydantic import BaseModel, Field
from sqlalchemy import Engine, and_, func, or_
from sqlalchemy.orm import aliased, joinedload
from sqlmodel import col, select

from interloper_db.crypto import hash_token
from interloper_db.errors import ConflictError, NotFoundError
from interloper_db.models import (
    OPEN_RUN_STATUSES,
    TERMINAL_RUN_STATUSES,
    Component,
    Event,
    Overdue,
    Run,
    RunStatus,
    RunToken,
)
from interloper_db.session import commit, database_now, save, session_scope
from interloper_db.store.collection import ComponentRef
from interloper_db.store.page import Page, PageQuery
from interloper_db.store.quotas import QuotaStore, UsageLedger

if TYPE_CHECKING:
    from interloper_db.store.backfills import BackfillStore
    from interloper_db.store.collection import Collection
    from interloper_db.store.components import ComponentStore
    from interloper_db.store.events import EventStore
    from interloper_db.store.executions import ExecutionStore

logger = logging.getLogger(__name__)

_RUN_ENDINGS = frozenset({il.EventType.RUN_COMPLETED, il.EventType.RUN_FAILED})

# Reader queries eagerly join the target and its parent, so the reference a
# response builds for the target survives the session. The relationship itself
# is not mapped eagerly, because locking queries (the queue claim, a backfill's
# cancelation) select these tables FOR UPDATE, which rejects outer joins.
RUN_LOAD_OPTIONS = (joinedload(Run.target).joinedload(Component.parent),)  # ty: ignore[invalid-argument-type]

RUN_TOKEN_PREFIX = "ilr_"
"""Prefix of a run token, next to ``ilp_`` for a personal access token."""

RunSort = Literal[
    "id",
    "-id",
    "partition_key",
    "-partition_key",
    "status",
    "-status",
    "created_at",
    "-created_at",
    "started_at",
    "-started_at",
    "completed_at",
    "-completed_at",
]
"""A runs listing's sort: a column, ``-``-prefixed for descending."""


# -- Expressions ---------------------------------------------------------------


def partition_key_range(key: Any, start_key: str, end_key: str) -> list[Any]:
    """Filter a partition key column to the keys from *start_key* to *end_key*, inclusive.

    Keys of one granularity sort as strings, but keys of another can fall
    between them (``2026-08-21T13`` sorts between two day keys), so the range
    also requires the bounds' key length.

    Args:
        key: The partition key column to filter.
        start_key: First partition key.
        end_key: Last partition key; the caller ensures it shares the start
            key's granularity.

    Returns:
        Filter expressions over *key*.
    """
    return [key >= start_key, key <= end_key, func.length(key) == len(start_key)]


def partition_keys_overlapping(key: Any, first: date, last: date) -> Any:
    """Filter a partition key column to the keys, of any granularity, whose period overlaps a run of days.

    Every granularity's range lies between the coarsest first key and the
    finest last key, as strings, so that outer range lets an index on the
    column seek to the window instead of filtering every key.

    Args:
        key: The partition key column to filter.
        first: First day.
        last: Last day, inclusive.

    Returns:
        A filter expression over *key*.
    """
    since, until = datetime.combine(first, time.min), datetime.combine(last, time(23))
    bounds = [
        (granularity.format(since), granularity.format(until))
        for granularity in TimeGranularity
        if granularity.key_format is not None
    ]
    within = or_(*(and_(*partition_key_range(key, start, end)) for start, end in bounds))
    return and_(key >= min(start for start, _ in bounds), key <= max(end for _, end in bounds), within)


class RunQuery(PageQuery):
    """Which of an organisation's runs a listing reads, and in which order.

    ``after``/``before`` select the runs whose execution *overlaps* the window
    — a run occupies ``[started_at, completed_at)``, left open-ended while it
    is still running, so runs that never started fall outside every window.
    ``completed_after``/``completed_before`` read the completion instant
    alone, so they keep a run that ended without ever starting and drop every
    run not yet completed. The target filters read the target through the
    relationship, so a run whose target was deleted matches none of them.

    Attributes:
        component_id: Keep runs targeting this component.
        backfill_id: Keep runs of this backfill.
        root_run_id: List this stack's attempts rather than one row per stack.
        status: Keep runs (each stack's latest attempt) in any of these statuses.
        after: Window start: keep runs still executing at or after this instant.
        before: Window end: keep runs that had started by this instant.
        completed_after: Keep runs that completed at or after this instant.
        completed_before: Keep runs that completed at or before this instant.
        q: Keep runs whose target's name or key contains this, case-insensitively.
        component_kind: Keep runs whose target is of this kind.
        component_key: Keep runs whose target is of this type (catalog key).
        all_attempts: Keep every attempt rather than each stack's latest.
        sort: The order; ``None`` lists newest first (one stack: its latest
            attempt first).
    """

    component_id: UUID | None = None
    backfill_id: UUID | None = None
    root_run_id: UUID | None = None
    status: builtins.list[RunStatus] | None = None
    after: datetime | None = None
    before: datetime | None = None
    completed_after: datetime | None = None
    completed_before: datetime | None = None
    q: str | None = None
    component_kind: str | None = None
    component_key: str | None = None
    all_attempts: bool = False
    sort: RunSort | None = None


class RunResponse(BaseModel):
    """A run as the API and the app read it, its target named by a reference.

    ``component`` is ``None`` exactly when the target was deleted
    (``Run.component_id`` nulls on deletion).

    A response is one attempt. In a stack-native listing it is the stack's
    latest, so ``attempt`` is also how many attempts the stack took; fetching
    an older attempt by id gives that attempt's own number. ``root_run_id``
    is what groups them.

    Attributes:
        component: The target's reference; ``None`` when it was deleted.
        execution_counts: The attempt's own operation executions per status
            (a failed-scope retry only re-executes what had not succeeded);
            empty when the answer did not count them.
    """

    id: UUID
    org_id: UUID
    component: ComponentRef | None
    backfill_id: UUID | None
    partition_key: str | None
    status: str
    retry_of: UUID | None = None
    root_run_id: UUID | None = None
    attempt: int = 1
    retry_scope: str | None = None
    scheduled_for: datetime | None = None
    error: str | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    created_at: datetime | None = None
    execution_counts: dict[str, int] = Field(default_factory=dict)

    @classmethod
    def from_run(
        cls, run: Run, collection: Collection, execution_counts: Mapping[str, int] | None = None
    ) -> RunResponse:
        """Convert a run row to its response.

        Args:
            run: The run row, its ``target`` and the target's ``parent`` loaded.
            collection: The collection the target's reference belongs to.
            execution_counts: The run's execution count per status; ``None``
                (a run just queued) reads as no executions yet.

        Returns:
            The response model.
        """
        return cls(
            id=run.id,
            org_id=run.org_id,
            component=collection.ref(run.target) if run.target else None,
            backfill_id=run.backfill_id,
            partition_key=run.partition_key,
            status=run.status,
            retry_of=run.retry_of,
            root_run_id=run.root_run_id,
            attempt=run.attempt,
            retry_scope=run.retry_scope,
            scheduled_for=run.scheduled_for,
            error=run.error,
            started_at=run.started_at,
            completed_at=run.completed_at,
            created_at=run.created_at,
            execution_counts=dict(execution_counts or {}),
        )


def latest_attempt() -> Any:
    """Keep only each stack's latest attempt.

    An attempt is its stack's latest until its next one is queued, which the
    run records itself (``Run.retried``), so the rule reads one column of the
    row and costs a listing nothing more per run.

    Returns:
        A filter expression selecting the latest attempt of each stack.
    """
    return col(Run.retried).is_(False)


class RunStore:
    """Store methods for runs."""

    def __init__(
        self,
        engine: Engine,
        quotas: QuotaStore,
        backfills: BackfillStore,
        events: EventStore,
        executions: ExecutionStore,
        components: Callable[[], ComponentStore],
        collection: Callable[[UUID], Collection],
    ) -> None:
        """Bind the facet to what it works through.

        Args:
            engine: Engine the facet opens its sessions on.
            quotas: Quota gates it enforces through.
            backfills: Backfill facet a completing run advances its batch through.
            events: Event facet a run's events and a failure's reason are recorded through.
            executions: Execution facet a failed-scope retry reads its stack's prior successes from.
            components: The component facet a run's effects are applied through, resolved
                late since it is built after this one.
            collection: Takes a new collection over an organisation, which a
                run's target is loaded through and its DAG matches in.
        """
        self._engine = engine
        self._quotas = quotas
        self._backfills = backfills
        self._events = events
        self._executions = executions
        self._components = components
        self._collection = collection

    def create(
        self,
        org_id: UUID,
        *,
        component_id: UUID | None = None,
        partition_key: str | None = None,
    ) -> Run:
        """Create a single queued run.

        The target's kind must declare a workload (its anchor subclasses
        ``Workload``); the run records the workload's billability, and a
        non-billable run skips the run quota entirely.

        Args:
            org_id: Organisation UUID.
            component_id: Optional target component UUID (any kind whose
                anchor declares a workload).
            partition_key: Optional partition key (its shape carries the
                granularity, e.g. ``2026-08-21`` or ``2026-08``).

        Returns:
            The created Run row.

        Raises:
            NotFoundError: If the target component does not exist.
        """
        if partition_key is not None:
            TimePartition.from_key(partition_key)
        with session_scope(self._engine) as session:
            billable = True
            if component_id is not None:
                target = session.get(Component, component_id)
                if target is None:
                    raise NotFoundError(f"Component {component_id} not found")
                billable = target.run_billable()
            self._quotas.admit_run(org_id, billable=billable)
            db_run = Run(
                org_id=org_id,
                component_id=component_id,
                partition_key=partition_key,
                status=RunStatus.QUEUED,
                billable=billable,
            )
            save(session, db_run, "target.parent")
            return db_run

    def get(self, run_id: UUID, *, org_id: UUID | None = None) -> Run:
        """Load a run by ID.

        Args:
            run_id: The run UUID.
            org_id: Organisation the row must belong to; a mismatch raises
                ``NotFoundError`` like an absent row, so a caller cannot learn
                that an id exists in another tenant. ``None`` accepts any
                organisation, for a caller that authorizes by the row's own
                ``org_id`` afterwards (the API) or serves every organisation
                (the scheduler).

        Returns:
            The Run row, its target loaded.

        Raises:
            NotFoundError: If the run is not found, or belongs to another
                organisation.
        """
        with session_scope(self._engine) as session:
            db_run = session.get(Run, run_id, options=RUN_LOAD_OPTIONS)
            if not db_run or (org_id is not None and db_run.org_id != org_id):
                raise NotFoundError(f"Run {run_id} not found")
            return db_run

    def list(self, org_id: UUID, query: RunQuery) -> Page[Run]:
        """List one row per stack, one stack's attempts, or every attempt.

        A stack is one piece of work, so a listing shows its **latest
        attempt** and every filter reads that attempt: a stack whose first
        attempt failed and whose second succeeded is a success, which is what
        a reader means by "failed runs". A ``root_run_id`` asks for one stack
        instead, and lists its attempts newest first; ``all_attempts`` keeps
        every attempt of every stack, which is what statistics over durations
        and retries read.

        Args:
            org_id: Organisation UUID.
            query: The filters, the order, and the window to read.

        Returns:
            The page of runs, their targets loaded.
        """
        statement = (
            select(Run).where(*self._filters(org_id, query)).order_by(*self._order(query)).options(*RUN_LOAD_OPTIONS)
        )
        with session_scope(self._engine) as session:
            return Page.read(session, statement, query)

    def recent(self, org_id: UUID, *, until: datetime, limit: int) -> builtins.list[Run]:
        """The stacks that completed most recently, newest completion first.

        Read off the organisation's completions in order and stopped at
        *limit*: nothing counts how many stacks ever completed.

        Args:
            org_id: Organisation UUID.
            until: Keep stacks completed by this instant.
            limit: How many to read.

        Returns:
            Each stack's latest attempt, its target loaded.
        """
        statement = (
            select(Run)
            .where(*self._filters(org_id, RunQuery(completed_before=until)))
            .order_by(col(Run.completed_at).desc(), col(Run.id))
            .limit(limit)
            .options(*RUN_LOAD_OPTIONS)
        )
        with session_scope(self._engine) as session:
            return [*session.exec(statement).all()]

    def failures(self, org_id: UUID, query: PageQuery) -> Page[Run]:
        """The stacks whose latest attempt failed, newest first.

        Args:
            org_id: Organisation UUID.
            query: The window to read.

        Returns:
            The page of failed stacks' latest attempts, their targets loaded.
        """
        return self.list(org_id, RunQuery(status=[RunStatus.FAILED], limit=query.limit, offset=query.offset))

    def attempts(self, root_run_id: UUID) -> builtins.list[Run]:
        """A stack's attempts, the first one first.

        Args:
            root_run_id: The stack's root run.

        Returns:
            The attempts, their targets loaded.
        """
        statement = (
            select(Run).where(Run.root_run_id == root_run_id).order_by(col(Run.attempt)).options(*RUN_LOAD_OPTIONS)
        )
        with session_scope(self._engine) as session:
            return [*session.exec(statement).all()]

    def has_open(self, component_id: UUID) -> bool:
        """Whether a run of a component is queued, dispatched or running.

        Args:
            component_id: The component UUID.

        Returns:
            True when one is.
        """
        statement = select(Run.id).where(Run.component_id == component_id, col(Run.status).in_(OPEN_RUN_STATUSES))
        with session_scope(self._engine) as session:
            return session.exec(statement.limit(1)).first() is not None

    def overdue(
        self,
        *,
        startup_timeout: int,
        heartbeat_timeout: int,
        run_timeout: int | None,
    ) -> builtins.list[tuple[Run, Overdue]]:
        """Every organisation's dispatched and running runs that should be failed now, with why.

        For the reaper. The rules are :meth:`Run.overdue`'s, judged against
        the database clock, which every heartbeat is written with.

        Args:
            startup_timeout: Seconds a dispatched run may take to start.
            heartbeat_timeout: Seconds a running run may stay silent.
            run_timeout: Seconds a run may take when its job declares no
                ``timeout``; ``None`` sets no deadline for those runs.

        Returns:
            Each overdue run, its target loaded, with the rule that caught it
            and its failure reason.
        """
        statement = (
            select(Run).where(col(Run.status).in_([RunStatus.DISPATCHED, RunStatus.RUNNING])).options(*RUN_LOAD_OPTIONS)
        )
        with session_scope(self._engine) as session:
            now = database_now(session)
            overdue = []
            for db_run in session.exec(statement).all():
                verdict = db_run.overdue(
                    now,
                    startup_timeout=startup_timeout,
                    heartbeat_timeout=heartbeat_timeout,
                    run_timeout=run_timeout,
                )
                if verdict is not None:
                    overdue.append((db_run, verdict))
            return overdue

    def hooks_pending(self) -> builtins.list[Run]:
        """Every organisation's verdicts whose hooks have not been evaluated, oldest completion first.

        For the hook sweep: a run that will never fire hooks (canceled, or a
        failure that was retried) is stamped at that transition, so what
        is left is exactly what the sweep owes.

        Returns:
            The runs, their targets loaded.
        """
        statement = (
            select(Run)
            .where(col(Run.status).in_(TERMINAL_RUN_STATUSES), col(Run.hooks_evaluated_at).is_(None))
            .order_by(col(Run.completed_at), col(Run.id))
            .options(*RUN_LOAD_OPTIONS)
        )
        with session_scope(self._engine) as session:
            return [*session.exec(statement).all()]

    def latest_by_target(self, org_id: UUID, *, kind: str | None = None) -> builtins.list[Run]:
        """The most recent attempt of every target.

        What a reader means by "the last time this job ran": the most recently
        created attempt targeting the component, whatever stack it belongs to.
        The runs of one backfill share their creation instant, so a tie goes
        to the later partition key, then to the greater id. Runs whose target
        was deleted are left out. Each target's run is one probe of its own
        runs, newest first, so the read follows the organisation's targets,
        never its history.

        Args:
            org_id: Organisation UUID.
            kind: Keep targets of this kind; ``None`` keeps every kind.

        Returns:
            One run per target, newest first, with the target loaded.
        """
        latest = aliased(Run)
        newest = (
            select(latest.id)
            .where(col(latest.component_id) == col(Component.id), latest.org_id == org_id)
            .order_by(
                col(latest.created_at).desc(), col(latest.partition_key).desc().nulls_last(), col(latest.id).desc()
            )
            .limit(1)
            .correlate(Component)
            .scalar_subquery()
        )
        targets = select(newest).where(Component.org_id == org_id)
        if kind:
            targets = targets.where(Component.kind == kind)
        statement = (
            select(Run)
            .where(col(Run.id).in_(targets))
            .order_by(col(Run.created_at).desc(), col(Run.id))
            .options(*RUN_LOAD_OPTIONS)
        )
        with session_scope(self._engine) as session:
            return [*session.exec(statement).all()]

    def last_successes(self, org_id: UUID, *, kind: str | None = None) -> dict[UUID, datetime]:
        """When each target last completed a successful run.

        One probe of each target's successful runs, latest completion first,
        so the read follows the organisation's targets, never its history.

        Args:
            org_id: Organisation UUID.
            kind: Keep targets of this kind; ``None`` keeps every kind.

        Returns:
            The latest successful completion by target id; a target that never
            succeeded is absent.
        """
        succeeded = aliased(Run)
        last = (
            select(succeeded.completed_at)
            .where(
                col(succeeded.component_id) == col(Component.id),
                succeeded.org_id == org_id,
                succeeded.status == RunStatus.SUCCESS,
                col(succeeded.completed_at).is_not(None),
            )
            .order_by(col(succeeded.completed_at).desc())
            .limit(1)
            .correlate(Component)
            .scalar_subquery()
        )
        statement = select(col(Component.id), last).where(Component.org_id == org_id)
        if kind:
            statement = statement.where(Component.kind == kind)
        with session_scope(self._engine) as session:
            return {target: completed for target, completed in session.exec(statement).all() if completed is not None}

    def claim_next(self) -> Run | None:
        """Claim the oldest claimable queued run and dispatch it, reserving its quota.

        A run carrying a schedule is not claimable until it has passed, which
        is how a retry serves its backoff without a status of its own; it is
        skipped rather than waited on, so a run backing off never holds the
        head of the queue. Rows are locked with ``SKIP LOCKED``, so concurrent
        workers claim different runs.

        This is the authoritative run-quota gate: dispatch requires an atomic
        reservation, so an exhausted organisation never executes past its
        limit. A denied run is canceled, its whole backfill with it, and the
        next one is tried, so an exhausted organisation cannot block the
        queue for the others.

        Returns:
            The dispatched run, its target loaded, or ``None`` when nothing is claimable.
        """
        while True:
            with session_scope(self._engine) as session:
                statement = (
                    select(Run)
                    .where(Run.status == RunStatus.QUEUED)
                    .where(col(Run.scheduled_for).is_(None) | (col(Run.scheduled_for) <= func.now()))
                    .order_by(col(Run.created_at).asc())
                    .limit(1)
                    .with_for_update(skip_locked=True)
                )
                db_run = session.exec(statement).first()
                if db_run is None:
                    return None
                if self._quotas.try_reserve_run(db_run):
                    db_run.status = RunStatus.DISPATCHED
                    db_run.heartbeat_at = database_now(session)
                    save(session, db_run, "target")
                    logger.info("Dispatched run %s", db_run.id)
                    return db_run
                self._cancel_over_quota(db_run)
                commit(session)
                logger.warning(
                    "Canceled run %s: monthly successful-run quota exhausted for org %s", db_run.id, db_run.org_id
                )

    def spec(self, run_id: UUID) -> RunSpec | None:
        """What the run executes: its target composed into a DAG, the partition it covers and its event metadata.

        Built from the run's row whenever it is asked for: by the queue, to
        refuse a run before anything is launched, and by the process that
        executes the run, which loads it once started. The target is loaded
        through a collection over its organisation, and the DAG binds the
        automatic upstreams from that collection, so composing builds what
        the spec writes and nothing beyond it. A failed-scope retry's
        prior successes are disabled, so the run re-executes only what had not
        succeeded.

        The run observes at the instant it became due, on its job's clock (see
        `Run.observed_at`), so a snapshot asset writes the same period however
        late the run starts. A backfill observes once: its snapshot
        assets are enabled only in the stack of its newest partition, the one
        it executes first. The stack's first attempt names the backfill, since
        a manual retry leaves it, so every attempt executes what the first did.

        Args:
            run_id: The run UUID.

        Returns:
            The spec, or ``None`` when the target selects no operations.

        Raises:
            NotFoundError: If the run, or the component it targets, was deleted.
            TypeError: If the target's kind declares no workload.
        """
        run = self.get(run_id)
        if run.component_id is None:
            raise NotFoundError(f"Run {run.id} targets a component that was deleted")
        collection = self._collection(run.org_id)
        [target] = collection.load(str(run.component_id))
        if not isinstance(target, il.Workload):
            raise TypeError(f"Component kind '{type(target).kind}' declares no workload")
        operations = target.operations()
        if not operations:
            return None
        if run.retry_scope == "failed":
            successes = self._executions.prior_successes(run)
            for operation in operations:
                if UUID(operation.id) in successes:
                    operation.enabled = False
        backfill_id = self.get(run.root_run_id).backfill_id
        if backfill_id is not None and run.partition_key != self._backfills.get(backfill_id).end_key:
            for operation in operations:
                if operation.partitioning is not None and not operation.partitioning.windowed:
                    operation.enabled = False
        dag = il.DAG(*operations, collection=collection)
        spec = RunSpec(dag=dag.to_spec(), partition_key=run.partition_key, metadata=run.event_metadata(run.target))
        dag.check_window(spec.window)
        return spec

    def token(self, run_id: UUID, *, grace: timedelta) -> str:
        """Mint the token a run's pod reports with, replacing any the run had.

        Only its hash is stored, as a login session's is, and the run's
        status says how long it lives: while the run is dispatched or
        running, and for *grace* after it ended.

        Args:
            run_id: The run UUID.
            grace: How long after the run ended its token is still accepted,
                in whole seconds, so a pod whose run was ended elsewhere can
                still deliver what it holds and learn of the end, and a replay
                of the run's own ending is answered as the first time.

        Returns:
            The raw token; only its hash is stored.
        """
        raw = RUN_TOKEN_PREFIX + secrets.token_urlsafe(36)
        with session_scope(self._engine) as session:
            session.merge(RunToken(run_id=run_id, token_hash=hash_token(raw), grace=int(grace.total_seconds())))
            commit(session)
        return raw

    def resolve_token(self, raw: str) -> Run | None:
        """Resolve a run token, while its run can still report.

        A token lives as long as its run is dispatched or running, and for
        the grace it was minted with after the run ended. Absence is an
        ordinary answer.

        Args:
            raw: The bearer token the pod presents.

        Returns:
            The run, its target loaded, or ``None`` when the token is not one
            this platform minted, or its run is gone or dead.
        """
        if not raw.startswith(RUN_TOKEN_PREFIX):
            return None
        statement = (
            select(Run, RunToken.grace)
            .join(RunToken, col(RunToken.run_id) == col(Run.id))
            .where(RunToken.token_hash == hash_token(raw))
            .options(*RUN_LOAD_OPTIONS)
        )
        with session_scope(self._engine) as session:
            row = session.exec(statement).first()
            if row is None:
                return None
            db_run, grace = row
            if db_run.status in (RunStatus.DISPATCHED, RunStatus.RUNNING):
                return db_run
            ended = db_run.completed_at
            if ended is not None and ended >= datetime.now(UTC) - timedelta(seconds=grace):
                return db_run
            return None

    def ingest(self, run_id: UUID, batch: il.EventBatch) -> bool:
        """Take in a batch a run's pod reports: save it, fold the run's state from it, renew its heartbeat.

        The one write path a run has. In one transaction: the events are
        upserted; the effects, which travel with the run's own ending, are
        merged onto the operations' rows, once, and before the verdict settles;
        each run-lifecycle event in the batch folds into the run's status
        (``run_started`` starts it, ``run_completed`` and ``run_failed`` end it
        through the same step every ending takes); and a running run's
        heartbeat is renewed, since reporting is proof of life.
        A fold that no longer applies (a replayed ending, a batch after the
        reaper ended the run) is a no-op with a warning: the events are the
        truth of what happened and are kept either way.

        The answer is about the run as the batch found it, not as the batch
        left it: the run's own ending is answered as live, so a pod told
        otherwise knows its run was ended elsewhere. A replayed batch, all of
        whose events were saved before, is answered as it was the first time.

        Args:
            run_id: The run UUID.
            batch: The events, in emission order and possibly none, and the
                effects that travel with the run's own ending.

        Returns:
            Whether the run was live (dispatched or running) when the batch
            arrived, which tells its pod whether its run is still its own.
        """
        with session_scope(self._engine) as session:
            db_run = self._lock(run_id)
            live = db_run.status in (RunStatus.DISPATCHED, RunStatus.RUNNING)
            inserted = {str(event_id) for event_id in self._events.save_many(batch.events, db_run.org_id, db_run.id)}
            if batch.effects:
                self._apply_effects_once(db_run, batch.events, inserted, batch.effects)
            for event in batch.events:
                if event.type is il.EventType.RUN_STARTED:
                    self._start(db_run)
                elif event.type is il.EventType.RUN_COMPLETED:
                    self._end(db_run, RunStatus.SUCCESS)
                elif event.type is il.EventType.RUN_FAILED:
                    self._end(db_run, RunStatus.FAILED, error=event.metadata.get("error"))
            if db_run.status == RunStatus.RUNNING:
                db_run.heartbeat_at = database_now(session)
            session.add(db_run)
            commit(session)
            return live or bool(batch.events) and not inserted

    def fail(self, run_id: UUID, error: str) -> Run:
        """Fail a run with a reason, recorded on the run.

        A run already terminal raises the completion's ``ConflictError`` and
        records nothing, so a reason never lands on a run another writer ended.

        Args:
            run_id: The run UUID.
            error: Why the run failed, as a reader should see it.

        Returns:
            The failed Run row.
        """
        with session_scope(self._engine) as session:
            db_run = self._lock(run_id)
            self._fail(db_run, error)
            commit(session)
            return db_run

    def reap(self, run_id: UUID, error: str, *, heartbeat_at: datetime | None) -> Run | None:
        """Fail a run the reaper found overdue, unless it moved since.

        The reaper reads :meth:`overdue`, then asks its launcher why each run
        died before calling this, so the run may have started, renewed its
        heartbeat or finished in between. Its locked row is compared against
        what was read: a run no longer dispatched or running, or whose
        heartbeat changed, is left alone.

        Args:
            run_id: The run UUID.
            error: Why the run is failed, as a reader should see it.
            heartbeat_at: The heartbeat :meth:`overdue` read for the run.

        Returns:
            The failed Run row, or ``None`` when the run moved and was left alone.
        """
        with session_scope(self._engine) as session:
            db_run = self._lock(run_id)
            if db_run.status not in (RunStatus.DISPATCHED, RunStatus.RUNNING) or db_run.heartbeat_at != heartbeat_at:
                return None
            self._fail(db_run, error)
            commit(session)
            return db_run

    def cancel(self, run_id: UUID) -> Run:
        """Cancel a run that has not ended, wherever it stands.

        A run not yet executing never will; an executing one learns on its
        next heartbeat and stops. A canceled run is not retried and fires no
        hooks, and its quota reservation is released.

        Args:
            run_id: The run UUID.

        Returns:
            The canceled Run row.
        """
        with session_scope(self._engine) as session:
            db_run = self._lock(run_id)
            self._finish(db_run, RunStatus.CANCELED)
            commit(session)
            return db_run

    def claim_hooks(self, run_id: UUID) -> bool:
        """Hold a verdict for its hook evaluation, unless another sweep holds it or already evaluated it.

        Called in the :meth:`Store.transaction` that evaluates the run and
        stamps it with :meth:`mark_hooks_evaluated`: the row lock lasts until
        then, so concurrent schedulers evaluate each verdict once.

        Args:
            run_id: The run UUID.

        Returns:
            Whether this transaction now holds the run's evaluation.
        """
        statement = (
            select(Run.id)
            .where(Run.id == run_id, col(Run.hooks_evaluated_at).is_(None))
            .with_for_update(skip_locked=True)
        )
        with session_scope(self._engine) as session:
            return session.exec(statement).first() is not None

    def mark_hooks_evaluated(self, run_id: UUID) -> None:
        """Stamp a run's hooks as evaluated, so the hook sweep moves past it.

        Args:
            run_id: The run UUID.
        """
        with session_scope(self._engine) as session:
            db_run = self._lock(run_id)
            db_run.hooks_evaluated_at = datetime.now(UTC)
            save(session, db_run)

    def complete(self, run_id: UUID) -> Run:
        """Record a run's success, as its executor reached it.

        Args:
            run_id: The run UUID.

        Returns:
            The updated Run row.
        """
        with session_scope(self._engine) as session:
            db_run = self._lock(run_id)
            self._finish(db_run, RunStatus.SUCCESS)
            commit(session)
            return db_run

    def retry(self, run_id: UUID, *, scope: str = "all") -> Run:
        """Queue the next attempt of a failed run's stack.

        A stack has one head, its latest attempt, and every retry continues
        from it: retrying an earlier attempt retries the stack, so attempt
        numbers stay unique and the hook evaluator's "failed with a
        successor" gate keeps meaning what it says. The head must have
        failed: a stack whose head succeeded is healed, and one whose head
        is still queued or running already has its next attempt. The new
        run is created outside any backfill so backfill accounting is
        unaffected.

        The head's row is locked for the rest of the transaction, so of two
        concurrent retries the second waits for the first to commit, then
        finds the head is no longer the latest attempt and is refused.

        Args:
            run_id: The failed run to retry, any attempt of its stack.
            scope: ``"all"`` to re-run the whole DAG, or ``"failed"`` to
                re-run only the previously failed/cancelled assets.

        Returns:
            The newly created, queued Run row.

        Raises:
            ConfigError: If ``scope`` is invalid.
            ConflictError: If the run has not failed, the stack's latest
                attempt is not a failure, or another retry of the stack
                committed while this one waited for its head.
        """
        if scope not in ("all", "failed"):
            raise ConfigError(f"Invalid retry scope: {scope!r} (expected 'all' or 'failed')")

        with session_scope(self._engine) as session:
            src = self.get(run_id)
            if src.status != RunStatus.FAILED:
                raise ConflictError(
                    f"Run {run_id} is not failed (status={src.status!r}); only failed runs can be retried"
                )
            latest = select(Run).where(Run.root_run_id == src.root_run_id).order_by(col(Run.attempt).desc()).limit(1)
            head = session.exec(latest.with_for_update().execution_options(populate_existing=True)).one()
            # A fresh statement, so it sees an attempt committed while the lock was awaited.
            if session.exec(latest).one().id != head.id:
                raise ConflictError(
                    f"Run {run_id}'s stack was retried concurrently; retry it again from its latest attempt"
                )
            if head.status != RunStatus.FAILED:
                raise ConflictError(
                    f"Run {run_id} is attempt {src.attempt} of a stack whose latest attempt {head.attempt} "
                    f"is {head.status!r}; only a stack whose latest attempt failed can be retried"
                )

            self._quotas.admit_run(head.org_id, billable=head.billable, subject="retry")
            db_run = Run(
                root_run_id=head.root_run_id,
                org_id=head.org_id,
                component_id=head.component_id,
                partition_key=head.partition_key,
                status=RunStatus.QUEUED,
                retry_of=head.id,
                attempt=head.attempt + 1,
                retry_scope=scope,
                billable=head.billable,
            )
            head.mark_retried()
            session.add(head)
            save(session, db_run, "target.parent")
            return db_run

    # -- Internals -------------------------------------------------------------

    def _lock(self, run_id: UUID) -> Run:
        """Load a run for a write, holding its row for the rest of the transaction.

        Args:
            run_id: The run UUID.

        Returns:
            The run row, its state read fresh. Its target is not loaded: a
            locking select rejects the outer join, so a caller that needs it
            reaches it while the session is open.

        Raises:
            NotFoundError: If the run is not found.
        """
        statement = select(Run).where(Run.id == run_id).with_for_update().execution_options(populate_existing=True)
        with session_scope(self._engine) as session:
            db_run = session.exec(statement).first()
            if db_run is None:
                raise NotFoundError(f"Run {run_id} not found")
            return db_run

    def _start(self, db_run: Run) -> None:
        """Fold a ``run_started``: a dispatched run becomes running.

        Args:
            db_run: The run, locked.
        """
        if db_run.status == RunStatus.RUNNING:
            return
        if db_run.status != RunStatus.DISPATCHED:
            logger.warning("Run %s reported starting while already %s", db_run.id, db_run.status)
            return
        db_run.status = RunStatus.RUNNING
        db_run.started_at = datetime.now(UTC)

    def _end(self, db_run: Run, status: RunStatus, *, error: str | None = None) -> None:
        """Fold a run's own ending, unless another ending came first.

        Args:
            db_run: The run, locked, its target reachable.
            status: ``success`` or ``failed``.
            error: Why a failed run failed.
        """
        if db_run.status in TERMINAL_RUN_STATUSES:
            logger.warning("Run %s reported %s while already %s", db_run.id, status.value, db_run.status)
            return
        self._finish(db_run, status, error=error)

    def _apply_effects_once(
        self,
        db_run: Run,
        events: Sequence[il.Event],
        inserted: set[str],
        effects: Mapping[str, il.Effect],
    ) -> None:
        """Apply the effects that travel with the run's own ending, unless that ending was delivered before.

        A resent final batch carries the same ending, already stored, and must
        not write back a credential a later run has rotated since.

        Args:
            db_run: The run, locked.
            events: The batch.
            inserted: The ids of the batch's events this delivery inserted.
            effects: Operation effects keyed by component id.
        """
        ending = next((event for event in events if event.type in _RUN_ENDINGS), None)
        if ending is None or ending.id not in inserted:
            logger.warning("Run %s delivered effects without a new ending of its own; not applied", db_run.id)
            return
        self._apply_effects(db_run, effects)

    def _apply_effects(self, db_run: Run, effects: Mapping[str, il.Effect]) -> None:
        """Merge the operations' effects onto their component rows.

        Only an operation of the run's target may be written: a job's
        operations are its targets' assets, which the job neither is nor
        owns, so membership in ``target.operations()`` is the rule.

        Args:
            db_run: The run, locked.
            effects: Operation effects keyed by component id.
        """
        if db_run.component_id is None:
            logger.warning("Run %s reported effects but its target is gone", db_run.id)
            return
        components = self._components()
        [target] = self._collection(db_run.org_id).load(str(db_run.component_id))
        allowed = {operation.id for operation in target.operations()} if isinstance(target, il.Workload) else set()
        for component_id, effect in effects.items():
            if component_id not in allowed:
                logger.warning(
                    "Run %s reported effects for %s, not an operation of its target", db_run.id, component_id
                )
                continue
            if effect.config:
                components.merge_config(UUID(component_id), effect.config)
            if effect.state:
                components.stamp_state(UUID(component_id), **effect.state)

    def _fail(self, db_run: Run, error: str) -> None:
        """Finish a run as failed, for a reason no runner reported.

        Nothing is written to the run's events: they are what its process
        reported, and the reason is the run's own state.

        Args:
            db_run: The run, locked.
            error: Why the run failed, as a reader should see it.

        Raises:
            ConflictError: If the run is already terminal; nothing is recorded.
        """
        if db_run.status in TERMINAL_RUN_STATUSES:
            raise ConflictError(f"Run {db_run.id} is already {db_run.status}")
        self._finish(db_run, RunStatus.FAILED, error=error)

    def _finish(self, db_run: Run, status: RunStatus, *, error: str | None = None) -> None:
        """End a run: the single step every ending takes, in the caller's transaction.

        Records why the run did not succeed on the run itself, settles the
        quota reservation (only a success is charged), stamps the target's
        last run on a verdict, records a verdict for every operation
        the run left open (on a success that is a bug of the executor, and
        logged), queues the next attempt of a failure its policy allows, and
        advances the run's backfill. The retry is queued before the
        backfill advances, so the batch's in-flight count sees the successor
        and does not finalize early.

        Args:
            db_run: The run, locked, its target reachable.
            status: How the run ended: ``success``, ``failed`` or ``canceled``.
            error: Why a failed run failed, recorded on the run and carried
                onto the operations it interrupted; ``None`` for a success, a
                cancel, or a run that failed only because operations failed.

        Raises:
            ConflictError: If the run is already terminal, so a late ending
                (an executor's, after the reaper failed its run) cannot
                overwrite the verdict or queue a retry of work that succeeded.
        """
        if db_run.status in TERMINAL_RUN_STATUSES:
            raise ConflictError(f"Run {db_run.id} is already {db_run.status}")
        with session_scope(self._engine) as session:
            if status == RunStatus.CANCELED:
                db_run.cancel()
            else:
                db_run.status = status
            db_run.completed_at = datetime.now(UTC)
            db_run.error = Event.sanitize_text(error)
            session.add(db_run)

            UsageLedger(session).settle_run(db_run, success=status == RunStatus.SUCCESS)

            if status != RunStatus.CANCELED and db_run.target is not None:
                db_run.target.stamp_state(
                    last_run_at=db_run.completed_at, last_run_status=db_run.status, last_run_id=str(db_run.id)
                )
                session.add(db_run.target)

            closed = self._events.close_operations(db_run, error=error)
            if closed and status == RunStatus.SUCCESS:
                logger.warning(
                    "Run %s succeeded with %d open operation(s); its executor should have ended them", db_run.id, closed
                )

            if status == RunStatus.FAILED:
                self._plan_retry(db_run)

            if db_run.backfill_id:
                self._backfills.advance(db_run.backfill_id, failed=status == RunStatus.FAILED)

    def _plan_retry(self, db_run: Run) -> Run | None:
        """Queue the next attempt of a failed run, when its budget allows one.

        Called from the single terminal path, in the transaction that marks
        the run failed, so a doomed attempt never looks final to anything
        reading the table — which is what lets the hook evaluator gate on the
        successor's existence without knowing anything about budgets. The
        successor stays in its predecessor's backfill and stack, and re-runs
        only what failed.

        The quota is deliberately not checked here: dispatch is the
        authoritative gate and cancels an over-quota run at claim time, like
        any other run.

        Args:
            db_run: The run that just failed, its target loaded.

        Returns:
            The queued successor, or ``None`` when nothing is retried.
        """
        policy = db_run.target.retry_policy if db_run.target is not None else None
        if policy is None or not policy.allows(db_run.attempt + 1):
            return None

        successor = Run(
            org_id=db_run.org_id,
            component_id=db_run.component_id,
            backfill_id=db_run.backfill_id,
            partition_key=db_run.partition_key,
            status=RunStatus.QUEUED,
            scheduled_for=datetime.now(UTC) + timedelta(seconds=policy.delay_before(db_run.attempt + 1)),
            retry_of=db_run.id,
            root_run_id=db_run.root_run_id,
            attempt=db_run.attempt + 1,
            retry_scope="failed",
            billable=db_run.billable,
        )
        db_run.mark_retried()
        with session_scope(self._engine) as session:
            session.add_all((successor, db_run))
            session.flush()
        logger.info("Queued attempt %d of run stack %s", successor.attempt, successor.root_run_id)
        return successor

    def _cancel_over_quota(self, db_run: Run) -> None:
        """Cancel a quota-denied run, its backfill with it, and record why on the run.

        Args:
            db_run: The run the quota denied.
        """
        db_run.cancel()
        db_run.error = "The organisation's monthly successful-run quota is exhausted"
        if db_run.backfill_id:
            with suppress(ConflictError):
                self._backfills.cancel(db_run.backfill_id, in_flight=False)
        with session_scope(self._engine) as session:
            session.add(db_run)

    def _filters(self, org_id: UUID, query: RunQuery) -> builtins.list[Any]:
        """The where-clauses of a runs listing.

        ``after``/``before`` select the runs whose execution *overlaps* the window
        — a run occupies ``[started_at, completed_at)``, left open-ended while it
        is still running. Runs that never started occupy no time and so fall
        outside every window. ``completed_after``/``completed_before`` read
        the completion instant alone, so they keep a run that ended without
        ever starting (failed or canceled in the queue) and drop every run
        not yet completed.

        The target filters read the target component through the relationship,
        so a run whose target was deleted matches none of them.

        Args:
            org_id: Organisation whose runs are listed; always applied.
            query: The filters to translate; see :class:`RunQuery`.

        Returns:
            Filter expressions for the given criteria.
        """
        filters: builtins.list[Any] = [Run.org_id == org_id]
        target = col(Run.target)
        if query.q:
            filters.append(
                target.has(
                    col(Component.name).icontains(query.q, autoescape=True)
                    | col(Component.key).icontains(query.q, autoescape=True)
                )
            )
        if query.component_kind:
            filters.append(target.has(col(Component.kind) == query.component_kind))
        if query.component_key:
            filters.append(target.has(col(Component.key) == query.component_key))
        if query.component_id:
            filters.append(Run.component_id == query.component_id)
        if query.backfill_id:
            filters.append(Run.backfill_id == query.backfill_id)
        if query.root_run_id:
            filters.append(Run.root_run_id == query.root_run_id)
        elif not query.all_attempts:
            filters.append(latest_attempt())
        if query.status:
            filters.append(col(Run.status).in_(query.status))
        if query.after is not None:
            filters.append(col(Run.completed_at).is_(None) | (col(Run.completed_at) >= query.after))
        if query.before is not None:
            filters.append(col(Run.started_at) <= query.before)
        if query.after is not None and query.before is None:
            # An `after` bound alone still means "ran at some point", so a
            # never-started run must not slip through on the NULL completed_at.
            filters.append(col(Run.started_at).is_not(None))
        if query.completed_after is not None:
            filters.append(col(Run.completed_at) >= query.completed_after)
        if query.completed_before is not None:
            filters.append(col(Run.completed_at) <= query.completed_before)
        return filters

    @staticmethod
    def _order(query: RunQuery) -> tuple[Any, ...]:
        """The ORDER BY of a runs listing, ending on the id so pages never overlap.

        A backfill's runs share one ``created_at`` (one transaction creates
        them all), so without the tiebreaker offset paging could repeat or
        skip rows.

        Args:
            query: The listing's query; its ``sort`` wins, else one stack lists
                its attempts newest first and anything else lists newest first.

        Returns:
            The ordering clauses.
        """
        if query.sort is None:
            primary = col(Run.created_at).desc() if query.root_run_id is None else col(Run.attempt).desc()
        else:
            column = col(getattr(Run, query.sort.removeprefix("-")))
            primary = (column.desc() if query.sort.startswith("-") else column.asc()).nulls_last()
        return (primary, col(Run.id).asc())
