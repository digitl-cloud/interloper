"""Operation runs, the backfills that batch them, and the events they emit."""

import json
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any, ClassVar, NamedTuple, Optional
from uuid import UUID, uuid4

import interloper as il
from sqlalchemy import ForeignKey, Index, PrimaryKeyConstraint, event
from sqlmodel import AutoString, Column, Relationship, SQLModel, text
from sqlmodel import Field as SQLField

from interloper_db.models.columns import PortableJSON, TZDateTime, timestamp_column
from interloper_db.models.components import Component

MAX_EVENT_TEXT = 60_000
"""Defensive cap for free-text event fields (well under Postgres limits)."""

PROMOTED_METADATA_KEYS = frozenset(
    {"run_id", "org_id", "component_id", "component_kind", "component_key", "error", "traceback", "message", "level"}
)
"""Metadata keys promoted to their own ``events`` columns; everything else spills into ``data``."""


class RunStatus(StrEnum):
    """Where a run stands in its lifecycle.

    ``pending`` holds a backfill's runs beyond its concurrency until a slot
    frees; the queue claims a ``queued`` run as ``dispatched``, and the
    executor starts it ``running``. The column stores the value, so a row
    read back carries the plain string, which compares equal to its member.
    """

    PENDING = "pending"
    QUEUED = "queued"
    DISPATCHED = "dispatched"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELED = "canceled"


class BackfillStatus(StrEnum):
    """Where a backfill stands: its verdict is its runs' once the last one ends."""

    QUEUED = "queued"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELED = "canceled"


class Overdue(NamedTuple):
    """Why a run should be failed now.

    Attributes:
        kind: The rule that caught it, bounded for metrics: ``startup``,
            ``heartbeat`` or ``timeout``.
        reason: The sentence recorded as the run's error.
    """

    kind: str
    reason: str


TERMINAL_RUN_STATUSES = frozenset({RunStatus.SUCCESS, RunStatus.FAILED, RunStatus.CANCELED})
OPEN_RUN_STATUSES = frozenset({RunStatus.QUEUED, RunStatus.DISPATCHED, RunStatus.RUNNING})
ACTIVE_BACKFILL_STATUSES = frozenset({BackfillStatus.QUEUED, BackfillStatus.RUNNING})


class Backfill(SQLModel, table=True):
    """A backfill spanning a date range with multiple runs.

    ``target`` resolves the component's identity; ``component_id`` nulls on
    deletion (runs and backfills are kept as history), so a ``None`` target
    means exactly that. The relationship is deliberately lazy — a mapped
    eager join would ride into every query, and ``FOR UPDATE`` (the queue
    claim, backfill cancelation) rejects outer joins — so reader queries
    opt in with ``joinedload`` and writers touch it before detaching.
    """

    __tablename__: ClassVar[str] = "backfills"
    __table_args__: ClassVar[tuple[Any, ...]] = (
        Index(
            "ix_backfills_hooks_pending",
            "completed_at",
            postgresql_where=text("hooks_evaluated_at IS NULL"),
            sqlite_where=text("hooks_evaluated_at IS NULL"),
        ),
    )

    id: UUID = SQLField(
        default=None,
        primary_key=True,
        sa_column_kwargs={"server_default": text("gen_random_uuid()")},
    )
    component_id: UUID | None = SQLField(
        default=None,
        sa_column=Column(ForeignKey("components.id", ondelete="SET NULL"), index=True),
    )
    org_id: UUID = SQLField(index=True)
    status: BackfillStatus = SQLField(default=BackfillStatus.QUEUED, sa_type=AutoString)
    start_key: str
    end_key: str
    concurrency: int = 1
    fail_fast: bool = False
    partitions: int = 0
    started_at: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))
    completed_at: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))
    hooks_evaluated_at: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))
    created_at: datetime | None = timestamp_column()

    runs: list["Run"] = Relationship(back_populates="backfill")
    target: Optional["Component"] = Relationship()


class Run(SQLModel, table=True):
    """A single execution of a component's operation.

    A run is one *attempt*. ``root_run_id`` groups the attempts of one unit of
    work into a stack and is the run's own id for a first attempt, so stack
    membership is one indexed predicate rather than a recursive walk. A stack
    is a linear chain: each attempt number is held by exactly one run.
    ``retried`` is set on a run in the transaction that queues its next
    attempt and never cleared, so a stack's latest attempt is the one run of
    it not retried, read off the row rather than probed for on every listing.
    A retry may re-run only what failed, so an earlier attempt's successes
    still stand: retried says the stack went on, not that the run was undone.
    ``scheduled_for`` is the earliest instant the queue may claim the run,
    which is how a retry's backoff is served without a second status.

    ``error`` is why the run did not succeed as a run: the fault its runner
    reported, or the reason the platform ended it (the reaper, a failed
    dispatch, an exhausted quota). It is ``None`` for a success, a plain
    cancel, or a run that failed only because operations failed, whose
    reasons are on their own verdicts. Every ending writes it, so no reader
    looks for it in the run's events.

    ``hooks_evaluated_at`` is the hook evaluator's cursor: a terminal run is
    swept until it is stamped, however long it took to commit and whatever
    the scheduler was doing at the time.

    ``quota_reserved_at`` is set when a dispatch-time quota reservation was
    taken; its month tells settlement which usage period to release.

    ``heartbeat_at`` is the run's proof of life: the queue stamps it at
    dispatch and every batch the executing run reports renews it, so a run
    silent for too long is dead whatever became of its pod. It is never
    cleared, so a finished run still shows when it was last alive.

    ``billable`` records the operation's declaration at creation time, so
    quota decisions survive the component (``component_id`` nulls on
    deletion and runs are kept as history). ``target`` resolves the
    component's identity — a ``None`` target means it was deleted; same
    deliberately-lazy contract as :class:`Backfill`.
    """

    __tablename__: ClassVar[str] = "runs"
    __table_args__: ClassVar[tuple[Any, ...]] = (
        Index("ix_runs_org_id_created_at", "org_id", "created_at"),
        Index("ix_runs_org_id_completed_at", "org_id", "completed_at"),
        Index("ix_runs_component_id_created_at", "component_id", "created_at"),
        Index("ix_runs_claim", "status", "scheduled_for", "created_at"),
        Index(
            "ix_runs_last_success",
            "component_id",
            "completed_at",
            postgresql_where=text("status = 'success'"),
            sqlite_where=text("status = 'success'"),
        ),
        Index("ix_runs_backfill_id_status", "backfill_id", "status"),
        Index("ix_runs_root_run_id_attempt", "root_run_id", "attempt", unique=True),
        Index(
            "ix_runs_hooks_pending",
            "completed_at",
            postgresql_where=text("hooks_evaluated_at IS NULL"),
            sqlite_where=text("hooks_evaluated_at IS NULL"),
        ),
    )

    id: UUID = SQLField(
        default=None,
        primary_key=True,
        sa_column_kwargs={"server_default": text("gen_random_uuid()")},
    )
    component_id: UUID | None = SQLField(
        default=None,
        sa_column=Column(ForeignKey("components.id", ondelete="SET NULL")),
    )
    org_id: UUID
    backfill_id: UUID | None = SQLField(default=None, foreign_key="backfills.id")
    partition_key: str | None = None
    status: RunStatus = SQLField(default=RunStatus.QUEUED, sa_type=AutoString)
    retry_of: UUID | None = SQLField(
        default=None,
        sa_column=Column(ForeignKey("runs.id", ondelete="SET NULL"), index=True),
    )
    attempt: int = 1
    retried: bool = SQLField(default=False, sa_column_kwargs={"server_default": text("false")})
    retry_scope: str | None = None
    root_run_id: UUID = SQLField(
        default=None,
        sa_column=Column(ForeignKey("runs.id", ondelete="SET NULL"), index=True, nullable=False),
    )
    scheduled_for: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))
    billable: bool = True
    quota_reserved_at: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))
    started_at: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))
    heartbeat_at: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))
    completed_at: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))
    hooks_evaluated_at: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))
    error: str | None = None
    created_at: datetime | None = timestamp_column()

    backfill: Backfill | None = Relationship(back_populates="runs")
    target: Optional["Component"] = Relationship()

    def cancel(self) -> None:
        """Cancel a run; a canceled run fires no hooks, so they are settled here."""
        self.status = RunStatus.CANCELED
        self.hooks_evaluated_at = datetime.now(UTC)

    def overdue(
        self,
        now: datetime,
        *,
        startup_timeout: int,
        heartbeat_timeout: int,
        run_timeout: int | None,
    ) -> Overdue | None:
        """Why this run should be failed at *now*, if it should.

        A dispatched run whose pod has not started within the startup timeout
        never will. A running run whose heartbeat went silent is dead, whatever
        became of its pod. A running run past its deadline (its job's
        ``timeout``, else *run_timeout*) has taken too long. A run without a
        heartbeat (started before heartbeats existed) is judged by its deadline
        alone.

        Args:
            now: The database clock's current time.
            startup_timeout: Seconds a dispatched run may take to start.
            heartbeat_timeout: Seconds a running run may stay silent.
            run_timeout: Seconds a run may take when its job declares no
                ``timeout``; ``None`` sets no deadline for those runs. The
                target must be loaded for the job's own to apply.

        Returns:
            The rule that caught it and the failure reason, or ``None`` while
            the run is in good standing.
        """
        heartbeat = self.heartbeat_at
        if self.status == RunStatus.DISPATCHED:
            if heartbeat is not None and heartbeat < now - timedelta(seconds=startup_timeout):
                return Overdue("startup", f"Run did not start within {startup_timeout}s")
            return None
        if self.status != RunStatus.RUNNING:
            return None
        if heartbeat is not None and heartbeat < now - timedelta(seconds=heartbeat_timeout):
            return Overdue("heartbeat", f"No heartbeat since {heartbeat:%Y-%m-%d %H:%M:%S} UTC")
        timeout = (self.target.run_timeout if self.target is not None else None) or run_timeout
        if timeout is not None and self.started_at is not None and self.started_at < now - timedelta(seconds=timeout):
            return Overdue("timeout", f"Timed out after {timeout}s")
        return None

    def mark_retried(self) -> None:
        """Record that the run's next attempt is queued, and settle its hooks: its failure is not the stack's verdict.

        A failure whose hooks already ran stays stamped as it was.
        """
        self.retried = True
        if self.hooks_evaluated_at is None:
            self.hooks_evaluated_at = datetime.now(UTC)

    @property
    def observed_at(self) -> datetime:
        """The instant the run observes at: when it became due, on its job's clock.

        A snapshot asset writes the period holding this instant. A run is due
        when it was created, or at ``scheduled_for`` when a retry's backoff
        holds it; a run not yet saved is due now. The clock is the job's
        timezone, so a daily snapshot of a Berlin job is Berlin's day, and UTC
        for any other target. The target must be loaded.
        """
        due = self.scheduled_for or self.created_at or datetime.now(UTC)
        if self.target is None or self.target.kind != "job":
            return due.astimezone(UTC)
        return due.astimezone(il.CronJob.zone(self.target.config or {}))

    def event_metadata(self, target: Component | None) -> dict[str, Any]:
        """This run's ids plus its target's identity, for the events it emits.

        The runner spreads this into every event it emits. The ``target_*``
        keys have no structured column on ``events`` — they land in each
        event's ``data``, making events self-describing for telemetry (which
        component the run executed, under what name at the time) without a
        join back through ``runs``. ``observed_at`` is the instant a snapshot
        asset writes the period of (see `observed_at`), so the run and every
        process executing one of its operations write the same one.

        Args:
            target: The component this run targets, or None when it no longer
                resolves.

        Returns:
            The metadata dict.
        """
        metadata: dict[str, Any] = {
            "run_id": str(self.id),
            "backfill_id": str(self.backfill_id) if self.backfill_id else None,
            "org_id": str(self.org_id),
            "attempt": self.attempt,
            "observed_at": self.observed_at.isoformat(),
        }
        if target is not None:
            metadata |= {
                "target_id": str(target.id),
                "target_kind": target.kind,
                "target_key": target.key,
                "target_name": target.name,
            }
        return metadata


@event.listens_for(Run, "before_insert")
def _stamp_stack_root(_mapper: Any, _connection: Any, target: Run) -> None:
    """Default a run's stack root to itself, and its id to a fresh one.

    A first attempt roots its own stack, which cannot be expressed as a column
    default because it references the row's own id. Doing it here rather than
    at each creation site keeps the invariant in one place: a ``table=True``
    model skips pydantic validation, so a validator would never fire, and
    every caller remembering would be a trap for the next one. The id is
    generated too, because the root cannot be set before it exists; the
    column's server default stays for rows inserted outside the ORM.

    Args:
        _mapper: The mapper being flushed, unused.
        _connection: The connection the flush runs on, unused.
        target: The run row about to be inserted, stamped in place.
    """
    if target.id is None:
        target.id = uuid4()
    if target.root_run_id is None:
        target.root_run_id = target.id


class RunToken(SQLModel, table=True):
    """The token a run's pod reports with, one per run: only its hash persists, as a login session's does.

    The token is accepted while its run is dispatched or running, and for
    ``grace`` seconds after the run ended, so a pod whose run was ended
    elsewhere can still deliver what it holds.
    """

    __tablename__: ClassVar[str] = "run_tokens"

    run_id: UUID = SQLField(sa_column=Column(ForeignKey("runs.id", ondelete="CASCADE"), primary_key=True))
    token_hash: str = SQLField(index=True, unique=True)
    grace: int


class Event(SQLModel, table=True):
    """An execution event persisted for observability.

    Follows the same contract as ``components``: ``component_id``/
    ``component_kind``/``component_key`` reference the component the event
    concerns — any kind, no schema change per kind. Deliberately no foreign
    key: events are history and outlive the component; the denormalized
    kind/key snapshot keeps a deleted component's events readable. The
    structured columns carry only what every consumer renders; the rest of
    the producer's metadata lands losslessly in ``data``.
    """

    __tablename__: ClassVar[str] = "events"
    __table_args__: ClassVar[tuple[Any, ...]] = (
        Index("ix_events_run_id_timestamp", "run_id", "timestamp"),
        Index("ix_events_component_lookup", "run_id", "component_id", "event_type", "timestamp"),
        # Error events are a small fraction of the table, so windowed error
        # scans (``EventStore.error_groups``) read a small partial index.
        Index(
            "ix_events_errors",
            "org_id",
            "timestamp",
            postgresql_where=text("error IS NOT NULL"),
            sqlite_where=text("error IS NOT NULL"),
        ),
    )

    id: UUID = SQLField(
        default=None,
        primary_key=True,
        sa_column_kwargs={"server_default": text("gen_random_uuid()")},
    )
    org_id: UUID
    run_id: UUID | None = SQLField(default=None, foreign_key="runs.id")
    event_type: str
    error: str | None = None
    traceback: str | None = None
    component_id: UUID | None = SQLField(default=None)
    component_kind: str | None = None
    component_key: str | None = None
    message: str | None = None
    level: str | None = None
    data: dict[str, Any] | None = SQLField(default=None, sa_column=Column(PortableJSON))
    timestamp: datetime = SQLField(sa_column=Column(TZDateTime))

    @classmethod
    def from_event(cls, event: il.Event, org_id: UUID, run_id: UUID | None) -> "Event":
        """Build the row a framework event persists as.

        The component reference comes from the ``component_id``,
        ``component_kind`` and ``component_key`` metadata every core emitter
        stamps. Metadata not covered by a structured column lands losslessly
        in ``data``. Free text is sanitised so a stray NUL byte or an
        oversized traceback cannot fail the write.

        Args:
            event: The framework event. A non-UUID ``id`` is replaced by a
                fresh one, which forfeits the upsert's idempotency.
            org_id: Organisation UUID.
            run_id: Run UUID, or ``None`` for an event emitted outside any run.

        Returns:
            The row, not yet persisted.
        """
        metadata = event.metadata
        try:
            event_id = UUID(event.id)
        except (ValueError, TypeError):
            event_id = uuid4()
        component_id = metadata.get("component_id")
        # None values are the absence of a key, not payload: producers emit
        # them unconditionally (backfill_id on non-backfill runs, ...).
        data = {k: v for k, v in metadata.items() if k not in PROMOTED_METADATA_KEYS and v is not None}
        return cls(
            id=event_id,
            org_id=org_id,
            run_id=run_id,
            event_type=event.type.value,
            component_id=UUID(str(component_id)) if component_id else None,
            component_kind=cls.sanitize_text(metadata.get("component_kind")),
            component_key=cls.sanitize_text(metadata.get("component_key")),
            error=cls.sanitize_text(metadata.get("error")),
            traceback=cls.sanitize_text(metadata.get("traceback")),
            message=cls.sanitize_text(metadata.get("message")),
            level=cls.sanitize_text(metadata.get("level")),
            data=cls._sanitize_data(data),
            timestamp=event.timestamp,
        )

    @staticmethod
    def sanitize_text(value: object, *, max_len: int = MAX_EVENT_TEXT) -> str | None:
        """Make a free-text event field safe to persist.

        Postgres ``text`` columns cannot store NUL bytes: a single one makes
        the whole INSERT raise, which, because event persistence is best
        effort, would silently drop the event. NULs are stripped and the
        length capped so an oversized traceback cannot fail the write either.

        Args:
            value: The raw field value, or ``None`` when the producer omitted
                it; anything else than a string (a dict an asset logged) is
                stored as its ``str()``.
            max_len: Maximum characters to keep before truncating.

        Returns:
            The cleaned string, or ``None`` if *value* is ``None``.
        """
        if value is None:
            return None
        cleaned = str(value).replace("\x00", "")
        if len(cleaned) > max_len:
            cleaned = cleaned[:max_len] + "…[truncated]"
        return cleaned

    @staticmethod
    def _sanitize_data(metadata: dict[str, Any]) -> dict[str, Any] | None:
        """Make a metadata dict safe to persist as JSONB, best effort.

        Non-JSON values are coerced through ``str``; a dict that still cannot
        be encoded (circular refs, NaN) is dropped rather than failing the
        event write. Postgres ``jsonb`` rejects NUL escapes the way ``text``
        rejects NUL bytes, so they are stripped from the encoded form; an
        oversized payload is replaced by a marker.

        Args:
            metadata: The event metadata left over once the promoted keys are
                stripped; an empty dict means there is nothing to store.

        Returns:
            The cleaned dict, or ``None`` when there is nothing worth storing.
        """
        if not metadata:
            return None
        try:
            encoded = json.dumps(metadata, default=str, allow_nan=False)
        except (TypeError, ValueError):
            return None
        if len(encoded) > MAX_EVENT_TEXT:
            return {"truncated": True}
        if "\\u0000" in encoded:
            encoded = encoded.replace("\\u0000", "")
        return json.loads(encoded) or None


class Execution(SQLModel, table=True):
    """One operation's execution within a run: its verdict, timestamps and attempts.

    One row per ``(run, operation)``, folded from the operation's lifecycle
    events as they are saved: latest attempt first, then severity, then
    recency decides the status, and the timestamps span every attempt, so a
    retried operation reads as one execution from its first start to its
    final outcome. The fold is a trigger on ``events`` (migrations 0003 and
    0004 on Postgres, :class:`~interloper_db.sqlite.SQLiteFolds` on SQLite), so the
    application never writes this table. The partition the operation's
    events name, else its run's, is stamped on the row as it is created, so
    a snapshot's execution is filed under the period it observed, and
    :class:`Partition` folds each execution under that key.
    """

    __tablename__: ClassVar[str] = "executions"
    __table_args__: ClassVar[tuple[Any, ...]] = (
        Index("ix_executions_latest", "org_id", "component_id", text("created_at DESC")),
    )

    run_id: UUID = SQLField(sa_column=Column(ForeignKey("runs.id", ondelete="CASCADE"), primary_key=True))
    component_id: UUID = SQLField(primary_key=True)
    org_id: UUID
    component_key: str | None = None
    partition_key: str | None = None
    status: str
    attempts: int = 1
    started_at: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))
    completed_at: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))
    created_at: datetime | None = SQLField(default=None, sa_column=Column(TZDateTime))


class Partition(SQLModel, table=True):
    """What an asset's executions came to for one of its partitions, from runs of any target.

    One row per organisation, asset and partition key ever attempted, folded
    from ``executions``: ``succeeded`` once any execution of the pair
    succeeded, ``failed_run_id`` the greatest id among the runs whose
    execution of it failed. The fold is a trigger on ``executions``, beside
    :class:`Execution`'s, so the application never writes this table. The
    primary key leads with the organisation, as every read of it is scoped to one, and
    carries both outcomes, so coverage reads an asset's partitions off the
    index, in key order, without visiting the table. Like ``executions``, the
    table keeps a deleted asset's rows: neither id is a foreign key.
    """

    __tablename__: ClassVar[str] = "partitions"
    __table_args__: ClassVar[tuple[Any, ...]] = (
        PrimaryKeyConstraint(
            "org_id", "component_id", "partition_key", postgresql_include=["succeeded", "failed_run_id"]
        ),
    )

    org_id: UUID
    component_id: UUID
    partition_key: str
    succeeded: bool = False
    failed_run_id: UUID | None = None
