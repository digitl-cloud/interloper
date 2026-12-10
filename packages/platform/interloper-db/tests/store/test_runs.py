"""Tests for the run lifecycle methods in ``RunStore`` (``store/runs.py``).

These run against an in-memory SQLite database (only the runs/backfills
tables) so status transitions are exercised against real SQL.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, ClassVar
from uuid import UUID, uuid4

import interloper as il
import pytest
from interloper import runner
from interloper.errors import ConfigError, DAGError, PartitionError
from pydantic import ValidationError
from sqlalchemy import Engine, event
from sqlalchemy.pool import StaticPool
from sqlmodel import Session, col, select

from interloper_db import ComponentLoadError, ConflictError, NotFoundError, RunResponse
from interloper_db import engine as engine_module
from interloper_db.crypto import hash_token
from interloper_db.models import (
    Backfill,
    BackfillStatus,
    Component,
    ComponentRelation,
    Event,
    Execution,
    Quota,
    Run,
    RunStatus,
    RunToken,
    Usage,
    table_of,
)
from interloper_db.settings import QuotaSettings
from interloper_db.store import Collection, ComponentRef, EventQuery, PageQuery, RunQuery, Store
from interloper_db.store.quotas import METRIC_SUCCESSFUL_RUNS, UsageLedger
from interloper_db.store.runs import partition_key_range, partition_keys_overlapping

_ORG_ID = uuid4()


class FakePlumbing(il.Operation):
    """Test-only kind whose operation is platform plumbing (non-billable)."""

    kind: ClassVar[str] = "fake_plumbing"
    billable: ClassVar[bool] = False

    async def execute(self, context: il.OperationContext) -> il.OperationResult:
        """Do nothing.

        Args:
            context: The platform-provided execution context, unused.

        Returns:
            An effectless success.
        """
        return il.OperationResult()


il.KINDS.register(FakePlumbing.kind, FakePlumbing.anchor())

_DAILY = il.TimePartitionConfig(column="date", allow_window=False)


class DemoSource(il.Source):
    """A daily source whose assets form the ``a -> b,c,d -> e`` DAG."""

    @il.asset(partitioning=_DAILY)
    def a(self) -> list[dict]:
        return []

    @il.asset(partitioning=_DAILY)
    def b(self, a: il.Upstream) -> list[dict]:
        return []

    @il.asset(partitioning=_DAILY)
    def c(self, a: il.Upstream) -> list[dict]:
        return []

    @il.asset(partitioning=_DAILY)
    def d(self, a: il.Upstream) -> list[dict]:
        return []

    @il.asset(partitioning=_DAILY)
    def e(self, b: il.Upstream, c: il.Upstream, d: il.Upstream) -> list[dict]:
        return []


class EntitySource(il.Source):
    """A daily report next to an entity snapshot, the shape a backfill observes once."""

    @il.asset(partitioning=_DAILY)
    def stats(self) -> list[dict]:
        return []

    @il.asset(partitioning=il.SnapshotPartitionConfig(column="date"))
    def entities(self) -> list[dict]:
        return []


class ShopConnection(il.Connection):
    """Connection the shop source binds."""


class Warehouse(il.MemoryDestination):
    """Destination the test sources write to."""


class Shop(il.Source):
    """Upstream source: a bound connection and one asset other sources read."""

    connection: ShopConnection

    class Orders(il.Asset):
        """The asset the finance source reads by qualified key."""

        back = il.Relation("asset", "finance.revenue", optional=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class Finance(il.Source):
    """Downstream source whose assets both read ``shop.orders`` through an automatic relation."""

    class Revenue(il.Asset):
        """Asset with a cross-source upstream."""

        orders = il.Relation("asset", "shop.orders")

        def data(self, context: il.ExecutionContext, orders: il.Upstream) -> list[dict]:  # pragma: no cover
            return []

    class Cogs(il.Asset):
        """A second asset reading the same cross-source upstream as ``Revenue``."""

        orders = il.Relation("asset", "shop.orders")

        def data(self, context: il.ExecutionContext, orders: il.Upstream) -> list[dict]:  # pragma: no cover
            return []


class CampaignsA(il.Source):
    """First provider of a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """Campaigns."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class CampaignsB(il.Source):
    """Second provider of a ``campaigns`` asset."""

    class Campaigns(il.Asset):
        """Campaigns."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class Rollup(il.Source):
    """Source whose ``totals`` reads every source's ``campaigns``."""

    class Totals(il.Asset):
        """Totals over campaigns."""

        campaigns: list[il.Asset] = il.Relation("asset", "*.campaigns", many=True, optional=True)

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class InstanceSource(il.Source):
    """Discriminated source, so two of its instances coexist in one organisation."""

    account_id: str = il.InputField(default="", discriminator=True)

    class Rows(il.Asset):
        """Root asset of the instance."""

        def data(self, context: il.ExecutionContext) -> list[dict]:  # pragma: no cover
            return []


class SingleReader(il.Asset):
    """Parentless asset reading one ``instance_source.rows`` through a single-valued relation."""

    rows = il.Relation("asset", "instance_source.rows")

    def data(self, context: il.ExecutionContext, rows: il.Upstream) -> list[dict]:  # pragma: no cover
        return []


_CATALOG = il.Catalog.from_assets(
    [
        DemoSource,
        EntitySource,
        ShopConnection,
        Warehouse,
        Shop,
        Finance,
        CampaignsA,
        CampaignsB,
        Rollup,
        InstanceSource,
        SingleReader,
    ]
)


@pytest.fixture
def store() -> Iterator[Store]:
    """A store wired to a fresh in-memory SQLite database.

    Yields:
        The store bound to that database, disposed once the test finishes.
    """
    engine = engine_module.init_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _sqlite_uuid(dbapi_connection: Any, _record: Any) -> None:
        dbapi_connection.create_function("gen_random_uuid", 0, lambda: uuid4().hex)

    for model in (Backfill, Component, ComponentRelation, Run, RunToken, Event, Execution, Quota, Usage):
        table_of(model).create(engine)
    try:
        yield Store(catalog=_CATALOG, engine=engine)
    finally:
        engine.dispose()
        engine_module._engine = None


def _backfill(store: Store, *, days: int = 4, concurrency: int = 2) -> Backfill:
    """Start a daily backfill over a fresh job, from 2026-01-01 on.

    Args:
        store: The store under test.
        days: How many daily partitions it spans.
        concurrency: How many of its runs are queued at once.

    Returns:
        The created backfill.
    """
    return store.backfills.create(
        _ORG_ID,
        component_id=_component(store, kind="job"),
        start_key="2026-01-01",
        end_key=f"2026-01-{days:02d}",
        concurrency=concurrency,
    )


def _child(source: Component, key: str) -> Component:
    """Pick one child row of a source row by asset key.

    Args:
        source: The source row whose children are searched.
        key: The child asset's key.

    Returns:
        The matching child row.
    """
    return next(child for child in source.children if child.key == key)


def _component(store: Store, kind: str, key: str | None = None, name: str | None = None) -> UUID:
    with Session(store.engine) as session:
        row = Component(id=uuid4(), org_id=_ORG_ID, kind=kind, key=key or kind, name=name or kind)
        session.add(row)
        session.commit()
        assert row.id is not None
        return row.id


def _job_with_retry(store: Store, **policy: Any) -> UUID:
    """A job component whose config declares a retry policy.

    Returns:
        The component id.
    """
    with Session(store.engine) as session:
        row = Component(
            id=uuid4(),
            org_id=_ORG_ID,
            kind="job",
            key="job",
            name="job",
            config={"retry": policy} if policy else {},
        )
        session.add(row)
        session.commit()
        assert row.id is not None
        return row.id


def _operation_event(run: Run, event_type: il.EventType, component_id: UUID, *, attempt: int = 1) -> il.Event:
    """One of an operation's lifecycle events, with the id the runner derives.

    Args:
        run: The run the event belongs to.
        event_type: The operation-lifecycle event type.
        component_id: The operation.
        attempt: The attempt the event belongs to.

    Returns:
        The event.
    """
    return il.Event(
        type=event_type,
        metadata={"component_id": str(component_id), "component_key": "a", "attempt": attempt},
        id=runner.Run.operation_event_id(str(run.id), str(component_id), event_type, attempt=attempt),
    )


def _open_execution(run: Run, component_id: UUID, status: str) -> None:
    """Seed the executions row the trigger would have folded from an operation's events.

    SQLite carries no trigger, so a test that leaves an operation open writes
    the row itself.

    Args:
        run: The run the operation belongs to.
        component_id: The operation.
        status: ``queued`` or ``running``.
    """
    with Session(engine_module.get_engine()) as session:
        session.add(
            Execution(run_id=run.id, component_id=component_id, org_id=run.org_id, component_key="a", status=status)
        )
        session.commit()


def _run_event(run: Run, event_type: il.EventType, **metadata: Any) -> il.Event:
    """One of a run's own lifecycle events, as its runner reports it.

    Args:
        run: The run.
        event_type: The run-lifecycle event type.
        **metadata: More metadata (``error``).

    Returns:
        The event.
    """
    return il.Event(type=event_type, metadata={"run_id": str(run.id), **metadata})


def _running_over_a_source(store: Store) -> tuple[Run, UUID]:
    """A running run over the demo source, and the id of its asset ``a``.

    Args:
        store: The store under test, its catalog carrying the demo source.

    Returns:
        The run and the asset's id.
    """
    source = store.components.create(_ORG_ID, kind="source", key="demo_source")
    with Session(store.engine) as session:
        asset = session.exec(select(Component).where(Component.parent_id == source.id, Component.key == "a")).one()
        asset_id = asset.id
    run = store.runs.create(_ORG_ID, component_id=source.id)
    assert store.runs.claim_next() is not None
    assert store.runs.ingest(run.id, il.EventBatch([_run_event(run, il.EventType.RUN_STARTED)])) is True
    return store.runs.get(run.id), asset_id


class TestIngest:
    """One batch a pod reports: saved, folded into the run's state, and answered with whether the run was live."""

    def test_run_started_starts_the_run_and_renews_the_heartbeat(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID, component_id=_component(store, kind="job"))
        assert store.runs.claim_next() is not None

        live = store.runs.ingest(run.id, il.EventBatch([_run_event(run, il.EventType.RUN_STARTED)]))

        saved = store.runs.get(run.id)
        assert live is True
        assert saved.status == RunStatus.RUNNING and saved.started_at is not None and saved.heartbeat_at is not None

    def test_run_completed_ends_the_run_as_a_success(self, store: Store) -> None:
        run = store.runs.get(_running(store, component_id=_component(store, kind="job")))
        assert store.runs.ingest(run.id, il.EventBatch([_run_event(run, il.EventType.RUN_COMPLETED)])) is True
        assert store.runs.get(run.id).status == RunStatus.SUCCESS

    def test_run_failed_ends_the_run_with_the_events_reason(self, store: Store) -> None:
        run = store.runs.get(_running(store, component_id=_component(store, kind="job")))
        component_id = uuid4()
        started = _operation_event(run, il.EventType.OPERATION_STARTED, component_id)
        failed = _run_event(run, il.EventType.RUN_FAILED, error="RuntimeError: destination unreachable")
        _open_execution(run, component_id, "running")

        assert store.runs.ingest(run.id, il.EventBatch([started, failed])) is True

        ended = store.runs.get(run.id)
        assert (ended.status, ended.error) == (RunStatus.FAILED, "RuntimeError: destination unreachable")
        verdicts = store.events.list(run.org_id, EventQuery(event_type=["operation_failed"]), run_id=run.id).items
        assert [event.error for event in verdicts] == ["RuntimeError: destination unreachable"]

    def test_a_run_failed_only_by_its_operations_has_no_reason_of_its_own(self, store: Store) -> None:
        run = store.runs.get(_running(store, component_id=_component(store, kind="job")))

        store.runs.ingest(run.id, il.EventBatch([_run_event(run, il.EventType.RUN_FAILED)]))

        ended = store.runs.get(run.id)
        assert (ended.status, ended.error) == (RunStatus.FAILED, None)

    def test_a_replayed_terminal_batch_changes_nothing(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID, component_id=_job_with_retry(store, max_attempts=3, delay=0))
        assert store.runs.claim_next() is not None
        store.runs.ingest(run.id, il.EventBatch([_run_event(run, il.EventType.RUN_STARTED)]))
        batch = [_run_event(run, il.EventType.RUN_FAILED, error="boom")]

        first = store.runs.ingest(run.id, il.EventBatch(batch))
        replayed = store.runs.ingest(run.id, il.EventBatch(batch))

        assert first is True and replayed is True
        assert store.events.list(run.org_id, EventQuery(event_type=["run_failed"]), run_id=run.id).total == 1
        assert len(store.runs.attempts(run.root_run_id)) == 2

    def test_after_the_run_ended_events_are_saved_and_the_pod_is_told_to_stop(
        self, store: Store, caplog: pytest.LogCaptureFixture
    ) -> None:
        run = store.runs.get(_running(store, component_id=_component(store, kind="job")))
        store.runs.fail(run.id, "No heartbeat since noon")
        late = il.Event(type=il.EventType.LOG, metadata={"run_id": str(run.id), "message": "still here"})

        with caplog.at_level("WARNING", logger="interloper_db.store.runs"):
            live = store.runs.ingest(run.id, il.EventBatch([late, _run_event(run, il.EventType.RUN_COMPLETED)]))

        assert live is False
        assert store.runs.get(run.id).status == RunStatus.FAILED
        assert store.events.list(run.org_id, EventQuery(event_type=["log"]), run_id=run.id).total == 1
        assert "already failed" in caplog.text

    def test_effects_are_applied_and_not_stored(self, store: Store) -> None:
        run, asset_id = _running_over_a_source(store)
        effects = {str(asset_id): il.Effect(config={"note": "rotated"}, state={"cursor": "x"})}

        store.runs.ingest(run.id, il.EventBatch([_run_event(run, il.EventType.RUN_COMPLETED)], effects))

        asset = store.components.get(asset_id)
        assert (store.components.read(asset).config or {})["note"] == "rotated"
        assert (asset.state or {})["cursor"] == "x"
        data = [event.data for event in store.events.list(run.org_id, EventQuery(), run_id=run.id).items]
        assert all("rotated" not in str(entry) for entry in data)

    def test_effects_apply_once_with_the_runs_own_ending(self, store: Store) -> None:
        run, asset_id = _running_over_a_source(store)
        batch = [_run_event(run, il.EventType.RUN_COMPLETED)]
        store.runs.ingest(run.id, il.EventBatch(batch, {str(asset_id): il.Effect(config={"note": "first"}, state={})}))
        store.components.merge_config(asset_id, {"note": "newer"})

        store.runs.ingest(run.id, il.EventBatch(batch, {str(asset_id): il.Effect(config={"note": "first"}, state={})}))

        assert (store.components.read(store.components.get(asset_id)).config or {})["note"] == "newer"

    def test_effects_land_before_the_verdict_settles(self, store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
        run, asset_id = _running_over_a_source(store)
        seen: list[str] = []
        finish = store.runs._finish

        def recording_finish(db_run: Run, status: RunStatus, *, error: str | None = None) -> None:
            seen.append((store.components.read(store.components.get(asset_id)).config or {}).get("note", ""))
            finish(db_run, status, error=error)

        monkeypatch.setattr(store.runs, "_finish", recording_finish)
        store.runs.ingest(
            run.id,
            il.EventBatch(
                [_run_event(run, il.EventType.RUN_COMPLETED)],
                {str(asset_id): il.Effect(config={"note": "x"}, state={})},
            ),
        )

        assert seen == ["x"]

    def test_effects_outside_the_targets_operations_are_refused(
        self, store: Store, caplog: pytest.LogCaptureFixture
    ) -> None:
        run, _asset_id = _running_over_a_source(store)
        stranger = _component(store, kind="job", key="other")

        with caplog.at_level("WARNING", logger="interloper_db.store.runs"):
            store.runs.ingest(
                run.id,
                il.EventBatch(
                    [_run_event(run, il.EventType.RUN_COMPLETED)],
                    {str(stranger): il.Effect(config={}, state={"cursor": "x"})},
                ),
            )

        assert (store.components.get(stranger).state or {}).get("cursor") is None
        assert str(stranger) in caplog.text


class TestEndings:
    """A run's endings carry their reason on the run itself."""

    def test_fail_records_its_reason_on_the_run_and_authors_no_event(self, store: Store) -> None:
        run = store.runs.get(_running(store, component_id=_component(store, kind="job")))

        store.runs.fail(run.id, "boom")

        failed = store.runs.get(run.id)
        assert (failed.status, failed.error) == (RunStatus.FAILED, "boom")
        assert store.events.list(run.org_id, EventQuery(event_type=["run_failed"]), run_id=run.id).total == 0

    def test_fail_labels_a_started_operation_failed_with_the_reason(self, store: Store) -> None:
        run = store.runs.get(_running(store, component_id=_component(store, kind="job")))
        _open_execution(run, uuid4(), "running")

        store.runs.fail(run.id, "No heartbeat since noon")

        verdicts = store.events.list(run.org_id, EventQuery(event_type=["operation_failed"]), run_id=run.id).items
        assert [event.error for event in verdicts] == ["No heartbeat since noon"]

    def test_complete_records_a_success_and_warns_about_open_operations(
        self, store: Store, caplog: pytest.LogCaptureFixture
    ) -> None:
        run = store.runs.get(_running(store, component_id=_component(store, kind="job")))
        _open_execution(run, uuid4(), "queued")

        with caplog.at_level("WARNING", logger="interloper_db.store.runs"):
            store.runs.complete(run.id)

        assert store.runs.get(run.id).status == RunStatus.SUCCESS
        assert str(run.id) in caplog.text and "1 open operation" in caplog.text


class TestRunTargetOperations:
    """Run creation validates the target's operation and records billability."""

    def test_kind_without_operation_is_rejected(self, store: Store):
        target = _component(store, kind="destination")
        with pytest.raises(ConfigError, match="cannot be run"):
            store.runs.create(_ORG_ID, component_id=target)

    def test_missing_component_is_rejected(self, store: Store):
        with pytest.raises(NotFoundError):
            store.runs.create(_ORG_ID, component_id=uuid4())

    def test_billable_recorded_from_the_operation(self, store: Store):
        target = _component(store, kind="fake_plumbing")
        run = store.runs.create(_ORG_ID, component_id=target)
        assert run.billable is False


class TestTargetResolution:
    """Runs carry their target component, eagerly joined and deletion-aware."""

    def test_target_is_loaded_with_the_run(self, store: Store):
        target = _component(store, kind="job")
        created = store.runs.create(_ORG_ID, component_id=target)

        # Every access below happens after the store call returned (its
        # session is closed), so it only works if each path loaded the
        # relationship — create by touching it, get/list by eager join.
        assert created.target is not None and created.target.key == "job"

        run = store.runs.get(created.id)
        assert run.target is not None
        assert (run.target.kind, run.target.key, run.target.name) == ("job", "job", "job")

        listed = store.runs.list(_ORG_ID, RunQuery()).items
        assert [r.target.key for r in listed if r.target] == ["job"]

    def test_deleted_target_resolves_to_none(self, store: Store):
        target = _component(store, kind="job")
        created = store.runs.create(_ORG_ID, component_id=target)

        # Mirror the FK's ON DELETE SET NULL by hand — SQLite does not
        # enforce it without the foreign_keys pragma.
        with Session(store.engine) as session:
            run_row = session.get(Run, created.id)
            component = session.get(Component, target)
            assert run_row is not None and component is not None
            run_row.component_id = None
            session.add(run_row)
            session.delete(component)
            session.commit()

        run = store.runs.get(created.id)
        assert run.component_id is None
        assert run.target is None

    def test_retry_copies_the_record(self, store: Store):
        target = _component(store, kind="fake_plumbing")
        run = store.runs.create(_ORG_ID, component_id=target)
        store.runs.fail(run.id, "failed")

        retry = store.runs.retry(run.id)

        assert retry.billable is False


@contextmanager
def _statements(engine: Engine) -> Generator[list[str]]:
    sent: list[str] = []

    def record(_connection, _cursor, statement, *_) -> None:
        sent.append(statement)

    event.listen(engine, "before_cursor_execute", record)
    try:
        yield sent
    finally:
        event.remove(engine, "before_cursor_execute", record)


def _shop_orders(store: Store) -> tuple[Component, UUID]:
    """Create the ``shop`` source and return it with the id of its ``orders`` asset.

    Args:
        store: The store under test, its catalog carrying the shop source.

    Returns:
        The source row and the asset's id.
    """
    connection = store.components.create(_ORG_ID, kind="connection", key="shop_connection", config={})
    source = store.components.create(_ORG_ID, kind="source", key="shop", relations={"connection": [connection.id]})
    return source, _child(source, "orders").id


class TestRunResponse:
    """A run's response nests its target as a reference, however the row was read."""

    def test_a_run_nests_its_target_as_a_reference(self, store: Store):
        job = _component(store, kind="job", name="nightly")
        run = store.runs.create(_ORG_ID, component_id=job)

        response = RunResponse.from_run(store.runs.get(run.id), store.collection(_ORG_ID))

        assert response.component is not None
        assert response.component.id == str(job)
        assert response.component.kind == "job"
        assert response.component.name == "nightly"
        assert response.component.source_key is None
        assert "component_id" not in response.model_dump()

    def test_a_run_of_an_asset_names_its_source(self, store: Store):
        source, orders = _shop_orders(store)
        store.runs.create(_ORG_ID, component_id=orders)

        [item] = store.runs.list(_ORG_ID, RunQuery()).items
        response = RunResponse.from_run(item, store.collection(_ORG_ID))

        assert response.component is not None
        assert response.component.source_key == "shop"
        assert response.component.parent_id == str(source.id)

    def test_a_queued_run_of_an_asset_names_its_source_detached(self, store: Store):
        source, orders = _shop_orders(store)
        collection = store.collection(_ORG_ID)

        queued = RunResponse.from_run(store.runs.create(_ORG_ID, component_id=orders), collection)
        failed = store.runs.create(_ORG_ID, component_id=orders)
        store.runs.fail(failed.id, "failed")
        retried = RunResponse.from_run(store.runs.retry(failed.id), collection)

        for response in (queued, retried):
            assert response.component is not None
            assert response.component.source_key == "shop"
            assert response.component.parent_id == str(source.id)

    def test_a_run_whose_target_was_deleted_nests_none(self, store: Store):
        target = _component(store, kind="job")
        created = store.runs.create(_ORG_ID, component_id=target)
        with Session(store.engine) as session:
            run_row = session.get(Run, created.id)
            component = session.get(Component, target)
            assert run_row is not None and component is not None
            run_row.component_id = None
            session.add(run_row)
            session.delete(component)
            session.commit()

        response = RunResponse.from_run(store.runs.get(created.id), store.collection(_ORG_ID))

        assert response.component is None

    def test_a_run_listing_nests_its_targets_in_the_same_statements(self, store: Store):
        _source, orders = _shop_orders(store)
        collection = store.collection(_ORG_ID)

        def listed() -> list[str]:
            with _statements(store.engine) as sent:
                page = store.runs.list(_ORG_ID, RunQuery())
                sent_before_nesting = len(sent)
                [RunResponse.from_run(run, collection) for run in page.items]
            assert len(sent) == sent_before_nesting
            return sent

        store.runs.create(_ORG_ID, component_id=orders)
        one = listed()
        for _ in range(4):
            store.runs.create(_ORG_ID, component_id=orders)
        five = listed()

        assert len(five) == len(one)

    def test_a_run_listing_names_each_target_once(self, store: Store):
        _source, orders = _shop_orders(store)
        for _ in range(3):
            store.runs.create(_ORG_ID, component_id=orders)
        collection = store.collection(_ORG_ID)

        responses = [RunResponse.from_run(run, collection) for run in store.runs.list(_ORG_ID, RunQuery()).items]

        named = {id(response.component) for response in responses}
        assert len(responses) == 3
        assert len(named) == 1
        assert responses[0].component == ComponentRef.from_row(store.components.get(orders), collection)


class TestStackIdentity:
    """Every run belongs to a stack; a first attempt is its own root."""

    def test_a_new_run_is_its_own_stack_root(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)

        assert run.root_run_id == run.id
        assert run.scheduled_for is None
        assert run.attempt == 1

    def test_a_manual_retry_joins_its_predecessors_stack(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)
        store.runs.fail(run.id, "failed")

        retry = store.runs.retry(run.id)

        assert retry.root_run_id == run.root_run_id
        assert retry.id != run.id
        assert retry.attempt == 2
        assert store.runs.get(run.id).retried and not retry.retried


class TestAutomaticRetry:
    """A failed run queues its own next attempt when its target allows one."""

    def test_a_failed_run_queues_its_next_attempt(self, store: Store) -> None:
        target = _job_with_retry(store, max_attempts=2, delay=60)
        run = store.runs.create(_ORG_ID, component_id=target)

        store.runs.fail(run.id, "failed")

        with Session(store.engine) as session:
            successor = session.exec(select(Run).where(Run.retry_of == run.id)).one()
        assert successor.root_run_id == run.root_run_id
        assert successor.attempt == 2
        assert successor.retry_scope == "failed"
        assert successor.status == "queued"
        assert successor.scheduled_for is not None
        assert successor.billable == run.billable
        assert store.runs.get(run.id).retried and not successor.retried

    def test_an_exhausted_budget_queues_nothing(self, store: Store) -> None:
        target = _job_with_retry(store, max_attempts=1)
        run = store.runs.create(_ORG_ID, component_id=target)

        store.runs.fail(run.id, "failed")

        with Session(store.engine) as session:
            assert session.exec(select(Run).where(Run.retry_of == run.id)).all() == []
        assert not store.runs.get(run.id).retried

    def test_a_successful_run_queues_nothing(self, store: Store) -> None:
        target = _job_with_retry(store, max_attempts=3)
        run = store.runs.create(_ORG_ID, component_id=target)

        store.runs.complete(run.id)

        with Session(store.engine) as session:
            assert session.exec(select(Run).where(Run.retry_of == run.id)).all() == []

    def test_a_target_declaring_no_policy_queues_nothing(self, store: Store) -> None:
        target = _component(store, kind="job")
        run = store.runs.create(_ORG_ID, component_id=target)

        store.runs.fail(run.id, "failed")

        with Session(store.engine) as session:
            assert session.exec(select(Run).where(Run.retry_of == run.id)).all() == []

    def test_a_source_policy_is_not_read_at_the_run_level(self, store: Store) -> None:
        # A source's `retry` is an operation budget; reading it here would
        # apply an operation's attempts to whole runs.
        with Session(store.engine) as session:
            row = Component(
                id=uuid4(),
                org_id=_ORG_ID,
                kind="source",
                key="shop",
                name="shop",
                config={"retry": {"max_attempts": 5}},
            )
            session.add(row)
            session.commit()
            target = row.id
        run = store.runs.create(_ORG_ID, component_id=target)

        store.runs.fail(run.id, "failed")

        with Session(store.engine) as session:
            assert session.exec(select(Run).where(Run.retry_of == run.id)).all() == []

    def test_a_run_whose_target_is_gone_queues_nothing(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)

        store.runs.fail(run.id, "failed")

        with Session(store.engine) as session:
            assert session.exec(select(Run).where(Run.retry_of == run.id)).all() == []

    def test_the_successor_stays_in_its_backfill(self, store: Store) -> None:
        target = _job_with_retry(store, max_attempts=2, delay=0)
        backfill = store.backfills.create(_ORG_ID, component_id=target, start_key="2026-01-01", end_key="2026-01-01")
        with Session(store.engine) as session:
            run = session.exec(select(Run).where(Run.backfill_id == backfill.id)).one()

        store.runs.fail(run.id, "failed")

        with Session(store.engine) as session:
            successor = session.exec(select(Run).where(Run.retry_of == run.id)).one()
        assert successor.backfill_id == backfill.id


class TestStackNativeListing:
    """A listing shows one row per stack: its latest attempt."""

    def _failed_then(self, store: Store, *, success: bool) -> tuple[Run, Run]:
        """A two-attempt stack whose second attempt ends as asked.

        Returns:
            The first attempt and its successor.
        """
        target = _job_with_retry(store, max_attempts=2, delay=0)
        first = store.runs.create(_ORG_ID, component_id=target)
        store.runs.fail(first.id, "failed")
        with Session(store.engine) as session:
            successor = session.exec(select(Run).where(Run.retry_of == first.id)).one()
        if success:
            store.runs.complete(successor.id)
        else:
            store.runs.fail(successor.id, "failed")
        return first, successor

    def test_a_stack_is_one_row_at_its_latest_attempt(self, store: Store) -> None:
        first, successor = self._failed_then(store, success=True)

        runs = store.runs.list(_ORG_ID, RunQuery()).items

        assert [run.id for run in runs] == [successor.id]
        assert runs[0].attempt == 2
        assert first.id not in {run.id for run in runs}

    def test_the_total_matches_the_listing(self, store: Store) -> None:
        self._failed_then(store, success=True)

        page = store.runs.list(_ORG_ID, RunQuery())

        assert len(page.items) == 1
        assert page.total == 1

    def test_a_status_filter_reads_the_stacks_verdict(self, store: Store) -> None:
        # The first attempt failed, so a run-level filter would surface it; the
        # stack succeeded, and that is what a reader means by "failed runs".
        self._failed_then(store, success=True)

        assert store.runs.list(_ORG_ID, RunQuery(status=[RunStatus.FAILED])).items == []
        assert len(store.runs.list(_ORG_ID, RunQuery(status=[RunStatus.SUCCESS])).items) == 1

    def test_an_exhausted_stack_still_reads_as_failed(self, store: Store) -> None:
        self._failed_then(store, success=False)

        assert len(store.runs.list(_ORG_ID, RunQuery(status=[RunStatus.FAILED])).items) == 1

    def test_a_stack_lists_its_attempts_newest_first(self, store: Store) -> None:
        first, successor = self._failed_then(store, success=True)

        attempts = store.runs.list(_ORG_ID, RunQuery(root_run_id=first.root_run_id))

        assert [run.id for run in attempts.items] == [successor.id, first.id]
        assert attempts.total == 2

    def test_a_canceled_retry_is_still_its_stacks_latest_attempt(self, store: Store) -> None:
        first = store.runs.create(_ORG_ID)
        store.runs.fail(first.id, "failed")
        retry = store.runs.retry(first.id)

        store.runs.cancel(retry.id)

        assert store.runs.get(first.id).retried
        assert [run.id for run in store.runs.list(_ORG_ID, RunQuery()).items] == [retry.id]

    def test_unretried_runs_are_unaffected(self, store: Store) -> None:
        first = store.runs.create(_ORG_ID)
        second = store.runs.create(_ORG_ID)

        runs = store.runs.list(_ORG_ID, RunQuery()).items

        assert {run.id for run in runs} == {first.id, second.id}


def _H(hours: int) -> dt.timedelta:
    return dt.timedelta(hours=hours)


def _timed_run(
    store: Store,
    *,
    started_at: dt.datetime | None,
    completed_at: dt.datetime | None,
    org_id: UUID = _ORG_ID,
    status: str | None = None,
    created_at: dt.datetime | None = None,
) -> UUID:
    """Insert a run occupying a known interval.

    Args:
        store: The store whose database the run is written to.
        started_at: When the run started; ``None`` for one that never did.
        completed_at: When the run completed; ``None`` for one still going.
        org_id: The organisation the run belongs to.
        status: The run's status; ``None`` derives ``success`` from a set
            *completed_at* and ``running`` otherwise.
        created_at: The run's creation instant; ``None`` keeps the default.

    Returns:
        The id of the inserted run.
    """
    with Session(store.engine) as session:
        run = Run(
            id=uuid4(),
            org_id=org_id,
            status=status or ("success" if completed_at else "running"),
            started_at=started_at,
            completed_at=completed_at,
        )
        if created_at is not None:
            run.created_at = created_at
        session.add(run)
        session.commit()
        return run.id


class TestListRunsWindow:
    """`after`/`before` select runs whose execution overlaps the window."""

    def test_overlapping_runs_only(self, store: Store):
        base = dt.datetime(2026, 2, 4, 12, 0, tzinfo=dt.UTC)
        before_window = _timed_run(store, started_at=base - _H(3), completed_at=base - _H(2))
        straddling_start = _timed_run(store, started_at=base - _H(2), completed_at=base + _H(1))
        inside = _timed_run(store, started_at=base + _H(2), completed_at=base + _H(3))
        after_window = _timed_run(store, started_at=base + _H(6), completed_at=base + _H(7))

        found = store.runs.list(_ORG_ID, RunQuery(after=base, before=base + _H(4), limit=100)).items

        assert {r.id for r in found} == {straddling_start, inside}
        assert before_window not in {r.id for r in found}
        assert after_window not in {r.id for r in found}

    def test_running_run_is_open_ended(self, store: Store):
        base = dt.datetime(2026, 2, 4, 12, 0, tzinfo=dt.UTC)
        running = _timed_run(store, started_at=base - _H(5), completed_at=None)

        found = store.runs.list(_ORG_ID, RunQuery(after=base, before=base + _H(1), limit=100)).items

        assert [r.id for r in found] == [running]

    def test_never_started_runs_are_excluded(self, store: Store):
        base = dt.datetime(2026, 2, 4, 12, 0, tzinfo=dt.UTC)
        _timed_run(store, started_at=None, completed_at=None)

        assert store.runs.list(_ORG_ID, RunQuery(after=base, before=base + _H(1), limit=100)).items == []
        after_only = store.runs.list(_ORG_ID, RunQuery(after=base, limit=100))
        assert after_only.items == []
        assert after_only.total == 0

    def test_the_total_matches_the_same_window(self, store: Store):
        base = dt.datetime(2026, 2, 4, 12, 0, tzinfo=dt.UTC)
        _timed_run(store, started_at=base + _H(1), completed_at=base + _H(2))
        _timed_run(store, started_at=base + _H(9), completed_at=base + _H(10))

        page = store.runs.list(_ORG_ID, RunQuery(after=base, before=base + _H(4)))

        assert len(page.items) == 1
        assert page.total == 1

    def test_unbounded_listing_keeps_every_run(self, store: Store):
        base = dt.datetime(2026, 2, 4, 12, 0, tzinfo=dt.UTC)
        _timed_run(store, started_at=base, completed_at=base + _H(1))
        _timed_run(store, started_at=None, completed_at=None)

        assert len(store.runs.list(_ORG_ID, RunQuery(limit=100)).items) == 2


class TestListRunsSort:
    """`sort` orders the listing on a whitelisted field, the id breaking ties."""

    def test_a_backfill_pages_by_partition_without_overlap(self, store: Store):
        backfill = _backfill(store, days=5, concurrency=1)

        pages = [
            store.runs.list(_ORG_ID, RunQuery(backfill_id=backfill.id, sort="partition_key", limit=2, offset=offset))
            for offset in (0, 2, 4)
        ]

        assert {page.total for page in pages} == {5}
        assert [[run.partition_key for run in page.items] for page in pages] == [
            ["2026-01-01", "2026-01-02"],
            ["2026-01-03", "2026-01-04"],
            ["2026-01-05"],
        ]

    def test_a_dash_prefix_sorts_descending(self, store: Store):
        backfill = _backfill(store, days=3, concurrency=1)

        runs = store.runs.list(_ORG_ID, RunQuery(backfill_id=backfill.id, sort="-partition_key")).items

        assert [run.partition_key for run in runs] == ["2026-01-03", "2026-01-02", "2026-01-01"]

    def test_runs_never_started_sort_last_either_way(self, store: Store):
        base = dt.datetime(2026, 2, 4, 12, 0, tzinfo=dt.UTC)
        earlier = _timed_run(store, started_at=base, completed_at=base + _H(1))
        later = _timed_run(store, started_at=base + _H(2), completed_at=base + _H(3))
        never = _timed_run(store, started_at=None, completed_at=None)

        ascending = store.runs.list(_ORG_ID, RunQuery(sort="started_at")).items
        descending = store.runs.list(_ORG_ID, RunQuery(sort="-started_at")).items

        assert [run.id for run in ascending] == [earlier, later, never]
        assert [run.id for run in descending] == [later, earlier, never]

    def test_an_unknown_field_is_rejected(self):
        # The query string binds straight to the model, so validation is the gate.
        with pytest.raises(ValidationError, match="sort"):
            RunQuery.model_validate({"sort": "-org_id"})


class TestListRunsCompleted:
    """`completed_after`/`completed_before` select runs by the instant they completed."""

    def test_a_run_that_failed_before_starting_is_kept(self, store: Store):
        base = dt.datetime(2026, 2, 4, 12, 0, tzinfo=dt.UTC)
        never_started = _timed_run(store, started_at=None, completed_at=base + _H(1), status="failed")

        by_completion = store.runs.list(_ORG_ID, RunQuery(completed_after=base, completed_before=base + _H(4)))
        by_overlap = store.runs.list(_ORG_ID, RunQuery(after=base, before=base + _H(4)))

        assert [r.id for r in by_completion.items] == [never_started]
        assert by_completion.total == 1
        assert by_overlap.items == []

    def test_runs_not_completed_or_completed_outside_are_left_out(self, store: Store):
        base = dt.datetime(2026, 2, 4, 12, 0, tzinfo=dt.UTC)
        at_start = _timed_run(store, started_at=base - _H(1), completed_at=base)
        at_end = _timed_run(store, started_at=base, completed_at=base + _H(4))
        _timed_run(store, started_at=base - _H(3), completed_at=base - _H(2))
        _timed_run(store, started_at=base + _H(1), completed_at=base + _H(5))
        _timed_run(store, started_at=base, completed_at=None)
        _timed_run(store, started_at=None, completed_at=None, status="queued")

        found = store.runs.list(_ORG_ID, RunQuery(completed_after=base, completed_before=base + _H(4))).items

        assert {r.id for r in found} == {at_start, at_end}
        assert len(store.runs.list(_ORG_ID, RunQuery(completed_before=base + _H(4))).items) == 3

    def test_completed_order_lists_the_most_recently_completed_first(self, store: Store):
        base = dt.datetime(2026, 2, 4, 12, 0, tzinfo=dt.UTC)
        long_run = _timed_run(store, started_at=base, completed_at=base + _H(5), created_at=base)
        short_run = _timed_run(store, started_at=base + _H(1), completed_at=base + _H(2), created_at=base + _H(1))

        by_created = store.runs.list(_ORG_ID, RunQuery()).items
        by_completed = store.runs.list(_ORG_ID, RunQuery(sort="-completed_at")).items

        assert [r.id for r in by_created] == [short_run, long_run]
        assert [r.id for r in by_completed] == [long_run, short_run]


class TestGetAndComplete:
    """Id-addressed reads and the terminal transition."""

    def test_get_returns_the_run(self, store: Store):
        run = store.runs.create(_ORG_ID)

        assert store.runs.get(run.id).id == run.id

    def test_get_missing_run_raises(self, store: Store):
        missing = uuid4()

        with pytest.raises(NotFoundError, match=f"Run {missing} not found"):
            store.runs.get(missing)

    def test_another_orgs_run_reads_as_missing(self, store: Store):
        run = store.runs.create(_ORG_ID)

        assert store.runs.get(run.id, org_id=_ORG_ID).id == run.id
        with pytest.raises(NotFoundError, match=f"Run {run.id} not found"):
            store.runs.get(run.id, org_id=uuid4())

    def test_complete_refuses_a_terminal_run(self, store: Store):
        # The reaper failing a run whose pod finally started must not overwrite
        # the executor's verdict, nor queue a retry of work that succeeded.
        run = store.runs.create(_ORG_ID)
        store.runs.complete(run.id)

        with pytest.raises(ConflictError, match=f"Run {run.id} is already success"):
            store.runs.fail(run.id, "failed")
        assert store.runs.get(run.id).status == "success"

    def test_complete_records_success(self, store: Store):
        run = store.runs.create(_ORG_ID)

        store.runs.complete(run.id)

        completed = store.runs.get(run.id)
        assert completed.status == "success"
        assert completed.completed_at is not None

    def test_fail_records_failure(self, store: Store):
        run = store.runs.create(_ORG_ID)

        store.runs.fail(run.id, "failed")

        assert store.runs.get(run.id).status == "failed"

    def test_complete_missing_run_raises(self, store: Store):
        missing = uuid4()

        with pytest.raises(NotFoundError, match=f"Run {missing} not found"):
            store.runs.complete(missing)


class TestCompletionStamping:
    """Completing a run stamps its target's ``last_run_at``, ``last_run_status`` and ``last_run_id``."""

    def _job_run(self, store: Store) -> tuple[UUID, UUID]:
        """Insert a job and a running run targeting it, in an organisation of their own.

        Args:
            store: The store under test.

        Returns:
            The job's id and the run's id.
        """
        org = uuid4()
        with Session(store.engine) as session:
            job = Component(org_id=org, kind="job", key="cron_job", name="J")
            session.add(job)
            session.flush()
            run = Run(id=uuid4(), org_id=org, component_id=job.id, status="running")
            session.add(run)
            session.commit()
            return job.id, run.id

    def test_a_success_stamps_the_jobs_last_run_at_status_and_id(self, store: Store) -> None:
        component_id, run_id = self._job_run(store)

        completed = store.runs.complete(run_id)
        assert completed.status == "success"
        assert completed.completed_at is not None

        with Session(store.engine) as session:
            stamped = session.get(Component, component_id)
            assert stamped is not None and stamped.state is not None
            # SQLite round-trips the column naive; the stamped ISO string is aware UTC.
            stamped_at = dt.datetime.fromisoformat(stamped.state["last_run_at"])
            assert stamped_at == completed.completed_at.replace(tzinfo=dt.UTC)
            assert stamped.state["last_run_status"] == "success"
            assert stamped.state["last_run_id"] == str(run_id)

    def test_a_failure_stamps_a_failed_status(self, store: Store) -> None:
        component_id, run_id = self._job_run(store)

        store.runs.fail(run_id, "failed")

        with Session(store.engine) as session:
            stamped = session.get(Component, component_id)
            assert stamped is not None and stamped.state is not None
            assert stamped.state["last_run_status"] == "failed"


class TestPartitionKeyValidation:
    """A run's partition key must be a shape the framework recognises."""

    def test_a_well_formed_key_is_accepted(self, store: Store):
        run = store.runs.create(_ORG_ID, partition_key="2026-01-01")

        assert run.partition_key == "2026-01-01"

    def test_an_unrecognised_shape_is_rejected(self, store: Store):
        with pytest.raises(ConfigError):
            store.runs.create(_ORG_ID, partition_key="not-a-key")


class TestRetryValidation:
    """Only a failed run can be retried, and only with a known scope."""

    def test_an_unknown_scope_is_rejected(self, store: Store):
        run = store.runs.create(_ORG_ID)

        with pytest.raises(ConfigError, match="Invalid retry scope: 'sideways'"):
            store.runs.retry(run.id, scope="sideways")

    def test_a_missing_run_raises(self, store: Store):
        missing = uuid4()

        with pytest.raises(NotFoundError, match=f"Run {missing} not found"):
            store.runs.retry(missing)

    def test_a_run_that_did_not_fail_is_rejected(self, store: Store):
        run = store.runs.create(_ORG_ID)

        with pytest.raises(ConflictError, match="is not failed"):
            store.runs.retry(run.id)

    def test_an_earlier_attempt_retries_the_stack_from_its_head(self, store: Store):
        first = store.runs.create(_ORG_ID)
        store.runs.fail(first.id, "failed")
        second = store.runs.retry(first.id)
        store.runs.fail(second.id, "failed")

        third = store.runs.retry(first.id)

        assert (third.attempt, third.retry_of, third.root_run_id) == (3, second.id, first.id)

    def test_a_stack_with_an_attempt_in_flight_is_not_retried_again(self, store: Store):
        target = _job_with_retry(store, max_attempts=2, delay=60)
        run = store.runs.create(_ORG_ID, component_id=target)
        store.runs.fail(run.id, "failed")

        with pytest.raises(ConflictError, match="latest attempt 2 is 'queued'"):
            store.runs.retry(run.id)

    def test_a_stack_healed_by_a_later_attempt_is_not_retried(self, store: Store):
        first = store.runs.create(_ORG_ID)
        store.runs.fail(first.id, "failed")
        second = store.runs.retry(first.id)
        store.runs.complete(second.id)

        with pytest.raises(ConflictError, match="latest attempt 2 is 'success'"):
            store.runs.retry(first.id)

    def test_a_head_retried_while_its_lock_was_awaited_is_refused(self, store: Store):
        # SQLite has no row locks, so the rival retry is written right after
        # the locked read of the head, where a concurrent commit would land.
        first = store.runs.create(_ORG_ID)
        store.runs.fail(first.id, "failed")

        rivals: list[Run] = []

        def commit_a_rival_retry(orm_execute_state: Any) -> Any:
            if rivals or not orm_execute_state.execution_options.get("populate_existing"):
                return None
            locked_read = orm_execute_state.invoke_statement().freeze()
            rivals.append(Run(org_id=_ORG_ID, status="queued", retry_of=first.id, root_run_id=first.id, attempt=2))
            orm_execute_state.session.add(rivals[0])
            return locked_read()

        event.listen(Session, "do_orm_execute", commit_a_rival_retry)
        try:
            with pytest.raises(ConflictError, match="stack was retried concurrently"):
                store.runs.retry(first.id)
        finally:
            event.remove(Session, "do_orm_execute", commit_a_rival_retry)
        assert rivals

    def test_the_failed_scope_is_accepted(self, store: Store):
        run = store.runs.create(_ORG_ID)
        store.runs.fail(run.id, "failed")

        retried = store.runs.retry(run.id, scope="failed")

        assert retried.retry_of == run.id
        assert retried.retry_scope == "failed"


class TestAllAttemptsAndPartitionRange:
    """``all_attempts`` keeps every attempt; a partition range bounds by key and granularity."""

    def _add(self, store: Store, **fields: Any) -> UUID:
        run = Run(org_id=_ORG_ID, **{"status": "success", **fields})
        with Session(store.engine) as session:
            session.add(run)
            session.commit()
            assert run.id is not None
            return run.id

    def test_all_attempts_lists_and_counts_every_attempt(self, store: Store):
        first = self._add(store, status="failed", retried=True)
        second = self._add(store, retry_of=first, root_run_id=first, attempt=2)

        latest = store.runs.list(_ORG_ID, RunQuery())
        every_attempt = store.runs.list(_ORG_ID, RunQuery(all_attempts=True))

        assert [run.id for run in latest.items] == [second]
        assert latest.total == 1
        assert {run.id for run in every_attempt.items} == {first, second}
        assert every_attempt.total == 2

    def test_partition_range_excludes_other_granularities(self, store: Store):
        inside = self._add(store, partition_key="2026-07-02")
        self._add(store, partition_key="2026-07-02T13")
        self._add(store, partition_key="2026-08-01")

        with Session(store.engine) as session:
            statement = select(Run.id).where(*partition_key_range(col(Run.partition_key), "2026-07-01", "2026-07-31"))
            matched = session.exec(statement).all()

        assert matched == [inside]

    def test_partition_key_range_bounds_by_value_and_granularity(self):
        assert len(partition_key_range(col(Run.partition_key), "2026-07-01", "2026-07-31")) == 3

    def test_overlapping_keeps_the_keys_of_every_granularity_whose_period_meets_the_days(self, store: Store):
        inside = {
            key: self._add(store, partition_key=key)
            for key in ("2026-07-01", "2026-07-31", "2026-07-15T23", "2026-07", "2026-06-30T00", "2026")
        }
        inside.pop("2026-06-30T00")
        for key in ("2026-06-30", "2026-08-01", "2026-06", "2026-08", "2025", "2027", "eu"):
            self._add(store, partition_key=key)
        overlapping = partition_keys_overlapping(col(Run.partition_key), dt.date(2026, 7, 1), dt.date(2026, 7, 31))

        with Session(store.engine) as session:
            matched = set(session.exec(select(Run.id).where(overlapping)).all())

        assert matched == set(inside.values())


class TestRunFilters:
    """``list`` narrows on component, backfill, status and the target's identity, and its total follows."""

    def test_the_component_filter_narrows_the_listing(self, store: Store):
        target = _component(store, kind="source")
        store.runs.create(_ORG_ID, component_id=target)
        store.runs.create(_ORG_ID)

        page = store.runs.list(_ORG_ID, RunQuery(component_id=target))

        assert len(page.items) == 1
        assert page.total == 1

    def test_the_backfill_filter_narrows_the_listing(self, store: Store):
        backfill = _backfill(store, days=2)
        store.runs.create(_ORG_ID)

        page = store.runs.list(_ORG_ID, RunQuery(backfill_id=backfill.id))

        assert len(page.items) == 2
        assert page.total == 2

    def test_the_status_filter_narrows_the_listing(self, store: Store):
        succeeded = store.runs.create(_ORG_ID)
        store.runs.complete(succeeded.id)
        store.runs.create(_ORG_ID)

        page = store.runs.list(_ORG_ID, RunQuery(status=[RunStatus.SUCCESS]))

        assert [row.id for row in page.items] == [succeeded.id]
        assert page.total == 1

    def test_another_orgs_runs_are_never_listed(self, store: Store):
        store.runs.create(_ORG_ID)

        page = store.runs.list(uuid4(), RunQuery())

        assert page.items == []
        assert page.total == 0

    def test_the_kind_filter_narrows_to_the_targets_kind(self, store: Store):
        job = store.runs.create(_ORG_ID, component_id=_component(store, kind="job"))
        store.runs.create(_ORG_ID, component_id=_component(store, kind="source"))

        page = store.runs.list(_ORG_ID, RunQuery(component_kind="job"))

        assert [row.id for row in page.items] == [job.id]
        assert page.total == 1

    def test_the_key_filter_narrows_to_the_targets_type(self, store: Store):
        facebook = store.runs.create(_ORG_ID, component_id=_component(store, kind="source", key="facebook_ads"))
        store.runs.create(_ORG_ID, component_id=_component(store, kind="source", key="google_ads"))

        page = store.runs.list(_ORG_ID, RunQuery(component_key="facebook_ads"))

        assert [row.id for row in page.items] == [facebook.id]
        assert page.total == 1

    def test_the_search_matches_the_targets_name_or_key_case_insensitively(self, store: Store):
        named = _component(store, kind="source", key="s1", name="Acme FB")
        keyed = _component(store, kind="job", key="acme_daily")
        by_name = store.runs.create(_ORG_ID, component_id=named)
        by_key = store.runs.create(_ORG_ID, component_id=keyed)
        store.runs.create(_ORG_ID, component_id=_component(store, kind="source", key="s2", name="Other"))
        store.runs.create(_ORG_ID)

        page = store.runs.list(_ORG_ID, RunQuery(q="ACM"))

        assert {row.id for row in page.items} == {by_name.id, by_key.id}
        assert page.total == 2


def _exhaust_quota(store: Store, limit: int = 1) -> None:
    """Give the org a run quota and a ledger already at it."""
    store._quota_defaults = QuotaSettings(max_successful_runs_per_month=limit)
    with Session(store.engine) as session:
        ledger = UsageLedger(session)
        ledger.increment(_ORG_ID, METRIC_SUCCESSFUL_RUNS, ledger.current_period(), used=limit)
        session.commit()


def _schedule(store: Store, run_id: UUID, *, seconds: float) -> None:
    """Move a queued run's earliest claim time by *seconds* from now."""
    with Session(store.engine) as session:
        db_run = session.get(Run, run_id)
        assert db_run is not None
        db_run.scheduled_for = dt.datetime.now(dt.UTC) + dt.timedelta(seconds=seconds)
        session.add(db_run)
        session.commit()


def _stamp(store: Store, run_id: UUID, **fields: Any) -> None:
    """Overwrite a run's columns directly, to stage a lifecycle state."""
    with Session(store.engine) as session:
        db_run = session.get(Run, run_id)
        assert db_run is not None
        for name, value in fields.items():
            setattr(db_run, name, value)
        session.add(db_run)
        session.commit()


def _ago(seconds: float) -> dt.datetime:
    return dt.datetime.now(dt.UTC) - dt.timedelta(seconds=seconds)


def _drain(store: Store) -> list[UUID]:
    claimed = []
    while (run := store.runs.claim_next()) is not None:
        claimed.append(run.id)
    return claimed


class TestSpec:
    """What a run executes, built from its row whenever it is asked for."""

    @pytest.fixture
    def spec_org(self, store: Store) -> SimpleNamespace:
        """An organisation where ``finance`` reads the shop's orders, and the shop reads further.

        The shop binds a connection, a destination and an upstream source,
        a second ``finance``, which binds a destination of its own.

        Args:
            store: The store the rows are created in.

        Returns:
            The rows: ``finance``, the shop, its connection, its destination,
            its upstream source and that source's destination.
        """
        warehouse, archive = (store.components.create(_ORG_ID, kind="destination", key="warehouse") for _ in range(2))
        other_finance = store.components.create(
            _ORG_ID, kind="source", key="finance", config={"dataset": "other"}, relations={"destinations": [archive.id]}
        )
        shop_connection = store.components.create(_ORG_ID, kind="connection", key="shop_connection", config={})
        shop = store.components.create(
            _ORG_ID,
            kind="source",
            key="shop",
            relations={"connection": [shop_connection.id], "destinations": [warehouse.id]},
        )
        store.relations.add(shop.id, relation=il.UPSTREAM, to_id=other_finance.id)
        return SimpleNamespace(
            finance=store.components.create(_ORG_ID, kind="source", key="finance"),
            shop=shop,
            shop_connection=shop_connection,
            warehouse=warehouse,
            other_finance=other_finance,
            archive=archive,
        )

    @classmethod
    def _ids(cls, document: object) -> set[str]:
        """Every component id a serialized document carries, written in full or referenced.

        Args:
            document: The document, or any value inside it.

        Returns:
            The values of every ``id`` and ``ref`` entry, at any depth.
        """
        if isinstance(document, dict):
            own = {document[name] for name in ("id", "ref") if isinstance(document.get(name), str)}
            return own.union(*(cls._ids(value) for value in document.values()))
        if isinstance(document, list):
            return set().union(*(cls._ids(value) for value in document))
        return set()

    def test_it_is_the_targets_dag_with_the_runs_partition_and_event_metadata(self, store: Store) -> None:
        source = store.components.create(_ORG_ID, kind="source", key="demo_source")
        run = store.runs.create(_ORG_ID, component_id=source.id, partition_key="2026-10-25")

        spec = store.runs.spec(run.id)

        assert spec is not None
        assert len(il.DAG.from_spec(spec.dag).operations) == 5
        assert spec.partition_key == "2026-10-25"
        assert (spec.metadata["run_id"], spec.metadata["org_id"]) == (str(run.id), str(_ORG_ID))

    def test_a_failed_scope_retry_disables_what_already_succeeded(self, store: Store) -> None:
        source = store.components.create(_ORG_ID, kind="source", key="demo_source")
        first = store.runs.create(_ORG_ID, component_id=source.id, partition_key="2026-10-25")
        with Session(store.engine) as session:
            asset = session.exec(select(Component).where(Component.parent_id == source.id, Component.key == "a")).one()
            asset_id = asset.id
            session.add(Execution(run_id=first.id, component_id=asset_id, org_id=_ORG_ID, status="success", attempts=1))
            session.commit()
        store.runs.fail(first.id, "boom")
        retry = store.runs.retry(first.id, scope="failed")

        spec = store.runs.spec(retry.id)

        assert spec is not None
        disabled = {operation.id for operation in il.DAG.from_spec(spec.dag).operations if not operation.enabled}
        assert disabled == {str(asset_id)}

    def test_a_failed_scope_retry_binds_no_automatic_upstream_of_what_it_disabled(
        self, store: Store, spec_org: SimpleNamespace
    ) -> None:
        revenue, cogs = (str(_child(spec_org.finance, key).id) for key in ("revenue", "cogs"))
        orders = str(_child(spec_org.shop, "orders").id)
        first = store.runs.create(_ORG_ID, component_id=spec_org.finance.id)
        with Session(store.engine) as session:
            session.add(
                Execution(run_id=first.id, component_id=UUID(revenue), org_id=_ORG_ID, status="success", attempts=1)
            )
            session.commit()
        store.runs.fail(first.id, "boom")
        retry = store.runs.retry(first.id, scope="failed")

        spec = store.runs.spec(retry.id)

        assert spec is not None
        dag = il.DAG.from_spec(spec.dag, catalog=_CATALOG)
        operations = {operation.id: operation for operation in dag.operations}
        assert set(operations) == {revenue, cogs, orders}
        assert {operation_id for operation_id, operation in operations.items() if not operation.enabled} == {
            revenue,
            orders,
        }
        assert operations[revenue].bound_ids("orders") == []
        assert operations[cogs].bound_ids("orders") == [orders]

    def test_a_backfill_observes_snapshots_only_in_its_newest_partition(self, store: Store) -> None:
        source = store.components.create(_ORG_ID, kind="source", key="entity_source")
        backfill = store.backfills.create(
            _ORG_ID, component_id=source.id, start_key="2026-01-01", end_key="2026-01-02", concurrency=2
        )

        assert self._enabled(store, self._backfill_run(store, backfill, "2026-01-02")) == {"stats", "entities"}
        assert self._enabled(store, self._backfill_run(store, backfill, "2026-01-01")) == {"stats"}

    @pytest.mark.parametrize("scope", ["all", "failed"])
    def test_a_manual_retry_executes_what_its_stack_did(self, store: Store, scope: str) -> None:
        source = store.components.create(_ORG_ID, kind="source", key="entity_source")
        backfill = store.backfills.create(
            _ORG_ID, component_id=source.id, start_key="2026-01-01", end_key="2026-01-02", concurrency=2
        )
        first = self._backfill_run(store, backfill, "2026-01-01")
        store.runs.fail(first, "boom")

        retry = store.runs.retry(first, scope=scope)

        assert retry.backfill_id is None
        assert self._enabled(store, retry.id) == {"stats"}

    @staticmethod
    def _backfill_run(store: Store, backfill: Backfill, partition_key: str) -> UUID:
        """The id of a backfill's run of one partition.

        Args:
            store: The store under test.
            backfill: The backfill the run belongs to.
            partition_key: The partition the run covers.

        Returns:
            The run's id.
        """
        statement = select(Run.id).where(Run.backfill_id == backfill.id, Run.partition_key == partition_key)
        with Session(store.engine) as session:
            return session.exec(statement).one()

    @staticmethod
    def _enabled(store: Store, run_id: UUID) -> set[str]:
        """The keys of the operations a run's spec executes.

        Args:
            store: The store under test.
            run_id: The run whose spec is built.

        Returns:
            The keys of the enabled operations.
        """
        spec = store.runs.spec(run_id)
        assert spec is not None
        return {operation.key for operation in il.DAG.from_spec(spec.dag).operations if operation.enabled}

    def test_a_run_whose_target_was_deleted_cannot_be_built(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)

        with pytest.raises(NotFoundError, match="deleted"):
            store.runs.spec(run.id)

    def test_a_target_that_declares_no_workload_cannot_be_built(
        self, store: Store, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        run = store.runs.create(_ORG_ID, component_id=_component(store, kind="job"))
        monkeypatch.setattr(Collection, "load", lambda self, *component_ids: [il.MemoryDestination()])

        with pytest.raises(TypeError, match="declares no workload"):
            store.runs.spec(run.id)

    def test_a_window_its_operations_refuse_cannot_be_built(self, store: Store) -> None:
        source = store.components.create(_ORG_ID, kind="source", key="demo_source")
        run = store.runs.create(_ORG_ID, component_id=source.id)

        with pytest.raises(PartitionError, match="not valid for every operation"):
            store.runs.spec(run.id)

    def test_a_single_valued_relation_matching_several_assets_cannot_be_built(self, store: Store) -> None:
        for account in ("a", "b"):
            store.components.create(_ORG_ID, kind="source", key="instance_source", config={"account_id": account})
        reader = store.components.create(_ORG_ID, kind="asset", key="single_reader")
        run = store.runs.create(_ORG_ID, component_id=reader.id)

        with pytest.raises(DAGError, match="bind 'rows' explicitly"):
            store.runs.spec(run.id)

    def test_a_drifted_asset_under_a_wildcard_is_not_matched_and_the_run_composes(self, store: Store) -> None:
        provider_a, provider_b, rollup = (
            store.components.create(_ORG_ID, kind="source", key=key) for key in ("campaigns_a", "campaigns_b", "rollup")
        )
        run = store.runs.create(_ORG_ID, component_id=rollup.id)
        reader = Store(catalog=il.Catalog.from_assets([CampaignsA, Rollup]), engine=store.engine)

        spec = reader.runs.spec(run.id)

        assert spec is not None
        written = self._ids(spec.dag.model_dump(mode="json"))
        assert str(_child(provider_a, "campaigns").id) in written
        assert written.isdisjoint({str(provider_b.id), str(_child(provider_b, "campaigns").id)})

    def test_a_spec_writes_one_level_of_upstreams_and_their_sources_in_full(
        self, store: Store, spec_org: SimpleNamespace
    ) -> None:
        run = store.runs.create(_ORG_ID, component_id=spec_org.finance.id)

        spec = store.runs.spec(run.id)

        assert spec is not None
        orders = str(_child(spec_org.shop, "orders").id)
        dag = il.DAG.from_spec(spec.dag, catalog=_CATALOG)
        assert {operation.id for operation in dag.operations if not operation.enabled} == {orders}
        assert self._ids(spec.dag.model_dump(mode="json")) == {
            str(spec_org.finance.id),
            str(_child(spec_org.finance, "revenue").id),
            str(_child(spec_org.finance, "cogs").id),
            str(spec_org.shop.id),
            orders,
            str(spec_org.shop_connection.id),
            str(spec_org.warehouse.id),
            str(spec_org.other_finance.id),
        }

    def test_a_drift_beyond_what_the_spec_writes_does_not_fail_it(
        self, store: Store, spec_org: SimpleNamespace
    ) -> None:
        run = store.runs.create(_ORG_ID, component_id=spec_org.finance.id)
        with Session(store.engine) as session:
            archive = session.get(Component, spec_org.archive.id)
            assert archive is not None
            archive.key = "retired_destination"
            session.add(archive)
            session.commit()

        spec = store.runs.spec(run.id)

        assert spec is not None
        assert str(spec_org.other_finance.id) in self._ids(spec.dag.model_dump(mode="json"))
        with pytest.raises(ComponentLoadError, match=rf"Destination 'retired_destination' \({spec_org.archive.id}\)"):
            store.collection(_ORG_ID).load(str(spec_org.archive.id))


class TestRunToken:
    """A run's token: only its hash stored, alive while the run can still report."""

    _GRACE = dt.timedelta(seconds=90)

    @staticmethod
    def _ended(store: Store, seconds_ago: int) -> UUID:
        """A run that ended *seconds_ago*.

        Args:
            store: The store whose database the run is written to.
            seconds_ago: How long ago the run ended.

        Returns:
            The run's id.
        """
        ended = dt.datetime.now(dt.UTC) - dt.timedelta(seconds=seconds_ago)
        return _timed_run(store, started_at=ended - _H(1), completed_at=ended, status="failed")

    def test_a_dispatched_runs_token_resolves_to_it(self, store: Store) -> None:
        store.runs.create(_ORG_ID)
        run = store.runs.claim_next()
        assert run is not None

        token = store.runs.token(run.id, grace=self._GRACE)

        assert token.startswith("ilr_")
        resolved = store.runs.resolve_token(token)
        assert resolved is not None and resolved.id == run.id

    def test_only_the_tokens_hash_is_stored(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)

        token = store.runs.token(run.id, grace=self._GRACE)

        with Session(store.engine) as session:
            (row,) = session.exec(select(RunToken)).all()
        assert (row.run_id, row.token_hash, row.grace) == (run.id, hash_token(token), 90)

    def test_an_ended_runs_token_lives_for_the_grace_it_was_minted_with(self, store: Store) -> None:
        run_id = self._ended(store, seconds_ago=60)

        assert store.runs.resolve_token(store.runs.token(run_id, grace=dt.timedelta(seconds=90))) is not None
        assert store.runs.resolve_token(store.runs.token(run_id, grace=dt.timedelta(seconds=30))) is None

    def test_minting_again_replaces_the_runs_token(self, store: Store) -> None:
        store.runs.create(_ORG_ID)
        run = store.runs.claim_next()
        assert run is not None
        first = store.runs.token(run.id, grace=self._GRACE)

        second = store.runs.token(run.id, grace=self._GRACE)

        assert store.runs.resolve_token(first) is None
        assert store.runs.resolve_token(second) is not None

    def test_a_queued_runs_token_resolves_to_nothing(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)

        assert store.runs.resolve_token(store.runs.token(run.id, grace=self._GRACE)) is None

    @pytest.mark.parametrize("token", ["ilr_unknown", "ilp_personal", ""])
    def test_a_token_this_platform_did_not_make_resolves_to_nothing(self, store: Store, token: str) -> None:
        assert store.runs.resolve_token(token) is None

    def test_the_claimed_run_carries_its_target(self, store: Store) -> None:
        store.runs.create(_ORG_ID, component_id=_component(store, "job", name="Nightly"))

        run = store.runs.claim_next()

        assert run is not None
        assert run.target is not None and run.target.name == "Nightly"
        assert run.event_metadata(run.target)["target_name"] == "Nightly"


class TestClaimNext:
    """The queue's claim: oldest claimable first, dispatched only with a quota slot."""

    def test_runs_are_claimed_oldest_first_and_dispatched(self, store: Store) -> None:
        first, second = store.runs.create(_ORG_ID), store.runs.create(_ORG_ID)

        assert _drain(store) == [first.id, second.id]
        assert {store.runs.get(run.id).status for run in (first, second)} == {RunStatus.DISPATCHED}

    @pytest.mark.parametrize(("seconds", "claimed"), [(3600, False), (-1, True)])
    def test_a_scheduled_run_waits_for_its_slot(self, store: Store, seconds: float, claimed: bool) -> None:
        run = store.runs.create(_ORG_ID)
        _schedule(store, run.id, seconds=seconds)

        assert _drain(store) == ([run.id] if claimed else [])

    def test_a_run_backing_off_does_not_block_the_queue_behind_it(self, store: Store) -> None:
        waiting = store.runs.create(_ORG_ID)
        _schedule(store, waiting.id, seconds=3600)
        ready = store.runs.create(_ORG_ID)

        assert _drain(store) == [ready.id]

    def test_dispatch_reserves_a_quota_slot(self, store: Store) -> None:
        store._quota_defaults = QuotaSettings(max_successful_runs_per_month=5)
        run = store.runs.create(_ORG_ID)

        assert _drain(store) == [run.id]
        assert store.runs.get(run.id).quota_reserved_at is not None
        with Session(store.engine) as session:
            usage = session.exec(select(Usage)).one()
        assert (usage.used, usage.reserved) == (0, 1)

    def test_an_unlimited_org_dispatches_without_touching_the_ledger(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)

        assert _drain(store) == [run.id]
        with Session(store.engine) as session:
            assert session.exec(select(Usage)).all() == []

    def test_a_quota_denied_run_is_canceled_with_its_reason_and_settled(self, store: Store) -> None:
        first, second = store.runs.create(_ORG_ID), store.runs.create(_ORG_ID)
        _exhaust_quota(store)

        assert _drain(store) == []
        for run in (first, second):
            canceled = store.runs.get(run.id)
            assert (canceled.status, canceled.hooks_evaluated_at is not None) == (RunStatus.CANCELED, True)
            assert "quota" in (canceled.error or "")

    def test_a_quota_denied_backfill_run_cancels_the_whole_backfill(self, store: Store) -> None:
        backfill = _backfill(store, days=3, concurrency=1)
        _exhaust_quota(store)

        assert _drain(store) == []
        runs = store.runs.list(_ORG_ID, RunQuery(backfill_id=backfill.id, all_attempts=True, limit=None)).items
        assert {run.status for run in runs} == {RunStatus.CANCELED}
        canceled = store.backfills.get(backfill.id)
        assert canceled.status == BackfillStatus.CANCELED
        assert canceled.completed_at is not None and canceled.hooks_evaluated_at is not None


class TestStartAndFail:
    """A run's start, folded from its pod's events, and the reaper's failure."""

    def test_run_started_marks_the_run_running_with_its_target(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID, component_id=_component(store, "job", name="Nightly"))
        _drain(store)

        store.runs.ingest(run.id, il.EventBatch([_run_event(run, il.EventType.RUN_STARTED)]))

        started = store.runs.get(run.id)
        assert (started.status, started.started_at is not None) == (RunStatus.RUNNING, True)
        assert started.heartbeat_at is not None
        assert started.target is not None and started.target.name == "Nightly"

    def test_a_run_not_dispatched_does_not_start(self, store: Store, caplog: pytest.LogCaptureFixture) -> None:
        run = store.runs.create(_ORG_ID)

        with caplog.at_level("WARNING", logger="interloper_db.store.runs"):
            assert store.runs.ingest(run.id, il.EventBatch([_run_event(run, il.EventType.RUN_STARTED)])) is False

        assert store.runs.get(run.id).status == RunStatus.QUEUED
        assert "reported starting while already queued" in caplog.text

    def test_fail_records_the_reason_on_the_run(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)

        failed = store.runs.fail(run.id, "pod OOMKilled")

        assert (failed.status, failed.error) == (RunStatus.FAILED, "pod OOMKilled")
        assert store.runs.get(run.id).error == "pod OOMKilled"

    def test_failing_a_terminal_run_records_nothing(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)
        store.runs.complete(run.id)

        with pytest.raises(ConflictError):
            store.runs.fail(run.id, "late reap")
        assert store.events.list(_ORG_ID, EventQuery(), run_id=run.id).items == []
        assert store.runs.get(run.id).status == RunStatus.SUCCESS

    @pytest.mark.parametrize("verb", ["ingest", "fail", "mark_hooks_evaluated"])
    def test_a_missing_run_is_not_found(self, store: Store, verb: str) -> None:
        arguments = {"ingest": (uuid4(), []), "fail": (uuid4(), "gone")}.get(verb, (uuid4(),))

        with pytest.raises(NotFoundError):
            getattr(store.runs, verb)(*arguments)


class TestHeartbeat:
    """A run proves it is alive by renewing its heartbeat, and learns from it whether to stop."""

    def test_dispatch_stamps_the_first_heartbeat(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)
        _drain(store)

        assert store.runs.get(run.id).heartbeat_at is not None

    def test_every_batch_renews_a_running_runs_heartbeat(self, store: Store) -> None:
        run = _running(store)
        _stamp(store, run, heartbeat_at=_ago(60))

        assert store.runs.ingest(run, il.EventBatch([])) is True
        heartbeat = store.runs.get(run).heartbeat_at
        assert heartbeat is not None and heartbeat.replace(tzinfo=dt.UTC) > _ago(30)

    def test_a_run_ended_elsewhere_is_told_to_stop(self, store: Store) -> None:
        run = _running(store)
        store.runs.cancel(run)

        assert store.runs.ingest(run, il.EventBatch([])) is False


class TestOverdue:
    """The reaper's question: which dispatched or running runs should be failed now, and why."""

    @staticmethod
    def _overdue(store: Store, *, run_timeout: int | None = 3600) -> dict[UUID, str]:
        found = store.runs.overdue(startup_timeout=600, heartbeat_timeout=90, run_timeout=run_timeout)
        return {run.id: overdue.reason for run, overdue in found}

    def test_a_dispatched_run_that_never_started_is_overdue(self, store: Store) -> None:
        stuck, fresh = store.runs.create(_ORG_ID), store.runs.create(uuid4())
        _drain(store)
        _stamp(store, stuck.id, heartbeat_at=_ago(700))

        overdue = self._overdue(store)

        assert overdue == {stuck.id: "Run did not start within 600s"}
        assert fresh.id not in overdue

    def test_a_silent_running_run_is_lost(self, store: Store) -> None:
        silent, beating = _running(store), _running(store)
        _stamp(store, silent, heartbeat_at=_ago(200))

        overdue = self._overdue(store)

        assert list(overdue) == [silent]
        assert overdue[silent].startswith("No heartbeat since ")
        assert beating not in overdue

    def test_a_run_without_a_heartbeat_is_judged_by_its_deadline_alone(self, store: Store) -> None:
        within, past = _running(store), _running(store)
        _stamp(store, within, heartbeat_at=None, started_at=_ago(100))
        _stamp(store, past, heartbeat_at=None, started_at=_ago(4000))

        assert self._overdue(store) == {past: "Timed out after 3600s"}

    def test_the_jobs_own_timeout_wins_over_the_instance_default(self, store: Store) -> None:
        job = _component(store, "job")
        with Session(store.engine) as session:
            row = session.get(Component, job)
            assert row is not None
            row.config = {"timeout": 60}
            session.add(row)
            session.commit()
        run = _running(store, component_id=job)
        _stamp(store, run, started_at=_ago(120))

        assert self._overdue(store) == {run: "Timed out after 60s"}

    def test_no_instance_default_leaves_undeclared_runs_without_a_deadline(self, store: Store) -> None:
        run = _running(store)
        _stamp(store, run, started_at=_ago(10**6))

        assert self._overdue(store, run_timeout=None) == {}


class TestReap:
    """The reaper fails an overdue run unless it moved after being read."""

    def test_reap_fails_the_run_with_its_reason(self, store: Store) -> None:
        run = _running(store)
        heartbeat = store.runs.get(run).heartbeat_at

        reaped = store.runs.reap(run, "No heartbeat since then", heartbeat_at=heartbeat)

        assert reaped is not None
        assert (reaped.status, reaped.error) == (RunStatus.FAILED, "No heartbeat since then")

    def test_a_run_whose_heartbeat_moved_is_left_alone(self, store: Store) -> None:
        run = _running(store)
        stale = _ago(200)
        _stamp(store, run, heartbeat_at=stale)
        store.runs.ingest(run, il.EventBatch([]))

        assert store.runs.reap(run, "lost", heartbeat_at=stale) is None
        assert store.runs.get(run).status == RunStatus.RUNNING

    def test_a_run_that_ended_is_left_alone(self, store: Store) -> None:
        run = _running(store)
        heartbeat = store.runs.get(run).heartbeat_at
        store.runs.complete(run)

        assert store.runs.reap(run, "lost", heartbeat_at=heartbeat) is None
        assert store.runs.get(run).status == RunStatus.SUCCESS


class TestCancel:
    """Cancel ends a run wherever it stands, and settles it like any other ending."""

    @pytest.mark.parametrize("stage", ["queued", "dispatched", "running"])
    def test_an_open_run_is_canceled_and_its_hooks_settled(self, store: Store, stage: str) -> None:
        run = store.runs.create(_ORG_ID)
        if stage != "queued":
            _drain(store)
        if stage == "running":
            store.runs.ingest(run.id, il.EventBatch([_run_event(run, il.EventType.RUN_STARTED)]))

        canceled = store.runs.cancel(run.id)

        assert canceled.status == RunStatus.CANCELED
        assert canceled.completed_at is not None and canceled.hooks_evaluated_at is not None
        assert canceled.error is None

    def test_cancel_releases_the_quota_reservation(self, store: Store) -> None:
        store._quota_defaults = QuotaSettings(max_successful_runs_per_month=5)
        run = store.runs.create(_ORG_ID)
        _drain(store)

        store.runs.cancel(run.id)

        with Session(store.engine) as session:
            usage = session.exec(select(Usage)).one()
        assert (usage.used, usage.reserved) == (0, 0)

    def test_a_canceled_run_is_never_retried(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID, component_id=_job_with_retry(store, max_attempts=3, delay=0))

        store.runs.cancel(run.id)

        assert len(store.runs.attempts(run.root_run_id)) == 1

    def test_canceling_a_backfill_run_frees_its_slot(self, store: Store) -> None:
        backfill = _backfill(store, days=2, concurrency=1)
        [queued] = [run for run in store.backfills.attempts(backfill.id) if run.status == RunStatus.QUEUED]

        store.runs.cancel(queued.id)

        statuses = {run.id: run.status for run in store.backfills.attempts(backfill.id)}
        assert statuses.pop(queued.id) == RunStatus.CANCELED
        assert list(statuses.values()) == [RunStatus.QUEUED]

    def test_a_terminal_run_cannot_be_canceled(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)
        store.runs.complete(run.id)

        with pytest.raises(ConflictError):
            store.runs.cancel(run.id)


def _running(store: Store, *, component_id: UUID | None = None) -> UUID:
    """Create a run and take it through dispatch and its pod's ``run_started``.

    Returns:
        The running run's id.
    """
    run = store.runs.create(_ORG_ID, component_id=component_id)
    _stamp(store, run.id, status=RunStatus.DISPATCHED)
    assert store.runs.ingest(run.id, il.EventBatch([_run_event(run, il.EventType.RUN_STARTED)])) is True
    return run.id


class TestHooksPending:
    """``hooks_pending`` lists exactly the verdicts hooks still owe a reaction."""

    @staticmethod
    def _pending(store: Store) -> set[UUID]:
        return {run.id for run in store.runs.hooks_pending()}

    @pytest.mark.parametrize("success", [True, False])
    def test_a_verdict_is_pending_until_marked(self, store: Store, success: bool) -> None:
        run = store.runs.create(_ORG_ID)
        if success:
            store.runs.complete(run.id)
        else:
            store.runs.fail(run.id, "failed")

        assert self._pending(store) == {run.id}
        store.runs.mark_hooks_evaluated(run.id)
        assert self._pending(store) == set()

    def test_open_runs_are_not_pending(self, store: Store) -> None:
        store.runs.create(_ORG_ID)

        assert self._pending(store) == set()

    def test_an_automatically_retried_failure_is_settled_with_its_successor(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID, component_id=_job_with_retry(store, max_attempts=2))

        store.runs.fail(run.id, "failed")

        assert self._pending(store) == set()

    def test_a_manually_retried_failure_is_settled_with_its_successor(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)
        store.runs.fail(run.id, "failed")

        retry = store.runs.retry(run.id)

        assert self._pending(store) == set()
        store.runs.complete(retry.id)
        assert self._pending(store) == {retry.id}

    def test_every_organisation_is_read(self, store: Store) -> None:
        other = store.runs.create(uuid4())
        store.runs.complete(other.id)

        assert self._pending(store) == {other.id}

    def test_canceled_backfill_runs_and_the_backfill_are_settled(self, store: Store) -> None:
        backfill = _backfill(store)

        store.backfills.cancel(backfill.id)

        assert self._pending(store) == set()
        assert store.backfills.hooks_pending() == []

    def test_a_finished_backfill_is_pending_until_marked(self, store: Store) -> None:
        backfill = _backfill(store, days=1, concurrency=1)
        [run] = store.backfills.attempts(backfill.id)
        store.runs.complete(run.id)

        assert [pending.id for pending in store.backfills.hooks_pending()] == [backfill.id]
        store.backfills.mark_hooks_evaluated(backfill.id)
        assert store.backfills.hooks_pending() == []

    def test_a_verdict_is_claimed_until_marked(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)
        store.runs.complete(run.id)

        assert store.runs.claim_hooks(run.id)
        store.runs.mark_hooks_evaluated(run.id)
        assert not store.runs.claim_hooks(run.id)

    def test_a_finished_backfill_is_claimed_until_marked(self, store: Store) -> None:
        backfill = _backfill(store, days=1, concurrency=1)
        [run] = store.backfills.attempts(backfill.id)
        store.runs.complete(run.id)

        assert store.backfills.claim_hooks(backfill.id)
        store.backfills.mark_hooks_evaluated(backfill.id)
        assert not store.backfills.claim_hooks(backfill.id)


class TestNamedReads:
    """The questions the scheduler, the toolkit and the overview ask by name."""

    def test_recent_lists_completed_stacks_newest_completion_first(self, store: Store) -> None:
        first, second = store.runs.create(_ORG_ID), store.runs.create(_ORG_ID)
        store.runs.create(_ORG_ID)
        store.runs.complete(first.id)
        store.runs.fail(second.id, "failed")

        recent = store.runs.recent(_ORG_ID, until=dt.datetime.now(dt.UTC), limit=5)

        assert [run.id for run in recent] == [second.id, first.id]

    def test_failures_reads_the_stacks_whose_latest_attempt_failed(self, store: Store) -> None:
        failed, healed = store.runs.create(_ORG_ID), store.runs.create(_ORG_ID)
        store.runs.fail(failed.id, "failed")
        store.runs.fail(healed.id, "failed")
        store.runs.complete(store.runs.retry(healed.id).id)

        page = store.runs.failures(_ORG_ID, PageQuery())

        assert ([run.id for run in page.items], page.total) == ([failed.id], 1)

    def test_attempts_lists_a_stack_first_attempt_first(self, store: Store) -> None:
        run = store.runs.create(_ORG_ID)
        store.runs.fail(run.id, "failed")
        retry = store.runs.retry(run.id)

        assert [attempt.id for attempt in store.runs.attempts(run.root_run_id)] == [run.id, retry.id]

    @pytest.mark.parametrize(("transition", "is_open"), [(None, True), ("dispatch", True), ("complete", False)])
    def test_has_open_reads_a_component_s_unfinished_runs(
        self, store: Store, transition: str | None, is_open: bool
    ) -> None:
        component_id = _component(store, "connection")
        run = store.runs.create(_ORG_ID, component_id=component_id)
        if transition == "dispatch":
            store.runs.claim_next()
        elif transition == "complete":
            store.runs.complete(run.id)

        assert store.runs.has_open(component_id) is is_open
        assert store.runs.has_open(uuid4()) is False

    def test_backfill_attempts_are_in_start_order(self, store: Store) -> None:
        backfill = _backfill(store, days=3, concurrency=3)
        queued = store.backfills.attempts(backfill.id)
        _drain(store)
        for run in (queued[2], queued[0]):
            store.runs.ingest(run.id, il.EventBatch([_run_event(run, il.EventType.RUN_STARTED)]))

        assert [run.id for run in store.backfills.attempts(backfill.id)] == [queued[2].id, queued[0].id, queued[1].id]


_T0 = dt.datetime(2026, 6, 4, 12, tzinfo=dt.UTC)


def _attempt(
    target: UUID | None = None,
    *,
    status: str = "failed",
    created: dt.datetime = _T0,
    partition_key: str | None = None,
    org_id: UUID = _ORG_ID,
    root: UUID | None = None,
    attempt: int = 1,
) -> UUID:
    run_id = uuid4()
    run = Run(
        id=run_id,
        org_id=org_id,
        component_id=target,
        status=status,
        created_at=created,
        partition_key=partition_key,
        attempt=attempt,
    )
    if root is not None:
        run.root_run_id = root
    with Session(engine_module.get_engine()) as session:
        session.add(run)
        session.commit()
    return run_id


class TestLastSuccesses:
    """One instant per target that ever succeeded: its latest successful completion."""

    def _succeeded(
        self, target: UUID, completed: dt.datetime, *, status: str = "success", org_id: UUID = _ORG_ID
    ) -> None:
        with Session(engine_module.get_engine()) as session:
            session.add(Run(org_id=org_id, component_id=target, status=status, completed_at=completed))
            session.commit()

    def test_the_latest_successful_completion_wins(self, store: Store) -> None:
        job = _component(store, "job")
        self._succeeded(job, _T0 + dt.timedelta(hours=2))
        self._succeeded(job, _T0 + dt.timedelta(hours=1))
        self._succeeded(job, _T0 + dt.timedelta(hours=3), status="failed")

        assert store.runs.last_successes(_ORG_ID) == {job: _T0 + dt.timedelta(hours=2)}

    def test_a_target_that_never_succeeded_is_absent(self, store: Store) -> None:
        job = _component(store, "job")
        self._succeeded(job, _T0, status="failed")

        assert store.runs.last_successes(_ORG_ID) == {}

    def test_kind_filter_and_org_scoping(self, store: Store) -> None:
        job, source = _component(store, "job"), _component(store, "source")
        self._succeeded(job, _T0)
        self._succeeded(source, _T0)
        self._succeeded(job, _T0 + dt.timedelta(hours=1), org_id=uuid4())

        assert store.runs.last_successes(_ORG_ID, kind="job") == {job: _T0}
        assert store.runs.last_successes(_ORG_ID) == {job: _T0, source: _T0}
        assert store.runs.last_successes(uuid4()) == {}


class TestLatestByTarget:
    """One run per target: its most recently created attempt, whatever its stack."""

    def test_the_most_recently_created_attempt_wins(self, store: Store) -> None:
        job = _component(store, "job")
        _attempt(job, status="success")
        first = _attempt(job, created=_T0 + dt.timedelta(hours=1))
        retry = _attempt(job, status="success", created=_T0 + dt.timedelta(hours=2), root=first, attempt=2)

        assert [(run.id, run.status) for run in store.runs.latest_by_target(_ORG_ID)] == [(retry, "success")]

    def test_an_interleaved_retry_is_the_most_recent_attempt(self, store: Store) -> None:
        job = _component(store, "job")
        first = _attempt(job)
        _attempt(job, status="success", created=_T0 + dt.timedelta(hours=1))
        retry = _attempt(job, created=_T0 + dt.timedelta(hours=2), root=first, attempt=2)

        assert [run.id for run in store.runs.latest_by_target(_ORG_ID)] == [retry]

    def test_kind_filter_and_org_scoping(self, store: Store) -> None:
        job, source = _component(store, "job"), _component(store, "source")
        _attempt(job)
        _attempt(source, status="success")
        _attempt(job, created=_T0 + dt.timedelta(hours=1), org_id=uuid4())

        jobs_only = store.runs.latest_by_target(_ORG_ID, kind="job")

        assert [(run.component_id, run.status) for run in jobs_only] == [(job, "failed")]
        assert {run.org_id for run in store.runs.latest_by_target(_ORG_ID)} == {_ORG_ID}
        assert store.runs.latest_by_target(uuid4()) == []

    def test_a_creation_tie_goes_to_the_later_partition(self, store: Store) -> None:
        job = _component(store, "job")
        later = _attempt(job, partition_key="2026-01-02")
        _attempt(job, status="success", partition_key="2026-01-01")
        _attempt(job, status="success")

        assert [run.id for run in store.runs.latest_by_target(_ORG_ID)] == [later]

    def test_a_deleted_target_is_left_out(self, store: Store) -> None:
        _attempt(None)

        assert store.runs.latest_by_target(_ORG_ID) == []
