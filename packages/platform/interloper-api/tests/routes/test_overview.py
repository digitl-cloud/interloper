"""Tests for ``interloper_api.routes.overview``.

A real store over in-memory SQLite, with a catalog of test component classes
so both live and drifted rows exist, and the semantics (failing, overdue,
drift, renewal errors, state precedence) are exercised against real rows.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterator
from datetime import timedelta
from functools import cached_property
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import interloper as il
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from interloper_db import RunStatus
from interloper_db import engine as engine_module
from interloper_db.models import (
    Backfill,
    Component,
    ComponentRelation,
    Event,
    Execution,
    Identity,
    Organisation,
    Partition,
    Profile,
    Quota,
    Run,
    Token,
    Usage,
    UserOrganisation,
    table_of,
)
from interloper_db.store import Store
from sqlalchemy import Engine, event
from sqlalchemy.pool import StaticPool
from sqlmodel import Session, select

from interloper_api.app import ORG_PREFIX, install_error_handlers
from interloper_api.auth import Login
from interloper_api.dependencies import get_login, get_store
from interloper_api.routes import overview as overview_module

_LOGIN = Login([], encryption_key="key-material", cookie_secure=True, session_expiry=timedelta(days=30))

NOW = dt.datetime(2026, 8, 13, 9, 14, tzinfo=dt.UTC)


@il.connection(name="Shop API")
class ShopConnection(il.Connection):
    """A test connection the catalog enables."""

    api_key: str = il.SecretField(default="k")

    @cached_property
    def client(self) -> None:
        """No client: the overview never calls out.

        Returns:
            ``None``.
        """
        return None


class Order(il.Schema):
    """One order row."""

    id: int


@il.source
class Shop(il.Source):
    """A test source with one daily-partitioned asset."""

    @il.asset(schema=Order, partitioning=il.TimePartitionConfig(column="date"))
    def orders(self) -> list[dict]:
        return []


@il.source
class Warehouse(il.Source):
    """A test source with two daily-partitioned assets."""

    @il.asset(schema=Order, partitioning=il.TimePartitionConfig(column="date"))
    def stock(self) -> list[dict]:
        return []

    @il.asset(schema=Order, partitioning=il.TimePartitionConfig(column="date"))
    def shipments(self) -> list[dict]:
        return []


@il.source
class Launch(il.Source):
    """A test source with one daily asset, its history started on the 8th."""

    @il.asset(schema=Order, partitioning=il.TimePartitionConfig(column="date"))
    def signups(self) -> list[dict]:
        return []


@il.source
class Clicks(il.Source):
    """A test source with one hourly-partitioned asset."""

    @il.asset(schema=Order, partitioning=il.TimePartitionConfig(column="date", granularity=il.TimeGranularity.HOUR))
    def clicks(self) -> list[dict]:
        return []


@il.source
class Ledger(il.Source):
    """A test source with one monthly-partitioned asset."""

    @il.asset(schema=Order, partitioning=il.TimePartitionConfig(column="date", granularity=il.TimeGranularity.MONTH))
    def entries(self) -> list[dict]:
        return []


@il.source
class Annual(il.Source):
    """A test source with one yearly-partitioned asset."""

    @il.asset(schema=Order, partitioning=il.TimePartitionConfig(column="date", granularity=il.TimeGranularity.YEAR))
    def report(self) -> list[dict]:
        return []


@il.asset(schema=Order, partitioning=il.TimePartitionConfig(column="date"))
def visits(context: il.ExecutionContext) -> list[dict]:
    return []


@pytest.fixture
def engine() -> Iterator[Engine]:
    """A fresh in-memory database with the tables the overview reads.

    Yields:
        The engine bound to that database, disposed once the test finishes.
    """
    engine = engine_module.init_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)

    @event.listens_for(engine, "connect")
    def _configure(dbapi_connection: Any, _record: Any) -> None:
        dbapi_connection.execute("PRAGMA foreign_keys=ON")
        dbapi_connection.create_function("gen_random_uuid", 0, lambda: uuid4().hex)

    models = (
        Profile,
        Identity,
        Organisation,
        UserOrganisation,
        Token,
        Component,
        ComponentRelation,
        Backfill,
        Run,
        Event,
        Quota,
        Usage,
    )
    for model in (*models, Execution, Partition):
        table_of(model).create(engine)
    try:
        yield engine
    finally:
        engine.dispose()
        engine_module._engine = None


@pytest.fixture
def store(engine: Engine) -> Store:
    """A store whose catalog enables the test sources, standalone asset and connection.

    Args:
        engine: The database fixture the store binds to.

    Returns:
        The store, with an identity cipher.
    """
    catalog = il.Catalog.from_assets([Shop, Warehouse, Launch, Clicks, Ledger, Annual, visits, ShopConnection])
    return Store(catalog=catalog, encrypt=lambda b: b, decrypt=lambda b: b)


@pytest.fixture
def member(store: Store) -> SimpleNamespace:
    """A member of a fresh organisation.

    Args:
        store: The store the profile and organisation are created in.

    Returns:
        The profile and organisation ids the routes resolve.
    """
    profile = store.profiles.upsert(
        issuer="https://accounts.google.com", subject="g-1", email="ada@example.com", name="Ada"
    )
    org = store.organisations.create(name="Acme", creator_id=profile.id)
    return SimpleNamespace(id=profile.id, org_id=org.id, email="ada@example.com", is_super_admin=False)


@pytest.fixture
def client(store: Store, member: SimpleNamespace) -> TestClient:
    """A client over the overview router, signed in as *member*.

    Args:
        store: The store the routes read.
        member: The signed-in viewer.

    Returns:
        The test client, carrying the member's session cookie.
    """
    app = FastAPI()
    install_error_handlers(app)
    app.include_router(overview_module.org_router, prefix=ORG_PREFIX)
    app.dependency_overrides[get_store] = lambda: store
    app.dependency_overrides[get_login] = lambda: _LOGIN
    client = TestClient(app, base_url=f"http://testserver/organisations/{member.org_id}")
    client.cookies.set("session_token", store.tokens.create_session(member.id))
    return client


def _overview(client: TestClient) -> dict[str, Any]:
    """Read the overview at the pinned reference instant.

    Args:
        client: The test client.

    Returns:
        The response body.
    """
    return client.get("/overview", params={"now": NOW.isoformat()}).json()


def _run(
    store: Store,
    org_id: UUID,
    target: Component | None,
    *,
    status: str,
    started: dt.datetime | None,
    completed: dt.datetime | None,
    partition_key: str | None = None,
    backfill_id: UUID | None = None,
    attempt: int = 1,
    root: UUID | None = None,
    error: str | None = None,
) -> Run:
    """Insert one run attempt directly, bypassing the queueing path.

    An attempt after its stack's first marks the earlier ones retried, as
    queueing it does.

    Args:
        store: The store whose engine the row is written through.
        org_id: The organisation.
        target: The run's target, or ``None`` for a deleted one.
        status: The attempt's status.
        started: When it started.
        completed: When it completed.
        partition_key: Its partition.
        backfill_id: Its backfill.
        attempt: Its attempt number.
        root: Its stack's root; defaults to itself.
        error: Why it failed, for a failed run.

    Returns:
        The persisted run.
    """
    run = Run(
        org_id=org_id,
        component_id=target.id if target else None,
        status=status,
        started_at=started,
        completed_at=completed,
        created_at=started or NOW,
        partition_key=partition_key,
        backfill_id=backfill_id,
        attempt=attempt,
        error=error,
    )
    with Session(store.engine) as session:
        session.add(run)
        session.commit()
        session.refresh(run)
        run.root_run_id = root or run.id
        session.add(run)
        for earlier in session.exec(select(Run).where(Run.root_run_id == run.root_run_id, Run.attempt < attempt)):
            earlier.mark_retried()
            session.add(earlier)
        session.commit()
        session.refresh(run)
    return run


def _execution(store: Store, run: Run, asset: Component, status: str) -> None:
    """Record one asset execution of a run and fold it into its partition, as the database's triggers do.

    Args:
        store: The store whose engine the rows are written through.
        run: The run the execution belongs to.
        asset: The executed asset.
        status: The execution's status.
    """
    key = run.partition_key
    with Session(store.engine) as session:
        session.add(
            Execution(
                run_id=run.id,
                component_id=asset.id,
                org_id=run.org_id,
                component_key=asset.key,
                partition_key=key,
                status=status,
                created_at=run.created_at,
            )
        )
        if key is not None:
            partition = session.get(Partition, (run.org_id, asset.id, key)) or Partition(
                org_id=run.org_id, component_id=asset.id, partition_key=key
            )
            partition.succeeded = partition.succeeded or status == "success"
            if status == "failed":
                partition.failed_run_id = max(partition.failed_run_id or run.id, run.id)
            session.add(partition)
        session.commit()


def _job(
    store: Store,
    org_id: UUID,
    name: str,
    *,
    enabled: bool = True,
    targets: list[UUID] | None = None,
    cron: str = "0 4 * * *",
) -> Component:
    """Create a cron job.

    Args:
        store: The store to create it in.
        org_id: The organisation.
        name: The job's name.
        enabled: Whether it is enabled.
        targets: The components it targets.
        cron: Its schedule.

    Returns:
        The job row.
    """
    return store.components.create(
        org_id,
        kind="job",
        key="cron_job",
        name=name,
        config={"cron": cron, "enabled": enabled},
        relations={"targets": targets} if targets else None,
    )


class TestHealthStrip:
    """The strip reads the last 24 hours of runs, what is in flight, backfills and jobs."""

    def test_runs_last_24h_bucket_by_completion_hour(self, client: TestClient, store: Store, member: SimpleNamespace):
        job = _job(store, member.org_id, "j")
        _run(
            store,
            member.org_id,
            job,
            status="success",
            started=NOW - dt.timedelta(hours=2),
            completed=NOW - dt.timedelta(hours=1, minutes=50),
        )
        _run(
            store,
            member.org_id,
            job,
            status="failed",
            started=NOW - dt.timedelta(hours=2),
            completed=NOW - dt.timedelta(hours=1, minutes=40),
        )
        _run(
            store,
            member.org_id,
            job,
            status="success",
            started=NOW - dt.timedelta(days=2),
            completed=NOW - dt.timedelta(days=2),
        )

        body = _overview(client)

        assert body["runs"]["total"] == 2
        assert body["runs"]["succeeded"] == 1 and body["runs"]["failed"] == 1
        assert len(body["runs"]["hourly"]) == 24
        assert sum(b["succeeded"] + b["failed"] for b in body["runs"]["hourly"]) == 2

    def test_totals_cover_the_same_hours_as_the_bars(self, client: TestClient, store: Store, member: SimpleNamespace):
        job = _job(store, member.org_id, "j")
        before_first_bar = NOW - dt.timedelta(hours=23, minutes=44)
        _run(store, member.org_id, job, status="success", started=before_first_bar, completed=before_first_bar)
        _run(
            store,
            member.org_id,
            job,
            status="failed",
            started=NOW - dt.timedelta(hours=1),
            completed=NOW - dt.timedelta(hours=1),
        )

        runs = _overview(client)["runs"]

        assert runs["hourly"][0]["hour"].startswith("2026-08-12T10:00")
        assert runs["total"] == sum(b["succeeded"] + b["failed"] for b in runs["hourly"]) == 1
        assert runs["succeeded"] == 0 and runs["failed"] == 1

    def test_activity_counts_running_and_queued(self, client: TestClient, store: Store, member: SimpleNamespace):
        job = _job(store, member.org_id, "j")
        _run(store, member.org_id, job, status="running", started=NOW - dt.timedelta(minutes=5), completed=None)
        _run(store, member.org_id, job, status="queued", started=None, completed=None)
        _run(store, member.org_id, job, status="queued", started=None, completed=None)

        body = _overview(client)

        assert body["activity"] == {"running": 1, "queued": 2, "longest_running_seconds": 300.0}

    def test_backfills_in_progress_roll_up_their_partitions(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        job = _job(store, member.org_id, "j")
        backfill = store.backfills.create(
            member.org_id, component_id=job.id, start_key="2026-07-01", end_key="2026-07-04"
        )
        with Session(store.engine) as session:
            run = session.exec(select(Run).where(Run.backfill_id == backfill.id).limit(1)).one()
            run.status = RunStatus.SUCCESS
            session.add(run)
            session.commit()

        body = _overview(client)

        assert body["backfills"]["active"] == 1
        assert body["backfills"]["partitions_total"] == 4
        assert body["backfills"]["partitions_done"] == 1

    def test_jobs_failing_reads_the_latest_attempt(self, client: TestClient, store: Store, member: SimpleNamespace):
        healthy = _job(store, member.org_id, "healthy")
        failing = _job(store, member.org_id, "failing")
        _job(store, member.org_id, "off", enabled=False)
        first = _run(
            store,
            member.org_id,
            failing,
            status="failed",
            started=NOW - dt.timedelta(hours=3),
            completed=NOW - dt.timedelta(hours=3),
        )
        _run(
            store,
            member.org_id,
            failing,
            status="failed",
            started=NOW - dt.timedelta(hours=2),
            completed=NOW - dt.timedelta(hours=2),
            attempt=2,
            root=first.id,
        )
        _run(
            store,
            member.org_id,
            healthy,
            status="failed",
            started=NOW - dt.timedelta(hours=3),
            completed=NOW - dt.timedelta(hours=3),
        )
        _run(
            store,
            member.org_id,
            healthy,
            status="success",
            started=NOW - dt.timedelta(hours=1),
            completed=NOW - dt.timedelta(hours=1),
        )

        body = _overview(client)

        assert body["jobs"] == {"enabled": 2, "failing": 1}

    def test_an_attempt_that_failed_before_starting_counts(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        job = _job(store, member.org_id, "google-ads-daily")
        first = _run(
            store,
            member.org_id,
            job,
            status="failed",
            started=NOW - dt.timedelta(days=2),
            completed=NOW - dt.timedelta(days=2),
            partition_key="2026-08-11",
        )
        _run(
            store,
            member.org_id,
            job,
            status="failed",
            started=None,
            completed=NOW - dt.timedelta(hours=1),
            partition_key="2026-08-11",
            attempt=2,
            root=first.id,
        )

        body = _overview(client)
        stacks = [i for i in body["attention"] if i["kind"] == "run_stack"]

        assert (body["runs"]["total"], body["runs"]["failed"]) == (1, 1)
        assert [(i["title"], i["target"]) for i in stacks] == [
            ("Still failing after 2 attempts", "google-ads-daily · 2026-08-11")
        ]


class TestAttention:
    """Each kind of problem becomes one item, errors ahead of warnings."""

    def test_error_groups_merge_on_job_and_first_line(self, client: TestClient, store: Store, member: SimpleNamespace):
        job = _job(store, member.org_id, "meta-ads-daily")
        for i in range(3):
            at = NOW - dt.timedelta(hours=1 + i)
            _run(
                store, member.org_id, job, status="failed", started=at, completed=at, error=f"token expired\ndetail {i}"
            )

        groups = [i for i in _overview(client)["attention"] if i["kind"] == "error_group"]

        assert len(groups) == 1
        assert groups[0]["title"] == "3 runs failed: token expired"
        assert groups[0]["target"] == "meta-ads-daily"
        assert groups[0]["severity"] == "error"
        assert groups[0]["run_id"] is not None
        assert groups[0]["component"]["kind"] == "job"
        assert groups[0]["since"].startswith("2026-08-13T08:14")

    def test_an_error_group_of_another_target_names_no_job(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        at = NOW - dt.timedelta(hours=1)
        _run(store, member.org_id, source.children[0], status="failed", started=at, completed=at, error="boom")
        _run(store, member.org_id, None, status="failed", started=at, completed=at, error="gone")

        groups = [i for i in _overview(client)["attention"] if i["kind"] == "error_group"]

        assert len(groups) == 2
        assert all(group["target"] is None and group["component"] is None for group in groups)

    def test_a_connection_with_a_renewal_error_needs_reauthorisation(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        connection = store.components.create(
            member.org_id, kind="connection", key=ShopConnection.key, name="tiktok-ads", config={"api_key": "k"}
        )
        store.components.stamp_state(connection.id, last_renewal_error="invalid_grant: token revoked")

        item = next(i for i in _overview(client)["attention"] if i["kind"] == "connection")

        assert item["title"] == "tiktok-ads connection needs re-authorisation"
        assert item["target"] == "invalid_grant: token revoked"
        assert item["component"]["id"] == str(connection.id)

    def test_a_stack_still_failing_after_retries(self, client: TestClient, store: Store, member: SimpleNamespace):
        job = _job(store, member.org_id, "google-ads-daily")
        first = _run(
            store,
            member.org_id,
            job,
            status="failed",
            started=NOW - dt.timedelta(hours=3),
            completed=NOW - dt.timedelta(hours=3),
            partition_key="2026-08-11",
        )
        _run(
            store,
            member.org_id,
            job,
            status="failed",
            started=NOW - dt.timedelta(hours=2),
            completed=NOW - dt.timedelta(hours=2),
            partition_key="2026-08-11",
            attempt=3,
            root=first.id,
        )

        item = next(i for i in _overview(client)["attention"] if i["kind"] == "run_stack")

        assert item["title"] == "Still failing after 3 attempts"
        assert item["target"] == "google-ads-daily · 2026-08-11"

    def test_an_older_failing_stack_stays_listed_after_a_newer_run(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        job = _job(store, member.org_id, "google-ads-daily")
        first = _run(
            store,
            member.org_id,
            job,
            status="failed",
            started=NOW - dt.timedelta(hours=4),
            completed=NOW - dt.timedelta(hours=4),
            partition_key="2026-08-11",
        )
        _run(
            store,
            member.org_id,
            job,
            status="failed",
            started=NOW - dt.timedelta(hours=3),
            completed=NOW - dt.timedelta(hours=3),
            partition_key="2026-08-11",
            attempt=2,
            root=first.id,
        )
        _run(
            store,
            member.org_id,
            job,
            status="success",
            started=NOW - dt.timedelta(hours=1),
            completed=NOW - dt.timedelta(hours=1),
            partition_key="2026-08-12",
        )

        items = [i for i in _overview(client)["attention"] if i["kind"] == "run_stack"]

        assert [i["target"] for i in items] == ["google-ads-daily · 2026-08-11"]

    def test_drift_and_overdue_are_warnings(self, client: TestClient, store: Store, member: SimpleNamespace):
        with Session(store.engine) as session:
            session.add(Component(org_id=member.org_id, kind="source", key="gone", name="Old source"))
            session.commit()
        overdue = _job(store, member.org_id, "bing-ads-daily")
        store.components.stamp_state(overdue.id, next_run_at=NOW - dt.timedelta(hours=5, minutes=12))
        on_time = _job(store, member.org_id, "fine")
        store.components.stamp_state(on_time.id, next_run_at=NOW - dt.timedelta(minutes=5))

        items = _overview(client)["attention"]
        by_kind = {i["kind"]: i for i in items}

        assert by_kind["drift"]["title"] == "Old source is missing from the catalog"
        assert by_kind["drift"]["severity"] == "warning"
        assert by_kind["overdue"]["title"] == "Scheduled run is 5h 12m overdue"
        assert by_kind["overdue"]["target"] == "bing-ads-daily"
        assert [i["kind"] for i in items if i["kind"] == "overdue"] == ["overdue"]

    def test_a_drifted_source_warns_once_for_its_assets(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        with Session(store.engine) as session:
            source = Component(org_id=member.org_id, kind="source", key="gone", name="Old source")
            session.add(source)
            session.flush()
            for key in ("orders", "customers"):
                session.add(Component(org_id=member.org_id, kind="asset", key=key, parent_id=source.id))
            session.commit()

        body = _overview(client)
        drift = [i for i in body["attention"] if i["kind"] == "drift"]
        rows = {r["kind"]: r for r in body["components"]}

        assert [i["title"] for i in drift] == ["Old source is missing from the catalog"]
        assert (rows["source"]["attention"], rows["asset"]["attention"]) == (1, 2)

    def test_errors_sort_before_warnings(self, client: TestClient, store: Store, member: SimpleNamespace):
        job = _job(store, member.org_id, "j")
        store.components.stamp_state(job.id, next_run_at=NOW - dt.timedelta(hours=1))
        connection = store.components.create(
            member.org_id, kind="connection", key=ShopConnection.key, name="c", config={"api_key": "k"}
        )
        store.components.stamp_state(connection.id, last_renewal_error="bad")

        items = _overview(client)["attention"]

        assert [i["severity"] for i in items] == ["error", "warning"]


class TestUpcomingAndRecent:
    """Upcoming firings carry their window; recent lists stacks, not attempts."""

    def test_upcoming_lists_enabled_jobs_by_next_firing_with_their_window(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        later = _job(store, member.org_id, "later", targets=[source.id])
        sooner = _job(store, member.org_id, "sooner", targets=[source.id])
        unpartitioned = _job(store, member.org_id, "plain")
        _job(store, member.org_id, "off", enabled=False)
        store.components.stamp_state(later.id, next_run_at=NOW + dt.timedelta(hours=7))
        store.components.stamp_state(sooner.id, next_run_at=NOW + dt.timedelta(hours=4))
        store.components.stamp_state(unpartitioned.id, next_run_at=NOW + dt.timedelta(hours=5))

        upcoming = _overview(client)["upcoming"]

        assert [u["job"]["name"] for u in upcoming] == ["sooner", "plain", "later"]
        assert upcoming[0]["start_key"] == "2026-08-12" and upcoming[0]["end_key"] == "2026-08-12"
        assert upcoming[1]["start_key"] is None

    def test_recent_lists_the_latest_five_stacks(self, client: TestClient, store: Store, member: SimpleNamespace):
        job = _job(store, member.org_id, "j")
        first = _run(
            store,
            member.org_id,
            job,
            status="failed",
            started=NOW - dt.timedelta(hours=2, minutes=30),
            completed=NOW - dt.timedelta(hours=2, minutes=30),
            partition_key="2026-08-01",
        )
        for i in range(7):
            at = NOW - dt.timedelta(hours=i + 1)
            _run(
                store,
                member.org_id,
                job,
                status="success",
                started=at,
                completed=at,
                partition_key=f"2026-08-{i + 1:02d}",
                attempt=2 if i == 0 else 1,
                root=first.id if i == 0 else None,
            )

        recent = _overview(client)["recent"]

        assert [r["partition_key"] for r in recent] == [
            "2026-08-01",
            "2026-08-02",
            "2026-08-03",
            "2026-08-04",
            "2026-08-05",
        ]
        assert recent[0]["attempt"] == 2 and recent[0]["root_run_id"] == str(first.id)

    def test_recent_runs_nest_their_component(self, client: TestClient, store: Store, member: SimpleNamespace):
        job = _job(store, member.org_id, "j")
        _run(store, member.org_id, job, status="success", started=NOW - dt.timedelta(hours=1), completed=NOW)

        [run] = _overview(client)["recent"]

        assert run["component"] == {
            "id": str(job.id),
            "kind": "job",
            "key": job.key,
            "source_key": None,
            "parent_id": None,
            "name": "j",
        }
        assert not [key for key in run if key.startswith("component_")]

    def test_queued_runs_do_not_displace_completed_ones(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        job = _job(store, member.org_id, "j")
        done = [
            _run(
                store,
                member.org_id,
                job,
                status="success",
                started=NOW - dt.timedelta(hours=i + 1),
                completed=NOW - dt.timedelta(hours=i + 1),
            )
            for i in range(2)
        ]
        store.backfills.create(member.org_id, component_id=job.id, start_key="2026-07-01", end_key="2026-07-10")

        recent = _overview(client)["recent"]

        assert [r["id"] for r in recent] == [str(run.id) for run in done]


class TestStatements:
    """The overview costs the same statements whatever the number of jobs it names."""

    def _busy_job(self, store: Store, member: SimpleNamespace, name: str) -> None:
        """Give a job a failed and retried stack, an overdue slot and a recent run.

        Args:
            store: The store to write through.
            member: The signed-in viewer.
            name: The job's name.
        """
        job = _job(store, member.org_id, name)
        store.components.stamp_state(job.id, next_run_at=NOW - dt.timedelta(hours=3))
        at = NOW - dt.timedelta(hours=5)
        first = _run(
            store, member.org_id, job, status="failed", started=at, completed=at, partition_key="2026-08-11", error="x"
        )
        _run(
            store,
            member.org_id,
            job,
            status="failed",
            started=at,
            completed=at,
            partition_key="2026-08-11",
            attempt=2,
            root=first.id,
            error="x",
        )
        _run(store, member.org_id, job, status="success", started=NOW - dt.timedelta(hours=1), completed=NOW)

    def _statements(self, client: TestClient, engine: Engine) -> list[str]:
        """List the statements one overview read sends.

        Args:
            client: The test client.
            engine: The store's engine.

        Returns:
            The statements, in order.
        """
        sent: list[str] = []

        def record(_connection: Any, _cursor: Any, statement: str, *_: Any) -> None:
            sent.append(statement)

        event.listen(engine, "before_cursor_execute", record)
        try:
            assert client.get("/overview", params={"now": NOW.isoformat()}).status_code == 200
        finally:
            event.remove(engine, "before_cursor_execute", record)
        return sent

    def test_the_overview_costs_the_same_statements_for_one_job_as_for_four(
        self, client: TestClient, store: Store, member: SimpleNamespace, engine: Engine
    ):
        self._busy_job(store, member, "first")
        _overview(client)  # the session's first read also stamps its token
        one = self._statements(client, engine)
        for name in ("second", "third", "fourth"):
            self._busy_job(store, member, name)
        four = self._statements(client, engine)

        assert len(one) == len(four), (one, four)
        assert len(_overview(client)["attention"]) > 4


class TestComponents:
    """Each kind counts its components by one state each."""

    def test_each_kind_counts_its_states_with_precedence(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        asset = source.children[0]
        failing_job = _job(store, member.org_id, "failing")
        _job(store, member.org_id, "off", enabled=False)
        run = _run(
            store,
            member.org_id,
            failing_job,
            status="failed",
            started=NOW - dt.timedelta(hours=1),
            completed=NOW - dt.timedelta(hours=1),
        )
        _execution(store, run, asset, "failed")
        connection = store.components.create(
            member.org_id, kind="connection", key=ShopConnection.key, name="c", config={"api_key": "k"}
        )
        store.components.stamp_state(connection.id, last_renewal_error="bad")
        with Session(store.engine) as session:
            session.add(Component(org_id=member.org_id, kind="destination", key="gone", name="old"))
            session.commit()

        rows = {r["kind"]: r for r in _overview(client)["components"]}

        assert rows["source"] == {
            "kind": "source",
            "total": 1,
            "healthy": 0,
            "failing": 1,
            "attention": 0,
            "disabled": 0,
        }
        assert rows["asset"]["failing"] == 1
        assert rows["job"] == {"kind": "job", "total": 2, "healthy": 0, "failing": 1, "attention": 0, "disabled": 1}
        assert rows["connection"]["attention"] == 1
        assert rows["destination"]["attention"] == 1
        assert rows["hook"]["total"] == 0
        assert [r["kind"] for r in rows.values()] == ["source", "asset", "destination", "connection", "job", "hook"]

    def test_a_hook_fails_while_its_recent_last_firing_failed(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        def hook(key: str, fired_at: dt.datetime, error: str | None) -> None:
            created = store.components.create(
                member.org_id, kind="hook", key="webhook_hook", name=key, config={"url": "https://example.test/x"}
            )
            store.components.stamp_state(created.id, last_fired_at=fired_at, last_error=error)

        hook("failing", NOW - dt.timedelta(days=29), "no route")
        hook("recovered", NOW - dt.timedelta(hours=1), None)
        hook("stale", NOW - dt.timedelta(days=31), "no route")

        rows = {r["kind"]: r for r in _overview(client)["components"]}

        assert rows["hook"] == {"kind": "hook", "total": 3, "healthy": 2, "failing": 1, "attention": 0, "disabled": 0}


class TestAuth:
    """The overview is for members holding at least the viewer role, and reads their organisation alone."""

    def test_a_viewer_is_required(self, store: Store, member: SimpleNamespace):
        app = FastAPI()
        install_error_handlers(app)
        app.include_router(overview_module.org_router, prefix=ORG_PREFIX)
        app.dependency_overrides[get_store] = lambda: store
        app.dependency_overrides[get_login] = lambda: _LOGIN

        assert TestClient(app).get(f"/organisations/{member.org_id}/overview").status_code == 401

    def test_another_organisations_data_never_shows(self, client: TestClient, store: Store, member: SimpleNamespace):
        other = store.organisations.create(name="Other", creator_id=member.id).id
        source = store.components.create(other, kind="source", key=Shop.key, name="shop")
        job = _job(store, other, "other-daily", targets=[source.id])
        store.components.stamp_state(job.id, next_run_at=NOW - dt.timedelta(hours=2))
        connection = store.components.create(
            other, kind="connection", key=ShopConnection.key, name="c", config={"api_key": "k"}
        )
        store.components.stamp_state(connection.id, last_renewal_error="bad")
        with Session(store.engine) as session:
            session.add(Component(org_id=other, kind="destination", key="gone", name="old"))
            session.commit()
        first = _run(
            store,
            other,
            job,
            status="failed",
            started=NOW - dt.timedelta(hours=3),
            completed=NOW - dt.timedelta(hours=3),
            partition_key="2026-08-12",
        )
        retry = _run(
            store,
            other,
            job,
            status="failed",
            started=NOW - dt.timedelta(hours=2),
            completed=NOW - dt.timedelta(hours=2),
            partition_key="2026-08-12",
            attempt=2,
            root=first.id,
            error="token expired",
        )
        _execution(store, retry, source.children[0], "failed")
        _run(store, other, job, status="running", started=NOW - dt.timedelta(minutes=5), completed=None)
        store.backfills.create(other, component_id=job.id, start_key="2026-07-01", end_key="2026-07-03")

        body = _overview(client)
        coverage = client.get(
            "/overview/coverage", params={"since": "2026-08-01", "until": "2026-08-13", "now": NOW.isoformat()}
        ).json()

        assert body["runs"]["total"] == 0
        assert body["activity"] == {"running": 0, "queued": 0, "longest_running_seconds": None}
        assert body["backfills"] == {"active": 0, "partitions_done": 0, "partitions_total": 0}
        assert body["jobs"] == {"enabled": 0, "failing": 0}
        assert body["attention"] == [] and body["upcoming"] == [] and body["recent"] == []
        assert all(row["total"] == 0 for row in body["components"])
        assert coverage["types"] == []


class TestCoverage:
    """Each partitioned asset's partitions, from runs of any target, roll onto days per source, and sum per type."""

    def _partition_run(
        self, store: Store, member: SimpleNamespace, target: Component | None, asset: Component, key: str, status: str
    ) -> Run:
        """Record a run of *target* for one partition, with one execution of *asset*.

        Args:
            store: The store whose engine the rows are written through.
            member: The member whose organisation the run belongs to.
            target: The run's target (a job, a source, the asset itself), or ``None`` for a deleted one.
            asset: The executed asset.
            key: The run's partition key.
            status: The run's and the execution's status.

        Returns:
            The persisted run.
        """
        run = _run(
            store,
            member.org_id,
            target,
            status=status,
            started=NOW - dt.timedelta(days=1),
            completed=NOW - dt.timedelta(days=1),
            partition_key=key,
        )
        _execution(store, run, asset, status)
        return run

    def _types(self, client: TestClient, since: str, until: str) -> dict[str, Any]:
        """Read the calendar's types over a window at the pinned reference instant.

        Args:
            client: The test client.
            since: First day of the window.
            until: Last day of the window, inclusive.

        Returns:
            The response body.
        """
        return client.get("/overview/coverage", params={"since": since, "until": until, "now": NOW.isoformat()}).json()

    def _coverage(self, client: TestClient, since: str, until: str, key: str) -> dict[str, Any]:
        """Read the sources of one type over a window at the pinned reference instant.

        Args:
            client: The test client.
            since: First day of the window.
            until: Last day of the window, inclusive.
            key: The type's key.

        Returns:
            The response body.
        """
        params = {"since": since, "until": until, "now": NOW.isoformat()}
        return client.get(f"/overview/coverage/{key}", params=params).json()

    def _summed(self, sources: list[dict[str, Any]]) -> dict[str, Any]:
        """Sum sources' arrays day by day, aligned on their starts, as a type's.

        Args:
            sources: The sources, as the one-type read returns them.

        Returns:
            The first day and the four summed arrays.
        """
        start = min(dt.date.fromisoformat(source["start"]) for source in sources)
        offsets = [(dt.date.fromisoformat(source["start"]) - start).days for source in sources]
        length = max(offset + len(source["successful"]) for offset, source in zip(offsets, sources, strict=True))
        summed: dict[str, Any] = {"start": start.isoformat()}
        for state in ("successful", "failed", "missing", "missed"):
            summed[state] = [0] * length
            for offset, source in zip(offsets, sources, strict=True):
                for i, count in enumerate(source[state]):
                    summed[state][offset + i] += count
        return summed

    def _days(self, body: dict[str, Any]) -> list[dict[str, Any]]:
        """Unroll each source's arrays into its days with partitions.

        Args:
            body: The coverage response body.

        Returns:
            One entry per source and day with a successful, failed or missing
            partition, by source in response order then date, carrying the
            source id, the date, the counts and their total, and the day's
            failed run id or ``None``.
        """
        days = []
        for source in body["sources"]:
            start = dt.date.fromisoformat(source["start"])
            for i, successful in enumerate(source["successful"]):
                partitions = successful + source["failed"][i] + source["missing"][i]
                if not partitions:
                    continue
                days.append(
                    {
                        "source_id": source["component"]["id"],
                        "date": (start + dt.timedelta(days=i)).isoformat(),
                        "partitions": partitions,
                        "successful": successful,
                        "failed": source["failed"][i],
                        "failed_run_id": source["failed_run_ids"].get(str(i)),
                    }
                )
        return days

    def _counts(self, body: dict[str, Any]) -> list[tuple[str, int, int, int]]:
        """Reduce a response's days with partitions to their date and counts.

        Args:
            body: The coverage response body.

        Returns:
            One ``(date, partitions, successful, failed)`` tuple per day with
            partitions, by source then date.
        """
        return [(day["date"], day["partitions"], day["successful"], day["failed"]) for day in self._days(body)]

    def test_a_scheduled_source_runs_from_its_first_attempt_to_yesterday(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        asset = source.children[0]
        job = _job(store, member.org_id, "daily", targets=[source.id])
        self._partition_run(store, member, job, asset, "2026-08-10", "success")
        failed = self._partition_run(store, member, job, asset, "2026-08-11", "failed")

        body = self._coverage(client, "2026-08-01", "2026-08-13", Shop.key)

        assert body == {
            "since": "2026-08-01",
            "until": "2026-08-13",
            "sources": [
                {
                    "component": {
                        "id": str(source.id),
                        "kind": "source",
                        "key": Shop.key,
                        "source_key": None,
                        "parent_id": None,
                        "name": "shop",
                    },
                    "start": "2026-08-10",
                    "successful": [1, 0, 0],
                    "failed": [0, 1, 0],
                    "missing": [0, 0, 1],
                    "missed": [0, 0, 0],
                    "failed_run_ids": {"1": str(failed.id)},
                }
            ],
        }

    def test_an_ad_hoc_asset_run_heals_a_day_a_job_run_failed(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        asset = source.children[0]
        job = _job(store, member.org_id, "daily", targets=[source.id])
        self._partition_run(store, member, job, asset, "2026-08-12", "failed")
        self._partition_run(store, member, asset, asset, "2026-08-12", "success")

        body = self._coverage(client, "2026-08-12", "2026-08-12", Shop.key)

        assert body["sources"] == [
            {
                "component": {
                    "id": str(source.id),
                    "kind": "source",
                    "key": Shop.key,
                    "source_key": None,
                    "parent_id": None,
                    "name": "shop",
                },
                "start": "2026-08-12",
                "successful": [1],
                "failed": [0],
                "missing": [0],
                "missed": [0],
                "failed_run_ids": {},
            }
        ]

    def test_a_source_with_no_job_shows_its_attempted_days_and_the_holes_between_them(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        asset = source.children[0]
        self._partition_run(store, member, source, asset, "2026-08-05", "success")
        self._partition_run(store, member, source, asset, "2026-08-08", "failed")

        body = self._coverage(client, "2026-08-01", "2026-08-13", Shop.key)

        assert self._counts(body) == [
            ("2026-08-05", 1, 1, 0),
            ("2026-08-06", 1, 0, 0),
            ("2026-08-07", 1, 0, 0),
            ("2026-08-08", 1, 0, 1),
        ]

    def test_a_day_without_partitions_inside_a_source_span_is_a_zero(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Warehouse.key, name="warehouse")
        stock = next(child for child in source.children if child.key == "stock")
        shipments = next(child for child in source.children if child.key == "shipments")
        self._partition_run(store, member, source, stock, "2026-08-02", "success")
        failed = self._partition_run(store, member, source, shipments, "2026-08-05", "failed")

        [row] = self._coverage(client, "2026-08-01", "2026-08-13", Warehouse.key)["sources"]

        assert (row["component"]["key"], row["component"]["name"]) == (Warehouse.key, "warehouse")
        assert row["start"] == "2026-08-02"
        assert (row["successful"], row["failed"], row["missing"]) == ([1, 0, 0, 0], [0, 0, 0, 1], [0, 0, 0, 0])
        assert row["failed_run_ids"] == {"3": str(failed.id)}

    def test_attempts_before_the_window_still_open_the_span(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        asset = source.children[0]
        self._partition_run(store, member, source, asset, "2026-07-20", "success")
        self._partition_run(store, member, source, asset, "2026-08-03", "success")

        body = self._coverage(client, "2026-08-01", "2026-08-13", Shop.key)

        assert self._counts(body) == [("2026-08-01", 1, 0, 0), ("2026-08-02", 1, 0, 0), ("2026-08-03", 1, 1, 0)]

    def test_a_scheduled_asset_counts_every_day_from_its_sources_history_start(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(
            member.org_id, kind="source", key=Launch.key, name="launch", config={"start": "2026-08-08"}
        )
        _job(store, member.org_id, "daily", targets=[source.children[0].id])

        body = self._coverage(client, "2026-08-01", "2026-08-13", Launch.key)

        assert self._counts(body) == [(f"2026-08-{day:02d}", 1, 0, 0) for day in range(8, 13)]

    def test_an_unscheduled_asset_expects_nothing_past_its_last_evidence(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        shop = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        launch = store.components.create(
            member.org_id, kind="source", key=Launch.key, name="launch", config={"start": "2026-08-08"}
        )
        _job(store, member.org_id, "off", enabled=False, targets=[shop.id, launch.id])
        self._partition_run(store, member, shop, shop.children[0], "2026-08-05", "success")

        types = self._types(client, "2026-08-01", "2026-08-13")["types"]
        body = self._coverage(client, "2026-08-01", "2026-08-13", Shop.key)

        assert [kind["key"] for kind in types] == [Shop.key]
        assert self._coverage(client, "2026-08-01", "2026-08-13", Launch.key)["sources"] == []
        assert [
            (source["component"]["id"], source["component"]["name"], source["component"]["kind"])
            for source in body["sources"]
        ] == [(str(shop.id), "shop", "source")]
        assert self._counts(body) == [("2026-08-05", 1, 1, 0)]

    def test_a_disabled_asset_stops_at_its_last_evidence(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        asset = store.components.update(source.children[0].id, config={"enabled": False})
        _job(store, member.org_id, "daily", targets=[source.id])
        self._partition_run(store, member, source, asset, "2026-08-05", "success")

        body = self._coverage(client, "2026-08-01", "2026-08-13", Shop.key)

        assert self._counts(body) == [("2026-08-05", 1, 1, 0)]

    def test_an_asset_under_a_disabled_source_stops_at_its_last_evidence(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        store.components.update(source.id, config={"enabled": False})
        asset = source.children[0]
        _job(store, member.org_id, "daily", targets=[asset.id])
        self._partition_run(store, member, asset, asset, "2026-08-05", "success")

        body = self._coverage(client, "2026-08-01", "2026-08-13", Shop.key)

        assert self._counts(body) == [("2026-08-05", 1, 1, 0)]

    def test_a_standalone_asset_is_its_own_group(self, client: TestClient, store: Store, member: SimpleNamespace):
        asset = store.components.create(member.org_id, kind="asset", key=visits.key, name="visits")
        self._partition_run(store, member, asset, asset, "2026-08-12", "success")

        body = self._coverage(client, "2026-08-01", "2026-08-13", visits.key)

        assert [
            (source["component"]["id"], source["component"]["name"], source["component"]["kind"])
            for source in body["sources"]
        ] == [(str(asset.id), "visits", "asset")]
        assert [(day["source_id"], day["date"]) for day in self._days(body)] == [(str(asset.id), "2026-08-12")]

    def test_a_nameless_source_reads_its_key_and_no_name(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Shop.key)
        with Session(store.engine) as session:
            row = session.get(Component, source.id)
            assert row is not None
            row.name = None
            session.commit()
        self._partition_run(store, member, source, source.children[0], "2026-08-12", "success")

        [row] = self._coverage(client, "2026-08-01", "2026-08-13", Shop.key)["sources"]

        assert row["component"]["name"] is None
        assert row["component"]["key"] == Shop.key

    def test_a_day_sums_each_asset_of_a_source(self, client: TestClient, store: Store, member: SimpleNamespace):
        source = store.components.create(member.org_id, kind="source", key=Warehouse.key, name="warehouse")
        stock = next(child for child in source.children if child.key == "stock")
        shipments = next(child for child in source.children if child.key == "shipments")
        run = _run(
            store,
            member.org_id,
            source,
            status="failed",
            started=NOW - dt.timedelta(days=1),
            completed=NOW - dt.timedelta(days=1),
            partition_key="2026-08-12",
        )
        _execution(store, run, stock, "success")
        _execution(store, run, shipments, "failed")

        body = self._coverage(client, "2026-08-12", "2026-08-12", Warehouse.key)

        [day] = self._days(body)
        assert (day["partitions"], day["successful"], day["failed"]) == (2, 1, 1)
        assert day["failed_run_id"] == str(run.id)

    def test_sources_list_by_name_each_with_its_days(self, client: TestClient, store: Store, member: SimpleNamespace):
        later = store.components.create(member.org_id, kind="source", key=Shop.key, name="zeta")
        earlier = store.components.create(
            member.org_id, kind="source", key=Shop.key, name="alpha", config={"dataset": "eu"}
        )
        for source in (later, earlier):
            self._partition_run(store, member, source, source.children[0], "2026-08-11", "success")
            self._partition_run(store, member, source, source.children[0], "2026-08-12", "success")

        body = self._coverage(client, "2026-08-01", "2026-08-13", Shop.key)

        assert [source["component"]["name"] for source in body["sources"]] == ["alpha", "zeta"]
        assert [(day["source_id"], day["date"]) for day in self._days(body)] == [
            (str(earlier.id), "2026-08-11"),
            (str(earlier.id), "2026-08-12"),
            (str(later.id), "2026-08-11"),
            (str(later.id), "2026-08-12"),
        ]

    def test_an_attempt_still_in_flight_is_missing_not_failed(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        asset = source.children[0]
        job = _job(store, member.org_id, "daily", targets=[source.id])
        self._partition_run(store, member, job, asset, "2026-08-11", "running")
        self._partition_run(store, member, job, asset, "2026-08-12", "canceled")

        body = self._coverage(client, "2026-08-11", "2026-08-12", Shop.key)

        assert self._counts(body) == [("2026-08-11", 1, 0, 0), ("2026-08-12", 1, 0, 0)]

    def test_hourly_and_monthly_keys_roll_onto_days(self, client: TestClient, store: Store, member: SimpleNamespace):
        clicks = store.components.create(member.org_id, kind="source", key=Clicks.key, name="clicks")
        ledger = store.components.create(member.org_id, kind="source", key=Ledger.key, name="ledger")
        self._partition_run(store, member, clicks, clicks.children[0], "2026-08-12T00", "success")
        self._partition_run(store, member, clicks, clicks.children[0], "2026-08-12T01", "failed")
        self._partition_run(store, member, ledger, ledger.children[0], "2026-07", "success")

        bodies = [self._coverage(client, "2026-07-30", "2026-08-13", key) for key in (Clicks.key, Ledger.key)]
        days = {(day["source_id"], day["date"]): day for body in bodies for day in self._days(body)}

        hour_day = days[(str(clicks.id), "2026-08-12")]
        assert (hour_day["partitions"], hour_day["successful"], hour_day["failed"]) == (24, 1, 1)
        assert days[(str(ledger.id), "2026-07-30")]["successful"] == 1
        assert days[(str(ledger.id), "2026-07-31")]["successful"] == 1
        assert (str(ledger.id), "2026-08-01") not in days

    def test_an_hourly_asset_counts_only_the_hours_elapsed_today(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Clicks.key, name="clicks")
        asset = source.children[0]
        self._partition_run(store, member, source, asset, "2026-08-13T00", "success")
        self._partition_run(store, member, source, asset, "2026-08-13T01", "success")
        self._partition_run(store, member, source, asset, "2026-08-13T08", "failed")

        body = self._coverage(client, "2026-08-13", "2026-08-13", Clicks.key)

        assert self._counts(body) == [("2026-08-13", 9, 2, 1)]

    def test_a_scheduled_hourly_asset_counts_today_before_any_attempt_today(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Clicks.key, name="clicks")
        _job(store, member.org_id, "hourly", targets=[source.id], cron="0 * * * *")
        self._partition_run(store, member, source, source.children[0], "2026-08-12T23", "success")

        body = self._coverage(client, "2026-08-12", "2026-08-13", Clicks.key)

        assert self._counts(body) == [("2026-08-12", 24, 1, 0), ("2026-08-13", 9, 0, 0)]

    def test_a_partition_spanning_past_today_stops_at_today(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Ledger.key, name="ledger")
        _job(store, member.org_id, "monthly", targets=[source.id])
        self._partition_run(store, member, source, source.children[0], "2026-08", "success")

        body = self._coverage(client, "2026-08-01", "2026-08-31", Ledger.key)

        assert [day["date"] for day in self._days(body)] == [f"2026-08-{day:02d}" for day in range(1, 14)]

    def test_a_yearly_key_is_successful_over_its_days_and_the_open_year_does_not_count(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Annual.key, name="annual")
        _job(store, member.org_id, "yearly", targets=[source.id])
        self._partition_run(store, member, source, source.children[0], "2025", "success")

        body = self._coverage(client, "2025-12-30", "2026-01-02", Annual.key)

        assert [(day["date"], day["successful"]) for day in self._days(body)] == [("2025-12-30", 1), ("2025-12-31", 1)]

    def test_the_failed_run_kept_for_a_day_does_not_depend_on_row_order(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        source = store.components.create(member.org_id, kind="source", key=Clicks.key, name="clicks")
        asset = source.children[0]
        runs = [
            self._partition_run(store, member, source, asset, f"2026-08-12T{hour:02d}", "failed") for hour in range(4)
        ]

        body = self._coverage(client, "2026-08-12", "2026-08-12", Clicks.key)

        assert self._days(body)[0]["failed_run_id"] == str(max(run.id for run in runs))

    def test_a_drifted_asset_is_left_out(self, client: TestClient, store: Store, member: SimpleNamespace):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        with Session(store.engine) as session:
            drifted = Component(org_id=member.org_id, kind="asset", key="gone", parent_id=source.id)
            session.add(drifted)
            session.commit()
            session.refresh(drifted)
        self._partition_run(store, member, source, drifted, "2026-08-12", "success")

        assert self._types(client, "2026-08-01", "2026-08-13")["types"] == []
        assert self._coverage(client, "2026-08-01", "2026-08-13", Shop.key)["sources"] == []

    def test_another_organisations_data_never_appears(self, client: TestClient, store: Store, member: SimpleNamespace):
        mine = store.components.create(member.org_id, kind="asset", key=visits.key, name="visits")
        other = store.organisations.create(name="Other", creator_id=member.id).id
        source = store.components.create(other, kind="source", key=Launch.key, name="launch")
        theirs = store.components.create(other, kind="asset", key=visits.key, name="visits")
        _job(store, other, "daily", targets=[source.id, theirs.id])
        for asset in (theirs, mine):
            run = _run(
                store,
                other,
                asset,
                status="failed",
                started=NOW - dt.timedelta(days=1),
                completed=NOW - dt.timedelta(days=1),
                partition_key="2026-08-12",
            )
            # Even an execution of this organisation's asset counts only for the organisation that ran it.
            _execution(store, run, asset, "failed")

        assert self._types(client, "2026-08-01", "2026-08-13")["types"] == []
        assert self._coverage(client, "2026-08-01", "2026-08-13", visits.key)["sources"] == []

    def test_a_type_sums_its_sources_days_however_their_starts_differ(
        self, client: TestClient, store: Store, member: SimpleNamespace
    ):
        alpha = store.components.create(member.org_id, kind="source", key=Shop.key, name="alpha")
        zeta = store.components.create(member.org_id, kind="source", key=Shop.key, name="zeta", config={"x": 1})
        warehouse = store.components.create(member.org_id, kind="source", key=Warehouse.key, name="warehouse")
        stock = next(child for child in warehouse.children if child.key == "stock")
        self._partition_run(store, member, alpha, alpha.children[0], "2026-08-05", "success")
        self._partition_run(store, member, alpha, alpha.children[0], "2026-08-08", "success")
        self._partition_run(store, member, zeta, zeta.children[0], "2026-08-10", "success")
        self._partition_run(store, member, zeta, zeta.children[0], "2026-08-11", "success")
        self._partition_run(store, member, warehouse, stock, "2026-08-12", "failed")

        body = self._types(client, "2026-08-01", "2026-08-13")

        assert body == {
            "since": "2026-08-01",
            "until": "2026-08-13",
            "types": [
                {
                    "key": Shop.key,
                    "start": "2026-08-05",
                    "successful": [1, 0, 0, 1, 0, 1, 1],
                    "failed": [0, 0, 0, 0, 0, 0, 0],
                    "missing": [0, 1, 1, 0, 0, 0, 0],
                    "missed": [0, 0, 0, 0, 0, 0, 0],
                    "sources": 2,
                    "troubled": 1,
                },
                {
                    "key": Warehouse.key,
                    "start": "2026-08-12",
                    "successful": [0],
                    "failed": [1],
                    "missing": [0],
                    "missed": [0],
                    "sources": 1,
                    "troubled": 1,
                },
            ],
        }
        for kind in body["types"]:
            sources = self._coverage(client, "2026-08-01", "2026-08-13", kind["key"])["sources"]
            summed = self._summed(sources)
            assert summed == {state: kind[state] for state in summed}
            assert kind["sources"] == len(sources)

    def test_the_sources_of_one_type_are_read_alone(self, client: TestClient, store: Store, member: SimpleNamespace):
        shop = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        launch = store.components.create(member.org_id, kind="source", key=Launch.key, name="launch")
        visit = store.components.create(member.org_id, kind="asset", key=visits.key, name="visits")
        for source, asset in ((shop, shop.children[0]), (launch, launch.children[0]), (visit, visit)):
            self._partition_run(store, member, source, asset, "2026-08-12", "success")

        body = self._coverage(client, "2026-08-01", "2026-08-13", Launch.key)

        assert body == {
            "since": "2026-08-01",
            "until": "2026-08-13",
            "sources": [
                {
                    "component": {
                        "id": str(launch.id),
                        "kind": "source",
                        "key": Launch.key,
                        "source_key": None,
                        "parent_id": None,
                        "name": "launch",
                    },
                    "start": "2026-08-12",
                    "successful": [1],
                    "failed": [0],
                    "missing": [0],
                    "missed": [0],
                    "failed_run_ids": {},
                }
            ],
        }

    def test_an_unknown_type_has_no_sources(self, client: TestClient, store: Store, member: SimpleNamespace):
        source = store.components.create(member.org_id, kind="source", key=Shop.key, name="shop")
        self._partition_run(store, member, source, source.children[0], "2026-08-12", "success")

        response = client.get("/overview/coverage/nothing", params={"since": "2026-08-01", "until": "2026-08-13"})

        assert response.status_code == 200
        assert response.json()["sources"] == []

    def test_a_twelve_month_window_as_the_client_sends_it_is_accepted(self, client: TestClient):
        response = client.get("/overview/coverage", params={"since": "2025-09-01", "until": "2026-09-30"})

        assert response.status_code == 200

    def test_the_window_bound_is_inclusive(self, client: TestClient):
        since = dt.date(2025, 9, 1)
        span = overview_module.MAX_COVERAGE_SPAN_DAYS

        at_bound = client.get(
            "/overview/coverage",
            params={"since": since.isoformat(), "until": (since + dt.timedelta(days=span - 1)).isoformat()},
        )
        over_bound = client.get(
            "/overview/coverage",
            params={"since": since.isoformat(), "until": (since + dt.timedelta(days=span)).isoformat()},
        )

        assert at_bound.status_code == 200
        assert over_bound.status_code == 422

    def test_an_empty_window_is_rejected(self, client: TestClient):
        params = {"since": "2026-08-13", "until": "2026-08-12"}

        assert client.get("/overview/coverage", params=params).status_code == 422
        assert client.get(f"/overview/coverage/{Shop.key}", params=params).status_code == 422
