"""Tests for ``interloper_db.store.executions``.

SQLite stands in for Postgres: the read model's table definition doubles as the
view's schema, so creating it as a table exercises the exact mapping the view
serves in production.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import interloper as il
import pytest
from sqlalchemy import event
from sqlalchemy.pool import StaticPool
from sqlmodel import Session

from interloper_db import engine as engine_module
from interloper_db.models import Component, Execution, Run, table_of
from interloper_db.store import ExecutionQuery, Store

_ORG_ID = uuid4()


@pytest.fixture
def store() -> Iterator[Store]:
    """A store over a fresh in-memory SQLite database carrying the components, the runs and their executions.

    Yields:
        The store bound to that database, disposed once the test finishes.
    """
    engine = engine_module.init_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    # The rows these tests seed name runs the database does not hold, so references go unchecked.
    @event.listens_for(engine, "connect")
    def _unchecked_references(dbapi_connection: Any, _record: Any) -> None:
        dbapi_connection.execute("PRAGMA foreign_keys=OFF")

    for model in (Component, Run, Execution):
        table_of(model).create(engine)
    try:
        yield Store(catalog=il.Catalog(components={}), engine=engine)
    finally:
        engine.dispose()
        engine_module._engine = None


def _seed(executions: list[Execution]) -> None:
    with Session(engine_module.get_engine()) as session:
        session.add_all(executions)
        session.commit()


def _components(*component_ids: UUID, org_id: UUID = _ORG_ID, kind: str = "asset") -> None:
    """Persist the component rows a latest read starts from.

    Args:
        *component_ids: The components' ids.
        org_id: The organisation owning them.
        kind: Their kind.
    """
    with Session(engine_module.get_engine()) as session:
        session.add_all(
            Component(id=component_id, org_id=org_id, kind=kind, key=f"{kind}_{index}")
            for index, component_id in enumerate(component_ids)
        )
        session.commit()


class TestList:
    """One run's executions, every run's, or each component's newest."""

    def test_maps_the_rows(self, store: Store) -> None:
        run_id, asset_id = uuid4(), uuid4()
        _seed(
            [
                Execution(
                    run_id=run_id,
                    component_id=asset_id,
                    org_id=_ORG_ID,
                    component_key="a",
                    status="success",
                    completed_at=datetime(2026, 1, 1, tzinfo=UTC),
                )
            ]
        )

        rows = store.executions.list(_ORG_ID, ExecutionQuery(limit=None), run_id=run_id).items

        assert [(row.component_key, row.status) for row in rows] == [("a", "success")]
        assert store.executions.list(_ORG_ID, ExecutionQuery(limit=None), run_id=uuid4()).items == []

    def test_is_scoped_to_the_organisation(self, store: Store) -> None:
        run_id = uuid4()
        _seed([Execution(run_id=run_id, component_id=uuid4(), org_id=uuid4(), component_key="a", status="success")])

        page = store.executions.list(_ORG_ID, ExecutionQuery(limit=None), run_id=run_id)

        assert page.items == []
        assert page.total == 0

    def test_without_a_run_lists_every_run_oldest_first(self, store: Store) -> None:
        t0 = datetime(2026, 1, 1, tzinfo=UTC)
        older, newer = uuid4(), uuid4()
        _seed(
            [
                Execution(
                    run_id=newer,
                    component_id=uuid4(),
                    org_id=_ORG_ID,
                    status="success",
                    created_at=t0 + timedelta(hours=1),
                ),
                Execution(run_id=older, component_id=uuid4(), org_id=_ORG_ID, status="failed", created_at=t0),
            ]
        )

        page = store.executions.list(_ORG_ID, ExecutionQuery(limit=1))

        assert [row.run_id for row in page.items] == [older]
        assert page.total == 2

    def test_a_components_executions_newest_first(self, store: Store) -> None:
        t0 = datetime(2026, 1, 1, tzinfo=UTC)
        asset, other = uuid4(), uuid4()
        runs = [uuid4() for _ in range(3)]
        _seed(
            [
                *(
                    Execution(
                        run_id=run,
                        component_id=asset,
                        org_id=_ORG_ID,
                        status="success",
                        created_at=t0 + timedelta(hours=hour),
                    )
                    for hour, run in enumerate(runs)
                ),
                Execution(run_id=runs[2], component_id=other, org_id=_ORG_ID, status="running", created_at=t0),
            ]
        )

        page = store.executions.list(_ORG_ID, ExecutionQuery(component_id=asset, sort="-created_at", limit=2))

        assert [row.run_id for row in page.items] == [runs[2], runs[1]]
        assert page.total == 3

    def test_latest_keeps_the_newest_per_asset(self, store: Store) -> None:
        """One row per asset of the org: its most recent execution, older runs and other orgs dropped."""
        other_org = uuid4()
        asset_a, asset_b, foreign = uuid4(), uuid4(), uuid4()
        old_run, new_run = uuid4(), uuid4()
        t0 = datetime(2026, 1, 1, tzinfo=UTC)
        rows = [
            (old_run, asset_a, _ORG_ID, "a", "failed", t0),
            (new_run, asset_a, _ORG_ID, "a", "success", t0 + timedelta(hours=1)),
            (old_run, asset_b, _ORG_ID, "b", "running", t0),
            (old_run, foreign, other_org, "x", "success", t0),
        ]
        _seed(
            [
                Execution(run_id=run, component_id=asset, org_id=owner, component_key=key, status=status, created_at=at)
                for run, asset, owner, key, status, at in rows
            ]
        )

        _components(asset_a, asset_b)
        _components(foreign, org_id=other_org)

        page = store.executions.list(_ORG_ID, ExecutionQuery(latest=True, limit=None))

        assert {(row.component_id, row.run_id, row.status) for row in page.items} == {
            (asset_a, new_run, "success"),
            (asset_b, old_run, "running"),
        }
        assert page.total == 2
        assert store.executions.list(uuid4(), ExecutionQuery(latest=True, limit=None)).items == []

    def test_latest_is_one_row_per_component_under_a_window(self, store: Store) -> None:
        t0 = datetime(2026, 1, 1, tzinfo=UTC)
        components = [uuid4() for _ in range(3)]
        _seed(
            [
                Execution(
                    run_id=uuid4(),
                    component_id=component,
                    org_id=_ORG_ID,
                    status="success",
                    created_at=t0 + timedelta(hours=hour),
                )
                for component in components
                for hour in range(2)
            ]
        )

        _components(*components)

        first = store.executions.list(_ORG_ID, ExecutionQuery(latest=True, limit=2))
        rest = store.executions.list(_ORG_ID, ExecutionQuery(latest=True, limit=2, offset=2))

        listed = [row.component_id for row in first.items + rest.items]
        assert sorted(listed) == sorted(components)
        assert first.total == rest.total == 3
        # SQLite round-trips the column naive.
        newest = {row.created_at.replace(tzinfo=UTC) for row in first.items + rest.items if row.created_at}
        assert newest == {t0 + timedelta(hours=1)}

    def test_latest_leaves_out_a_deleted_component(self, store: Store) -> None:
        kept, deleted = uuid4(), uuid4()
        _seed(
            [
                Execution(run_id=uuid4(), component_id=asset, org_id=_ORG_ID, status="success")
                for asset in (kept, deleted)
            ]
        )
        _components(kept)

        page = store.executions.list(_ORG_ID, ExecutionQuery(latest=True, limit=None))

        assert [row.component_id for row in page.items] == [kept]
        assert len(store.executions.list(_ORG_ID, ExecutionQuery(limit=None)).items) == 2

    def test_latest_reads_every_kind_a_run_executes(self, store: Store) -> None:
        asset, connection = uuid4(), uuid4()
        _seed(
            [
                Execution(run_id=uuid4(), component_id=component, org_id=_ORG_ID, status="success")
                for component in (asset, connection)
            ]
        )
        _components(asset)
        _components(connection, kind="connection")

        page = store.executions.list(_ORG_ID, ExecutionQuery(latest=True, limit=None))

        assert {row.component_id for row in page.items} == {asset, connection}

    def test_latest_within_a_run_is_the_runs_executions(self, store: Store) -> None:
        run_id, other_run, asset = uuid4(), uuid4(), uuid4()
        t0 = datetime(2026, 1, 1, tzinfo=UTC)
        _seed(
            [
                Execution(run_id=run_id, component_id=asset, org_id=_ORG_ID, status="failed", created_at=t0),
                Execution(
                    run_id=other_run,
                    component_id=asset,
                    org_id=_ORG_ID,
                    status="success",
                    created_at=t0 + timedelta(hours=1),
                ),
            ]
        )
        _components(asset)

        page = store.executions.list(_ORG_ID, ExecutionQuery(latest=True, limit=None), run_id=run_id)

        assert [(row.run_id, row.status) for row in page.items] == [(run_id, "failed")]


class TestLatestFailed:
    """The components whose newest execution failed, read without their rows."""

    def test_the_newest_execution_alone_decides(self, store: Store) -> None:
        recovered, broke, never_ran, renewal = uuid4(), uuid4(), uuid4(), uuid4()
        t0 = datetime(2026, 1, 1, tzinfo=UTC)
        rows = [
            (recovered, "failed", t0),
            (recovered, "success", t0 + timedelta(hours=1)),
            (broke, "success", t0),
            (broke, "failed", t0 + timedelta(hours=1)),
            (renewal, "failed", t0),
        ]
        _seed(
            [
                Execution(run_id=uuid4(), component_id=component, org_id=_ORG_ID, status=status, created_at=at)
                for component, status, at in rows
            ]
        )
        _components(recovered, broke, never_ran)
        _components(renewal, kind="connection")

        assert store.executions.latest_failed(_ORG_ID) == {str(broke), str(renewal)}

    def test_other_organisations_and_deleted_components_stay_out(self, store: Store) -> None:
        other_org = uuid4()
        foreign, deleted = uuid4(), uuid4()
        _seed(
            [
                Execution(run_id=uuid4(), component_id=foreign, org_id=other_org, status="failed"),
                Execution(run_id=uuid4(), component_id=deleted, org_id=_ORG_ID, status="failed"),
            ]
        )
        _components(foreign, org_id=other_org)

        assert store.executions.latest_failed(_ORG_ID) == set()
        assert store.executions.latest_failed(other_org) == {str(foreign)}


class TestCounts:
    def test_groups_each_run_by_status(self, store: Store) -> None:
        """One count per run and status, for the requested runs only; a run with nothing yet is absent."""
        first, second, unrequested, idle = uuid4(), uuid4(), uuid4(), uuid4()
        rows = [
            (first, "a", "success"),
            (first, "b", "success"),
            (first, "c", "failed"),
            (second, "a", "running"),
            (unrequested, "a", "success"),
        ]
        _seed(
            [
                Execution(run_id=run, component_id=uuid4(), org_id=_ORG_ID, component_key=key, status=status)
                for run, key, status in rows
            ]
        )

        counts = store.executions.counts([first, second, idle])

        assert counts == {first: {"success": 2, "failed": 1}, second: {"running": 1}}
        assert store.executions.counts([]) == {}


def _attempt(retry_of: UUID | None, statuses: dict[UUID, str], *, attempt: int = 1) -> UUID:
    """Persist one attempt of a run stack and its operations' verdicts.

    Args:
        retry_of: The attempt it retries, ``None`` for the first.
        statuses: Each operation's verdict in this attempt.
        attempt: The attempt's number in its stack.

    Returns:
        The attempt's run id.
    """
    run_id = uuid4()
    with Session(engine_module.get_engine()) as session:
        session.add(Run(id=run_id, org_id=_ORG_ID, retry_of=retry_of, root_run_id=uuid4(), attempt=attempt))
        session.commit()
    _seed(
        [
            Execution(run_id=run_id, component_id=component_id, org_id=_ORG_ID, status=status, attempts=1)
            for component_id, status in statuses.items()
        ]
    )
    return run_id


class TestPriorSuccesses:
    """What a failed-scope retry may skip: the operations that already succeeded in its stack."""

    def test_a_success_is_skipped_and_a_failure_reruns(self, store: Store) -> None:
        succeeded, failed = uuid4(), uuid4()
        first = _attempt(None, {succeeded: "success", failed: "failed"})
        retry = Run(id=uuid4(), org_id=_ORG_ID, retry_of=first, retry_scope="failed")

        assert store.executions.prior_successes(retry) == {succeeded}

    def test_statuses_match_by_component_id_not_key(self, store: Store) -> None:
        # A run can span many assets sharing one key (an ads_stats per account).
        a, b, c = uuid4(), uuid4(), uuid4()
        first = _attempt(None, {a: "success", b: "failed", c: "canceled"})
        retry = Run(id=uuid4(), org_id=_ORG_ID, retry_of=first, retry_scope="failed")

        assert store.executions.prior_successes(retry) == {a}

    def test_a_success_carries_forward_across_the_stack(self, store: Store) -> None:
        # The second attempt re-ran only b, so it holds no row for a.
        a, b = uuid4(), uuid4()
        first = _attempt(None, {a: "success", b: "failed"})
        second = _attempt(first, {b: "failed"}, attempt=2)
        retry = Run(id=uuid4(), org_id=_ORG_ID, retry_of=second, retry_scope="failed")

        assert store.executions.prior_successes(retry) == {a}

    def test_the_closest_attempt_wins(self, store: Store) -> None:
        a = uuid4()
        first = _attempt(None, {a: "failed"})
        second = _attempt(first, {a: "success"}, attempt=2)
        retry = Run(id=uuid4(), org_id=_ORG_ID, retry_of=second, retry_scope="failed")

        assert store.executions.prior_successes(retry) == {a}

    def test_a_first_attempt_skips_nothing(self, store: Store) -> None:
        assert store.executions.prior_successes(Run(id=uuid4(), org_id=_ORG_ID)) == set()
