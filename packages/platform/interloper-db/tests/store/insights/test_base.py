"""Tests for ``interloper_db.store.insights.base``: the facet's queries over runs, events and executions.

SQLite stands in for Postgres; the executions read model's table definition
doubles as the view's schema.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Iterator
from functools import partial
from itertools import groupby
from typing import Any
from uuid import UUID, uuid4

import interloper as il
import pytest
from cryptography.fernet import InvalidToken
from interloper.errors import ConfigError
from sqlalchemy import event
from sqlalchemy.pool import StaticPool
from sqlmodel import Session, col

from interloper_db import NotFoundError
from interloper_db import engine as engine_module
from interloper_db.models import (
    Backfill,
    Component,
    ComponentRelation,
    Event,
    Execution,
    Identity,
    Invitation,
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
from interloper_db.store import ComponentRef, PageQuery, Store
from interloper_db.store.components import ComponentStatus
from interloper_db.store.insights import ActivityEntry
from interloper_db.store.insights import base as insights_base
from interloper_db.store.runs import partition_keys_overlapping

_ORG = uuid4()
_T0 = dt.datetime(2026, 6, 4, 12, tzinfo=dt.UTC)


class DemoSource(il.Source):
    """A daily source of two assets, ``b`` reading ``a``."""

    @il.asset(partitioning=il.TimePartitionConfig(column="date"))
    def a(self) -> list[dict[str, Any]]:
        return []

    @il.asset(partitioning=il.TimePartitionConfig(column="date"))
    def b(self, a: il.Upstream) -> list[dict[str, Any]]:
        return []


@il.source(key="snapshot_source")
class SnapshotSource(il.Source):
    """A source whose one asset observes the vendor's current state."""

    @il.asset(partitioning=il.SnapshotPartitionConfig(column="date"), tags=["Entity"])
    def campaigns(self) -> list[dict[str, Any]]:
        return []


class TokenConnection(il.Connection):
    """A connection holding one secret."""

    api_key: str = il.SecretField()


@pytest.fixture
def store() -> Iterator[Store]:
    """A store over a fresh in-memory database with every table the facet reads.

    Yields:
        The store, its database disposed once the test finishes.
    """
    engine = engine_module.init_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)

    # The runs these tests seed name components the database does not hold, so references go unchecked.
    @event.listens_for(engine, "connect")
    def _unchecked_references(dbapi_connection: Any, _record: Any) -> None:
        dbapi_connection.execute("PRAGMA foreign_keys=OFF")

    tenant = (Organisation, Profile, Identity, UserOrganisation, Invitation, Token)
    for model in (*tenant, Component, ComponentRelation, Backfill, Run, Event, Execution, Partition, Quota, Usage):
        table_of(model).create(engine)
    try:
        yield Store(catalog=il.Catalog.from_assets([DemoSource, SnapshotSource, TokenConnection]))
    finally:
        engine.dispose()
        engine_module._engine = None


def _add(*rows: Any) -> None:
    with Session(engine_module.get_engine()) as session:
        session.add_all(rows)
        session.commit()


def _component(kind: str) -> UUID:
    component_id = uuid4()
    _add(Component(id=component_id, org_id=_ORG, kind=kind, key=kind, name=kind))
    return component_id


def _run(
    target: UUID | None = None,
    *,
    status: str = "failed",
    created: dt.datetime = _T0,
    partition_key: str | None = None,
    org_id: UUID = _ORG,
    root: UUID | None = None,
    attempt: int = 1,
    backfill_id: UUID | None = None,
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
        backfill_id=backfill_id,
    )
    if root is not None:
        run.root_run_id = root
    _add(run)
    return run_id


def _error(run_id: UUID, event_type: str, error: str | None, *, second: int = 0, org_id: UUID = _ORG) -> Event:
    return Event(
        org_id=org_id,
        run_id=run_id,
        event_type=event_type,
        component_key="orders",
        error=error,
        timestamp=_T0 + dt.timedelta(seconds=second),
    )


def _execution(run_id: UUID, asset_id: UUID, status: str, partition_key: str | None = None) -> None:
    """Record an asset's execution in a run and fold it into its partition, as the database's triggers do.

    Args:
        run_id: The run.
        asset_id: The executed asset.
        status: The execution's status.
        partition_key: The key its operation's events named, as a snapshot's observed period;
            ``None`` stamps the run's.
    """
    with Session(engine_module.get_engine()) as session:
        run = session.get(Run, run_id)
        assert run is not None
        key = partition_key or run.partition_key
        session.add(
            Execution(
                run_id=run_id,
                component_id=asset_id,
                org_id=run.org_id,
                component_key="orders",
                partition_key=key,
                status=status,
            )
        )
        if key is not None:
            partition = session.get(Partition, (run.org_id, asset_id, key)) or Partition(
                org_id=run.org_id, component_id=asset_id, partition_key=key
            )
            partition.succeeded = partition.succeeded or status == "success"
            if status == "failed":
                partition.failed_run_id = max(partition.failed_run_id or run_id, run_id)
            session.add(partition)
        session.commit()


class TestErrorGroups:
    """Failed attempts collapse per job, run, asset, type and text in the database, then merge by cause."""

    def test_identical_texts_collapse_per_run(self, store: Store) -> None:
        job = _component("job")
        run = _run(job)
        _add(*[_error(run, "operation_retried", "HTTPStatusError: 429", second=s) for s in range(3)])
        _add(_error(run, "operation_failed", "HTTPStatusError: 429", second=9), _error(run, "asset_data_failed", "x"))

        rows = store.insights._error_rows(_ORG, since=None, until=None, job_id=None, backfill_id=None, run_id=None)

        assert [(row.event_type, row.count, row.job_id) for row in rows] == [
            ("operation_retried", 3, job),
            ("operation_failed", 1, job),
        ]
        assert rows[0].first_seen < rows[0].last_seen

    def test_the_window_and_scope_filters_narrow_the_scan(self, store: Store) -> None:
        job, other_job, backfill = uuid4(), uuid4(), uuid4()
        mine, theirs = _run(job), _run(other_job, backfill_id=backfill)
        _add(_error(mine, "operation_failed", "early"), _error(mine, "operation_failed", "late", second=60))
        _add(_error(theirs, "operation_failed", "other job", second=60))
        _add(_error(_run(org_id=uuid4()), "operation_failed", "other org", org_id=uuid4(), second=60))
        middle = _T0 + dt.timedelta(seconds=30)

        def samples(**scope: Any) -> set[str]:
            groups = store.insights.error_groups(_ORG, group_by=("job", "asset"), **scope).groups
            return {group.sample for group in groups}

        assert samples(since=middle) == {"late", "other job"}
        assert samples(until=middle) == {"early"}
        assert samples(job_id=job) == {"late"}
        assert samples(run_id=theirs) == samples(backfill_id=backfill) == {"other job"}

    def test_the_cap_reports_that_it_cut_rows_off(self, store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(insights_base, "MAX_ERROR_ROWS", 2)
        run = _run()
        _add(*[_error(run, "operation_failed", f"error {i}", second=i) for i in range(3)])

        groups = store.insights.error_groups(_ORG)

        assert (groups.rows, groups.truncated) == (2, True)

    def test_an_unknown_grouping_key_is_rejected(self, store: Store) -> None:
        with pytest.raises(ConfigError, match="Unknown group_by"):
            store.insights.error_groups(_ORG, group_by=("job", "colour"))


def _statements(store: Store, read: Callable[[], object]) -> int:
    """Count the statements one read sends.

    Args:
        store: The store the read goes through.
        read: The read, called once.

    Returns:
        How many statements reached the database.
    """
    sent: list[str] = []

    def record(_connection: Any, _cursor: Any, statement: str, *_: Any) -> None:
        sent.append(statement)

    event.listen(store.engine, "before_cursor_execute", record)
    try:
        read()
    finally:
        event.remove(store.engine, "before_cursor_execute", record)
    return len(sent)


def _window(first: dt.date, last: dt.date) -> list[Any]:
    return [partition_keys_overlapping(col(Partition.partition_key), first, last)]


class TestPartitionResults:
    """Per asset and time partition, from runs of any target."""

    def test_reads_the_keys_of_every_granularity_overlapping_the_window(self, store: Store) -> None:
        job, asset = uuid4(), _component("asset")
        inside = ["2026-07-02", "2026-07-01T13", "2026-07", "2026"]
        for key in [*inside, "2026-06-30", "2026-06", "2025", "2026-08-01T00", "eu"]:
            _execution(_run(job, partition_key=key), asset, "success")

        rows = list(
            store.insights._partition_results(_ORG, [str(asset)], _window(dt.date(2026, 7, 1), dt.date(2026, 7, 31)))
        )

        assert sorted(row.partition_key for row in rows) == sorted(inside)
        assert all(row.asset_id == str(asset) and row.succeeded for row in rows)

    def test_results_name_each_asset_by_its_ref_id(self, store: Store) -> None:
        asset = _component("asset")
        _execution(_run(uuid4(), partition_key="2026-07-01"), asset, "success")

        rows = store.insights._partition_results(_ORG, [str(asset)], _window(dt.date(2026, 7, 1), dt.date(2026, 7, 1)))

        assert {row.asset_id for row in rows} == {str(asset)}

    def test_an_assets_rows_come_back_together(self, store: Store) -> None:
        job, first, second = uuid4(), _component("asset"), _component("asset")
        for day in ("2026-07-01", "2026-07-02", "2026-07-03"):
            run = _run(job, partition_key=day)
            _execution(run, first, "success")
            _execution(run, second, "success")

        rows = store.insights._partition_results(
            _ORG, [str(second), str(first)], _window(dt.date(2026, 7, 1), dt.date(2026, 7, 3))
        )

        assert [asset_id for asset_id, _ in groupby(row.asset_id for row in rows)] == sorted([str(first), str(second)])

    def test_runs_of_every_target_fold_into_one_result_per_asset_and_partition(self, store: Store) -> None:
        asset = _component("asset")
        by_job = _run(uuid4(), partition_key="2026-07-01")
        by_a_deleted_target = _run(None, partition_key="2026-07-01")
        _execution(by_job, asset, "failed")
        _execution(_run(asset, partition_key="2026-07-01"), asset, "success")
        _execution(by_a_deleted_target, asset, "failed")

        [row] = store.insights._partition_results(_ORG, [str(asset)], _window(dt.date(2026, 7, 1), dt.date(2026, 7, 1)))

        assert (row.asset_id, row.partition_key, row.succeeded, row.failed) == (str(asset), "2026-07-01", True, True)
        assert row.failed_run_id == max(by_job, by_a_deleted_target)

    def test_only_a_failed_execution_marks_the_result_failed(self, store: Store) -> None:
        job, asset = uuid4(), _component("asset")
        for key, status in (("2026-07-01", "failed"), ("2026-07-02", "running"), ("2026-07-03", "canceled")):
            _execution(_run(job, partition_key=key), asset, status)

        rows = store.insights._partition_results(_ORG, [str(asset)], _window(dt.date(2026, 7, 1), dt.date(2026, 7, 3)))

        assert {row.partition_key: (row.succeeded, row.failed) for row in rows} == {
            "2026-07-01": (False, True),
            "2026-07-02": (False, False),
            "2026-07-03": (False, False),
        }

    def test_unpartitioned_runs_other_assets_and_other_orgs_stay_out(self, store: Store) -> None:
        asset, other, elsewhere = _component("asset"), _component("asset"), uuid4()
        _execution(_run(uuid4()), asset, "success")
        _execution(_run(uuid4(), partition_key="2026-07-01"), other, "success")
        # Even an execution of this organisation's asset counts only for the organisation that ran it.
        _execution(_run(uuid4(), partition_key="2026-07-01", org_id=elsewhere), asset, "success")

        assert (
            list(
                store.insights._partition_results(_ORG, [str(asset)], _window(dt.date(2026, 7, 1), dt.date(2026, 7, 1)))
            )
            == []
        )

    def test_assets_beyond_one_statement_are_read_in_several(
        self, store: Store, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(insights_base, "MAX_ASSETS_PER_READ", 2)
        assets = [_component("asset") for _ in range(5)]
        run = _run(uuid4(), partition_key="2026-07-01")
        for asset in assets:
            _execution(run, asset, "success")
        asset_ids = [str(asset) for asset in assets]

        rows = store.insights._partition_results(_ORG, asset_ids, _window(dt.date(2026, 7, 1), dt.date(2026, 7, 1)))

        assert [row.asset_id for row in rows] == sorted(asset_ids)

    def test_keeps_the_partitions_that_did_not_succeed(self, store: Store) -> None:
        job, asset = uuid4(), _component("asset")
        _execution(_run(job, partition_key="2026-07-01"), asset, "success")
        _execution(_run(job, partition_key="2026-07-02"), asset, "failed")
        _execution(_run(job, partition_key="2026-07-03"), asset, "running")
        _execution(_run(job, partition_key="2026-07-04"), asset, "failed")
        _execution(_run(asset, partition_key="2026-07-04"), asset, "success")
        window = _window(dt.date(2026, 7, 1), dt.date(2026, 7, 31))

        rows = store.insights._partition_results(_ORG, [str(asset)], window, succeeded=False)

        assert sorted((row.partition_key, row.failed) for row in rows) == [("2026-07-02", True), ("2026-07-03", False)]


class TestPartitionSummaries:
    """Per asset and key format: how many partitions, from which key to which."""

    def test_counts_each_assets_partitions_of_the_window_by_key_format(self, store: Store) -> None:
        job, first, second, idle = uuid4(), _component("asset"), _component("asset"), _component("asset")
        for key in ("2026-06-30", "2026-07-01", "2026-07-02", "2026-07-04", "2026-07", "eu"):
            _execution(_run(job, partition_key=key), first, "success")
        _execution(_run(job, partition_key="2026-07-03"), second, "failed")
        _execution(_run(job, partition_key="2026-07-03", org_id=uuid4()), second, "failed")
        window = _window(dt.date(2026, 7, 1), dt.date(2026, 7, 31))

        summaries = store.insights._partition_summaries(_ORG, [str(first), str(second), str(idle)], window)

        assert sorted(summaries, key=lambda summary: (summary.asset_id != str(first), summary.first_key)) == [
            (str(first), 1, "2026-07", "2026-07"),
            (str(first), 3, "2026-07-01", "2026-07-04"),
            (str(second), 1, "2026-07-03", "2026-07-03"),
        ]

    def test_assets_beyond_one_statement_are_read_in_several(
        self, store: Store, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(insights_base, "MAX_ASSETS_PER_READ", 2)
        assets = [_component("asset") for _ in range(5)]
        run = _run(uuid4(), partition_key="2026-07-01")
        for asset in assets:
            _execution(run, asset, "success")
        asset_ids = [str(asset) for asset in assets]

        summaries = store.insights._partition_summaries(
            _ORG, asset_ids, _window(dt.date(2026, 7, 1), dt.date(2026, 7, 1))
        )

        assert [summary.asset_id for summary in summaries] == sorted(asset_ids)


class TestCoverageByDay:
    """The calendar reads an asset through a summary where it can, partition by partition where it cannot."""

    def test_an_unbroken_asset_is_read_through_what_did_not_succeed_and_counts_the_same(
        self, store: Store, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        source = store.components.create(_ORG, kind="source", key="demo_source", name="Demo")
        unbroken, gapped = (child.id for child in sorted(source.children, key=lambda child: child.key))
        failed_run = _run(source.id, partition_key="2026-06-02")
        for day in ("2026-06-01", "2026-06-03", "2026-06-04"):
            _execution(_run(source.id, partition_key=day), unbroken, "success")
        _execution(failed_run, unbroken, "failed")
        for day in ("2026-06-01", "2026-06-04"):
            _execution(_run(source.id, partition_key=day), gapped, "success")
        read: list[tuple[list[str], bool | None]] = []
        partition_results = store.insights._partition_results

        def _recorded(org_id: UUID, asset_ids: list[str], keys: list[Any], *, succeeded: bool | None = None) -> Any:
            read.append((asset_ids, succeeded))
            return partition_results(org_id, asset_ids, keys, succeeded=succeeded)

        monkeypatch.setattr(store.insights, "_partition_results", _recorded)

        [group] = store.insights.coverage_by_day(_ORG, since=dt.date(2026, 6, 1), until=dt.date(2026, 6, 4), now=_T0)

        assert read == [([str(gapped)], None), ([str(unbroken)], False)]
        assert group.component.id == str(source.id)
        assert (group.days.start, group.days.successful) == (dt.date(2026, 6, 1), [2, 0, 1, 2])
        assert (group.days.failed, group.days.missing) == ([0, 1, 0, 0], [0, 1, 1, 0])
        assert group.days.failed_run_ids == {1: failed_run}

    def test_a_key_reads_the_groups_of_that_key_alone(self, store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
        demo = store.components.create(_ORG, kind="source", key="demo_source", name="Demo")
        snapshot = store.components.create(_ORG, kind="source", key="snapshot_source", name="Snapshot")
        for source in (demo, snapshot):
            _execution(_run(source.id, partition_key="2026-06-03"), source.children[0].id, "success")
        read: list[list[str]] = []
        partition_summaries = store.insights._partition_summaries

        def _recorded(org_id: UUID, asset_ids: list[str], keys: list[Any]) -> Any:
            read.append(sorted(asset_ids))
            return partition_summaries(org_id, asset_ids, keys)

        monkeypatch.setattr(store.insights, "_partition_summaries", _recorded)
        since, until = dt.date(2026, 6, 1), dt.date(2026, 6, 4)

        every = store.insights.coverage_by_day(_ORG, since=since, until=until, now=_T0)
        [group] = store.insights.coverage_by_day(_ORG, since=since, until=until, now=_T0, key="demo_source")

        assert [coverage.component.id for coverage in every] == [str(demo.id), str(snapshot.id)]
        assert group == next(coverage for coverage in every if coverage.component.id == str(demo.id))
        assert read[1] == sorted(str(child.id) for child in demo.children)


class TestAttemptedSpans:
    """Each asset's first to last attempted day, all-time."""

    def test_spans_the_first_day_of_the_first_key_to_the_last_day_of_the_last(self, store: Store) -> None:
        source = store.components.create(_ORG, kind="source", key="demo_source")
        monthly, daily = source.children[0].id, source.children[1].id
        job = uuid4()
        for key in ("2026-03", "2025-11", "2026-01"):
            _execution(_run(job, partition_key=key), monthly, "success")
        for key in ("2026-07-02", "2026-06-30"):
            _execution(_run(job, partition_key=key), daily, "failed")

        spans = store.insights._attempted_spans(_ORG)

        assert (spans[str(monthly)].first_day, spans[str(monthly)].last_day) == (
            dt.date(2025, 11, 1),
            dt.date(2026, 3, 31),
        )
        assert (spans[str(daily)].first_day, spans[str(daily)].last_day) == (dt.date(2026, 6, 30), dt.date(2026, 7, 2))

    def test_an_asset_never_attempted_or_with_no_time_key_has_none(self, store: Store) -> None:
        source = store.components.create(_ORG, kind="source", key="demo_source")
        asset = source.children[0].id
        _execution(_run(uuid4(), partition_key="eu"), asset, "success")
        _execution(_run(uuid4()), asset, "success")

        assert store.insights._attempted_spans(_ORG) == {}


class TestCoverageByKey:
    """A job's target assets over a key range, any target's runs counting."""

    def test_every_target_asset_reports_its_successful_failed_and_missing_keys(self, store: Store) -> None:
        source = store.components.create(_ORG, kind="source", key="demo_source")
        job = store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [source.id]})
        assets = {child.key: child.id for child in source.children}
        _execution(_run(job.id, partition_key="2026-07-01"), assets["a"], "failed")
        _execution(_run(assets["a"], partition_key="2026-07-01"), assets["a"], "success")
        _execution(_run(job.id, partition_key="2026-07-02"), assets["a"], "failed")
        _execution(_run(job.id, partition_key="2026-07-03"), assets["a"], "success")

        coverage = store.insights.coverage_by_key(_ORG, job.id, start_key="2026-07-01", end_key="2026-07-02", now=_T0)

        assert coverage.keys == ["2026-07-01", "2026-07-02"]
        by_key = {asset.asset.key: asset for asset in coverage.assets}
        assert {key: asset.asset.id for key, asset in by_key.items()} == {
            key: str(asset_id) for key, asset_id in assets.items()
        }
        assert (by_key["a"].successful, by_key["a"].failed, by_key["a"].missing) == (
            {"2026-07-01"},
            {"2026-07-02"},
            frozenset(),
        )

    def test_keys_of_different_granularities_are_rejected(self, store: Store) -> None:
        job = store.components.create(_ORG, kind="job", key="cron_job")

        with pytest.raises(ConfigError, match="different granularities"):
            store.insights.coverage_by_key(_ORG, job.id, start_key="2026-07-01", end_key="2026-07", now=_T0)

    def test_a_snapshot_is_read_under_the_period_it_observed_whatever_its_run(self, store: Store) -> None:
        source = store.components.create(_ORG, kind="source", key="snapshot_source")
        job = store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [source.id]})
        [campaigns] = [child.id for child in source.children]
        # a backfill of 1-3 July dispatched on the 3rd observes once, in its newest run, on the 3rd
        _execution(_run(job.id, partition_key="2026-07-03"), campaigns, "success", partition_key="2026-07-03")
        # an earlier firing's observation of the 1st failed and was never healed
        _execution(_run(job.id, partition_key="2026-06-30"), campaigns, "failed", partition_key="2026-07-01")
        now = dt.datetime(2026, 7, 3, 10, tzinfo=dt.UTC)

        coverage = store.insights.coverage_by_key(_ORG, job.id, start_key="2026-07-01", end_key="2026-07-03", now=now)

        [asset] = coverage.assets
        assert (asset.successful, asset.failed, asset.missing, asset.missed) == (
            {"2026-07-03"},
            frozenset(),
            frozenset(),
            {"2026-07-01"},
        )

    def test_coverage_statements_are_pinned(self, store: Store) -> None:
        source = store.components.create(_ORG, kind="source", key="demo_source")
        job = store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [source.id]})
        unbroken, gapped = (child.id for child in sorted(source.children, key=lambda child: child.key))
        for day in ("2026-06-01", "2026-06-02", "2026-06-03"):
            _execution(_run(job.id, partition_key=day), unbroken, "success")
        for day in ("2026-06-01", "2026-06-03"):
            _execution(_run(job.id, partition_key=day), gapped, "success")
        by_key = partial(
            store.insights.coverage_by_key, _ORG, job.id, start_key="2026-06-01", end_key="2026-06-03", now=_T0
        )
        by_day = partial(store.insights.coverage_by_day, _ORG, since=dt.date(2026, 6, 1), until=_T0.date(), now=_T0)

        assert (_statements(store, by_key), _statements(store, by_day)) == (6, 6)


class TestOutcomes:
    """Each job's run outcomes over a window."""

    def test_outcomes_cost_the_same_statements_for_one_job_as_for_four(self, store: Store) -> None:
        source = store.components.create(_ORG, kind="source", key="demo_source")
        outcomes = partial(store.insights.outcomes, _ORG, since=None)

        def add_job() -> Component:
            job = store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [source.id]})
            _run(job.id, status="success")
            return job

        first = add_job()
        counts = [_statements(store, outcomes)]
        for _ in range(3):
            add_job()
        counts.append(_statements(store, outcomes))

        assert counts[0] == counts[1]
        assert len(outcomes()) == 4
        assert {outcome.job.id for outcome in outcomes() if outcome.job} >= {str(first.id)}


class TestHealth:
    """Each job's state and next firing."""

    def test_a_job_whose_stored_config_cannot_window_has_none(self, store: Store) -> None:
        source = store.components.create(_ORG, kind="source", key="demo_source")
        job = store.components.create(_ORG, kind="job", key="cron_job", relations={"targets": [source.id]})
        with Session(engine_module.get_engine()) as session:
            row = session.get(Component, job.id)
            assert row is not None
            row.config = {**(row.config or {}), "offset": -1}
            row.state = {"next_run_at": _T0.isoformat()}
            session.add(row)
            session.commit()

        [health] = store.insights.health(_ORG, now=_T0).jobs

        assert (health.next_run_at, health.window) == (_T0, None)

    def test_health_statements_do_not_grow_with_components(self, store: Store) -> None:
        sources = [self._source(store, index) for index in range(2)]
        store.components.create(
            _ORG, kind="job", key="cron_job", relations={"targets": [source.id for source in sources]}
        )
        store.components.create(_ORG, kind="connection", key=TokenConnection.key, config={"api_key": "s3cret"})
        health = partial(store.insights.health, _ORG, now=_T0)
        counts = [_statements(store, health)]
        for index in range(2, 6):
            self._source(store, index)
        counts.append(_statements(store, health))

        assert counts == [10, 10]

    def test_a_job_is_named_from_its_detached_row_in_no_statement(self, store: Store) -> None:
        source = store.components.create(_ORG, kind="source", key="demo_source")
        job = store.components.create(
            _ORG, kind="job", key="cron_job", name="Nightly", relations={"targets": [source.id]}
        )
        rows = store.insights._rows(_ORG, kinds=["job"])

        collection = store.collection(_ORG)
        sent = _statements(store, lambda: [ComponentRef.from_row(row, collection) for row in rows])
        [health] = store.insights.health(_ORG, now=_T0).jobs

        assert sent == 0
        assert (health.job.id, health.job.name) == (str(job.id), "Nightly")

    def test_an_unreadable_connection_is_drift_and_needs_attention(self, store: Store) -> None:
        catalog = il.Catalog.from_assets([TokenConnection])
        written = Store(
            catalog=catalog, engine=store.engine, encrypt=lambda data: data[::-1], decrypt=lambda data: data[::-1]
        )
        row = written.components.create(_ORG, kind="connection", key=TokenConnection.key, config={"api_key": "s3cret"})

        def _wrong_key(_data: bytes) -> bytes:
            raise InvalidToken

        rotated = Store(catalog=catalog, engine=store.engine, encrypt=lambda data: data[::-1], decrypt=_wrong_key)

        health = rotated.insights.health(_ORG, now=_T0)

        [item] = health.attention
        assert (item.kind, item.status, item.component.id if item.component else None) == (
            "drift",
            ComponentStatus.UNREADABLE,
            str(row.id),
        )
        assert {inventory.kind: inventory.attention for inventory in health.inventory}["connection"] == 1
        assert "drift" not in {entry.kind for entry in written.insights.health(_ORG, now=_T0).attention}

    @staticmethod
    def _source(store: Store, index: int) -> Component:
        """Add a demo source of its own dataset, with its two assets.

        Args:
            store: The store to add it through.
            index: What tells its dataset from the other sources'.

        Returns:
            The source row.
        """
        return store.components.create(_ORG, kind="source", key="demo_source", config={"dataset": f"demo_{index}"})


class TestFeed:
    """The organisation's activity feed, derived from the rows that exist."""

    def test_composes_and_sorts_the_derived_feed(self, store: Store):
        admin = store.profiles.upsert(
            issuer="https://accounts.google.com", subject="g-act", email="act@example.com", name="Act Min"
        )
        org = store.organisations.create(name="Busy", creator_id=admin.id)
        store.members.add(org.id, admin.id, "admin")
        store.invitations.create(org.id, email="new@example.com", role="viewer", invited_by=admin.id)
        _add(
            Component(org_id=org.id, kind="source", key="bing_ads", name="Bing"),
            Run(id=uuid4(), org_id=org.id, status="success", completed_at=_T0),
            Run(id=uuid4(), org_id=org.id, status="success", completed_at=_T0 + dt.timedelta(hours=1)),
            Run(id=uuid4(), org_id=org.id, status="failed"),
        )

        entries = store.insights.feed(org.id, PageQuery()).items

        assert all(isinstance(entry, ActivityEntry) for entry in entries)
        kinds = [entry.kind for entry in entries]
        assert set(kinds) == {"org_created", "member_joined", "invitation_sent", "source_added", "runs_completed"}
        whens = [entry.when for entry in entries]
        assert whens == sorted(whens, reverse=True)
        assert all(when.tzinfo is not None for when in whens)
        joined = next(entry for entry in entries if entry.kind == "member_joined")
        assert joined.subject == "Act Min" and joined.extra == "admin"
        invited = next(entry for entry in entries if entry.kind == "invitation_sent")
        assert invited.subject == "new@example.com" and invited.extra == "Act Min"
        runs = next(entry for entry in entries if entry.kind == "runs_completed")
        assert runs.subject == "2"  # only the successful runs, aggregated per day

    def test_limit_caps_the_feed(self, store: Store):
        admin = store.profiles.upsert(
            issuer="https://accounts.google.com", subject="g-cap", email="cap@example.com", name="Cap"
        )
        org = store.organisations.create(name="Capped", creator_id=admin.id)
        store.members.add(org.id, admin.id, "admin")

        assert len(store.insights.feed(org.id, PageQuery(limit=1)).items) == 1

    def test_the_feed_is_windowed_over_its_whole_length(self, store: Store):
        admin = store.profiles.upsert(
            issuer="https://accounts.google.com", subject="g-page", email="page@example.com", name="Pager"
        )
        org = store.organisations.create(name="Paged", creator_id=admin.id)
        store.invitations.create(org.id, email="a@example.com", role="viewer", invited_by=admin.id)
        store.invitations.create(org.id, email="b@example.com", role="viewer", invited_by=admin.id)
        whole = store.insights.feed(org.id, PageQuery(limit=None))

        second = store.insights.feed(org.id, PageQuery(limit=2, offset=1))

        assert whole.total == 4
        assert second.total == 4
        assert second.items == whole.items[1:3]

    def test_a_deleted_organisation_keeps_its_feed_ending_in_the_deletion(self, store: Store):
        admin = store.profiles.upsert(
            issuer="https://accounts.google.com", subject="g-gone", email="gone@example.com", name="Gone"
        )
        org = store.organisations.create(name="Gone", creator_id=admin.id)
        store.organisations.delete(org.id)

        entries = store.insights.feed(org.id, PageQuery()).items

        assert entries[0].kind == "org_deleted"
        assert entries[0].when.tzinfo is not None

    def test_unknown_org_raises(self, store: Store):
        with pytest.raises(NotFoundError):
            store.insights.feed(uuid4(), PageQuery())
