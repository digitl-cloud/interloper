"""Tests for ``interloper_db.store.insights.outcomes``."""

from __future__ import annotations

import datetime as dt
from uuid import UUID, uuid4

import interloper as il
from sqlalchemy import create_engine

from interloper_db.models import Component, Run
from interloper_db.store.collection import Collection
from interloper_db.store.insights.outcomes import Activity, JobOutcome

_T0 = dt.datetime(2026, 9, 29, 4, tzinfo=dt.UTC)
_COLLECTION = Collection(create_engine("sqlite://"), il.Catalog.from_assets([]), uuid4())


def _job(name: str | None = "Nightly") -> Component:
    return Component(id=uuid4(), org_id=uuid4(), kind="job", key="cron_job", name=name)


def _attempt(job: Component | None, root: UUID | None, attempt: int, status: str, minutes: int) -> Run:
    run = Run(id=uuid4(), org_id=uuid4(), component_id=job.id if job else None, status=status, attempt=attempt)
    run.target = job
    run.root_run_id = root or run.id
    run.started_at, run.completed_at = _T0, _T0 + dt.timedelta(minutes=minutes)
    return run


class TestJobOutcome:
    def test_a_stack_counts_once_by_its_latest_attempt(self):
        job = _job()
        healed = _attempt(job, None, 1, "failed", 1)
        stuck = _attempt(job, None, 1, "failed", 2)
        runs = [
            healed,
            _attempt(job, healed.id, 2, "success", 3),
            stuck,
            _attempt(job, stuck.id, 2, "failed", 4),
            _attempt(job, None, 1, "success", 5),
        ]

        [outcome] = JobOutcome.from_runs(runs, _COLLECTION)

        assert outcome.stacks == {"success": 2, "failed": 1}
        assert (outcome.attempts, outcome.retried, outcome.healed, outcome.still_failing) == (5, 2, 1, 1)
        assert (outcome.duration_p50_seconds, outcome.duration_max_seconds) == (180.0, 300.0)
        assert outcome.last_success_at == _T0 + dt.timedelta(minutes=5)

    def test_the_most_failed_job_comes_first(self):
        quiet, loud = _job("Quiet"), _job("Loud")
        runs = [_attempt(quiet, None, 1, "success", 1), _attempt(loud, None, 1, "failed", 1)]

        outcomes = JobOutcome.from_runs(runs, _COLLECTION)

        assert [outcome.job.id for outcome in outcomes if outcome.job] == [str(loud.id), str(quiet.id)]

    def test_an_outcome_nests_its_job(self):
        job = _job("Nightly")

        [outcome] = JobOutcome.from_runs([_attempt(job, None, 1, "success", 1)], _COLLECTION)

        assert outcome.job is not None
        assert (outcome.job.id, outcome.job.kind, outcome.job.key, outcome.job.name) == (
            str(job.id),
            "job",
            "cron_job",
            "Nightly",
        )

    def test_an_outcome_of_a_deleted_target_nests_none(self):
        [outcome] = JobOutcome.from_runs([_attempt(None, None, 1, "failed", 1)], _COLLECTION)

        assert outcome.job is None
        assert outcome.stacks == {"failed": 1}


class TestActivity:
    def test_only_attempts_that_succeeded_or_failed_inside_the_window_count(self):
        now = _T0 + dt.timedelta(minutes=30)
        job = _job()
        canceled = _attempt(job, None, 1, "canceled", 10)
        unfinished = _attempt(job, None, 1, "failed", 10)
        unfinished.completed_at = None
        stale = _attempt(job, None, 1, "success", -60 * 25)

        activity = Activity.from_runs(
            completed=[_attempt(job, None, 1, "success", 10), canceled, unfinished, stale],
            running=[],
            queued=0,
            backfills=[],
            backfill_counts={},
            now=now,
        )

        assert (activity.runs.total, activity.runs.succeeded, activity.runs.failed) == (1, 1, 0)
        assert activity.runs.hourly[-1].succeeded == 1
