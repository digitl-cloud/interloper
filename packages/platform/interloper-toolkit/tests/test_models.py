"""Tests for ``interloper_toolkit.models``."""

from __future__ import annotations

import datetime
from uuid import UUID, uuid4

import interloper as il
from interloper_db import ComponentStatus
from interloper_db.store import ComponentRef
from interloper_db.store.insights import (
    Attention,
    ErrorCause,
    ErrorGroup,
    JobCoverage,
    JobHealth,
    KeyCoverage,
)

from interloper_toolkit.models import AssetCoverage, AttentionRow, JobHealthRow

SINCE = datetime.datetime(2026, 10, 6, 9, tzinfo=datetime.UTC)


def _ref(kind: str, key: str, name: str | None = None, *, enabled: bool = True) -> ComponentRef:
    """Name a component that no collection holds.

    Args:
        kind: The component kind.
        key: Its key.
        name: Its name.
        enabled: Whether it is enabled.

    Returns:
        The ref, under a fresh id.
    """
    return ComponentRef(
        id=str(uuid4()),
        kind=kind,
        key=key,
        source_key=None,
        parent_id=None,
        enabled=enabled,
        collection=il.Collection(),
        status=ComponentStatus.OK,
        name=name,
        start=None,
    )


class TestAttentionRow:
    def test_an_error_group_carries_its_cause_and_run_count(self):
        job = _ref("job", "cron_job", "Daily")
        runs = {uuid4(), uuid4()}
        group = ErrorGroup(
            job_id=UUID(job.id),
            asset_key=None,
            cause=ErrorCause(fingerprint="f", summary="HTTP 401 from graph.facebook.com"),
            first_seen=SINCE,
            last_seen=SINCE,
            sample_run_id=next(iter(runs)),
            sample="Traceback ...",
            runs=runs,
        )

        row = AttentionRow.from_attention(Attention(kind="error_group", since=SINCE, component=job, error_group=group))

        assert row.component is job
        assert (row.kind, row.component.name, row.component.kind) == ("error_group", "Daily", "job")
        assert (row.error, row.runs) == ("HTTP 401 from graph.facebook.com", 2)

    def test_an_uncaused_group_falls_back_to_its_sample(self):
        group = ErrorGroup(
            job_id=None,
            asset_key="b",
            cause=None,
            first_seen=SINCE,
            last_seen=SINCE,
            sample_run_id=uuid4(),
            sample="boom",
        )

        row = AttentionRow.from_attention(Attention(kind="error_group", since=SINCE, error_group=group))

        assert (row.error, row.runs, row.component) == ("boom", 0, None)

    def test_a_drift_names_its_status_and_a_renewal_error_its_detail(self):
        source = _ref("source", "old_source")

        drift = AttentionRow.from_attention(
            Attention(kind="drift", since=None, component=source, status=ComponentStatus.MISSING)
        )
        renewal = AttentionRow.from_attention(Attention(kind="renewal_error", since=SINCE, detail="invalid_grant"))

        assert drift.component is not None
        assert (drift.error, drift.component.key, drift.runs) == ("missing", "old_source", None)
        assert renewal.error == "invalid_grant"


class TestJobHealthRow:
    def test_a_job_health_row_nests_its_job(self):
        job = _ref("job", "cron_job", "Daily", enabled=False)

        row = JobHealthRow.from_health(JobHealth(job, False, None, None, None, False, None))

        assert row.job is job
        assert (row.job.name, row.enabled) == ("Daily", False)


class TestAssetCoverage:
    def test_a_missed_snapshot_is_counted_but_never_offered_for_a_backfill(self):
        keys = ["2026-07-01", "2026-07-02", "2026-07-03"]
        snapshot = KeyCoverage(
            _ref("asset", "campaigns"),
            successful=frozenset(),
            failed=frozenset({"2026-07-03"}),
            missing=frozenset(),
            missed=frozenset({"2026-07-01"}),
        )

        coverage = AssetCoverage.from_coverage(JobCoverage(uuid4(), keys, [snapshot]), limit=10, offset=0)

        [row] = coverage.assets
        assert (row.successful, row.failed, row.missed, row.missing) == (0, 1, 1, 0)
        assert [(r.start_key, r.end_key) for r in row.unsuccessful] == [("2026-07-03", "2026-07-03")]
        assert (coverage.all_successful, coverage.partly_successful, coverage.none_successful) == (0, 0, 1)
