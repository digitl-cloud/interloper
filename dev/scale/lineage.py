#!/usr/bin/env python
"""Time the toolkit's lineage tools against the scale-test database.

The agent and the MCP server read lineage through ``interloper_toolkit.lineage``,
which has no HTTP route, so this calls the tools on a store as they do, each
``--repeat`` times against every organisation's ``campaign_performance`` asset
(``cross_source_dependencies`` takes none). Each call records its milliseconds
and the SQL statements it issued; a ``ToolError`` counts under its tool's
``errors``, and the run exits non-zero once the summary is written. Needs organisations generated with
``--star-schemas``. Writes a summary to ``state/``. Run from ``dev/`` with the ``INTERLOPER_*`` connection
settings the Makefile's ``scale-*`` targets set::

    uv run python scale/lineage.py --orgs 5 --repeat 5
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import statistics
import time
from collections import defaultdict
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

import interloper as il
import psycopg
from generate import CAMPAIGN_KEY
from interloper_db import get_engine, init_engine
from interloper_db.settings import PostgresSettings
from interloper_db.store import Store
from interloper_toolkit import lineage
from interloper_toolkit.context import ToolkitContext
from interloper_toolkit.models import ToolError
from scheduler import _spread
from sqlalchemy import event

STATE = Path(__file__).parent / "state"
ASSET_KEY = "campaign_performance"


class Timings:
    """Durations, statement counts and errors of the calls made, per tool."""

    def __init__(self) -> None:
        """Count the statements the store's engine executes."""
        self._statements = 0
        self._durations: dict[str, list[float]] = defaultdict(list)
        self._counts: dict[str, list[int]] = defaultdict(list)
        self._errors: dict[str, list[str]] = defaultdict(list)
        event.listen(get_engine(), "before_cursor_execute", self._count)

    def _count(self, *_: Any) -> None:
        """Count one executed statement."""
        self._statements += 1

    def call(self, name: str, tool: Callable[[], object]) -> None:
        """Run one tool call and record it.

        Args:
            name: The tool's name.
            tool: The call, with its arguments bound.
        """
        before = self._statements
        started = time.perf_counter()
        result = tool()
        self._durations[name].append(time.perf_counter() - started)
        self._counts[name].append(self._statements - before)
        if isinstance(result, ToolError):
            self._errors[name].append(result.error)

    def summary(self) -> dict[str, dict[str, Any]]:
        """Summarise every tool called.

        Returns:
            Per tool, its durations' spread, the median statements per call and its error count.
        """
        return {
            name: {
                **_spread(durations),
                "statements_p50": statistics.median(self._counts[name]),
                "errors": len(self._errors[name]),
            }
            for name, durations in self._durations.items()
        }

    def errors(self) -> dict[str, str]:
        """Name the tools that failed.

        Returns:
            Each failing tool's first error text.
        """
        return {name: errors[0] for name, errors in self._errors.items() if errors}


def main() -> None:
    """Time the lineage tools on the organisations the arguments pick."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--orgs", type=int, default=5, help="organisations to read, as scale-scheduler picks them")
    parser.add_argument("--offset", type=int, default=0, help="organisations to skip")
    parser.add_argument("--repeat", type=int, default=5, help="calls per tool and organisation")
    args = parser.parse_args()

    settings = PostgresSettings.get()
    init_engine(settings.dsn)
    catalog = il.Catalog.from_settings()
    store = Store.from_settings(catalog)
    dump = catalog.dump()
    timings = Timings()

    with psycopg.connect(settings.dsn.replace("postgresql+psycopg://", "postgresql://")) as connection:
        organisations = connection.execute(
            "SELECT id FROM organisations WHERE name LIKE 'Scale %%' ORDER BY name LIMIT %s OFFSET %s",
            (args.orgs, args.offset),
        ).fetchall()
        targets = {
            org_id: connection.execute(
                "SELECT c.id FROM components c JOIN components p ON p.id = c.parent_id "
                "WHERE c.org_id = %s AND p.key = %s AND c.key = %s LIMIT 1",
                (org_id, CAMPAIGN_KEY, ASSET_KEY),
            ).fetchone()
            for (org_id,) in organisations
        }

    if not targets:
        raise SystemExit("no organisation matches: generate some with scale-generate, or lower --offset")
    for org_id, row in targets.items():
        if row is None:
            raise SystemExit(f"organisation {org_id} has no {ASSET_KEY} asset: generate it with --star-schemas")
    for org_id, row in targets.items():
        asset_id = str(row[0])
        context = ToolkitContext(store=store, catalog=dump, org_id=org_id, role="viewer")
        calls: dict[str, Callable[[], object]] = {
            name: partial(getattr(lineage, name), context, asset_id)
            for name in ("get_upstream", "get_downstream", "get_full_lineage", "impact_analysis")
        }
        calls["cross_source_dependencies"] = partial(lineage.cross_source_dependencies, context)
        for _ in range(args.repeat):
            for name, call in calls.items():
                timings.call(name, call)

    summary = timings.summary()
    for name, stats in summary.items():
        print(f"{name:28} {stats}")
    for name, error in timings.errors().items():
        print(f"ERROR {name}: {error}")
    STATE.mkdir(exist_ok=True)
    path = STATE / f"lineage-{dt.datetime.now(dt.UTC):%Y%m%dT%H%M%S}.json"
    path.write_text(json.dumps({"arguments": vars(args), "tools": summary}, indent=2))
    print(f"wrote {path}")
    if timings.errors():
        raise SystemExit(1)


if __name__ == "__main__":
    main()
