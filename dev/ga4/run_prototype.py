"""Run the GA4 prototype spec with your own gcloud credentials.

The BigQuery destination requires a service-account connection; this script
hands each BigQuery destination a client built from application default
credentials instead, so nothing needs a key. The GA4_* variables come from the
environment or, like the interloper command, from a .env in this folder or above:

    uv run python dev/ga4/run_prototype.py 2026-11-24 2026-11-26 [--force]
"""

from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import google.auth
import interloper as il
from dotenv import find_dotenv, load_dotenv
from google.cloud import bigquery
from interloper_google_cloud import BigQueryDestination


def main() -> None:
    load_dotenv(find_dotenv(usecwd=True))
    start, end = (dt.date.fromisoformat(arg) for arg in sys.argv[1:3])
    dag = il.DAG.from_spec_file(Path(__file__).with_name("prototype.yaml"))
    credentials, _ = google.auth.default()
    for node in dag.operation_map.values():
        for destination in getattr(node, "destinations", []):
            if isinstance(destination, BigQueryDestination) and "client" not in destination.__dict__:
                destination.__dict__["client"] = bigquery.Client(
                    project=destination.project, credentials=credentials, location=destination.location
                )
    window = il.TimePartitionWindow(start, end)
    metadata = {"force": "--force" in sys.argv}
    for key in ("fact_events", "fact_sessions"):
        node = next(n for n in dag.operation_map.values() if getattr(n, "key", None) == key)
        print(key, "built:", il.run(node.materialize_async(window, dag, metadata)))


if __name__ == "__main__":
    main()
