"""Demo aid: a platform restates an earlier day, as Facebook does with late conversions.

Multiplies every campaign's numbers (or one, with --campaign) on the day before yesterday (spend, clicks, impressions, purchases, revenue,
conversions and conversion value together), so 7- and 30-day totals and the trend visibly move. Open dashboards
rerun on the next feed run: within a minute, or at once with Run now on the Demo Ads Feed for Yesterday. Undo with
the inverse factor, or reseed.

    uv run python dev/live-demo/correction.py               # every campaign x 2
    uv run python dev/live-demo/correction.py --factor 0.5  # undo
"""

import argparse
import datetime as dt
import time
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

WAREHOUSE = Path(__file__).resolve().parent / "warehouse.duckdb"
COUNTS = ("impressions", "clicks", "all_clicks", "purchases", "conversions")
AMOUNTS = ("cost", "revenue", "conversion_value")


def connect(path: str) -> duckdb.DuckDBPyConnection:
    """Open the warehouse, retrying while Interloper holds it for a query.

    Args:
        path: The DuckDB file.

    Returns:
        A connection configured like Interloper's own.

    Raises:
        SystemExit: If the warehouse stays busy for about ten seconds.
    """
    for _ in range(40):
        try:
            return duckdb.connect(path, config={"TimeZone": "UTC"})
        except duckdb.IOException:
            time.sleep(0.25)
    raise SystemExit("The warehouse stayed busy; try again in a few seconds.")


def main() -> None:
    """Apply the correction and print what changed."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--factor", type=float, default=2.0, help="Multiplier for the day's numbers (default 2)")
    parser.add_argument("--campaign", default=None, help="One campaign name, exact (default every campaign)")
    parser.add_argument("--warehouse", default=str(WAREHOUSE), help="DuckDB file (default this folder's)")
    arguments = parser.parse_args()
    day = dt.datetime.now(ZoneInfo("Europe/Berlin")).date() - dt.timedelta(days=2)
    with connect(arguments.warehouse) as connection:
        dimensions = [
            f'select campaign_id from "{schema}"."{table}" where campaign_name = ?'
            for schema, table in connection.execute(
                "select table_schema, table_name from information_schema.tables where table_name like 'dim_campaigns%'"
            ).fetchall()
        ]
        campaigns = (
            [
                row[0]
                for row in connection.execute("select distinct campaign_id from demo_history.campaign_day").fetchall()
            ]
            if arguments.campaign is None
            else [
                row[0]
                for row in connection.execute(
                    " union ".join(dimensions), [arguments.campaign] * len(dimensions)
                ).fetchall()
            ]
        )
        if not campaigns:
            raise SystemExit(f"No campaign named {arguments.campaign!r}")
        assignments = ", ".join(
            [f'"{name}" = cast(round("{name}" * $factor) as bigint)' for name in COUNTS]
            + [f'"{name}" = round("{name}" * $factor, 2)' for name in AMOUNTS]
        )
        before = connection.execute(
            "select sum(cost) from demo_history.campaign_day where date = $day and list_contains($ids, campaign_id)",
            {"day": day, "ids": campaigns},
        ).fetchone()[0]
        connection.execute(
            f"update demo_history.campaign_day set {assignments} where date = $day and list_contains($ids, campaign_id)",
            {"factor": arguments.factor, "day": day, "ids": campaigns},
        )
        after = connection.execute(
            "select sum(cost) from demo_history.campaign_day where date = $day and list_contains($ids, campaign_id)",
            {"day": day, "ids": campaigns},
        ).fetchone()[0]
    print(f"{arguments.campaign or 'Every campaign'} on {day}: cost {before:,.2f} -> {after:,.2f}")


if __name__ == "__main__":
    main()
