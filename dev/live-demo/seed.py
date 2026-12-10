"""Seed the live demo's DuckDB warehouse: 90 days of history, the star schema views over it, and the metric definitions.

Run it from anywhere, before `interloper dev` (DuckDB admits one process at a time):

    uv run python dev/live-demo/seed.py            # idempotent: the edited metric definitions and the feed's rows stay
    uv run python dev/live-demo/seed.py --reset    # delete the warehouse first

The tables are named the way the collection's star schema sources name their views (`<view>__<account>`), read from
the sources themselves, and typed from their schemas, so the recipe engine reads them as it reads real star schemas.
Each `fact_campaign_performance` is a view: the feed's rows for the account, and the history's for every day the
feed has not written. The history ends the day before yesterday; yesterday comes from the feed alone, whose first
run (the cron job fires every minute) fills it, and later runs restate it.
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
from pathlib import Path

import duckdb
import interloper as il
from interloper_assets.bing_ads.star_schema.source import BingAdsStarSchema
from interloper_assets.campaign.semantic_layer.source import CampaignSemanticLayer
from interloper_assets.facebook_ads.star_schema.source import FacebookAdsStarSchema
from interloper_duckdb.types import column_type

FOLDER = Path(__file__).resolve().parent
sys.path.insert(0, str(FOLDER))

from demo_feed import CAMPAIGNS, TIMEZONE, CampaignDay, DemoAdsFeed, daily_row  # noqa: E402

WAREHOUSE = FOLDER / "warehouse.duckdb"
HISTORY_DAYS = 90
HISTORY = ("demo_history", "campaign_day")

ACCOUNTS = {
    ("facebook_ads", "1001"): ("Demo Retail DE", "EUR", "Europe/Berlin"),
    ("facebook_ads", "1002"): ("Demo Retail CH", "CHF", "Europe/Zurich"),
    ("bing_ads", "B-01"): ("Demo Search", "EUR", "Europe/Berlin"),
}
STARS = {
    ("facebook_ads", "1001"): FacebookAdsStarSchema(account_id="1001"),
    ("facebook_ads", "1002"): FacebookAdsStarSchema(account_id="1002"),
    ("bing_ads", "B-01"): BingAdsStarSchema(account_id="B-01"),
}
OBJECTIVES = {"facebook_ads": "OUTCOME_SALES", "bing_ads": None}
CAMPAIGN_TYPES = {"facebook_ads": "AUCTION", "bing_ads": "Search"}
METRIC_DEFINITIONS = [
    {
        "kind": "metric",
        "metric": "cost_per_order",
        "label": "Cost per order",
        "numerator": "cost",
        "denominator": "purchases",
        "description": "What one online order costs us",
    },
    {
        "kind": "metric",
        "metric": "click_to_order_rate",
        "label": "Click-to-order rate",
        "numerator": "purchases",
        "denominator": "clicks",
    },
]


def quoted(*parts: str) -> str:
    """Quote a dotted name for DuckDB.

    Args:
        *parts: The schema and table.

    Returns:
        The quoted, dot-joined name.
    """
    return ".".join('"' + part.replace('"', '""') + '"' for part in parts)


def create_table(connection: duckdb.DuckDBPyConnection, name: tuple[str, str], schema: type[il.Schema]) -> list[str]:
    """Create a table typed as the DuckDB destination would type the schema, unless it exists.

    Args:
        connection: The warehouse.
        name: Its schema and table.
        schema: The schema whose fields are its columns.

    Returns:
        The column names, in the schema's order.
    """
    specs = schema.field_specs()
    columns = ", ".join(f"{quoted(spec.name)} {column_type(spec)}" for spec in specs)
    connection.execute(f"CREATE SCHEMA IF NOT EXISTS {quoted(name[0])}")
    connection.execute(f"CREATE TABLE IF NOT EXISTS {quoted(*name)} ({columns})")
    return [spec.name for spec in specs]


def replace_table(
    connection: duckdb.DuckDBPyConnection, name: tuple[str, str], schema: type[il.Schema], rows: list[dict]
) -> None:
    """Replace a table's rows with these, creating it first.

    Args:
        connection: The warehouse.
        name: Its schema and table.
        schema: The schema whose fields are its columns.
        rows: The rows; a column a row leaves out is NULL.
    """
    columns = create_table(connection, name, schema)
    connection.execute(f"DELETE FROM {quoted(*name)}")
    placeholders = ", ".join("?" for _ in columns)
    connection.executemany(
        f"INSERT INTO {quoted(*name)} VALUES ({placeholders})",
        [[row.get(column) for column in columns] for row in rows],
    )


def view_name(star: il.Source, key: str) -> tuple[str, str]:
    """Name a star schema view as its source writes it.

    Args:
        star: The star schema source.
        key: The view's asset key.

    Returns:
        Its dataset and table, the discriminator suffix included.
    """
    asset = next(asset for asset in star.assets if asset.key == key)
    return asset.dataset, asset.table


def seed(connection: duckdb.DuckDBPyConnection) -> None:
    """Write the history, the dimensions, the fact views and the starting metric definitions.

    Args:
        connection: The warehouse.
    """
    today = dt.datetime.now(TIMEZONE).date()
    first, last = today - dt.timedelta(days=HISTORY_DAYS), today - dt.timedelta(days=2)
    days = [first + dt.timedelta(days=offset) for offset in range((last - first).days + 1)]
    replace_table(
        connection, HISTORY, CampaignDay, [daily_row(campaign, day) for campaign in CAMPAIGNS for day in days]
    )

    feed = next(iter(DemoAdsFeed().assets))
    feed_name = (feed.dataset, feed.table)
    create_table(connection, feed_name, CampaignDay)

    for (platform, account), star in STARS.items():
        account_name, currency, timezone = ACCOUNTS[(platform, account)]
        accounts_view = next(asset for asset in star.assets if asset.key == "dim_accounts")
        replace_table(
            connection,
            view_name(star, "dim_accounts"),
            accounts_view.schema,
            [
                {
                    "account_id": account,
                    "account_name": account_name,
                    "currency": currency,
                    "timezone": timezone,
                    "as_of_date": today,
                }
            ],
        )
        campaigns_view = next(asset for asset in star.assets if asset.key == "dim_campaigns")
        replace_table(
            connection,
            view_name(star, "dim_campaigns"),
            campaigns_view.schema,
            [
                {
                    "campaign_id": campaign_id,
                    "account_id": account,
                    "campaign_name": name,
                    "status": "ACTIVE" if platform == "facebook_ads" else "Active",
                    "effective_status": "ACTIVE",
                    "objective": OBJECTIVES[platform],
                    "campaign_type": CAMPAIGN_TYPES[platform],
                    "budget": cost,
                    "budget_type": "daily" if platform == "facebook_ads" else "DailyBudgetStandard",
                    "start_date": first,
                    "as_of_date": today,
                }
                for (row_platform, row_account, _, campaign_id, name, cost, *_) in CAMPAIGNS
                if (row_platform, row_account) == (platform, account)
            ],
        )

        fact_view = next(asset for asset in star.assets if asset.key == "fact_campaign_performance")
        columns = ", ".join(quoted(spec.name) for spec in fact_view.schema.field_specs())
        fact_schema, fact_table = view_name(star, "fact_campaign_performance")
        connection.execute(f"CREATE SCHEMA IF NOT EXISTS {quoted(fact_schema)}")
        connection.execute(
            f"""
            CREATE OR REPLACE VIEW {quoted(fact_schema, fact_table)} AS
            WITH feed AS (
                SELECT * FROM {quoted(*feed_name)} WHERE platform = '{platform}' AND account_id = '{account}'
            )
            SELECT {columns} FROM feed
            UNION ALL
            SELECT {columns} FROM {quoted(*HISTORY)} AS history
            WHERE history.platform = '{platform}' AND history.account_id = '{account}'
              AND NOT EXISTS (
                SELECT 1 FROM feed WHERE feed.date = history.date AND feed.campaign_id = history.campaign_id
              )
            """
        )

    layer = next(iter(CampaignSemanticLayer().assets))
    layer_name = (layer.dataset, layer.table)
    connection.execute(f"DROP TABLE IF EXISTS {quoted(layer.dataset, 'campaign_groups')}")
    create_table(connection, layer_name, layer.schema)
    if connection.execute(f"SELECT count(*) FROM {quoted(*layer_name)}").fetchone() == (0,):
        replace_table(connection, layer_name, layer.schema, METRIC_DEFINITIONS)


def main() -> None:
    """Seed the warehouse beside this file."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--reset", action="store_true", help="Delete the warehouse first")
    if parser.parse_args().reset:
        for suffix in ("", ".wal"):
            WAREHOUSE.with_name(WAREHOUSE.name + suffix).unlink(missing_ok=True)
    connection = duckdb.connect(str(WAREHOUSE), config={"TimeZone": "UTC"})
    try:
        seed(connection)
        tables = connection.execute(
            "SELECT table_schema || '.' || table_name FROM information_schema.tables "
            "WHERE table_catalog = current_database() ORDER BY 1"
        ).fetchall()
        print("\n".join(name for (name,) in tables))
    finally:
        connection.close()
    print(f"Seeded {WAREHOUSE}")


if __name__ == "__main__":
    main()
