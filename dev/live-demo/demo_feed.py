"""The live demo's ad feed: yesterday's campaign rows, restated on every run as late data arrives.

`daily_row` is the one model of the demo accounts' performance: `seed.py` writes the history with it, and the feed
writes the partition it runs for with it, scaled by how complete that day's data is by now. The completeness grows
through the following day, so each run (the cron job fires every minute) raises yesterday's spend, clicks and
results a little, and the dashboards refresh on the execution it produces.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import math
from zoneinfo import ZoneInfo

import interloper as il
import pandas as pd

BLACK_FRIDAY = dt.date(2026, 11, 27)
TIMEZONE = ZoneInfo("Europe/Berlin")


# (platform, account_id, currency, campaign_id, campaign_name, daily cost, CPM, CTR, conversion rate, order value)
CAMPAIGNS = [
    ("facebook_ads", "1001", "EUR", "120210001", "Black Friday Sale", 900.0, 9.0, 0.014, 0.030, 68.0),
    ("facebook_ads", "1001", "EUR", "120210002", "Retargeting", 350.0, 14.0, 0.021, 0.055, 74.0),
    ("facebook_ads", "1001", "EUR", "120210003", "Brand Awareness", 250.0, 4.5, 0.006, 0.006, 61.0),
    ("facebook_ads", "1002", "CHF", "120220001", "Black Friday Sale CH", 520.0, 11.0, 0.013, 0.028, 95.0),
    ("facebook_ads", "1002", "CHF", "120220002", "Retargeting CH", 210.0, 16.0, 0.020, 0.050, 102.0),
    ("bing_ads", "B-01", "EUR", "410000001", "Brand Search", 180.0, 40.0, 0.090, 0.080, 70.0),
    ("bing_ads", "B-01", "EUR", "410000002", "Generic Search", 420.0, 28.0, 0.045, 0.035, 66.0),
]


class CampaignDay(il.Schema):
    """One campaign's day on one platform, every measure the demo's star schema facts publish."""

    date: dt.date | None = None
    platform: str | None = None
    account_id: str | None = None
    campaign_id: str | None = None
    impressions: int | None = None
    clicks: int | None = None
    all_clicks: int | None = None
    cost: float | None = None
    currency: str | None = None
    conversions: int | None = None
    conversion_value: float | None = None
    purchases: int | None = None
    revenue: float | None = None


def _noise(*parts: object) -> float:
    """A deterministic factor in [0.9, 1.1) for the given parts."""
    digest = hashlib.sha256("|".join(map(str, parts)).encode()).digest()
    return 0.9 + 0.2 * int.from_bytes(digest[:4], "big") / 2**32


def _season(name: str, day: dt.date) -> float:
    """The campaign's spend level on a day: Black Friday campaigns ramp up to the weekend and fade after it."""
    if "Black Friday" not in name:
        return 1.0 + 0.15 * math.sin(day.toordinal() / 9)
    days = (day - BLACK_FRIDAY).days
    if days < -21:
        return 0.15
    if days <= 0:
        return 0.3 + 2.2 * ((days + 21) / 21) ** 2
    if days <= 3:
        return 2.0
    return max(0.2, 2.0 * math.exp(-(days - 3) / 3))


def daily_row(campaign: tuple, day: dt.date, completeness: float = 1.0) -> dict:
    """The campaign's row for a day, at the share of the day's data the platform has reported so far.

    Args:
        campaign: An entry of `CAMPAIGNS`.
        day: The report day.
        completeness: How much of the day's spend has arrived, 1.0 for a closed day; results lag behind spend.

    Returns:
        The row, in the columns of `CampaignDay`.
    """
    platform, account, currency, campaign_id, name, cost, cpm, ctr, cvr, aov = campaign
    weekday = (1.0, 1.0, 1.0, 1.0, 0.95, 0.78, 0.7)[day.weekday()]
    cost = cost * _season(name, day) * weekday * _noise(campaign_id, day, "cost") * completeness
    impressions = cost / cpm * 1000 * _noise(campaign_id, day, "cpm")
    clicks = impressions * ctr * _noise(campaign_id, day, "ctr")
    boost = 1.3 if "Black Friday" in name and -2 <= (day - BLACK_FRIDAY).days <= 3 else 1.0
    results = clicks * cvr * boost * _noise(campaign_id, day, "cvr") * completeness**0.5
    value = results * aov * _noise(campaign_id, day, "aov")
    facebook = platform == "facebook_ads"
    return {
        "date": day,
        "platform": platform,
        "account_id": account,
        "campaign_id": campaign_id,
        "impressions": round(impressions),
        "clicks": round(clicks),
        "all_clicks": round(clicks * 1.6) if facebook else None,
        "cost": round(cost, 2),
        "currency": currency,
        "conversions": None if facebook else round(results),
        "conversion_value": None if facebook else round(value, 2),
        "purchases": round(results) if facebook else None,
        "revenue": round(value, 2) if facebook else None,
    }


def completeness(day: dt.date, now: dt.datetime | None = None) -> float:
    """How much of a day's data has arrived: half at the top of each hour, all of it by its end.

    A real day catches up over a day; this one over an hour, so a demo sees the numbers move: every one-minute cron
    run adds about 0.8% of the day, and the day restarts at half on the hour.

    Args:
        day: The report day.
        now: The current wall-clock time in `TIMEZONE`, naive; the clock's when ``None``.

    Returns:
        A share between 0.5 and 1.0.
    """
    now = now or dt.datetime.now(TIMEZONE).replace(tzinfo=None)
    del day
    return 0.5 + 0.5 * now.minute / 59


@il.source(tags=["Testing"], icon="carbon:data-share", dataset="demo_feed")
class DemoAdsFeed(il.Source):
    """Demo feed of the live dashboards demo: restates its day's campaign rows for every demo account on each run.

    Ad platforms report a day's spend and conversions late; each run of this source writes the day it runs for
    again, a little more complete than the last time, as a platform's late data would.
    """

    @il.asset(
        schema=CampaignDay,
        partitioning=il.TimePartitionConfig(column="date", allow_window=False),
        tags=["Report"],
    )
    def campaign_day(self, context: il.ExecutionContext) -> pd.DataFrame:
        """Every demo campaign's row for the partition's day, as complete as the data is by now."""
        day = context.partition_date
        share = completeness(day)
        context.logger.info(f"Restating {day} at {share:.1%} completeness")
        return pd.DataFrame([daily_row(campaign, day, share) for campaign in CAMPAIGNS])
