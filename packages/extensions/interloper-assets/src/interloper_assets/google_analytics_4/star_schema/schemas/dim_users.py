import datetime as dt
from typing import Any

from interloper.schema import Schema
from pydantic import Field


def _col(description: str) -> Any:
    return Field(default=None, description=description)


class DimUsers(Schema):
    """One user (user_key) per row, with its first touch, first seen date, first-user source and first user ID; one table per property, partitioned by first_touch_date."""

    property_id: str | None = _col("GA4 property ID.")
    user_key: str | None = _col(
        "property_id.user_pseudo_id, the same key as fact_events.user_key and fact_sessions.user_key. Unique in the table."
    )
    user_pseudo_id: str | None = _col("GA4 device or browser ID.")
    first_touch_at: dt.datetime | None = _col(
        "Earliest user_first_touch_timestamp of the export seen for the user (UTC); NULL when the export never sent it."
    )
    first_touch_date: dt.date | None = _col(
        "Date of first_touch_at in the property time zone; NULL when there is no touch, it is before 2019-01-01 (GA4 started in 2019) or after the first event date of the user that carries a touch. Partition column."
    )
    first_seen_date: dt.date | None = _col("Earliest event_date with an event of the user in fact_events.")
    first_source: str | None = _col("traffic_source.source of the earliest event seen (GA4 first-user traffic source).")
    first_medium: str | None = _col("traffic_source.medium of the earliest event seen.")
    first_campaign: str | None = _col("traffic_source.name (the campaign) of the earliest event seen.")
    first_user_id: str | None = _col(
        "user_id on the earliest event seen; NULL when that event had none. The last user id and last day seen are in fact_sessions."
    )
    platform: str | None = _col("Stream platform (WEB, ANDROID, IOS) of the earliest event seen.")
