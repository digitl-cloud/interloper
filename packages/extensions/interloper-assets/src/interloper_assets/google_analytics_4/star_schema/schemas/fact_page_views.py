import datetime as dt
from typing import Any

from interloper.schema import Schema
from pydantic import Field


def _col(description: str) -> Any:
    return Field(default=None, description=description)


class FactPageViews(Schema):
    """One page_view or screen_view per row, with the previous and next page of its session; one table per property."""

    property_id: str | None = _col("GA4 property ID.")
    event_key: int | None = _col("event_key of the page_view or screen_view event in fact_events.")
    session_key: str | None = _col("Session of the page view; NULL for cookieless events.")
    event_date: dt.date | None = _col("Date of the events_YYYYMMDD shard (property time zone). Partition column.")
    event_at: dt.datetime | None = _col("Event time in UTC.")
    page_path: str | None = _col("Normalised page path (from fact_events); firebase_screen for screen_view.")
    page_location: str | None = _col("Full URL (event parameter page_location).")
    page_title: str | None = _col("Event parameter page_title.")
    prev_page_path: str | None = _col(
        "page_path of the previous page view of the session; (entrance) for the first; NULL for cookieless events."
    )
    next_page_path: str | None = _col(
        "page_path of the next page view of the session; (exit) for the last; NULL for cookieless events."
    )
    is_entrance: bool | None = _col("True for the first page view of the session; NULL for cookieless events.")
    is_exit: bool | None = _col("True for the last page view of the session; NULL for cookieless events.")
