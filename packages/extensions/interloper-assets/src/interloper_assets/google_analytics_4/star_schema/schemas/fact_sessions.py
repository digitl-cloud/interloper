import datetime as dt
from typing import Any

from interloper.schema import Schema
from pydantic import Field


def _col(description: str) -> Any:
    return Field(default=None, description=description)


class FactSessions(Schema):
    """One GA4 session per row, under the day of its first event; one table per property."""

    property_id: str | None = _col("GA4 property ID.")
    session_key: str | None = _col("property_id.stream_id.user_pseudo_id.ga_session_id. Unique in the table.")
    user_key: str | None = _col("property_id.user_pseudo_id.")
    user_pseudo_id: str | None = _col("GA4 device or browser ID.")
    session_start_date: dt.date | None = _col(
        "event_date of the session's first event (property time zone). A session crossing midnight belongs to "
        "this date. Partition column."
    )
    session_start_at: dt.datetime | None = _col("Time of the first event of the session (UTC).")
    session_end_at: dt.datetime | None = _col("Time of the last event of the session (UTC), up to the next day.")
    duration_sec: int | None = _col("Seconds between the first and the last event of the session.")
    first_user_id: str | None = _col("user_id on the first event of the session; NULL when the user logged in later.")
    last_user_id: str | None = _col("Last non-null user_id of the session; NULL when the session has none.")
    platform: str | None = _col("Stream platform of the first event (WEB, ANDROID, IOS).")
    device_category: str | None = _col("device.category of the first event.")
    country: str | None = _col("geo.country of the first event.")
    app_version: str | None = _col("app_info.version of the first event (app streams).")
    engagement_time_msec: int | None = _col("Sum of engagement_time_msec over the session's events.")
    operating_system: str | None = _col("device.operating_system of the first event.")
    browser: str | None = _col("device.web_info.browser of the first event, else device.browser.")
    landing_page_path: str | None = _col("page_path of the first page_view or screen_view of the session.")
    landing_page_location: str | None = _col("page_location of the first page_view or screen_view of the session.")
    exit_page_path: str | None = _col("page_path of the last page_view or screen_view of the session.")
    page_views: int | None = _col("Number of page_view events.")
    screen_views: int | None = _col("Number of screen_view events.")
    is_engaged: bool | None = _col("True when MAX(session_engaged) = 1 over the session's events.")
    source: str | None = _col(
        "Session source: last-click record of the first event that has it, else the first event's collected "
        "traffic source. Default (direct)."
    )
    medium: str | None = _col("Session medium, same origin as source. Default (none).")
    campaign: str | None = _col("Session campaign name, same origin as source. Default (not set).")
    campaign_id: str | None = _col("Session campaign ID, same origin as source.")
    default_channel_group: str | None = _col("GA4 default channel group of the session (last-click).")
    primary_channel_group: str | None = _col("GA4 primary channel group of the session (last-click).")
    google_ads_campaign_id: str | None = _col("Google Ads campaign ID of the session's last click.")
    google_ads_campaign_name: str | None = _col("Google Ads campaign name of the session's last click.")
    manual_content: str | None = _col("Manual campaign content (utm_content) of the session, same origin as source.")
    session_traffic_source_last_click: dict[str, Any] | None = _col(
        "Full GA4 last-click attribution record of the session (first non-null by event time)."
    )
    purchases: int | None = _col("Number of purchase events in the session.")
    transactions: int | None = _col("Distinct transaction IDs of the session's purchase events.")
    revenue: float | None = _col(
        "Sum over the session's distinct transactions of the first purchase event's purchase_revenue; 0 when none."
    )
