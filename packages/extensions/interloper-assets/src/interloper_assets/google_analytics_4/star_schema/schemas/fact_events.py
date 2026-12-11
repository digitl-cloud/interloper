import datetime as dt
from typing import Any

from interloper.schema import Schema
from pydantic import Field


def _col(description: str) -> Any:
    return Field(default=None, description=description)


class FactEvents(Schema):
    """One GA4 event per row, exact duplicate export rows dropped; one table per property.

    Columns follow the GA4 Dataform template (ga4_core 0.8.0). Parameters the
    property promotes to typed columns (``ep_<name>``, ``up_<name>``) come
    after the declared columns and depend on the star schema's configuration.
    """

    property_id: str | None = _col("GA4 property ID.")
    stream_id: str | None = _col("GA4 data stream ID.")
    platform: str | None = _col("Stream platform (WEB, ANDROID, IOS).")
    event_date: dt.date | None = _col(
        "Date of the events_YYYYMMDD shard, in the property's reporting time zone. Partition column."
    )
    event_at: dt.datetime | None = _col("Event time (event_timestamp) in UTC.")
    event_at_local: dt.datetime | None = _col("Event time in the property's time zone; NULL when none is configured.")
    event_name: str | None = _col("GA4 event name.")
    event_key: int | None = _col(
        "Unique event key: FARM_FINGERPRINT of property, stream, user_pseudo_id, timestamp, name and batch fields; "
        "distinct events sharing that key get an ordinal suffix."
    )
    session_key: str | None = _col(
        "property_id.stream_id.user_pseudo_id.ga_session_id; NULL when ga_session_id or user_pseudo_id is NULL."
    )
    user_key: str | None = _col("property_id.user_pseudo_id; NULL when user_pseudo_id is NULL.")
    user_pseudo_id: str | None = _col("GA4 device or browser ID; NULL for cookieless events.")
    user_id: str | None = _col("User ID set by the site or app, if any.")
    user_first_touch_at: dt.datetime | None = _col(
        "user_first_touch_timestamp of the export (when GA4 first saw the user), in UTC."
    )
    ga_session_id: int | None = _col("Event parameter ga_session_id (the session start, in Unix seconds).")
    ga_session_number: int | None = _col("Event parameter ga_session_number.")
    page_location: str | None = _col("Event parameter page_location (full URL).")
    page_referrer: str | None = _col("Event parameter page_referrer.")
    page_title: str | None = _col("Event parameter page_title.")
    session_engaged: int | None = _col("Event parameter session_engaged (1 when the session is engaged).")
    engagement_time_msec: int | None = _col("Event parameter engagement_time_msec.")
    firebase_screen: str | None = _col("Event parameter firebase_screen (app screen name).")
    firebase_screen_class: str | None = _col("Event parameter firebase_screen_class.")
    search_term: str | None = _col("Event parameter search_term (GA4 site search), as sent.")
    percent_scrolled: int | None = _col("Event parameter percent_scrolled (scroll events).")
    link_url: str | None = _col("Event parameter link_url (click events).")
    link_domain: str | None = _col("Event parameter link_domain (click events).")
    outbound: str | None = _col("Event parameter outbound (click events, 'true' for outbound links).")
    file_name: str | None = _col("Event parameter file_name (file_download events).")
    file_extension: str | None = _col("Event parameter file_extension (file_download events).")
    video_title: str | None = _col("Event parameter video_title (video events).")
    video_percent: int | None = _col("Event parameter video_percent (video events).")
    method: str | None = _col("Event parameter method (login, sign_up and share events).")
    content_type: str | None = _col("Event parameter content_type (select_content and share events).")
    currency: str | None = _col("Event parameter currency (ecommerce events).")
    coupon: str | None = _col("Event parameter coupon (ecommerce events).")
    payment_type: str | None = _col("Event parameter payment_type (add_payment_info events).")
    shipping_tier: str | None = _col("Event parameter shipping_tier (add_shipping_info events).")
    traffic_type: str | None = _col(
        "Event parameter traffic_type, set by GA4's internal traffic rules (usually 'internal'); "
        "filter on it to leave internal traffic out."
    )
    page_path: str | None = _col(
        "Path of page_location without scheme, host, query and fragment; firebase_screen for app events."
    )
    device: dict[str, Any] | None = _col("GA4 device record, unchanged.")
    geo: dict[str, Any] | None = _col("GA4 geo record, unchanged.")
    app_info: dict[str, Any] | None = _col("GA4 app_info record, unchanged.")
    ecommerce: dict[str, Any] | None = _col("GA4 ecommerce record, unchanged.")
    items: list[dict[str, Any]] | None = _col("GA4 items array, unchanged.")
    session_traffic_source_last_click: dict[str, Any] | None = _col("GA4 session last-click attribution record.")
    collected_traffic_source: dict[str, Any] | None = _col("GA4 collected traffic source of the event.")
    traffic_source: dict[str, Any] | None = _col("GA4 first-user traffic source, unchanged.")
    privacy_info: dict[str, Any] | None = _col("GA4 consent state of the event, unchanged.")
    batch_page_id: int | None = _col("GA4 batch_page_id.")
    batch_ordering_id: int | None = _col("GA4 batch_ordering_id.")
    batch_event_index: int | None = _col("GA4 batch_event_index.")
    event_value_in_usd: float | None = _col("GA4 event_value_in_usd: the value param converted to USD.")
    is_active_user: bool | None = _col("GA4 is_active_user: true when GA4 counts the user as active for this event.")
    event_previous_at: dt.datetime | None = _col("event_previous_timestamp of the export, in UTC.")
    event_original_occurrence_at: dt.datetime | None = _col(
        "event_original_occurrence_timestamp of the export (when an event sent later really happened), in UTC."
    )
    event_server_timestamp_offset: int | None = _col("GA4 event_server_timestamp_offset, in microseconds.")
    event_bundle_sequence_id: int | None = _col("GA4 event_bundle_sequence_id: sequence number of the upload bundle.")
    user_ltv: dict[str, Any] | None = _col("GA4 user lifetime value record (revenue, currency), unchanged.")
    publisher: dict[str, Any] | None = _col("GA4 publisher record (ad revenue of app ad events), unchanged.")
    event_dimensions: dict[str, Any] | None = _col("GA4 event_dimensions record (hostname), unchanged.")
    event_params_extra: list[dict[str, Any]] | None = _col(
        "Event parameters without a column of their own, plus promoted ones whose value does not fit the column "
        "type (that column is then NULL); double_value holds double or float values."
    )
    user_properties_extra: list[dict[str, Any]] | None = _col(
        "User properties without an up_ column, plus configured ones whose value does not fit the column type; "
        "set_timestamp_micros is when the property was last set."
    )
