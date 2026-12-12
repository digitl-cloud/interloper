import datetime as dt
from typing import Any

from interloper.schema import Schema
from pydantic import Field


def _col(description: str) -> Any:
    return Field(default=None, description=description)


class QualityDaily(Schema):
    """One row per event_date with events: volumes and personal-data counts of fact_events; one table per property."""

    property_id: str | None = _col("GA4 property ID.")
    event_date: dt.date | None = _col(
        "Event date (GA4 property reporting time zone), as in fact_events. One row per date with events. Partition column."
    )
    events: int | None = _col("Number of events of the date in fact_events (COUNT(*)).")
    users: int | None = _col(
        "Distinct user_pseudo_id with an event on the date; events without user_pseudo_id are not counted."
    )
    sessions: int | None = _col(
        "Distinct session_key with an event on the date; a session over midnight counts on both dates. Events without session_key are not counted."
    )
    page_views: int | None = _col("page_view events of the date.")
    sessions_with_start: int | None = _col("Distinct session_key that has a session_start event on the date.")
    sessions_with_page_view: int | None = _col(
        "Distinct session_key that has a page_view or screen_view event on the date."
    )
    pii_email_events: int | None = _col(
        "Events of the date whose page_location, page_referrer or link_url contains an email address (plain or %40). Count only, the value is not stored."
    )
    pii_contact_param_events: int | None = _col(
        "Events of the date whose page_location, page_referrer or link_url has a contact parameter with a value (email, first_name, last_name, street and similar; phone, tel, mobile with a number-like value). A mailto: link target is ignored. Count only."
    )
    pii_credential_events: int | None = _col(
        "Events of the date whose page_location, page_referrer or link_url has a non-empty password or token parameter. Count only."
    )
    pii_example_page: str | None = _col(
        "The page of one matching event (smallest value): page_location in lower case without query string and fragment, email addresses replaced by <email>. NULL when no event matches or the event has no page_location."
    )
    event_counts: list[dict[str, Any]] | None = _col("Events per event_name on the date, ordered by event_name.")
