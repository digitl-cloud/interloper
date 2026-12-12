import datetime as dt
from typing import Any

from interloper.schema import Schema
from pydantic import Field


def _col(description: str) -> Any:
    return Field(default=None, description=description)


class FactRefunds(Schema):
    """One refund event per row, with the transaction it refunds; one table per property."""

    property_id: str | None = _col("GA4 property ID.")
    transaction_key: str | None = _col(
        "property_id.transaction_id of the refund, the same key as fact_transactions.transaction_key; refunds without a usable transaction_id have no row."
    )
    transaction_id: str | None = _col("ecommerce.transaction_id of the refund.")
    event_key: int | None = _col("event_key of the refund event in fact_events.")
    event_date: dt.date | None = _col(
        "Date of the events_YYYYMMDD shard of the refund (property time zone). Partition column."
    )
    event_at: dt.datetime | None = _col("Time of the refund event (UTC).")
    session_key: str | None = _col("Session of the refund event; NULL for cookieless events.")
    user_pseudo_id: str | None = _col("user_pseudo_id of the refund event.")
    user_id: str | None = _col("user_id of the refund event.")
    refund_value: float | None = _col(
        "ecommerce.refund_value of the event; NULL when not sent or NaN. Net revenue of a transaction: its revenue minus the sum of its refunds."
    )
    refund_value_in_usd: float | None = _col("ecommerce.refund_value_in_usd of the event; NULL when not sent or NaN.")
    currency: str | None = _col("Event parameter currency of the refund event.")
    item_count: int | None = _col(
        "Number of entries in the items array of the refund event (a partial refund lists the refunded items)."
    )
