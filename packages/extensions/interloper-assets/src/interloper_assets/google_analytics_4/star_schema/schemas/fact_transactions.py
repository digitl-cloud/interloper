import datetime as dt
from typing import Any

from interloper.schema import Schema
from pydantic import Field


def _col(description: str) -> Any:
    return Field(default=None, description=description)


class FactTransactions(Schema):
    """One transaction per row, under the day of its first purchase; refunds are in fact_refunds. One table per property."""

    property_id: str | None = _col("GA4 property ID.")
    transaction_key: str | None = _col(
        "property_id.transaction_id. Unique in the table. Purchases with transaction_id NULL, '' or '(not set)' have no row."
    )
    transaction_id: str | None = _col("ecommerce.transaction_id.")
    transaction_date: dt.date | None = _col(
        "event_date of the first purchase event of the transaction; a transaction ID sent again within 7 days keeps this date. Partition column."
    )
    first_purchase_at: dt.datetime | None = _col(
        "Time (UTC) of the first purchase event, ordered by event_at then event_key."
    )
    session_key: str | None = _col("Session of the first purchase event.")
    user_pseudo_id: str | None = _col("user_pseudo_id of the first purchase event.")
    user_id: str | None = _col("user_id of the first purchase event.")
    revenue: float | None = _col(
        "ecommerce.purchase_revenue of the first purchase event (duplicates never add revenue); NULL for NaN. Net revenue: revenue minus the sum of the transaction's refund_value in fact_refunds."
    )
    revenue_in_usd: float | None = _col("ecommerce.purchase_revenue_in_usd of the first purchase event; NULL for NaN.")
    tax: float | None = _col("ecommerce.tax_value of the first purchase event; NULL for NaN.")
    shipping: float | None = _col("ecommerce.shipping_value of the first purchase event; NULL for NaN.")
    currency: str | None = _col("Event parameter currency of the first purchase event.")
    coupon: str | None = _col("Event parameter coupon of the first purchase event.")
    affiliation: str | None = _col("Event parameter affiliation of the first purchase event.")
    payment_type: str | None = _col("Event parameter payment_type of the first purchase event.")
    shipping_tier: str | None = _col("Event parameter shipping_tier of the first purchase event.")
    item_count: int | None = _col(
        "Number of entries in the items array of the first purchase event (rows in fact_items for that event)."
    )
    purchase_event_count: int | None = _col(
        "Diagnostic: purchase events with this transaction_key within 7 days of transaction_date (more than 1 means duplicates)."
    )
    distinct_users: int | None = _col("Diagnostic: distinct user_pseudo_id over those purchase events.")
    distinct_sessions: int | None = _col("Diagnostic: distinct session_key over those purchase events.")
    distinct_timestamps: int | None = _col("Diagnostic: distinct event_at over those purchase events.")
