import datetime as dt
from typing import Any

from interloper.schema import Schema
from pydantic import Field


def _col(description: str) -> Any:
    return Field(default=None, description=description)


class FactItems(Schema):
    """One row per event and entry of its items array; one table per property."""

    property_id: str | None = _col("GA4 property ID.")
    event_key: int | None = _col("event_key of the event in fact_events that carries the item.")
    session_key: str | None = _col("Session of the event; NULL for cookieless events.")
    transaction_key: str | None = _col(
        "property_id.transaction_id of the event (any event name); NULL when transaction_id is NULL, '' or '(not set)'."
    )
    event_date: dt.date | None = _col("Date of the events_YYYYMMDD shard (property time zone). Partition column.")
    event_name: str | None = _col("GA4 event name (view_item, add_to_cart, purchase, refund, ...).")
    item_index: int | None = _col("Position of the item in the event's items array (0-based offset).")
    item_id: str | None = _col("items.item_id.")
    item_name: str | None = _col("items.item_name.")
    item_brand: str | None = _col("items.item_brand.")
    item_variant: str | None = _col("items.item_variant.")
    item_category: str | None = _col("items.item_category.")
    item_category2: str | None = _col("items.item_category2.")
    item_category3: str | None = _col("items.item_category3.")
    item_category4: str | None = _col("items.item_category4.")
    item_category5: str | None = _col("items.item_category5.")
    item_list_id: str | None = _col("items.item_list_id.")
    item_list_name: str | None = _col("items.item_list_name.")
    item_list_index: str | None = _col("items.item_list_index (a STRING in the export).")
    price: float | None = _col("items.price (currency of the event).")
    quantity: int | None = _col("items.quantity.")
    item_revenue: float | None = _col("items.item_revenue (GA4 fills it for purchase events).")
    item_refund: float | None = _col("items.item_refund (refund events).")
    coupon: str | None = _col("items.coupon (item level; the event level coupon is in fact_events.coupon).")
    affiliation: str | None = _col("items.affiliation.")
    location_id: str | None = _col("items.location_id.")
    promotion_id: str | None = _col("items.promotion_id.")
    promotion_name: str | None = _col("items.promotion_name.")
    creative_name: str | None = _col("items.creative_name.")
    creative_slot: str | None = _col("items.creative_slot.")
    currency: str | None = _col("Event parameter currency of the event that carries the item.")
    item_params: list[dict[str, Any]] | None = _col(
        "items.item_params, unchanged: the item's custom parameters (key and typed value)."
    )
