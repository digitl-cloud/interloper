import datetime as dt
from typing import Any

from interloper.schema import Schema
from pydantic import Field


def _col(description: str) -> Any:
    return Field(default=None, description=description)


class DimProperties(Schema):
    """The GA4 property this star schema covers, as configured: one row."""

    property_id: str | None = _col("GA4 property ID.")
    raw_dataset: str | None = _col("The project and dataset of the GA4 export the tables are built from.")
    timezone: str | None = _col(
        "IANA time zone of the property, as configured on the star schema: event_at_local follows it; NULL when none is set."
    )
    start_date: dt.date | None = _col("First day built (the star schema's start); NULL means no lower bound.")
    table_location: str | None = _col("The project and dataset that hold the property's tables.")
