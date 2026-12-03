import datetime as dt

from interloper import Schema
from interloper.semantics import dimension
from pydantic import Field


class DimAccounts(Schema):
    account_id: str | None = Field(
        default=None,
        description="Advertiser id, the key the facts join on.",
        json_schema_extra=dimension(comparable=True),
    )
    account_name: str | None = Field(
        default=None,
        description="NULL until an advertisers entity is collected.",
        json_schema_extra=dimension(comparable=True),
    )
    currency: str | None = Field(
        default=None, description="Currency of the advertiser's amounts.", json_schema_extra=dimension(comparable=True)
    )
    timezone: str | None = Field(default=None, description="NULL until an advertisers entity is collected.")
    as_of_date: dt.date | None = Field(default=None, description="Day of the row this dimension was taken from.")
