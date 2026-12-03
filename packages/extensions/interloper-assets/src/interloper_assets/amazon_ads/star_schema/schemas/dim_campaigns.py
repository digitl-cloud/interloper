import datetime as dt

from interloper import Schema
from interloper.semantics import dimension
from pydantic import Field


class DimCampaigns(Schema):
    campaign_id: str | None = Field(
        default=None,
        description="Campaign id, the key the facts join on.",
        json_schema_extra=dimension(comparable=True),
    )
    account_id: str | None = Field(default=None, description="Profile the campaign belongs to.")
    campaign_name: str | None = Field(
        default=None, description="Campaign name.", json_schema_extra=dimension(comparable=True)
    )
    status: str | None = Field(
        default=None,
        description="Campaign state, upper case: the entity's, else the latest campaign report's.",
        json_schema_extra=dimension(comparable=False),
    )
    campaign_type: str | None = Field(
        default=None,
        description="The ad product: sponsored_products, sponsored_brands or sponsored_display.",
        json_schema_extra=dimension(comparable=False),
    )
    budget: float | None = Field(default=None, description="Campaign budget, in the profile's currency.")
    budget_type: str | None = Field(
        default=None,
        description="Budget type, upper case: the entity's, else the latest campaign report's; "
        "NULL on Sponsored Display report rows, which carry none.",
    )
    start_date: dt.date | None = Field(
        default=None, description="NULL until a campaigns entity is collected; the campaign reports carry no schedule."
    )
    end_date: dt.date | None = Field(
        default=None, description="NULL until a campaigns entity is collected; the campaign reports carry no schedule."
    )
    created_at: dt.datetime | None = Field(default=None, description="NULL until a campaigns entity is collected.")
    updated_at: dt.datetime | None = Field(default=None, description="NULL until a campaigns entity is collected.")
    as_of_date: dt.date | None = Field(default=None, description="Day of the row this dimension was taken from.")
