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
    account_id: str | None = Field(default=None, description="Advertiser the campaign belongs to.")
    campaign_name: str | None = Field(
        default=None, description="Campaign name.", json_schema_extra=dimension(comparable=True)
    )
    status: str | None = Field(
        default=None,
        description="Configured status (ENABLE, DISABLE); entity rows only.",
        json_schema_extra=dimension(comparable=False),
    )
    objective: str | None = Field(
        default=None, description="Objective type; entity rows only.", json_schema_extra=dimension(comparable=False)
    )
    campaign_type: str | None = Field(
        default=None, description="Campaign type; entity rows only.", json_schema_extra=dimension(comparable=False)
    )
    budget: float | None = Field(default=None, description="Budget, in the account currency; entity rows only.")
    budget_type: str | None = Field(default=None, description="Budget mode; entity rows only.")
    created_at: dt.datetime | None = Field(default=None, description="When the campaign was created; entity rows only.")
    updated_at: dt.datetime | None = Field(
        default=None, description="When the campaign was last changed; entity rows only."
    )
    as_of_date: dt.date | None = Field(default=None, description="Day of the row this dimension was taken from.")
    effective_status: str | None = Field(
        default=None, description="Status after TikTok's own checks (secondary status); entity rows only."
    )
