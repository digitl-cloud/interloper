import datetime as dt

from interloper import Schema
from interloper.semantics import dimension, metric
from pydantic import Field


class FactCampaignPerformance(Schema):
    date: dt.date | None = Field(
        default=None,
        description=(
            "The report day, in the campaign's Bing time zone: its account's (dim_accounts.timezone) "
            "unless the campaign was created in another."
        ),
        json_schema_extra=dimension(comparable=True),
    )
    account_id: str | None = Field(
        default=None,
        description="Account id, the key the account dimension joins on.",
        json_schema_extra=dimension(comparable=True),
    )
    campaign_id: str | None = Field(
        default=None,
        description="Campaign id, the key the campaign dimension joins on.",
        json_schema_extra=dimension(comparable=True),
    )
    impressions: int | None = Field(
        default=None, description="Times the ads were shown.", json_schema_extra=metric(unit="count", comparable=True)
    )
    clicks: int | None = Field(
        default=None, description="Clicks on the ads.", json_schema_extra=metric(unit="count", comparable=True)
    )
    cost: float | None = Field(
        default=None,
        description="Amount spent, in the account currency.",
        json_schema_extra=metric(unit="money", comparable=True),
    )
    currency: str | None = Field(
        default=None, description="Currency of every amount in the row.", json_schema_extra=dimension(comparable=True)
    )
    conversions: int | None = Field(
        default=None,
        description="Bing conversions: the conversion goals the advertiser counts in Conversions.",
        json_schema_extra=metric(unit="count", comparable=False),
    )
    conversion_value: float | None = Field(
        default=None,
        description="Revenue of the conversions, in currency.",
        json_schema_extra=metric(unit="money", comparable=False),
    )
