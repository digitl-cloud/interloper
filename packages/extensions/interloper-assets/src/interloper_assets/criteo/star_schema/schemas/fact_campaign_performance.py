import datetime as dt

from interloper import Schema
from interloper.semantics import dimension, metric
from pydantic import Field


class FactCampaignPerformance(Schema):
    date: dt.date | None = Field(
        default=None,
        description="The report day as Criteo reports it, in the time zone the advertiser's source sets (UTC unless set).",
        json_schema_extra=dimension(comparable=True),
    )
    account_id: str | None = Field(
        default=None,
        description="Advertiser id, the key the account dimension joins on.",
        json_schema_extra=dimension(comparable=True),
    )
    campaign_id: str | None = Field(
        default=None,
        description="Campaign id, the key the campaign dimension joins on.",
        json_schema_extra=dimension(comparable=True),
    )
    impressions: int | None = Field(
        default=None, description="Displays of the ads.", json_schema_extra=metric(unit="count", comparable=True)
    )
    clicks: int | None = Field(
        default=None, description="Clicks on the ads.", json_schema_extra=metric(unit="count", comparable=True)
    )
    cost: float | None = Field(
        default=None,
        description="Amount the advertiser spent, in currency.",
        json_schema_extra=metric(unit="money", comparable=True),
    )
    currency: str | None = Field(
        default=None,
        description="Currency of every amount in the row: EUR, the currency the reports are requested in.",
        json_schema_extra=dimension(comparable=True),
    )
    conversions: int | None = Field(
        default=None,
        description="Criteo sales, its primary conversion, under the advertiser's own attribution setting.",
        json_schema_extra=metric(unit="count", comparable=False),
    )
    conversion_value: float | None = Field(
        default=None,
        description="Revenue of the sales, in currency.",
        json_schema_extra=metric(unit="money", comparable=False),
    )
    purchases: int | None = Field(
        default=None,
        description="Criteo sales under the advertiser's own attribution setting; same as conversions.",
        json_schema_extra=metric(unit="count", comparable=True),
    )
    revenue: float | None = Field(
        default=None,
        description="Revenue of the sales, in currency.",
        json_schema_extra=metric(unit="money", comparable=True),
    )
