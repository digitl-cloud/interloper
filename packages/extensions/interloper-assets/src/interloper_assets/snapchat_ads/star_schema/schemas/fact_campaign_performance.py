import datetime as dt

from interloper import Schema
from interloper.semantics import dimension, metric
from pydantic import Field


class FactCampaignPerformance(Schema):
    date: dt.date | None = Field(
        default=None,
        description="The report day, in the account's timezone.",
        json_schema_extra=dimension(comparable=True),
    )
    account_id: str | None = Field(
        default=None,
        description="Ad account id, the key the account dimension joins on.",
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
        default=None,
        description="Swipe-ups on the ads, Snapchat's click.",
        json_schema_extra=metric(unit="count", comparable=True),
    )
    cost: float | None = Field(
        default=None,
        description="Amount spent, in the account currency.",
        json_schema_extra=metric(unit="money", comparable=True),
    )
    currency: str | None = Field(
        default=None,
        description="Currency of every amount in the row; NULL until an ad accounts entity is collected.",
        json_schema_extra=dimension(comparable=True),
    )
    purchases: int | None = Field(
        default=None,
        description="Snapchat purchase conversions under its default attribution (28-day swipe, 1-day view).",
        json_schema_extra=metric(unit="count", comparable=True),
    )
    revenue: float | None = Field(
        default=None,
        description="Value of the purchase conversions, in the account currency.",
        json_schema_extra=metric(unit="money", comparable=True),
    )
