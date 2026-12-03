import datetime as dt

from interloper import Schema
from interloper.semantics import dimension, metric
from pydantic import Field


class FactCampaignPerformance(Schema):
    date: dt.date | None = Field(
        default=None,
        description="The report day, in the profile's timezone.",
        json_schema_extra=dimension(comparable=True),
    )
    account_id: str | None = Field(
        default=None,
        description="Profile id, the key the account dimension joins on.",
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
        description="Amount spent, in the profile's currency.",
        json_schema_extra=metric(unit="money", comparable=True),
    )
    currency: str | None = Field(
        default=None, description="Currency of every amount in the row.", json_schema_extra=dimension(comparable=True)
    )
    conversions: int | None = Field(
        default=None,
        description="Purchases attributed within 14 days of a click, as each ad product's campaign report counts them.",
        json_schema_extra=metric(unit="count", comparable=False),
    )
    conversion_value: float | None = Field(
        default=None,
        description="Sales attributed within 14 days of a click, in the profile's currency.",
        json_schema_extra=metric(unit="money", comparable=False),
    )
    purchases: int | None = Field(
        default=None,
        description="Purchases attributed within 14 days of a click, as each ad product's campaign report counts them.",
        json_schema_extra=metric(unit="count", comparable=True),
    )
    revenue: float | None = Field(
        default=None,
        description="Sales attributed within 14 days of a click, in the profile's currency.",
        json_schema_extra=metric(unit="money", comparable=True),
    )
    campaign_type: str | None = Field(
        default=None, description="The ad product: sponsored_products, sponsored_brands or sponsored_display."
    )
