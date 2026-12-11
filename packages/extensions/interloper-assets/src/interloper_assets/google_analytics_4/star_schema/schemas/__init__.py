"""Schemas of the GA4 star schema source."""

from interloper_assets.google_analytics_4.star_schema.schemas.dim_properties import DimProperties
from interloper_assets.google_analytics_4.star_schema.schemas.dim_users import DimUsers
from interloper_assets.google_analytics_4.star_schema.schemas.fact_events import FactEvents
from interloper_assets.google_analytics_4.star_schema.schemas.fact_items import FactItems
from interloper_assets.google_analytics_4.star_schema.schemas.fact_page_views import FactPageViews
from interloper_assets.google_analytics_4.star_schema.schemas.fact_refunds import FactRefunds
from interloper_assets.google_analytics_4.star_schema.schemas.fact_sessions import FactSessions
from interloper_assets.google_analytics_4.star_schema.schemas.fact_transactions import FactTransactions
from interloper_assets.google_analytics_4.star_schema.schemas.quality_daily import QualityDaily

__all__ = [
    "DimProperties",
    "DimUsers",
    "FactEvents",
    "FactItems",
    "FactPageViews",
    "FactRefunds",
    "FactSessions",
    "FactTransactions",
    "QualityDaily",
]
