from typing import Literal

from interloper import Schema
from pydantic import Field


class MetricDefinitions(Schema):
    kind: Literal["mapping", "metric"] | None = Field(
        default=None,
        description="mapping (a platform's own metric counted as a vocabulary metric) or metric (an organisation KPI).",
    )
    platform: str | None = Field(
        default=None, description="Mapping only: the platform the mapping applies to, such as bing_ads."
    )
    source_metric: str | None = Field(
        default=None, description="Mapping only: the platform's own metric, such as conversions."
    )
    metric: str | None = Field(
        default=None,
        description=(
            "Mapping: the vocabulary metric it counts as, such as purchases. "
            "Metric: the KPI's name in snake_case, such as cost_per_order."
        ),
    )
    label: str | None = Field(default=None, description="How the metric is shown, such as Cost per order.")
    numerator: str | None = Field(default=None, description="Metric only: the summed metric divided, such as cost.")
    denominator: str | None = Field(
        default=None, description="Metric only: the summed metric it is divided by, such as purchases."
    )
    scale: float | None = Field(
        default=None,
        description="Metric only: the ratio is multiplied by it, such as 100 for a percentage; empty is 1.",
    )
    description: str | None = Field(default=None, description="What the definition means for the organisation.")
