"""Campaign semantic layer: the organisation's own metric definitions, edited in the app."""

from __future__ import annotations

import interloper as il

from interloper_assets.campaign.semantic_layer.schemas import MetricDefinitions


@il.source(tags=["Analytics"], icon="carbon:category", maturity="alpha", dataset="campaign")
class CampaignSemanticLayer(il.Source):
    """The organisation's own semantic layer over its advertising data.

    Interloper's vocabulary says what each platform's numbers mean and
    refuses to compare numbers that mean different things. This source
    holds what the organisation itself defines on top: which of a
    platform's own metrics count as a vocabulary metric (Bing conversions
    counted as purchases, so revenue and ROAS compare across platforms),
    and its own KPIs, such as cost per order.

    Definitions add meaning; they never override the vocabulary or its
    safety rules. A definition cannot replace a metric a platform already
    publishes, mixed currencies are still refused, and every answer that
    relies on a definition says so. They are edited in the app and take
    effect on the next question asked of the data, with nothing to deploy.
    """

    # The definitions apply to these facts at question time; a reference never reads its upstream, so the relation
    # only places the layer after the star schemas in the organisation's lineage.
    @il.reference(
        editable=True,
        schema=MetricDefinitions,
        relations={
            "fact_campaign_performance": il.Relation("asset", "*.fact_campaign_performance", many=True, optional=True)
        },
    )
    def metric_definitions(self) -> None:
        """The organisation's metric definitions, one per row.

        A mapping row (kind mapping) counts a platform's own metric as a
        vocabulary metric that platform does not publish, in the same unit:
        platform bing_ads, source_metric conversions, metric purchases. A
        metric row (kind metric) defines a KPI as numerator / denominator,
        multiplied by scale: metric cost_per_order, numerator cost,
        denominator purchases. A row that breaks a rule is skipped and
        reported to the assistant, and never stops a question.
        """
