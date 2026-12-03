"""Campaign semantic layer: the organisation's own campaign groups and exclusions, edited in the app."""

from __future__ import annotations

import interloper as il

from interloper_assets.campaign.semantic_layer.schemas import CampaignGroups


@il.source(tags=["Analytics"], icon="carbon:category", maturity="alpha", dataset="campaign")
class CampaignSemanticLayer(il.Source):
    """The organisation's own semantic layer over its advertising data.

    Campaign names follow each team's conventions, not the platforms'. This
    source holds the organisation's rules for reading them: a campaign whose
    name contains a pattern belongs to that pattern's campaign group, the
    same group on every platform, so spend and results compare across
    platforms by what the campaigns are for. A rule can also exclude its
    campaigns (tests, internal or brand-safety campaigns) from every number.

    The rules are edited in the app and take effect on the next question
    asked of the data, with nothing to deploy.
    """

    @il.reference(editable=True, schema=CampaignGroups)
    def campaign_groups(self) -> None:
        """Campaign groups and exclusions, one rule per row.

        A campaign belongs to the group of the first rule whose pattern its
        name contains, case-insensitively, the lowest priority first; a
        campaign no rule matches is Ungrouped. A campaign that any rule marked
        as exclude matches is left out of every number.
        """
