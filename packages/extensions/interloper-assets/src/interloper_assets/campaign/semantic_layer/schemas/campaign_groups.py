from interloper import Schema
from pydantic import Field


class CampaignGroups(Schema):
    pattern: str | None = Field(
        default=None, description="Text matched case-insensitively inside the campaign name; an empty one matches none."
    )
    campaign_group: str | None = Field(
        default=None, description="The group a campaign whose name contains the pattern belongs to."
    )
    exclude: bool | None = Field(
        default=None, description="Whether campaigns whose name contains the pattern are left out of every number."
    )
    priority: int | None = Field(
        default=None, description="Rank among patterns matching the same campaign: the lowest wins, empty ranks last."
    )
