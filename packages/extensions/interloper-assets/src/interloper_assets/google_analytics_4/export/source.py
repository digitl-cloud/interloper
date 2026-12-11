"""GA4 export: the BigQuery export of a Google Analytics 4 property, referenced where it lands."""

from __future__ import annotations

import interloper as il

from interloper_assets.google_analytics_4.export import schemas


@il.source(
    tags=["Analytics"],
    icon="logos:google-analytics",
    maturity="alpha",
    relations={"destinations": il.Relation("destination", "bigquery_destination", many=True, optional=True)},
)
class GoogleAnalytics4Export(il.Source):
    """The BigQuery export of a Google Analytics 4 property.

    Google writes the export itself, one ``events_YYYYMMDD`` table per day in
    the ``analytics_<property id>`` dataset of the project the property
    exports to. ``events`` references those tables, which are read and never
    written; the GA4 star schema builds its stored facts from them, so no
    query reads the export directly. The source binds BigQuery destinations
    only, since the sharded export exists nowhere else.
    """

    property_id: str = il.InputField(
        description="The GA4 property id; the export lands in the dataset analytics_<property id>",
        discriminator=True,
    )

    @il.reference(table="events_*", dataset="analytics_{property_id}", schema=schemas.Events, tags=["Event"])  # noqa: RUF027
    def events(self) -> None:
        """The property's raw export: one events_YYYYMMDD table per day, read and never written."""
