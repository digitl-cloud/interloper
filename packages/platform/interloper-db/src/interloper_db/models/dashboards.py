"""Dashboards: an organisation's named sets of widgets, each a chart over a recipe."""

from datetime import datetime
from typing import Any, ClassVar
from uuid import UUID

from sqlalchemy import Index
from sqlmodel import Column, SQLModel, text
from sqlmodel import Field as SQLField

from interloper_db.models.columns import PortableJSON, timestamp_column


class Dashboard(SQLModel, table=True):
    """One dashboard of an organisation.

    ``widgets`` is a list of ``{id, title, chart, recipe}`` objects: ``chart``
    is how a client draws the result (``kpi``, ``line``, ``bar``, ``table``,
    or ``lineage``: the tree explaining the recipe's one metric) and ``recipe``
    the toolkit recipe it reruns. The list is replaced whole on every change,
    so the column stays one JSON document.
    """

    __tablename__: ClassVar[str] = "dashboards"
    __table_args__: ClassVar[tuple[Any, ...]] = (Index("ix_dashboards_org_updated", "org_id", "updated_at"),)

    id: UUID = SQLField(
        default=None,
        primary_key=True,
        sa_column_kwargs={"server_default": text("gen_random_uuid()")},
    )
    org_id: UUID = SQLField(foreign_key="organisations.id")
    name: str
    widgets: list[Any] = SQLField(default_factory=list, sa_column=Column(PortableJSON, nullable=False))
    created_by: UUID | None = SQLField(default=None, foreign_key="profiles.id")
    created_at: datetime | None = timestamp_column()
    updated_at: datetime | None = timestamp_column(onupdate=text("CURRENT_TIMESTAMP"))
