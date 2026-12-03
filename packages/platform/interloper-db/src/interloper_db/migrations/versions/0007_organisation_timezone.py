"""Give an organisation a timezone, the zone its days are counted in.

Relative date ranges ("last 7 days") count back from today in the
organisation's zone. Existing organisations take ``Europe/Berlin``, the
column's default.

Revision ID: 0007
Revises: 0006
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    # A table created at this head already carries the column.
    columns = {column["name"] for column in sa.inspect(op.get_bind()).get_columns("organisations")}
    if "timezone" not in columns:
        op.add_column(
            "organisations",
            sa.Column("timezone", sa.String(), nullable=False, server_default="Europe/Berlin"),
        )


def downgrade() -> None:
    op.drop_column("organisations", "timezone")
