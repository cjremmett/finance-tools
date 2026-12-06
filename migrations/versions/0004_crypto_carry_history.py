"""Store Bitcoin carry history and the threshold alert state.

Revision ID: 0004
Revises: 0003
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0004"
down_revision: str | Sequence[str] | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SCHEMA = "crypto_carry"


def upgrade() -> None:
    op.execute(sa.schema.CreateSchema(SCHEMA))
    op.create_table(
        "carry_yield",
        sa.Column("observed_at", sa.DateTime(timezone=True), primary_key=True),
        sa.Column("product_id", sa.String(64), primary_key=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("spot_price", sa.Numeric(), nullable=False),
        sa.Column("yield_percent", sa.Numeric(), nullable=False),
        sa.Column("direction", sa.String(8), nullable=False),
        schema=SCHEMA,
    )
    state = op.create_table(
        "alert_state",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=False),
        sa.Column("armed", sa.Boolean(), nullable=False),
        sa.Column("last_observed_at", sa.DateTime(timezone=True)),
        sa.Column("pending_run_id", sa.String(255)),
        sa.Column("pending_message", sa.Text()),
        schema=SCHEMA,
    )
    op.bulk_insert(state, [{"id": 1, "armed": True}])


def downgrade() -> None:
    op.drop_table("alert_state", schema=SCHEMA)
    op.drop_table("carry_yield", schema=SCHEMA)
    op.execute(sa.schema.DropSchema(SCHEMA))
