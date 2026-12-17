"""Keep Kalshi liquidity incentive snapshots and resumable reports."""

import sqlalchemy as sa
from alembic import op

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "incentive_reports",
        sa.Column("run_id", sa.String(255), primary_key=True),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False, index=True),
        sa.Column("periods", sa.JSON(), nullable=False),
        sa.Column("messages", sa.JSON(), nullable=False),
        sa.Column("csv_content", sa.Text(), nullable=False),
        sa.Column("next_batch", sa.Integer(), nullable=False),
        schema="kalshi_markets",
    )


def downgrade() -> None:
    op.drop_table("incentive_reports", schema="kalshi_markets")
