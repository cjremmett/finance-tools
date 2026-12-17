"""Save Kalshi daily P&L baselines and pending Discord messages."""

import sqlalchemy as sa
from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "account_statements",
        sa.Column("run_id", sa.String(255), primary_key=True),
        sa.Column(
            "observed_at", sa.DateTime(timezone=True), nullable=False, index=True
        ),
        sa.Column("market_pnl", sa.JSON(), nullable=False),
        sa.Column("pending_messages", sa.JSON(), nullable=False),
        schema="kalshi_markets",
    )


def downgrade() -> None:
    op.drop_table("account_statements", schema="kalshi_markets")
