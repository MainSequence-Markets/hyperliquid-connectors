"""Add an optional sealed credential per account. Keep existing mainnet identities."""

import sqlalchemy as sa
from alembic import op

revision = "hl0002"
down_revision = "hl0001"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "hyperliquid__api_wallets",
        sa.Column(
            "account", sa.Text(), sa.ForeignKey("hyperliquid__bindings.uid"), primary_key=True
        ),
        sa.Column("agent", sa.Text(), nullable=False),
        sa.Column("envelope", sa.Text(), nullable=False),
    )


def downgrade():
    op.drop_table("hyperliquid__api_wallets")
