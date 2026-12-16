"""Drop unused wallet relationships storage.

Revision ID: 005_drop_wallet_relationships
Revises: 004_terminal_errors
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "005_drop_wallet_relationships"
down_revision: str | None = "004_terminal_errors"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

__all__ = ["branch_labels", "depends_on", "down_revision", "downgrade", "revision", "upgrade"]


def upgrade() -> None:
    op.drop_index("idx_wallet_relationships_b", table_name="wallet_relationships")
    op.drop_index("idx_wallet_relationships_a", table_name="wallet_relationships")
    op.drop_table("wallet_relationships")


def downgrade() -> None:
    op.create_table(
        "wallet_relationships",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("wallet_a", sa.String(42), nullable=False),
        sa.Column("wallet_b", sa.String(42), nullable=False),
        sa.Column("relationship_type", sa.String(20), nullable=False),
        sa.Column("confidence", sa.Numeric(3, 2), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "wallet_a", "wallet_b", "relationship_type", name="uq_wallet_relationship"
        ),
    )
    op.create_index("idx_wallet_relationships_a", "wallet_relationships", ["wallet_a"])
    op.create_index("idx_wallet_relationships_b", "wallet_relationships", ["wallet_b"])
