"""Labels edited in place: the table entry_edits logs each change (hydrowf-core design labels.md). New rows only.

Revision ID: 0005
Revises: 0004
"""
from alembic import op
import sqlalchemy as sa

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "entry_edits",
        sa.Column("n", sa.Integer, primary_key=True, autoincrement=True),
        sa.Column("id", sa.String(103), nullable=False),
        sa.Column("version", sa.String(32), nullable=False),
        sa.Column("edited_by", sa.String(255), nullable=False),
        sa.Column("edited_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("old", sa.JSON, nullable=False),
        sa.Column("new", sa.JSON, nullable=False),
    )


def downgrade() -> None:
    op.drop_table("entry_edits")
