"""Datatypes and data: lego_ids loses data_kind (an id's kind says it); legos gains withdrawn_at.

Revision ID: 0002
Revises: 0001
"""
from alembic import op
import sqlalchemy as sa

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("lego_ids") as batch:         # SQLite drops a column by copying the table
        batch.drop_column("data_kind")
    with op.batch_alter_table("legos") as batch:
        batch.add_column(sa.Column("withdrawn_at", sa.DateTime(timezone=True)))


def downgrade() -> None:
    with op.batch_alter_table("legos") as batch:
        batch.drop_column("withdrawn_at")
    with op.batch_alter_table("lego_ids") as batch:
        batch.add_column(sa.Column("data_kind", sa.String(16)))
