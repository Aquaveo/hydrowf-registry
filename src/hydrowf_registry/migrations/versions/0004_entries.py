"""General names: the tables lego_ids and legos become entry_ids and entries. Renamed in place: no row moves.

Postgres keeps the constraints' names (lego_ids_pkey, legos_pkey, legos_id_fkey); nothing refers to them.

Revision ID: 0004
Revises: 0003
"""
from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.rename_table("lego_ids", "entry_ids")
    op.rename_table("legos", "entries")


def downgrade() -> None:
    op.rename_table("entries", "legos")
    op.rename_table("entry_ids", "lego_ids")
