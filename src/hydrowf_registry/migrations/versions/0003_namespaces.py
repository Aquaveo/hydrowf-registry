"""Namespaced ids: a namespaces table (whose each namespace is); lego_ids loses owner and owner_group (an id's
namespace says who publishes it); ids are up to 103 characters (<namespace>/<name>).

The schema only: ids stored without a namespace no longer validate, so a database seeded before is created
again and seeded, not upgraded (hydrowf-core docs/design/namespaces.md). Nothing was stored that way beyond kind.

Revision ID: 0003
Revises: 0002
"""
from alembic import context, op
import sqlalchemy as sa

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    if not context.is_offline_mode() and op.get_bind().execute(sa.text("SELECT count(*) FROM legos")).scalar():
        raise RuntimeError("0003 namespaces: this database holds legos stored without namespaces; create it "
                           "again and seed it (hydrowf-core docs/design/namespaces.md), it can't be upgraded")
    op.create_table(
        "namespaces",
        sa.Column("name", sa.String(39), primary_key=True),
        sa.Column("kind", sa.String(16), nullable=False),
        sa.Column("sub", sa.String(255)),
        sa.Column("group_name", sa.String(255)),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    with op.batch_alter_table("legos") as batch:
        batch.alter_column("id", type_=sa.String(103), existing_type=sa.String(63), existing_nullable=False)
    with op.batch_alter_table("lego_ids") as batch:
        batch.drop_column("owner")
        batch.drop_column("owner_group")
        batch.alter_column("id", type_=sa.String(103), existing_type=sa.String(63), existing_nullable=False)


def downgrade() -> None:
    with op.batch_alter_table("lego_ids") as batch:
        batch.alter_column("id", type_=sa.String(63), existing_type=sa.String(103), existing_nullable=False)
        batch.add_column(sa.Column("owner_group", sa.String(255)))
        batch.add_column(sa.Column("owner", sa.String(255), nullable=False, server_default=""))
    with op.batch_alter_table("legos") as batch:
        batch.alter_column("id", type_=sa.String(63), existing_type=sa.String(103), existing_nullable=False)
    op.drop_table("namespaces")
