"""Require every organization to have a type.

Revision ID: 4f8a2c1d9e70
Revises: 7bb0241d77e2
"""

import sqlalchemy as sa
from alembic import op

revision = "4f8a2c1d9e70"
down_revision = "7bb0241d77e2"
branch_labels = None
depends_on = None


def upgrade():
    bind = op.get_bind()
    missing = bind.execute(
        sa.text(
            "SELECT id, name FROM organization "
            "WHERE organization_type IS NULL ORDER BY name"
        )
    ).fetchall()
    if missing:
        names = ", ".join(f"{name} ({org_id})" for org_id, name in missing)
        raise RuntimeError(
            "Assign an organization type to these organizations before "
            f"running this migration: {names}"
        )

    op.alter_column("organization", "organization_type", nullable=False)


def downgrade():
    op.alter_column("organization", "organization_type", nullable=True)
