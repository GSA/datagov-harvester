"""add is_archived to harvest_job

Revision ID: c3e8a1f5b2d7
Revises: 7bb0241d77e2
Create Date: 2026-12-14 00:00:00.000000

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "c3e8a1f5b2d7"
down_revision = "7bb0241d77e2"
branch_labels = None
depends_on = None


def upgrade():
    with op.batch_alter_table("harvest_job", schema=None) as batch_op:
        batch_op.add_column(
            sa.Column(
                "is_archived",
                sa.Boolean(),
                server_default=sa.text("false"),
                nullable=False,
            )
        )


def downgrade():
    with op.batch_alter_table("harvest_job", schema=None) as batch_op:
        batch_op.drop_column("is_archived")
