"""Request expiry and finality: the durable basis for "this attempt can no longer execute".

Revision ID: 0003
Revises: 0002

Downgrade limitation: dropping these columns permanently discards each attempt's recorded
`request_expires_at` / `finality_at`. After a downgrade Atlas could no longer prove that an
uncertain write cannot execute, and the 0002-era code would treat such operations purely as
"uncertain". Do NOT downgrade a database that holds live bookings: operations that were
uncertain while this migration was applied may need manual review afterwards. The round trip
is only exercised against disposable test databases.
"""

import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

ts = sa.DateTime(timezone=True)
T = "provider_operations"


def upgrade() -> None:
    op.add_column(T, sa.Column("request_expires_at", ts))
    op.add_column(T, sa.Column("finality_at", ts))
    op.create_check_constraint(
        "ck_provider_operations_request_expiry",
        T,
        "request_expires_at IS NULL OR "
        "(dispatched_at IS NOT NULL AND request_expires_at >= dispatched_at)",
    )
    op.create_check_constraint(
        "ck_provider_operations_finality",
        T,
        "finality_at IS NULL OR "
        "(request_expires_at IS NOT NULL AND finality_at >= request_expires_at)",
    )


def downgrade() -> None:
    op.drop_constraint("ck_provider_operations_finality", T, type_="check")
    op.drop_constraint("ck_provider_operations_request_expiry", T, type_="check")
    op.drop_column(T, "finality_at")
    op.drop_column(T, "request_expires_at")
