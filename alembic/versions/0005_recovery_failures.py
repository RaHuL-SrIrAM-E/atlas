"""Per-booking recovery failure tracking (bounded backoff for poisoned items).

Revision ID: 0005
Revises: 0004

Adds to `booking_transactions`: `recovery_failures` (consecutive item failures), `recovery_retry_at`
(do not retry before; a dedicated column so backoff never overwrites `next_action_at`, which is
also the polling lease) and `last_recovery_error` (exception CLASS NAME only, never a message).

Downgrade limitation / data loss: `downgrade` drops the three columns. Failure counters and
backoff times are lost, so a booking that was backing off becomes immediately due again and the
streak toward automatic parking restarts. A booking already parked keeps its manual-review flag
(that column is older) and the append-only annotations (0004) still record why. No lifecycle
data is touched.
"""

import sqlalchemy as sa
from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None

T = "booking_transactions"


def upgrade() -> None:
    op.add_column(T, sa.Column("recovery_failures", sa.Integer(), nullable=False, server_default="0"))
    op.add_column(T, sa.Column("recovery_retry_at", sa.DateTime(timezone=True)))
    op.add_column(T, sa.Column("last_recovery_error", sa.Text()))
    op.create_check_constraint(
        "ck_booking_transactions_recovery_failures", T, "recovery_failures >= 0"
    )
    op.create_check_constraint(
        "ck_booking_transactions_last_recovery_error",
        T,
        "last_recovery_error IS NULL OR length(last_recovery_error) <= 200",
    )


def downgrade() -> None:
    op.drop_constraint("ck_booking_transactions_last_recovery_error", T, type_="check")
    op.drop_constraint("ck_booking_transactions_recovery_failures", T, type_="check")
    op.drop_column(T, "last_recovery_error")
    op.drop_column(T, "recovery_retry_at")
    op.drop_column(T, "recovery_failures")
