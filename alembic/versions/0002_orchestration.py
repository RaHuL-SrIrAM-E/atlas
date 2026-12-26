"""Orchestration support: dispatch leases, certainty, reported state, retry and manual review.

Revision ID: 0002
Revises: 0001
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

ts = sa.DateTime(timezone=True)


def upgrade() -> None:
    # ---- booking_transactions: scheduling and manual review (not part of `version`)
    op.add_column("booking_transactions", sa.Column("next_action_at", ts))
    op.add_column(
        "booking_transactions",
        sa.Column("reconcile_attempts", sa.Integer(), nullable=False, server_default=sa.text("0")),
    )
    op.add_column("booking_transactions", sa.Column("manual_review_reason", sa.Text()))
    op.create_check_constraint(
        "ck_booking_transactions_reconcile_attempts", "booking_transactions", "reconcile_attempts >= 0"
    )
    op.create_check_constraint(
        "ck_booking_transactions_manual_review",
        "booking_transactions",
        "manual_review_reason IS NULL OR length(manual_review_reason) > 0",
    )
    op.create_index(
        "ix_booking_transactions_due",
        "booking_transactions",
        ["status", "next_action_at"],
        postgresql_where=sa.text("manual_review_reason IS NULL"),
    )

    # ---- provider_operations
    t = "provider_operations"
    op.add_column(t, sa.Column("reported_state", sa.String(16)))
    op.add_column(t, sa.Column("dispatched_at", ts))
    op.add_column(t, sa.Column("lease_expires_at", ts))
    op.add_column(t, sa.Column("side_effect_certainty", sa.String(16)))
    op.add_column(t, sa.Column("next_attempt_at", ts))
    op.add_column(t, sa.Column("manual_review_reason", sa.Text()))
    op.add_column(
        t, sa.Column("retry_round_start", sa.Integer(), nullable=False, server_default=sa.text("0"))
    )
    op.add_column(t, sa.Column("subject_operation_id", sa.Uuid()))
    op.add_column(
        t,
        sa.Column(
            "response_summary",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )
    op.create_foreign_key(
        "fk_provider_operations_subject_same_transaction",
        t,
        t,
        ["transaction_id", "subject_operation_id"],
        ["transaction_id", "operation_id"],
        ondelete="RESTRICT",
    )
    checks = {
        "ck_provider_operations_reported_state":
            "reported_state IS NULL OR reported_state IN ('PENDING', 'CONFIRMED', 'FAILED')",
        "ck_provider_operations_reported_context":
            "reported_state IS NULL OR (operation_type = 'QUERY_STATUS' AND status = 'SUCCEEDED')",
        "ck_provider_operations_certainty":
            "side_effect_certainty IS NULL OR side_effect_certainty IN "
            "('NOT_EXECUTED', 'MAYBE_EXECUTED', 'EXECUTED')",
        "ck_provider_operations_lease": "lease_expires_at IS NULL OR dispatched_at IS NOT NULL",
        "ck_provider_operations_dispatched": "dispatched_at IS NULL OR dispatched_at >= created_at",
        "ck_provider_operations_retry_round":
            "retry_round_start >= 0 AND retry_round_start <= attempt_count",
        "ck_provider_operations_manual_review":
            "manual_review_reason IS NULL OR length(manual_review_reason) > 0",
    }
    for name, expr in checks.items():
        op.create_check_constraint(name, t, expr)
    op.create_index(
        "uq_provider_operations_one_unresolved_write",
        t,
        ["transaction_id"],
        unique=True,
        postgresql_where=sa.text("status = 'PENDING' AND operation_type <> 'QUERY_STATUS'"),
    )
    op.create_index(
        "ix_provider_operations_dispatchable",
        t,
        ["next_attempt_at"],
        postgresql_where=sa.text(
            "status = 'PENDING' AND dispatched_at IS NULL AND manual_review_reason IS NULL"
        ),
    )
    op.create_index(
        "ix_provider_operations_in_flight",
        t,
        ["lease_expires_at"],
        postgresql_where=sa.text("status = 'PENDING' AND dispatched_at IS NOT NULL"),
    )


def downgrade() -> None:
    t = "provider_operations"
    op.drop_index("ix_provider_operations_in_flight", t)
    op.drop_index("ix_provider_operations_dispatchable", t)
    op.drop_index("uq_provider_operations_one_unresolved_write", t)
    for name in (
        "ck_provider_operations_manual_review", "ck_provider_operations_retry_round",
        "ck_provider_operations_dispatched", "ck_provider_operations_lease",
        "ck_provider_operations_certainty", "ck_provider_operations_reported_context",
        "ck_provider_operations_reported_state",
    ):
        op.drop_constraint(name, t, type_="check")
    op.drop_constraint("fk_provider_operations_subject_same_transaction", t, type_="foreignkey")
    for col in (
        "response_summary", "subject_operation_id", "retry_round_start", "manual_review_reason",
        "next_attempt_at", "side_effect_certainty", "lease_expires_at", "dispatched_at",
        "reported_state",
    ):
        op.drop_column(t, col)
    op.drop_index("ix_booking_transactions_due", "booking_transactions")
    op.drop_constraint("ck_booking_transactions_manual_review", "booking_transactions", type_="check")
    op.drop_constraint(
        "ck_booking_transactions_reconcile_attempts", "booking_transactions", type_="check"
    )
    for col in ("manual_review_reason", "reconcile_attempts", "next_action_at"):
        op.drop_column("booking_transactions", col)
