"""Append-only operational annotations (park, release, contradiction, operator resolution, ...).

Revision ID: 0004
Revises: 0003

Downgrade limitation / data loss: `downgrade` DROPS `transaction_annotations`. Every annotation
(who parked or released a booking, why, contradictions, operator resolutions) is destroyed
permanently, and the append-only guarantee is ignored by DROP TABLE. After a downgrade the
0003-era code still parks bookings (the flag columns remain) but the audit trail of those
decisions is gone. Do NOT downgrade a database that holds live bookings; a reversible test
migration does not make a production downgrade safe.
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None

KINDS = (
    "MANUAL_REVIEW_PARKED", "MANUAL_REVIEW_RELEASED", "CONTRADICTION_DETECTED",
    "LATE_RESPONSE_CONTRADICTS_STATE", "OPERATOR_RESOLUTION", "OPERATION_SUPERSEDED",
    "POLLING_DEADLINE_EXCEEDED", "RECOVERY_ITEM_FAILED",
)
STATUSES = (
    "CREATED", "TRIP_CREATED", "CHECKOUT_INITIATED", "AWAITING_CONFIRMATION", "CONFIRMED",
    "OUTCOME_UNKNOWN", "RECONCILIATION_REQUIRED", "FAILED", "CANCELLED",
)


def _in(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


def upgrade() -> None:
    op.create_table(
        "transaction_annotations",
        sa.Column("annotation_id", sa.Uuid(), primary_key=True),
        sa.Column("transaction_id", sa.Uuid(), nullable=False),
        sa.Column("sequence", sa.Integer(), nullable=False),
        sa.Column("kind", sa.String(40), nullable=False),
        sa.Column("booking_status", sa.String(32), nullable=False),
        sa.Column("booking_version", sa.Integer(), nullable=False),
        sa.Column("operation_id", sa.Uuid()),
        sa.Column(
            "detail", postgresql.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")
        ),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["transaction_id"],
            ["booking_transactions.transaction_id"],
            name="fk_transaction_annotations_transaction",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["transaction_id", "operation_id"],
            ["provider_operations.transaction_id", "provider_operations.operation_id"],
            name="fk_transaction_annotations_operation_same_transaction",
            ondelete="RESTRICT",
        ),
        sa.UniqueConstraint("transaction_id", "sequence", name="uq_transaction_annotations_sequence"),
        sa.CheckConstraint(_in("kind", KINDS), name="ck_transaction_annotations_kind"),
        sa.CheckConstraint(_in("booking_status", STATUSES), name="ck_transaction_annotations_status"),
        sa.CheckConstraint("sequence >= 1", name="ck_transaction_annotations_sequence"),
        sa.CheckConstraint("booking_version >= 0", name="ck_transaction_annotations_version"),
        sa.CheckConstraint("jsonb_typeof(detail) = 'object'", name="ck_transaction_annotations_detail"),
    )
    op.execute(
        """
        CREATE FUNCTION atlas_forbid_annotation_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'transaction_annotations is append-only (% is not allowed)', TG_OP
                USING ERRCODE = 'restrict_violation';
        END;
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER trg_transaction_annotations_append_only "
        "BEFORE UPDATE OR DELETE ON transaction_annotations "
        "FOR EACH ROW EXECUTE FUNCTION atlas_forbid_annotation_mutation()"
    )
    op.execute(
        "CREATE TRIGGER trg_transaction_annotations_no_truncate "
        "BEFORE TRUNCATE ON transaction_annotations "
        "FOR EACH STATEMENT EXECUTE FUNCTION atlas_forbid_annotation_mutation()"
    )


def downgrade() -> None:
    # Destroys the audit trail (see the module docstring). Dropping the table drops its triggers.
    op.drop_table("transaction_annotations")
    op.execute("DROP FUNCTION atlas_forbid_annotation_mutation()")
