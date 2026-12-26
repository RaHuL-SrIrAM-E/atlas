"""Initial schema: bookings, idempotency records, provider operations, append-only events.

Revision ID: 0001
Revises:
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

# Frozen copies of the enum values: migrations must not change when the domain evolves.
STATUSES = (
    "CREATED", "TRIP_CREATED", "CHECKOUT_INITIATED", "AWAITING_CONFIRMATION", "CONFIRMED",
    "OUTCOME_UNKNOWN", "RECONCILIATION_REQUIRED", "FAILED", "CANCELLED",
)
OPERATION_TYPES = (
    "CREATE_TRIP", "INITIATE_CHECKOUT", "CONFIRM_BOOKING", "QUERY_STATUS", "CANCEL_BOOKING",
)
OPERATION_STATUSES = (
    "PENDING", "SUCCEEDED", "REJECTED", "TRANSIENT_FAILURE", "TIMEOUT", "UNKNOWN",
    "LOOKUP_FAILED", "NOT_FOUND",
)
EVENT_TYPES = ("BOOKING_CREATED", "STATE_TRANSITION")


def _in(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


def upgrade() -> None:
    ts = sa.DateTime(timezone=True)

    op.create_table(
        "booking_transactions",
        sa.Column("transaction_id", sa.Uuid(), primary_key=True),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("provider", sa.Text(), nullable=False),
        sa.Column("provider_reference", sa.Text()),
        sa.Column("request_payload", postgresql.JSONB(), nullable=False),
        sa.Column("created_at", ts, nullable=False),
        sa.Column("updated_at", ts, nullable=False),
        sa.CheckConstraint(_in("status", STATUSES), name="ck_booking_transactions_status"),
        sa.CheckConstraint("version >= 0", name="ck_booking_transactions_version"),
        sa.CheckConstraint("updated_at >= created_at", name="ck_booking_transactions_timestamps"),
        sa.CheckConstraint("length(provider) > 0", name="ck_booking_transactions_provider"),
        sa.CheckConstraint(
            "jsonb_typeof(request_payload) = 'object'", name="ck_booking_transactions_payload"
        ),
    )
    op.create_index("ix_booking_transactions_status", "booking_transactions", ["status"])
    op.create_index(
        "ix_booking_transactions_provider_reference",
        "booking_transactions",
        ["provider", "provider_reference"],
    )

    op.create_table(
        "idempotency_records",
        sa.Column("scope", sa.Text(), nullable=False),
        sa.Column("idempotency_key", sa.Text(), nullable=False),
        sa.Column("request_fingerprint", sa.String(64), nullable=False),
        sa.Column("transaction_id", sa.Uuid(), nullable=False),
        sa.Column("created_at", ts, nullable=False),
        sa.PrimaryKeyConstraint("scope", "idempotency_key", name="pk_idempotency_records"),
        sa.ForeignKeyConstraint(
            ["transaction_id"],
            ["booking_transactions.transaction_id"],
            name="fk_idempotency_records_transaction",
            ondelete="RESTRICT",
            deferrable=True,
            initially="DEFERRED",
        ),
        sa.UniqueConstraint("transaction_id", name="uq_idempotency_records_transaction"),
        sa.CheckConstraint(
            "request_fingerprint ~ '^[0-9a-f]{64}$'", name="ck_idempotency_records_fingerprint"
        ),
        sa.CheckConstraint(
            "length(idempotency_key) BETWEEN 1 AND 255", name="ck_idempotency_records_key"
        ),
        sa.CheckConstraint("length(scope) > 0", name="ck_idempotency_records_scope"),
    )

    op.create_table(
        "provider_operations",
        sa.Column("operation_id", sa.Uuid(), primary_key=True),
        sa.Column("transaction_id", sa.Uuid(), nullable=False),
        sa.Column("operation_type", sa.String(32), nullable=False),
        sa.Column("provider_request_id", sa.Text(), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("last_error", sa.Text()),
        sa.Column("provider_reference", sa.Text()),
        sa.Column(
            "not_found_is_authoritative", sa.Boolean(), nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column("created_at", ts, nullable=False),
        sa.Column("updated_at", ts, nullable=False),
        sa.Column("completed_at", ts),
        sa.ForeignKeyConstraint(
            ["transaction_id"],
            ["booking_transactions.transaction_id"],
            name="fk_provider_operations_transaction",
            ondelete="RESTRICT",
        ),
        sa.UniqueConstraint(
            "transaction_id", "provider_request_id", name="uq_provider_operations_request"
        ),
        sa.UniqueConstraint(
            "transaction_id", "operation_id", name="uq_provider_operations_transaction_operation"
        ),
        sa.CheckConstraint(_in("operation_type", OPERATION_TYPES), name="ck_provider_operations_type"),
        sa.CheckConstraint(_in("status", OPERATION_STATUSES), name="ck_provider_operations_status"),
        sa.CheckConstraint("attempt_count >= 0", name="ck_provider_operations_attempts"),
        sa.CheckConstraint("updated_at >= created_at", name="ck_provider_operations_updated"),
        sa.CheckConstraint(
            "completed_at IS NULL OR completed_at >= created_at",
            name="ck_provider_operations_completed",
        ),
        sa.CheckConstraint(
            "NOT not_found_is_authoritative OR status = 'NOT_FOUND'",
            name="ck_provider_operations_authoritative",
        ),
        sa.CheckConstraint("length(provider_request_id) > 0", name="ck_provider_operations_request"),
    )

    op.create_table(
        "transaction_events",
        sa.Column("event_id", sa.Uuid(), primary_key=True),
        sa.Column("transaction_id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(32), nullable=False),
        sa.Column("sequence", sa.Integer(), nullable=False),
        sa.Column("previous_state", sa.String(32)),
        sa.Column("new_state", sa.String(32), nullable=False),
        sa.Column("provider_operation_id", sa.Uuid()),
        sa.Column(
            "metadata", postgresql.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")
        ),
        sa.Column("occurred_at", ts, nullable=False),
        sa.ForeignKeyConstraint(
            ["transaction_id"],
            ["booking_transactions.transaction_id"],
            name="fk_transaction_events_transaction",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["transaction_id", "provider_operation_id"],
            ["provider_operations.transaction_id", "provider_operations.operation_id"],
            name="fk_transaction_events_operation_same_transaction",
            ondelete="RESTRICT",
        ),
        sa.UniqueConstraint("transaction_id", "sequence", name="uq_transaction_events_sequence"),
        sa.CheckConstraint(_in("event_type", EVENT_TYPES), name="ck_transaction_events_type"),
        sa.CheckConstraint(_in("new_state", STATUSES), name="ck_transaction_events_new_state"),
        sa.CheckConstraint(
            "previous_state IS NULL OR " + _in("previous_state", STATUSES),
            name="ck_transaction_events_previous_state",
        ),
        sa.CheckConstraint(
            "(event_type = 'BOOKING_CREATED' AND sequence = 0 AND previous_state IS NULL "
            "AND new_state = 'CREATED') OR "
            "(event_type = 'STATE_TRANSITION' AND sequence >= 1 AND previous_state IS NOT NULL)",
            name="ck_transaction_events_shape",
        ),
        sa.CheckConstraint("jsonb_typeof(metadata) = 'object'", name="ck_transaction_events_metadata"),
    )

    # Append-only enforcement. See docs/database-schema.md for administrative implications.
    op.execute(
        """
        CREATE FUNCTION atlas_forbid_event_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'transaction_events is append-only (% is not allowed)', TG_OP
                USING ERRCODE = 'restrict_violation';
        END;
        $$
        """
    )
    op.execute(
        "CREATE TRIGGER trg_transaction_events_append_only "
        "BEFORE UPDATE OR DELETE ON transaction_events "
        "FOR EACH ROW EXECUTE FUNCTION atlas_forbid_event_mutation()"
    )
    op.execute(
        "CREATE TRIGGER trg_transaction_events_no_truncate "
        "BEFORE TRUNCATE ON transaction_events "
        "FOR EACH STATEMENT EXECUTE FUNCTION atlas_forbid_event_mutation()"
    )


def downgrade() -> None:
    # Dropping the table drops its triggers. This destroys history: run only on disposable DBs.
    op.drop_table("transaction_events")
    op.execute("DROP FUNCTION atlas_forbid_event_mutation()")
    op.drop_table("provider_operations")
    op.drop_table("idempotency_records")
    op.drop_table("booking_transactions")
