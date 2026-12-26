"""ORM tables. Schema source of truth is the Alembic migration; a test checks they agree.

No domain logic lives here.
"""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from atlas.application.provider import SideEffectCertainty
from atlas.domain.models import (
    AnnotationKind,
    BookingEventType,
    ProviderOperationStatus,
    ProviderOperationType,
    ReportedState,
)
from atlas.domain.states import BookingStatus


def _in(column: str, values: type) -> str:
    return f"{column} IN ({', '.join(repr(v.value) for v in values)})"  # type: ignore[attr-defined]


class Base(DeclarativeBase):
    pass


class BookingTransactionRow(Base):
    __tablename__ = "booking_transactions"

    transaction_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    status: Mapped[str] = mapped_column(String(32))
    version: Mapped[int] = mapped_column(Integer)
    provider: Mapped[str] = mapped_column(Text)
    provider_reference: Mapped[str | None] = mapped_column(Text)
    request_payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    # Scheduling / manual-review metadata (migration 0002). Not part of the lifecycle version.
    next_action_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    reconcile_attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    manual_review_reason: Mapped[str | None] = mapped_column(Text)
    # Recovery failure tracking (migration 0005): bounded backoff for poisoned items.
    recovery_failures: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    recovery_retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_recovery_error: Mapped[str | None] = mapped_column(Text)

    __table_args__ = (
        CheckConstraint(_in("status", BookingStatus), name="ck_booking_transactions_status"),
        CheckConstraint("recovery_failures >= 0", name="ck_booking_transactions_recovery_failures"),
        CheckConstraint(
            "last_recovery_error IS NULL OR length(last_recovery_error) <= 200",
            name="ck_booking_transactions_last_recovery_error",
        ),
        CheckConstraint("reconcile_attempts >= 0", name="ck_booking_transactions_reconcile_attempts"),
        CheckConstraint(
            "manual_review_reason IS NULL OR length(manual_review_reason) > 0",
            name="ck_booking_transactions_manual_review",
        ),
        Index(
            "ix_booking_transactions_due",
            "status",
            "next_action_at",
            postgresql_where=text("manual_review_reason IS NULL"),
        ),
        CheckConstraint("version >= 0", name="ck_booking_transactions_version"),
        CheckConstraint("updated_at >= created_at", name="ck_booking_transactions_timestamps"),
        CheckConstraint("length(provider) > 0", name="ck_booking_transactions_provider"),
        CheckConstraint(
            "jsonb_typeof(request_payload) = 'object'", name="ck_booking_transactions_payload"
        ),
        Index("ix_booking_transactions_status", "status"),
        Index("ix_booking_transactions_provider_reference", "provider", "provider_reference"),
    )


class IdempotencyRecordRow(Base):
    __tablename__ = "idempotency_records"

    scope: Mapped[str] = mapped_column(Text, primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(Text, primary_key=True)
    request_fingerprint: Mapped[str] = mapped_column(String(64))
    # RESTRICT: lifecycle cleanup of bookings can never silently drop a key.
    transaction_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "booking_transactions.transaction_id",
            name="fk_idempotency_records_transaction",
            ondelete="RESTRICT",
            deferrable=True,
            initially="DEFERRED",
        ),
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        UniqueConstraint("transaction_id", name="uq_idempotency_records_transaction"),
        CheckConstraint(
            "request_fingerprint ~ '^[0-9a-f]{64}$'", name="ck_idempotency_records_fingerprint"
        ),
        CheckConstraint(
            "length(idempotency_key) BETWEEN 1 AND 255", name="ck_idempotency_records_key"
        ),
        CheckConstraint("length(scope) > 0", name="ck_idempotency_records_scope"),
    )


class ProviderOperationRow(Base):
    __tablename__ = "provider_operations"

    operation_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    transaction_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "booking_transactions.transaction_id",
            name="fk_provider_operations_transaction",
            ondelete="RESTRICT",
        ),
    )
    operation_type: Mapped[str] = mapped_column(String(32))
    provider_request_id: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(32))
    attempt_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    last_error: Mapped[str | None] = mapped_column(Text)
    provider_reference: Mapped[str | None] = mapped_column(Text)
    not_found_is_authoritative: Mapped[bool] = mapped_column(
        Boolean, server_default=text("false")
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Migration 0002: dispatch coordination, retry and review state.
    reported_state: Mapped[str | None] = mapped_column(String(16))
    dispatched_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    request_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finality_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    side_effect_certainty: Mapped[str | None] = mapped_column(String(16))
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    manual_review_reason: Mapped[str | None] = mapped_column(Text)
    retry_round_start: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    subject_operation_id: Mapped[UUID | None] = mapped_column(Uuid)
    response_summary: Mapped[dict[str, Any]] = mapped_column(
        JSONB, server_default=text("'{}'::jsonb")
    )

    __table_args__ = (
        UniqueConstraint(
            "transaction_id", "provider_request_id", name="uq_provider_operations_request"
        ),
        ForeignKeyConstraint(
            ["transaction_id", "subject_operation_id"],
            ["provider_operations.transaction_id", "provider_operations.operation_id"],
            name="fk_provider_operations_subject_same_transaction",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "reported_state IS NULL OR " + _in("reported_state", ReportedState),
            name="ck_provider_operations_reported_state",
        ),
        CheckConstraint(
            "reported_state IS NULL OR (operation_type = 'QUERY_STATUS' AND status = 'SUCCEEDED')",
            name="ck_provider_operations_reported_context",
        ),
        CheckConstraint(
            "side_effect_certainty IS NULL OR " + _in("side_effect_certainty", SideEffectCertainty),
            name="ck_provider_operations_certainty",
        ),
        CheckConstraint(
            "lease_expires_at IS NULL OR dispatched_at IS NOT NULL",
            name="ck_provider_operations_lease",
        ),
        CheckConstraint(
            "dispatched_at IS NULL OR dispatched_at >= created_at",
            name="ck_provider_operations_dispatched",
        ),
        CheckConstraint(
            "request_expires_at IS NULL OR "
            "(dispatched_at IS NOT NULL AND request_expires_at >= dispatched_at)",
            name="ck_provider_operations_request_expiry",
        ),
        CheckConstraint(
            "finality_at IS NULL OR "
            "(request_expires_at IS NOT NULL AND finality_at >= request_expires_at)",
            name="ck_provider_operations_finality",
        ),
        CheckConstraint(
            "retry_round_start >= 0 AND retry_round_start <= attempt_count",
            name="ck_provider_operations_retry_round",
        ),
        CheckConstraint(
            "manual_review_reason IS NULL OR length(manual_review_reason) > 0",
            name="ck_provider_operations_manual_review",
        ),
        # At most one unresolved (intent or in-flight) write per booking: DB-level guard
        # against dispatching the same booking step twice.
        Index(
            "uq_provider_operations_one_unresolved_write",
            "transaction_id",
            unique=True,
            postgresql_where=text("status = 'PENDING' AND operation_type <> 'QUERY_STATUS'"),
        ),
        Index(
            "ix_provider_operations_dispatchable",
            "next_attempt_at",
            postgresql_where=text(
                "status = 'PENDING' AND dispatched_at IS NULL AND manual_review_reason IS NULL"
            ),
        ),
        Index(
            "ix_provider_operations_in_flight",
            "lease_expires_at",
            postgresql_where=text("status = 'PENDING' AND dispatched_at IS NOT NULL"),
        ),
        # Target of the composite FK from transaction_events.
        UniqueConstraint(
            "transaction_id", "operation_id", name="uq_provider_operations_transaction_operation"
        ),
        CheckConstraint(
            _in("operation_type", ProviderOperationType), name="ck_provider_operations_type"
        ),
        CheckConstraint(
            _in("status", ProviderOperationStatus), name="ck_provider_operations_status"
        ),
        CheckConstraint("attempt_count >= 0", name="ck_provider_operations_attempts"),
        CheckConstraint("updated_at >= created_at", name="ck_provider_operations_updated"),
        CheckConstraint(
            "completed_at IS NULL OR completed_at >= created_at",
            name="ck_provider_operations_completed",
        ),
        CheckConstraint(
            "NOT not_found_is_authoritative OR status = 'NOT_FOUND'",
            name="ck_provider_operations_authoritative",
        ),
        CheckConstraint("length(provider_request_id) > 0", name="ck_provider_operations_request"),
    )


class TransactionEventRow(Base):
    __tablename__ = "transaction_events"

    event_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    transaction_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "booking_transactions.transaction_id",
            name="fk_transaction_events_transaction",
            ondelete="RESTRICT",
        ),
    )
    event_type: Mapped[str] = mapped_column(String(32))
    sequence: Mapped[int] = mapped_column(Integer)
    previous_state: Mapped[str | None] = mapped_column(String(32))
    new_state: Mapped[str] = mapped_column(String(32))
    provider_operation_id: Mapped[UUID | None] = mapped_column(Uuid)
    event_metadata: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONB, server_default=text("'{}'::jsonb")
    )
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        UniqueConstraint("transaction_id", "sequence", name="uq_transaction_events_sequence"),
        # MATCH SIMPLE: not enforced while provider_operation_id is NULL. Otherwise the
        # operation must belong to the *same* transaction.
        ForeignKeyConstraint(
            ["transaction_id", "provider_operation_id"],
            ["provider_operations.transaction_id", "provider_operations.operation_id"],
            name="fk_transaction_events_operation_same_transaction",
            ondelete="RESTRICT",
        ),
        CheckConstraint(_in("event_type", BookingEventType), name="ck_transaction_events_type"),
        CheckConstraint(_in("new_state", BookingStatus), name="ck_transaction_events_new_state"),
        CheckConstraint(
            "previous_state IS NULL OR " + _in("previous_state", BookingStatus),
            name="ck_transaction_events_previous_state",
        ),
        CheckConstraint(
            "(event_type = 'BOOKING_CREATED' AND sequence = 0 AND previous_state IS NULL "
            "AND new_state = 'CREATED') OR "
            "(event_type = 'STATE_TRANSITION' AND sequence >= 1 AND previous_state IS NOT NULL)",
            name="ck_transaction_events_shape",
        ),
        CheckConstraint(
            "jsonb_typeof(metadata) = 'object'", name="ck_transaction_events_metadata"
        ),
    )


class TransactionAnnotationRow(Base):
    """Append-only operational decisions (park, release, contradiction, ...). See ADR-008."""

    __tablename__ = "transaction_annotations"

    annotation_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    transaction_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "booking_transactions.transaction_id",
            name="fk_transaction_annotations_transaction",
            ondelete="RESTRICT",
        ),
    )
    sequence: Mapped[int] = mapped_column(Integer)
    kind: Mapped[str] = mapped_column(String(40))
    booking_status: Mapped[str] = mapped_column(String(32))
    booking_version: Mapped[int] = mapped_column(Integer)
    operation_id: Mapped[UUID | None] = mapped_column(Uuid)
    detail: Mapped[dict[str, Any]] = mapped_column(JSONB, server_default=text("'{}'::jsonb"))
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        UniqueConstraint("transaction_id", "sequence", name="uq_transaction_annotations_sequence"),
        # MATCH SIMPLE: only enforced when operation_id is set; then the operation must belong
        # to the SAME booking.
        ForeignKeyConstraint(
            ["transaction_id", "operation_id"],
            ["provider_operations.transaction_id", "provider_operations.operation_id"],
            name="fk_transaction_annotations_operation_same_transaction",
            ondelete="RESTRICT",
        ),
        CheckConstraint(_in("kind", AnnotationKind), name="ck_transaction_annotations_kind"),
        CheckConstraint(
            _in("booking_status", BookingStatus), name="ck_transaction_annotations_status"
        ),
        CheckConstraint("sequence >= 1", name="ck_transaction_annotations_sequence"),
        CheckConstraint("booking_version >= 0", name="ck_transaction_annotations_version"),
        CheckConstraint(
            "jsonb_typeof(detail) = 'object'", name="ck_transaction_annotations_detail"
        ),
    )
