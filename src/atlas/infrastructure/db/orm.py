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

from atlas.domain.models import (
    BookingEventType,
    ProviderOperationStatus,
    ProviderOperationType,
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

    __table_args__ = (
        CheckConstraint(_in("status", BookingStatus), name="ck_booking_transactions_status"),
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

    __table_args__ = (
        UniqueConstraint(
            "transaction_id", "provider_request_id", name="uq_provider_operations_request"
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
