"""Ports the application depends on. Implemented by infrastructure; no SQLAlchemy here."""

from collections.abc import Callable, Mapping
from datetime import datetime, timedelta
from types import TracebackType
from typing import Any, Protocol, Self
from uuid import UUID

from atlas.application.provider import SideEffectCertainty
from atlas.application.records import CreateOutcome, StoredBooking, StoredEvent, StoredOperation
from atlas.domain.models import (
    AnnotationKind,
    BookingAnnotation,
    BookingEvent,
    BookingTransaction,
    ProviderOperation,
    ProviderOperationStatus,
)


class Clock(Protocol):
    """Process-local wall clock. NOT used for persisted decisions (see UnitOfWork.now)."""

    def now(self) -> datetime: ...


class RetryPolicy(Protocol):
    """How many attempts are allowed and how long to wait before the next one."""

    max_attempts: int

    def delay(self, attempts_made: int) -> timedelta: ...


# Test seam for crash simulation: called at named boundaries between transactions.
Checkpoint = Callable[[str], None]


def no_checkpoint(_name: str) -> None:
    return None


class BookingStore(Protocol):
    def get(self, transaction_id: UUID) -> StoredBooking | None: ...
    def get_for_update(self, transaction_id: UUID) -> StoredBooking | None: ...
    def update(
        self,
        booking: BookingTransaction,
        *,
        expected_version: int,
        provider_reference: str | None = None,
        ruled_out: UUID | None = None,
    ) -> None: ...
    def set_schedule(
        self,
        transaction_id: UUID,
        *,
        next_action_at: datetime | None,
        reconcile_attempts: int | None = None,
        manual_review_reason: Any = ...,
    ) -> None: ...
    def claim_for_action(self, transaction_id: UUID, *, now: datetime, until: datetime) -> bool: ...
    def increment_recovery_failures(self, transaction_id: UUID, *, error: str) -> int: ...
    def set_recovery_backoff(
        self, transaction_id: UUID, *, retry_at: datetime | None, park_reason: str | None
    ) -> None: ...
    def clear_recovery_failures(self, transaction_id: UUID) -> bool: ...
    def list_due(self, now: datetime, statuses: list[str], limit: int) -> list[UUID]: ...
    def list_workflow_ready(
        self, now: datetime, limit: int, *, min_idle: timedelta
    ) -> list[UUID]: ...


class AnnotationStore(Protocol):
    """Append-only operational decisions. `append` takes the booking row lock itself."""

    def append(
        self,
        booking_id: UUID,
        kind: AnnotationKind,
        *,
        now: datetime,
        operation_id: UUID | None = None,
        detail: Mapping[str, Any] | None = None,
        annotation_id: UUID | None = None,
    ) -> BookingAnnotation: ...
    def list_for_transaction(self, booking_id: UUID) -> list[BookingAnnotation]: ...


class EventStore(Protocol):
    def append(self, event: BookingEvent, metadata: dict[str, Any] | None = None) -> None: ...
    def list_for_transaction(self, transaction_id: UUID) -> list[StoredEvent]: ...


class OperationStore(Protocol):
    def add(
        self, operation: ProviderOperation, *, subject_operation_id: UUID | None = None
    ) -> None: ...
    def get(self, operation_id: UUID) -> StoredOperation | None: ...
    def list_for_transaction(self, transaction_id: UUID) -> list[StoredOperation]: ...
    def count_of_type(self, transaction_id: UUID, operation_type: str) -> int: ...
    def has_dispatched(self, transaction_id: UUID) -> bool: ...
    def uncertain_writes(self, transaction_id: UUID) -> list[StoredOperation]: ...
    def list_orphaned(self, now: datetime, limit: int) -> list[StoredOperation]: ...
    def list_dispatchable(self, now: datetime, limit: int) -> list[StoredOperation]: ...
    def claim(
        self,
        operation_id: UUID,
        *,
        now: datetime,
        lease_expires_at: datetime,
        request_expires_at: datetime | None = None,
        finality_at: datetime | None = None,
    ) -> StoredOperation | None: ...
    def record_result(
        self,
        operation_id: UUID,
        *,
        expected_attempt: int,
        now: datetime,
        status: ProviderOperationStatus,
        certainty: SideEffectCertainty | None,
        provider_reference: str | None = None,
        reported_state: str | None = None,
        not_found_is_authoritative: bool = False,
        detail: str | None = None,
        summary: dict[str, Any] | None = None,
        manual_review_reason: str | None = None,
        rearm_at: datetime | None = None,
        lease_must_be_expired: bool = False,
    ) -> bool: ...
    def append_late_response(self, operation_id: UUID, note: dict[str, Any]) -> None: ...
    def rearm(
        self,
        operation_id: UUID,
        *,
        now: datetime,
        next_attempt_at: datetime,
        certainty: SideEffectCertainty,
        note: dict[str, Any],
    ) -> bool: ...
    def resolve_uncertain_as_succeeded(
        self, operation_id: UUID, *, now: datetime, provider_reference: str, resolved_by: UUID
    ) -> bool: ...
    def release_manual_review(self, operation_id: UUID, *, now: datetime) -> bool: ...


class UnitOfWork(Protocol):
    """One database transaction: commit on clean exit, roll back on any exception."""

    bookings: BookingStore
    events: EventStore
    operations: OperationStore
    annotations: AnnotationStore

    def __enter__(self) -> Self: ...
    def now(self) -> datetime:
        """Database-authoritative time (timezone-aware UTC).

        Every persisted timestamp, lease and schedule comparison uses this, never a
        process-local clock. For a lifecycle transition it MUST be read after the booking row
        lock is held, so it can never precede the booking's `updated_at`.
        """
        ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None: ...
    def create_booking_idempotent(
        self,
        *,
        provider: str,
        idempotency_key: str,
        payload: Mapping[str, Any],
        now: datetime,
        booking_id: UUID | None = None,
    ) -> CreateOutcome: ...


UnitOfWorkFactory = Callable[[], UnitOfWork]
