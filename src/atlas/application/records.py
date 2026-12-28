"""Application-level read models: domain objects plus persistence-only fields."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

from atlas.application.provider import SideEffectCertainty
from atlas.domain.models import (
    BookingEvent,
    BookingTransaction,
    ProviderOperation,
    ProviderOperationStatus,
    ProviderOperationType,
)
from atlas.domain.states import BookingStatus


# The booking statuses in which a write may be sent, and its result may change the booking.
# A write type that is not listed here is never sent (fail closed).
WRITE_ELIGIBLE: dict[ProviderOperationType, frozenset[BookingStatus]] = {
    ProviderOperationType.CREATE_TRIP: frozenset(
        {BookingStatus.CREATED, BookingStatus.RECONCILIATION_REQUIRED}
    ),
    ProviderOperationType.INITIATE_CHECKOUT: frozenset(
        {BookingStatus.CHECKOUT_INITIATED, BookingStatus.RECONCILIATION_REQUIRED}
    ),
}


def is_unsupported_write(kind: ProviderOperationType) -> bool:
    """A write type Atlas cannot perform. It is never claimed or sent."""
    return kind is not ProviderOperationType.QUERY_STATUS and kind not in WRITE_ELIGIBLE


@dataclass(frozen=True)
class StoredBooking:
    booking: BookingTransaction
    provider: str
    provider_reference: str | None
    request_payload: dict[str, Any]
    next_action_at: datetime | None = None  # when the next poll/reconciliation is due (doubles as a lease)
    reconcile_attempts: int = 0  # consecutive inconclusive status lookups
    manual_review_reason: str | None = None  # set => automation stops for this booking
    recovery_failures: int = 0  # consecutive recovery-item failures (never infrastructure errors)
    recovery_retry_at: datetime | None = None  # backoff: not due before this
    last_recovery_error: str | None = None  # exception class name only


@dataclass(frozen=True)
class StoredEvent:
    event: BookingEvent
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class StoredOperation:
    operation: ProviderOperation
    attempt_count: int
    last_error: str | None
    updated_at: datetime
    dispatched_at: datetime | None = None
    lease_expires_at: datetime | None = None
    side_effect_certainty: SideEffectCertainty | None = None
    next_attempt_at: datetime | None = None
    manual_review_reason: str | None = None
    retry_round_start: int = 0
    subject_operation_id: UUID | None = None
    response_summary: dict[str, Any] = field(default_factory=dict)
    # Cooperative-deadline instant sent with the attempt, and (only for a provider that
    # enforces request expiry) the instant after which the attempt can no longer execute.
    request_expires_at: datetime | None = None
    finality_at: datetime | None = None

    @property
    def is_intent(self) -> bool:
        """Intent persisted, not yet claimed for dispatch."""
        return self.operation.status is ProviderOperationStatus.PENDING and self.dispatched_at is None

    @property
    def is_in_flight(self) -> bool:
        """Claimed for dispatch; no result recorded yet."""
        return self.operation.status is ProviderOperationStatus.PENDING and self.dispatched_at is not None

    @property
    def replayed(self) -> bool:
        """Was this write ever queued as a replay? Then an earlier attempt may have executed,
        and nothing learnt about a later attempt says otherwise."""
        return any(r.get("kind") == "REPLAY" for r in self.response_summary.get("rearms", []))

    @property
    def execution_marker(self) -> list[Any]:
        """Changes whenever this write is queued, sent, resolved or re-armed. A lookup stores it
        when it is claimed; an answer about a write whose marker moved on is stale."""
        rearms = len(self.response_summary.get("rearms", []))
        return [self.operation.status.value, self.attempt_count, rearms]

    @property
    def attempts_in_round(self) -> int:
        return self.attempt_count - self.retry_round_start


@dataclass(frozen=True)
class CreateOutcome:
    stored: StoredBooking
    created: bool  # False when an existing transaction was returned for a repeated key
