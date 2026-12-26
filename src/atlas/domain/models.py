"""Domain models. Immutable; state changes go through transitions.transition()."""

from datetime import datetime, timezone
from enum import StrEnum
from typing import Annotated, Any, Self
from uuid import UUID, uuid4

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from atlas.domain.states import BookingStatus


def to_utc(value: datetime) -> datetime:
    """Reject naive datetimes; normalise aware ones to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    return value.astimezone(timezone.utc)


AwareDatetime = Annotated[datetime, AfterValidator(to_utc)]


class ProviderOperationType(StrEnum):
    CREATE_TRIP = "CREATE_TRIP"
    INITIATE_CHECKOUT = "INITIATE_CHECKOUT"
    CONFIRM_BOOKING = "CONFIRM_BOOKING"
    QUERY_STATUS = "QUERY_STATUS"
    CANCEL_BOOKING = "CANCEL_BOOKING"


class ProviderOperationStatus(StrEnum):
    """Classified result of one provider call. See docs/booking-lifecycle.md.

    Only SUCCEEDED, REJECTED and an *authoritative* NOT_FOUND are definitive.
    Every other value leaves the real outcome open.
    """

    PENDING = "PENDING"  # call not finished
    SUCCEEDED = "SUCCEEDED"  # definitive: provider accepted the operation
    REJECTED = "REJECTED"  # definitive: provider explicitly refused the operation
    TRANSIENT_FAILURE = "TRANSIENT_FAILURE"  # e.g. 503; says nothing about the outcome
    TIMEOUT = "TIMEOUT"  # no response; the operation may have been applied
    UNKNOWN = "UNKNOWN"  # ambiguous or malformed response
    LOOKUP_FAILED = "LOOKUP_FAILED"  # a QUERY_STATUS call that returned no usable answer
    NOT_FOUND = "NOT_FOUND"  # provider says it has no such booking (see authoritative flag)


class ReportedState(StrEnum):
    """Booking state *as reported by the provider* in a successful status lookup.

    Distinct from the execution status of the lookup itself: a lookup can SUCCEED while
    reporting PENDING, and that must never confirm a booking.
    """

    PENDING = "PENDING"  # provider knows the booking/trip; not confirmed
    CONFIRMED = "CONFIRMED"
    FAILED = "FAILED"  # provider reports the booking definitively failed


class ProviderOperation(BaseModel):
    """Record of one call to an external provider; the source of evidence."""

    model_config = ConfigDict(frozen=True)

    id: UUID = Field(default_factory=uuid4)
    booking_id: UUID
    type: ProviderOperationType
    status: ProviderOperationStatus
    idempotency_key: str = Field(min_length=1)
    provider_reference: str | None = Field(default=None, min_length=1)
    reported_state: ReportedState | None = None
    # True only when the provider guarantees NOT_FOUND means "no booking exists and none
    # can still appear" (e.g. read-your-writes consistency). Set by the provider adapter,
    # never assumed by the domain.
    not_found_is_authoritative: bool = False
    created_at: AwareDatetime
    completed_at: AwareDatetime | None = None

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.not_found_is_authoritative and self.status is not ProviderOperationStatus.NOT_FOUND:
            raise ValueError("not_found_is_authoritative only applies to NOT_FOUND")
        if self.completed_at is not None and self.completed_at < self.created_at:
            raise ValueError("completed_at precedes created_at")
        if self.reported_state is not None and not (
            self.type is ProviderOperationType.QUERY_STATUS
            and self.status is ProviderOperationStatus.SUCCEEDED
        ):
            raise ValueError("reported_state only applies to a SUCCEEDED QUERY_STATUS operation")
        return self


class BookingTransaction(BaseModel):
    """Durable booking record. `version` equals the number of accepted transitions."""

    model_config = ConfigDict(frozen=True)

    id: UUID = Field(default_factory=uuid4)
    status: BookingStatus = BookingStatus.CREATED
    version: int = Field(default=0, ge=0)
    created_at: AwareDatetime
    updated_at: AwareDatetime

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.updated_at < self.created_at:
            raise ValueError("updated_at precedes created_at")
        return self


class BookingEventType(StrEnum):
    BOOKING_CREATED = "BOOKING_CREATED"
    STATE_TRANSITION = "STATE_TRANSITION"


class BookingEvent(BaseModel):
    """Append-only record of the creation or one accepted state transition.

    `sequence` is the booking version after the event: 0 for creation, then 1, 2, ...
    """

    model_config = ConfigDict(frozen=True)

    id: UUID = Field(default_factory=uuid4)
    booking_id: UUID
    type: BookingEventType = BookingEventType.STATE_TRANSITION
    sequence: int = Field(ge=0)
    from_status: BookingStatus | None = None
    to_status: BookingStatus
    occurred_at: AwareDatetime
    reason: str | None = None
    provider_operation_id: UUID | None = None

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.type is BookingEventType.BOOKING_CREATED:
            if (self.sequence, self.from_status, self.to_status) != (
                0,
                None,
                BookingStatus.CREATED,
            ):
                raise ValueError("BOOKING_CREATED must be sequence 0, from None, to CREATED")
        elif self.sequence < 1 or self.from_status is None:
            raise ValueError("STATE_TRANSITION needs sequence >= 1 and a from_status")
        return self


class AnnotationKind(StrEnum):
    """Operational decisions that are NOT lifecycle transitions (see ADR-008)."""

    MANUAL_REVIEW_PARKED = "MANUAL_REVIEW_PARKED"
    MANUAL_REVIEW_RELEASED = "MANUAL_REVIEW_RELEASED"
    CONTRADICTION_DETECTED = "CONTRADICTION_DETECTED"
    LATE_RESPONSE_CONTRADICTS_STATE = "LATE_RESPONSE_CONTRADICTS_STATE"
    OPERATOR_RESOLUTION = "OPERATOR_RESOLUTION"
    OPERATION_SUPERSEDED = "OPERATION_SUPERSEDED"
    POLLING_DEADLINE_EXCEEDED = "POLLING_DEADLINE_EXCEEDED"
    RECOVERY_ITEM_FAILED = "RECOVERY_ITEM_FAILED"


class BookingAnnotation(BaseModel):
    """Append-only record of an operational decision about a booking.

    Lifecycle history stays in `BookingEvent` (sequence == version, one per transition).
    An annotation never changes the booking's status or version; it records the status and
    `booking_version` that were current when it was written. That version is what orders it
    against lifecycle events, so ordering never depends on timestamps.
    """

    model_config = ConfigDict(frozen=True)

    id: UUID = Field(default_factory=uuid4)
    booking_id: UUID
    sequence: int = Field(ge=1)  # per-booking, gapless, allocated under the booking row lock
    kind: AnnotationKind
    booking_status: BookingStatus
    booking_version: int = Field(ge=0)
    operation_id: UUID | None = None
    detail: dict[str, Any] = Field(default_factory=dict)
    occurred_at: AwareDatetime
