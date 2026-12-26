"""Event construction. BookingEvent itself lives in models.py."""

from datetime import datetime
from uuid import UUID, uuid4

from atlas.domain.models import BookingEvent, BookingEventType, BookingTransaction
from atlas.domain.states import BookingStatus


def build_creation_event(
    booking: BookingTransaction, event_id: UUID | None = None
) -> BookingEvent:
    return BookingEvent(
        id=event_id or uuid4(),
        booking_id=booking.id,
        type=BookingEventType.BOOKING_CREATED,
        sequence=0,
        from_status=None,
        to_status=BookingStatus.CREATED,
        occurred_at=booking.created_at,
    )


def build_transition_event(
    booking: BookingTransaction,
    to_status: BookingStatus,
    occurred_at: datetime,
    reason: str | None,
    provider_operation_id: UUID | None,
    event_id: UUID | None = None,
) -> BookingEvent:
    return BookingEvent(
        id=event_id or uuid4(),
        booking_id=booking.id,
        type=BookingEventType.STATE_TRANSITION,
        sequence=booking.version + 1,
        from_status=booking.status,
        to_status=to_status,
        occurred_at=occurred_at,
        reason=reason,
        provider_operation_id=provider_operation_id,
    )
