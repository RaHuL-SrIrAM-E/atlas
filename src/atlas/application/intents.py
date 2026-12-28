"""Phase 1 for writes (persisting an intent), shared by `advance()` and `run_once()`.

The booking row lock serialises concurrent openers: exactly one of them creates the intent.
No provider call happens here; the caller dispatches the returned operation afterwards.
"""

from datetime import datetime, timedelta
from uuid import UUID

from atlas.application.dispatcher import apply_transition
from atlas.application.interpreter import is_uncertain
from atlas.application.ports import UnitOfWork, UnitOfWorkFactory
from atlas.application.records import StoredBooking
from atlas.domain.models import (
    ProviderOperation,
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
)
from atlas.domain.states import BookingStatus as S


def open_trip_intent(uow_factory: UnitOfWorkFactory, booking_id: UUID) -> UUID | None:
    """None (nothing written) if the booking is parked or no longer needs this step."""
    with uow_factory() as u:
        sb = u.bookings.get_for_update(booking_id)
        assert sb is not None
        if sb.manual_review_reason is not None:  # under the lock: a park cannot slip in
            return None
        return _add_trip_intent(u, sb, u.now())  # time is read after the lock


def open_checkout_intent(uow_factory: UnitOfWorkFactory, booking_id: UUID) -> UUID | None:
    """The state change to CHECKOUT_INITIATED and the intent row commit together.

    None (nothing written) if the booking is parked or no longer needs this step.
    """
    with uow_factory() as u:
        sb = u.bookings.get_for_update(booking_id)
        assert sb is not None
        if sb.manual_review_reason is not None:  # under the lock: a park cannot slip in
            return None
        return _add_checkout_intent(u, sb, u.now())


def open_next_intent(
    uow_factory: UnitOfWorkFactory, booking_id: UUID, *, min_idle: timedelta
) -> UUID | None:
    """Recovery's entry point: open whichever write a CREATED / TRIP_CREATED booking needs next.

    Eligibility is checked again under the row lock, because the booking may have been parked,
    backed off, leased, touched (`min_idle`) or advanced since it was listed. None means "leave it alone".
    """
    with uow_factory() as u:
        sb = u.bookings.get_for_update(booking_id)
        if sb is None:
            return None
        now = u.now()
        if sb.booking.updated_at > now - min_idle:
            return None
        if sb.manual_review_reason is not None or any(
            t is not None and t > now for t in (sb.next_action_at, sb.recovery_retry_at)
        ):
            return None
        if any(
            o.operation.status is OpStatus.PENDING  # an intent or an attempt in flight
            or (o.operation.type is not OpType.QUERY_STATUS and is_uncertain(o))
            for o in u.operations.list_for_transaction(booking_id)
        ):
            return None
        if sb.booking.status is S.CREATED:
            return _add_trip_intent(u, sb, now)
        return _add_checkout_intent(u, sb, now)  # no-op unless TRIP_CREATED


def _write_pending(u: UnitOfWork, booking_id: UUID) -> bool:
    """Only one unresolved write per booking may exist; adding another would raise."""
    return any(
        o.operation.status is OpStatus.PENDING and o.operation.type is not OpType.QUERY_STATUS
        for o in u.operations.list_for_transaction(booking_id)
    )


def _add_trip_intent(u: UnitOfWork, sb: StoredBooking, now: datetime) -> UUID | None:
    booking_id = sb.booking.id
    if _write_pending(u, booking_id):
        return None
    if sb.booking.status is not S.CREATED or u.operations.count_of_type(
        booking_id, OpType.CREATE_TRIP.value
    ):
        return None
    op = ProviderOperation(
        booking_id=booking_id,
        type=OpType.CREATE_TRIP,
        status=OpStatus.PENDING,
        idempotency_key=f"{booking_id}:CREATE_TRIP:1",
        created_at=now,
    )
    u.operations.add(op)
    return op.id


def _add_checkout_intent(u: UnitOfWork, sb: StoredBooking, now: datetime) -> UUID | None:
    booking_id = sb.booking.id
    if _write_pending(u, booking_id):
        return None
    if sb.booking.status is not S.TRIP_CREATED or u.operations.count_of_type(
        booking_id, OpType.INITIATE_CHECKOUT.value
    ):
        return None
    op = ProviderOperation(
        booking_id=booking_id,
        type=OpType.INITIATE_CHECKOUT,
        status=OpStatus.PENDING,
        idempotency_key=f"{booking_id}:INITIATE_CHECKOUT:1",
        created_at=now,
    )
    u.operations.add(op)
    apply_transition(
        u,
        sb,
        S.CHECKOUT_INITIATED,
        now=now,
        evidence=None,
        reason="checkout intent recorded",
        metadata={"operation_id": str(op.id), "operation_type": op.type.value},
        provider_reference=None,
    )
    return op.id
