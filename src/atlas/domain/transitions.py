"""Explicit state-transition validation. Pure: no I/O, no clock access."""

from datetime import datetime
from typing import NamedTuple
from uuid import UUID, uuid4

from atlas.domain.events import build_creation_event, build_transition_event
from atlas.domain.models import (
    BookingEvent,
    BookingTransaction,
    ProviderOperation,
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
    to_utc,
)
from atlas.domain.states import ALLOWED_TRANSITIONS, BookingStatus as S


class TransitionError(Exception):
    """Base class for rejected transitions."""


class InvalidTransitionError(TransitionError):
    """The target state is not reachable from the current state."""


class MissingEvidenceError(TransitionError):
    """The transition requires provider evidence that is absent or insufficient."""


class InvalidTimestampError(TransitionError):
    """The timestamp is naive or earlier than the booking's last update."""


class TransitionResult(NamedTuple):
    booking: BookingTransaction
    event: BookingEvent


_CONFIRM_TYPES = frozenset({OpType.CONFIRM_BOOKING, OpType.QUERY_STATUS})
# CANCEL_BOOKING is excluded: a refused cancellation says the booking may still exist.
_FAILURE_TYPES = frozenset(
    {OpType.CREATE_TRIP, OpType.INITIATE_CHECKOUT, OpType.CONFIRM_BOOKING, OpType.QUERY_STATUS}
)


def is_definitive_failure(evidence: ProviderOperation) -> bool:
    """True only for an explicit provider rejection, or a NOT_FOUND the provider guarantees.

    TRANSIENT_FAILURE, TIMEOUT, UNKNOWN, LOOKUP_FAILED, PENDING and a plain NOT_FOUND
    are deliberately not definitive.
    """
    if evidence.type not in _FAILURE_TYPES:
        return False
    if evidence.status is OpStatus.REJECTED:
        return True
    return (
        evidence.status is OpStatus.NOT_FOUND
        and evidence.type is OpType.QUERY_STATUS
        and evidence.not_found_is_authoritative
    )


def _check_evidence(
    booking: BookingTransaction, target: S, evidence: ProviderOperation | None
) -> None:
    if target is S.CONFIRMED:
        _require(booking, evidence, _CONFIRM_TYPES, OpStatus.SUCCEEDED, "confirmation")
    elif target is S.CANCELLED:
        # Invariant: in CREATED no provider side effect has occurred, so there is
        # nothing external to cancel or verify.
        if booking.status is S.CREATED:
            return
        _require(booking, evidence, {OpType.CANCEL_BOOKING}, OpStatus.SUCCEEDED, "cancellation")
    elif target is S.FAILED:
        # Same invariant as above: a local failure before any provider call needs no evidence.
        if booking.status is S.CREATED:
            return
        _require_failure(booking, evidence)


def _require_failure(booking: BookingTransaction, evidence: ProviderOperation | None) -> None:
    if evidence is None:
        raise MissingEvidenceError("failure requires provider evidence")
    if evidence.booking_id != booking.id:
        raise MissingEvidenceError("failure evidence belongs to a different booking")
    if not is_definitive_failure(evidence):
        raise MissingEvidenceError(
            f"{evidence.type}/{evidence.status} is not a definitive provider failure"
        )


def _require(
    booking: BookingTransaction,
    evidence: ProviderOperation | None,
    types: frozenset[OpType] | set[OpType],
    status: OpStatus,
    label: str,
) -> None:
    if evidence is None:
        raise MissingEvidenceError(f"{label} requires provider evidence")
    if evidence.booking_id != booking.id:
        raise MissingEvidenceError(f"{label} evidence belongs to a different booking")
    if evidence.type not in types:
        raise MissingEvidenceError(f"{label} evidence has wrong operation type {evidence.type}")
    if evidence.status is not status:
        raise MissingEvidenceError(f"{label} evidence has status {evidence.status}, need {status}")
    if evidence.provider_reference is None:
        raise MissingEvidenceError(f"{label} evidence has no provider reference")


def create_booking(
    *, now: datetime, booking_id: UUID | None = None, event_id: UUID | None = None
) -> TransitionResult:
    """Create a booking in CREATED (version 0) with its BOOKING_CREATED event (sequence 0).

    Deterministic for fixed `now`, `booking_id` and `event_id`.
    """
    try:
        now = to_utc(now)
    except ValueError as exc:
        raise InvalidTimestampError(str(exc)) from exc
    booking = BookingTransaction(id=booking_id or uuid4(), created_at=now, updated_at=now)
    return TransitionResult(booking, build_creation_event(booking, event_id))


def transition(
    booking: BookingTransaction,
    target: S,
    *,
    now: datetime,
    evidence: ProviderOperation | None = None,
    reason: str | None = None,
    event_id: UUID | None = None,
) -> TransitionResult:
    """Validate and apply a transition; returns the new booking and its event."""
    try:
        now = to_utc(now)
    except ValueError as exc:
        raise InvalidTimestampError(str(exc)) from exc
    if now < booking.updated_at:
        raise InvalidTimestampError("now precedes the booking's last update")
    if target not in ALLOWED_TRANSITIONS[booking.status]:
        raise InvalidTransitionError(f"{booking.status} -> {target} is not allowed")
    _check_evidence(booking, target, evidence)

    event = build_transition_event(
        booking, target, now, reason, evidence.id if evidence else None, event_id
    )
    updated = booking.model_copy(
        update={"status": target, "version": booking.version + 1, "updated_at": now}
    )
    return TransitionResult(updated, event)
