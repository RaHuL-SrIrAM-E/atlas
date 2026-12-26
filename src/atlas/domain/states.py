"""Booking states and the static transition graph."""

from enum import StrEnum


class BookingStatus(StrEnum):
    CREATED = "CREATED"
    TRIP_CREATED = "TRIP_CREATED"
    CHECKOUT_INITIATED = "CHECKOUT_INITIATED"
    AWAITING_CONFIRMATION = "AWAITING_CONFIRMATION"
    CONFIRMED = "CONFIRMED"
    OUTCOME_UNKNOWN = "OUTCOME_UNKNOWN"
    RECONCILIATION_REQUIRED = "RECONCILIATION_REQUIRED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


S = BookingStatus

# Structural graph only. Evidence requirements are enforced in transitions.py.
ALLOWED_TRANSITIONS: dict[BookingStatus, frozenset[BookingStatus]] = {
    # CREATED -> OUTCOME_UNKNOWN: an uncertain CREATE_TRIP must not leave the booking looking untouched.
    S.CREATED: frozenset({S.TRIP_CREATED, S.OUTCOME_UNKNOWN, S.FAILED, S.CANCELLED}),
    S.TRIP_CREATED: frozenset({S.CHECKOUT_INITIATED, S.FAILED, S.CANCELLED}),
    S.CHECKOUT_INITIATED: frozenset({S.AWAITING_CONFIRMATION, S.OUTCOME_UNKNOWN, S.FAILED}),
    S.AWAITING_CONFIRMATION: frozenset({S.CONFIRMED, S.OUTCOME_UNKNOWN, S.FAILED}),
    # Uncertain outcomes may only proceed to reconciliation, never straight to FAILED.
    S.OUTCOME_UNKNOWN: frozenset({S.RECONCILIATION_REQUIRED}),
    # RECONCILIATION_REQUIRED -> TRIP_CREATED: reconciliation of an uncertain CREATE_TRIP (needs evidence).
    S.RECONCILIATION_REQUIRED: frozenset({S.TRIP_CREATED, S.CONFIRMED, S.FAILED, S.CANCELLED}),
    S.CONFIRMED: frozenset({S.CANCELLED}),
    S.FAILED: frozenset(),
    S.CANCELLED: frozenset(),
}

TERMINAL_STATES: frozenset[BookingStatus] = frozenset(
    s for s, targets in ALLOWED_TRANSITIONS.items() if not targets
)
