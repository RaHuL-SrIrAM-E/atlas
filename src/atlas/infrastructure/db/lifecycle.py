"""Atomic persistence primitives for lifecycle changes (no orchestration)."""

from typing import Any

from sqlalchemy.orm import Session

from atlas.domain.transitions import TransitionResult
from atlas.infrastructure.db.repositories import BookingRepository, EventRepository


def persist_transition(
    session: Session,
    *,
    expected_version: int,
    result: TransitionResult,
    metadata: dict[str, Any] | None = None,
    provider_reference: str | None = None,
) -> None:
    """Compare-and-set the booking row and append its event in the caller's transaction.

    Raises ConcurrentModificationError if another writer got there first. Both writes commit
    or roll back together when the caller's session_scope exits.
    """
    if result.event.sequence != result.booking.version:
        raise ValueError("event sequence must equal the new booking version")
    BookingRepository(session).update(
        result.booking, expected_version=expected_version, provider_reference=provider_reference
    )
    EventRepository(session).append(result.event, metadata)
