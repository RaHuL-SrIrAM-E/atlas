"""Durable, concurrency-safe idempotent booking creation. See docs/idempotency.md."""

from collections.abc import Mapping
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session, sessionmaker

from atlas.domain.transitions import create_booking
from atlas.infrastructure.db.canonical import fingerprint
from atlas.infrastructure.db.engine import session_scope
from atlas.infrastructure.db.errors import IdempotencyConflictError, InvalidPayloadError
from atlas.infrastructure.db.orm import IdempotencyRecordRow
from atlas.application.records import CreateOutcome, StoredBooking
from atlas.infrastructure.db.repositories import BookingRepository, EventRepository

MAX_KEY_LENGTH = 255


def creation_scope(provider: str) -> str:
    return f"booking.create:{provider}"


def create_idempotent(
    session: Session,
    *,
    provider: str,
    idempotency_key: str,
    payload: Mapping[str, Any],
    now: datetime,
    booking_id: UUID | None = None,
    event_id: UUID | None = None,
) -> CreateOutcome:
    """Idempotent creation inside the caller's transaction (see docs/idempotency.md)."""
    if not provider:
        raise InvalidPayloadError("provider must not be empty")
    if not 1 <= len(idempotency_key) <= MAX_KEY_LENGTH or "\x00" in idempotency_key:
        raise InvalidPayloadError(f"idempotency key must be 1..{MAX_KEY_LENGTH} characters")
    payload = dict(payload)
    digest = fingerprint(payload)  # validates and canonicalises before touching the DB
    scope = creation_scope(provider)

    # Pure domain call: also validates `now` before any database work.
    booking, event = create_booking(now=now, booking_id=booking_id or uuid4(), event_id=event_id)

    # 1. Claim the key. A concurrent claimant blocks here on the unique index until the
    #    winner commits (-> we get no row) or rolls back (-> we win).
    claimed = session.execute(
        insert(IdempotencyRecordRow)
        .values(
            scope=scope,
            idempotency_key=idempotency_key,
            request_fingerprint=digest,
            transaction_id=booking.id,
            created_at=booking.created_at,
        )
        .on_conflict_do_nothing(index_elements=["scope", "idempotency_key"])
        .returning(IdempotencyRecordRow.transaction_id)
    ).first()

    if claimed is None:
        return _replay(session, scope, idempotency_key, digest)

    # 2. Booking + BOOKING_CREATED event in the same transaction. The record's FK is
    #    DEFERRED, so the booking row may be inserted after the claim.
    BookingRepository(session).add(booking, provider=provider, request_payload=payload)
    EventRepository(session).append(event)
    stored = BookingRepository(session).get(booking.id)
    assert stored is not None
    return CreateOutcome(stored, created=True)


def _replay(session: Session, scope: str, key: str, digest: str) -> CreateOutcome:
    # Fresh statement => fresh snapshot under READ COMMITTED: sees the committed winner.
    record = session.scalars(
        select(IdempotencyRecordRow).where(
            IdempotencyRecordRow.scope == scope, IdempotencyRecordRow.idempotency_key == key
        )
    ).one()
    if record.request_fingerprint != digest:
        raise IdempotencyConflictError(
            f"idempotency key {key!r} was already used with a different payload"
        )
    stored = BookingRepository(session).get(record.transaction_id)
    assert stored is not None  # FK RESTRICT guarantees the booking exists
    return CreateOutcome(stored, created=False)


class IdempotentBookingCreator:
    """Owns its own transaction; used where no wider unit of work exists."""

    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self._factory = session_factory

    def create(
        self,
        *,
        provider: str,
        idempotency_key: str,
        payload: Mapping[str, Any],
        now: datetime,
        booking_id: UUID | None = None,
        event_id: UUID | None = None,
    ) -> CreateOutcome:
        with session_scope(self._factory) as session:
            return create_idempotent(
                session,
                provider=provider,
                idempotency_key=idempotency_key,
                payload=payload,
                now=now,
                booking_id=booking_id,
                event_id=event_id,
            )
