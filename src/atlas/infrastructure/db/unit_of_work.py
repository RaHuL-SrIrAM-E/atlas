"""SQLAlchemy implementation of the application's UnitOfWork port."""

from collections.abc import Mapping
from datetime import datetime, timezone
from types import TracebackType
from typing import Any, Protocol, Self
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.records import CreateOutcome
from atlas.infrastructure.db.idempotency import create_idempotent
from atlas.infrastructure.db.repositories import (
    AnnotationRepository,
    BookingRepository,
    EventRepository,
    OperationRepository,
)


class TimeSource(Protocol):
    """Where persisted time comes from. Production: the database server's clock."""

    def now(self, session: Session) -> datetime: ...


class PostgresTime:
    """The PostgreSQL server's wall clock (`clock_timestamp()`), as timezone-aware UTC.

    One authoritative clock for every Atlas process, so leases, schedules and lifecycle
    timestamps cannot be skewed by an application host's clock.
    """

    def now(self, session: Session) -> datetime:
        value = session.execute(text("SELECT clock_timestamp()")).scalar_one()
        return value.astimezone(timezone.utc)


class SqlAlchemyUnitOfWork:
    """One database transaction. Commits on clean exit, rolls back on any exception
    (including BaseException, so a simulated crash never commits)."""

    bookings: BookingRepository
    events: EventRepository
    operations: OperationRepository
    annotations: AnnotationRepository

    def __init__(
        self, factory: sessionmaker[Session], time_source: TimeSource | None = None
    ) -> None:
        self._factory = factory
        self._time: TimeSource = time_source or PostgresTime()
        self._session: Session | None = None

    def __enter__(self) -> Self:
        self._session = self._factory()
        self.bookings = BookingRepository(self._session)
        self.events = EventRepository(self._session)
        self.operations = OperationRepository(self._session)
        self.annotations = AnnotationRepository(self._session)
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        assert self._session is not None
        try:
            if exc_type is None:
                self._session.commit()
            else:
                self._session.rollback()
        finally:
            self._session.close()
            self._session = None

    def now(self) -> datetime:
        assert self._session is not None
        return self._time.now(self._session)

    def create_booking_idempotent(
        self,
        *,
        provider: str,
        idempotency_key: str,
        payload: Mapping[str, Any],
        now: datetime,
        booking_id: UUID | None = None,
    ) -> CreateOutcome:
        assert self._session is not None
        return create_idempotent(
            self._session,
            provider=provider,
            idempotency_key=idempotency_key,
            payload=payload,
            now=now,
            booking_id=booking_id,
        )
