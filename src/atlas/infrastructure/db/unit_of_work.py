"""SQLAlchemy implementation of the application's UnitOfWork port."""

from collections.abc import Mapping
from datetime import datetime, timezone
from types import TracebackType
from typing import Any, Protocol, Self
from uuid import UUID

from sqlalchemy import exc as sa_exc
from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.errors import InfrastructureUnavailableError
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


def is_infrastructure_failure(exc: BaseException) -> bool:
    """Connection/pool/server-side operational failures (incl. deadlock and statement timeout):
    they say nothing about the data being processed. Integrity and data errors are NOT included."""
    return isinstance(exc, (sa_exc.OperationalError, sa_exc.InterfaceError, sa_exc.TimeoutError)) or (
        isinstance(exc, sa_exc.DBAPIError) and exc.connection_invalidated
    )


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
        session = self._session
        failure: BaseException | None = exc
        try:
            if exc is None:
                session.commit()
            else:
                try:
                    session.rollback()
                except Exception:  # noqa: BLE001 - a failed rollback must not mask the original error
                    pass
        except Exception as commit_error:  # noqa: BLE001
            failure = commit_error  # the commit itself failed; BaseException still propagates
        finally:
            self._session = None
            try:
                session.close()
            except Exception:  # noqa: BLE001 - a dead connection cannot be closed cleanly
                pass
        if failure is not None and is_infrastructure_failure(failure):
            raise InfrastructureUnavailableError(type(failure).__name__) from failure
        if exc is None and failure is not None:
            raise failure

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
