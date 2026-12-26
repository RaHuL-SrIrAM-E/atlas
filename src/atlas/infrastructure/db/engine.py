"""Engine and session management; the unit-of-work boundary lives here."""

from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import Engine, create_engine
from sqlalchemy.orm import Session, sessionmaker

from atlas.core.config import normalise_database_url


def create_db_engine(url: str, *, pool_size: int = 10) -> Engine:
    """READ COMMITTED is explicit: correctness relies on constraints and optimistic versions,
    not on serialisable snapshots (see docs/idempotency.md)."""
    return create_engine(
        normalise_database_url(url),
        isolation_level="READ COMMITTED",
        pool_pre_ping=True,
        pool_size=pool_size,
    )


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(engine, expire_on_commit=False)


@contextmanager
def session_scope(factory: sessionmaker[Session]) -> Iterator[Session]:
    """One database transaction: commit on success, roll back on any exception.

    Repositories never commit; callers own the boundary.
    """
    session = factory()
    try:
        yield session
        session.commit()
    except BaseException:
        session.rollback()
        raise
    finally:
        session.close()
