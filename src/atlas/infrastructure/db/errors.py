"""Persistence-level errors."""

from atlas.application.errors import LostRaceError


class PersistenceError(Exception):
    """Base class."""


class ConcurrentModificationError(PersistenceError, LostRaceError):
    """Optimistic concurrency check failed: the stored version is not the expected one."""


class UnresolvedWriteError(PersistenceError):
    """A terminal status was requested while a write may still be sent or executed."""


class BookingNotFoundError(PersistenceError):
    pass


class OperationNotFoundError(PersistenceError):
    pass


class DuplicateRecordError(PersistenceError):
    """A uniqueness constraint rejected the insert (id, event sequence, provider request id)."""


class ForeignKeyViolationError(PersistenceError):
    """A foreign key rejected the insert (missing or cross-transaction parent)."""


class IdempotencyConflictError(PersistenceError):
    """The idempotency key was already used with a different request payload."""


class InvalidPayloadError(PersistenceError, ValueError):
    """Payload or metadata is not canonicalisable (floats, NaN, non-JSON types, ...)."""


class InvalidAnnotationError(PersistenceError, ValueError):
    """An annotation would be written out of order (its time precedes the booking's last change
    or the previous annotation). Timestamps are validated strictly, never clamped."""
