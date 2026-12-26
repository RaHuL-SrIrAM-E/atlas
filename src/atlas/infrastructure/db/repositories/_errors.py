"""Translate driver integrity errors into persistence errors."""

from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy.exc import IntegrityError

from atlas.infrastructure.db.errors import DuplicateRecordError, ForeignKeyViolationError


@contextmanager
def translate_integrity_errors() -> Iterator[None]:
    """Only unique (23505) and foreign-key (23503) violations are translated.

    Check/trigger violations propagate as IntegrityError/DBAPIError: they indicate bugs.
    """
    try:
        yield
    except IntegrityError as exc:
        code = getattr(exc.orig, "sqlstate", None)
        if code == "23505":
            raise DuplicateRecordError(str(exc.orig)) from exc
        if code == "23503":
            raise ForeignKeyViolationError(str(exc.orig)) from exc
        raise
