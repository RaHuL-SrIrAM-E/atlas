from collections.abc import Mapping
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.orm import Session

from atlas.domain.models import AnnotationKind, BookingAnnotation
from atlas.domain.states import BookingStatus
from atlas.infrastructure.db.canonical import ensure_no_sensitive_keys, validate_json
from atlas.infrastructure.db.errors import BookingNotFoundError, InvalidAnnotationError
from atlas.infrastructure.db.orm import BookingTransactionRow, TransactionAnnotationRow as Row
from atlas.infrastructure.db.repositories._errors import translate_integrity_errors


def _to_model(row: Row) -> BookingAnnotation:
    return BookingAnnotation(
        id=row.annotation_id,
        booking_id=row.transaction_id,
        sequence=row.sequence,
        kind=AnnotationKind(row.kind),
        booking_status=BookingStatus(row.booking_status),
        booking_version=row.booking_version,
        operation_id=row.operation_id,
        detail=dict(row.detail),
        occurred_at=row.occurred_at,
    )


class AnnotationRepository:
    """Append-only operational decisions. There is deliberately no update or delete (a database
    trigger also forbids them). Never commits.

    Sequence allocation is safe by itself: `append` takes the booking row lock, so every writer
    of a booking's annotations (and of its lifecycle) is serialised until commit.
    """

    def __init__(self, session: Session) -> None:
        self._session = session

    def append(
        self,
        booking_id: UUID,
        kind: AnnotationKind,
        *,
        now: datetime,
        operation_id: UUID | None = None,
        detail: Mapping[str, Any] | None = None,
        annotation_id: UUID | None = None,
    ) -> BookingAnnotation:
        """Record a decision. `now` must be database time read after the booking row lock.

        The booking's current status and version are read from the locked row (never trusted
        from the caller), so the annotation is positioned exactly between the lifecycle events
        it falls between.
        """
        payload = dict(detail or {})
        validate_json(payload)
        ensure_no_sensitive_keys(payload)

        booking = self._session.scalars(
            select(BookingTransactionRow)
            .where(BookingTransactionRow.transaction_id == booking_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        ).one_or_none()
        if booking is None:
            raise BookingNotFoundError(str(booking_id))

        last = self._session.execute(
            select(Row.sequence, Row.occurred_at)
            .where(Row.transaction_id == booking_id)
            .order_by(Row.sequence.desc())
            .limit(1)
        ).first()
        annotation = BookingAnnotation(
            id=annotation_id or uuid4(),
            booking_id=booking_id,
            sequence=(last.sequence if last else 0) + 1,
            kind=kind,
            booking_status=BookingStatus(booking.status),
            booking_version=booking.version,
            operation_id=operation_id,
            detail=payload,
            occurred_at=now,
        )
        if annotation.occurred_at < booking.updated_at:
            raise InvalidAnnotationError("annotation time precedes the booking's last change")
        if last is not None and annotation.occurred_at < last.occurred_at:
            raise InvalidAnnotationError("annotation time precedes the previous annotation")

        with translate_integrity_errors():
            self._session.add(
                Row(
                    annotation_id=annotation.id,
                    transaction_id=booking_id,
                    sequence=annotation.sequence,
                    kind=kind.value,
                    booking_status=annotation.booking_status.value,
                    booking_version=annotation.booking_version,
                    operation_id=operation_id,
                    detail=payload,
                    occurred_at=annotation.occurred_at,
                )
            )
            self._session.flush()
        return annotation

    def list_for_transaction(self, booking_id: UUID) -> list[BookingAnnotation]:
        rows = self._session.scalars(
            select(Row).where(Row.transaction_id == booking_id).order_by(Row.sequence)
        )
        return [_to_model(r) for r in rows]
