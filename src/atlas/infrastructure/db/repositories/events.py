from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from atlas.domain.models import BookingEvent
from atlas.infrastructure.db.canonical import ensure_no_sensitive_keys, validate_json
from atlas.infrastructure.db.orm import TransactionEventRow
from atlas.infrastructure.db.records import StoredEvent
from atlas.infrastructure.db.repositories._errors import translate_integrity_errors


def _to_stored(row: TransactionEventRow) -> StoredEvent:
    metadata = dict(row.event_metadata)
    return StoredEvent(
        event=BookingEvent(
            id=row.event_id,
            booking_id=row.transaction_id,
            type=row.event_type,  # type: ignore[arg-type]
            sequence=row.sequence,
            from_status=row.previous_state,  # type: ignore[arg-type]
            to_status=row.new_state,  # type: ignore[arg-type]
            occurred_at=row.occurred_at,
            reason=metadata.get("reason"),
            provider_operation_id=row.provider_operation_id,
        ),
        metadata=metadata,
    )


class EventRepository:
    """Append-only: there is deliberately no update or delete (a DB trigger also forbids them)."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def append(self, event: BookingEvent, metadata: dict[str, Any] | None = None) -> None:
        stored = dict(metadata or {})
        if event.reason is not None:
            if stored.setdefault("reason", event.reason) != event.reason:
                raise ValueError("metadata['reason'] conflicts with event.reason")
        validate_json(stored)
        ensure_no_sensitive_keys(stored)
        with translate_integrity_errors():
            self._session.add(
                TransactionEventRow(
                    event_id=event.id,
                    transaction_id=event.booking_id,
                    event_type=event.type.value,
                    sequence=event.sequence,
                    previous_state=event.from_status.value if event.from_status else None,
                    new_state=event.to_status.value,
                    provider_operation_id=event.provider_operation_id,
                    event_metadata=stored,
                    occurred_at=event.occurred_at,
                )
            )
            self._session.flush()

    def list_for_transaction(self, transaction_id: UUID) -> list[StoredEvent]:
        rows = self._session.scalars(
            select(TransactionEventRow)
            .where(TransactionEventRow.transaction_id == transaction_id)
            .order_by(TransactionEventRow.sequence)
        )
        return [_to_stored(r) for r in rows]

    def get(self, event_id: UUID) -> StoredEvent | None:
        row = self._session.get(TransactionEventRow, event_id)
        return _to_stored(row) if row else None
