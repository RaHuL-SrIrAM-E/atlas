from datetime import datetime
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from atlas.domain.models import ProviderOperation
from atlas.infrastructure.db.errors import OperationNotFoundError
from atlas.infrastructure.db.orm import ProviderOperationRow
from atlas.infrastructure.db.records import StoredOperation
from atlas.infrastructure.db.repositories._errors import translate_integrity_errors


def _to_stored(row: ProviderOperationRow) -> StoredOperation:
    return StoredOperation(
        operation=ProviderOperation(
            id=row.operation_id,
            booking_id=row.transaction_id,
            type=row.operation_type,  # type: ignore[arg-type]
            status=row.status,  # type: ignore[arg-type]
            idempotency_key=row.provider_request_id,
            provider_reference=row.provider_reference,
            not_found_is_authoritative=row.not_found_is_authoritative,
            created_at=row.created_at,
            completed_at=row.completed_at,
        ),
        attempt_count=row.attempt_count,
        last_error=row.last_error,
        updated_at=row.updated_at,
    )


class OperationRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def add(self, operation: ProviderOperation) -> None:
        with translate_integrity_errors():
            self._session.add(
                ProviderOperationRow(
                    operation_id=operation.id,
                    transaction_id=operation.booking_id,
                    operation_type=operation.type.value,
                    provider_request_id=operation.idempotency_key,
                    status=operation.status.value,
                    attempt_count=0,
                    last_error=None,
                    provider_reference=operation.provider_reference,
                    not_found_is_authoritative=operation.not_found_is_authoritative,
                    created_at=operation.created_at,
                    updated_at=operation.completed_at or operation.created_at,
                    completed_at=operation.completed_at,
                )
            )
            self._session.flush()

    def get(self, operation_id: UUID) -> StoredOperation | None:
        row = self._session.get(ProviderOperationRow, operation_id)
        return _to_stored(row) if row else None

    def list_for_transaction(self, transaction_id: UUID) -> list[StoredOperation]:
        rows = self._session.scalars(
            select(ProviderOperationRow)
            .where(ProviderOperationRow.transaction_id == transaction_id)
            .order_by(ProviderOperationRow.created_at, ProviderOperationRow.operation_id)
        )
        return [_to_stored(r) for r in rows]

    def update(self, operation: ProviderOperation, *, now: datetime) -> None:
        """Update the mutable outcome fields (status, reference, authoritative flag, completion).

        Type, owning transaction and provider request id are immutable.
        """
        with translate_integrity_errors():
            result = self._session.execute(
                update(ProviderOperationRow)
                .where(ProviderOperationRow.operation_id == operation.id)
                .values(
                    status=operation.status.value,
                    provider_reference=operation.provider_reference,
                    not_found_is_authoritative=operation.not_found_is_authoritative,
                    completed_at=operation.completed_at,
                    updated_at=now,
                )
            )
        if result.rowcount != 1:  # type: ignore[attr-defined]
            raise OperationNotFoundError(str(operation.id))
        self._session.expire_all()

    def record_attempt(
        self, operation_id: UUID, *, now: datetime, error: str | None = None
    ) -> None:
        """Atomically increment attempt_count (safe under concurrency) and store the last error."""
        result = self._session.execute(
            update(ProviderOperationRow)
            .where(ProviderOperationRow.operation_id == operation_id)
            .values(
                attempt_count=ProviderOperationRow.attempt_count + 1,
                last_error=error,
                updated_at=now,
            )
        )
        if result.rowcount != 1:  # type: ignore[attr-defined]
            raise OperationNotFoundError(str(operation_id))
        self._session.expire_all()
