from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from atlas.domain.models import BookingTransaction
from atlas.infrastructure.db.canonical import validate_json
from atlas.infrastructure.db.errors import BookingNotFoundError, ConcurrentModificationError
from atlas.infrastructure.db.orm import BookingTransactionRow
from atlas.infrastructure.db.records import StoredBooking
from atlas.infrastructure.db.repositories._errors import translate_integrity_errors


def to_stored(row: BookingTransactionRow) -> StoredBooking:
    return StoredBooking(
        booking=BookingTransaction(
            id=row.transaction_id,
            status=row.status,  # type: ignore[arg-type]  # validated by pydantic
            version=row.version,
            created_at=row.created_at,
            updated_at=row.updated_at,
        ),
        provider=row.provider,
        provider_reference=row.provider_reference,
        request_payload=row.request_payload,
    )


class BookingRepository:
    """Never commits; the caller owns the transaction (see engine.session_scope)."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def add(
        self,
        booking: BookingTransaction,
        *,
        provider: str,
        request_payload: dict[str, object],
        provider_reference: str | None = None,
    ) -> None:
        validate_json(request_payload)
        with translate_integrity_errors():
            self._session.add(
                BookingTransactionRow(
                    transaction_id=booking.id,
                    status=booking.status.value,
                    version=booking.version,
                    provider=provider,
                    provider_reference=provider_reference,
                    request_payload=request_payload,
                    created_at=booking.created_at,
                    updated_at=booking.updated_at,
                )
            )
            self._session.flush()

    def get(self, transaction_id: UUID) -> StoredBooking | None:
        row = self._session.get(BookingTransactionRow, transaction_id)
        return to_stored(row) if row else None

    def update(
        self,
        booking: BookingTransaction,
        *,
        expected_version: int,
        provider_reference: str | None = None,
    ) -> None:
        """Compare-and-set on `version`. `provider_reference=None` leaves it unchanged.

        Under READ COMMITTED a concurrent updater blocks on the row lock, then re-evaluates the
        WHERE clause against the committed row and matches nothing.
        """
        if booking.version != expected_version + 1:
            raise ValueError("updated booking must be exactly one version ahead of expected_version")
        values: dict[str, object] = {
            "status": booking.status.value,
            "version": booking.version,
            "updated_at": booking.updated_at,
        }
        if provider_reference is not None:
            values["provider_reference"] = provider_reference
        result = self._session.execute(
            update(BookingTransactionRow)
            .where(
                BookingTransactionRow.transaction_id == booking.id,
                BookingTransactionRow.version == expected_version,
            )
            .values(**values)
        )
        if result.rowcount == 1:  # type: ignore[attr-defined]
            self._session.expire_all()
            return
        exists = self._session.scalar(
            select(BookingTransactionRow.transaction_id).where(
                BookingTransactionRow.transaction_id == booking.id
            )
        )
        if exists is None:
            raise BookingNotFoundError(str(booking.id))
        raise ConcurrentModificationError(
            f"booking {booking.id} is no longer at version {expected_version}"
        )
