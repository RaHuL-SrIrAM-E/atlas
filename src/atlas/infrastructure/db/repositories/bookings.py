from uuid import UUID

from datetime import datetime, timedelta

from sqlalchemy import ColumnElement, and_, exists, func, or_, select, update
from sqlalchemy.orm import Session

from atlas.application.provider import SideEffectCertainty
from atlas.domain.models import (
    BookingTransaction,
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
)
from atlas.domain.states import BookingStatus as S, TERMINAL_STATES
from atlas.infrastructure.db.canonical import validate_json
from atlas.infrastructure.db.errors import (
    BookingNotFoundError,
    ConcurrentModificationError,
    UnresolvedWriteError,
)
from atlas.infrastructure.db.orm import BookingTransactionRow, ProviderOperationRow
from atlas.application.records import StoredBooking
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
        next_action_at=row.next_action_at,
        reconcile_attempts=row.reconcile_attempts,
        manual_review_reason=row.manual_review_reason,
        recovery_failures=row.recovery_failures,
        recovery_retry_at=row.recovery_retry_at,
        last_recovery_error=row.last_recovery_error,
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

    def get_for_update(self, transaction_id: UUID) -> StoredBooking | None:
        """Read under a row lock: serialises every writer of this booking until commit."""
        row = self._session.scalars(
            select(BookingTransactionRow)
            .where(BookingTransactionRow.transaction_id == transaction_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        ).one_or_none()
        return to_stored(row) if row else None

    def set_schedule(
        self,
        transaction_id: UUID,
        *,
        next_action_at: datetime | None,
        reconcile_attempts: int | None = None,
        manual_review_reason: str | None | type[...] = ...,
    ) -> None:
        """Scheduling/review metadata only; does not touch status or version."""
        values: dict[str, object] = {"next_action_at": next_action_at}
        if reconcile_attempts is not None:
            values["reconcile_attempts"] = reconcile_attempts
        if manual_review_reason is not ...:
            values["manual_review_reason"] = manual_review_reason
        result = self._session.execute(
            update(BookingTransactionRow)
            .where(BookingTransactionRow.transaction_id == transaction_id)
            .values(**values)
        )
        if result.rowcount != 1:  # type: ignore[attr-defined]
            raise BookingNotFoundError(str(transaction_id))
        self._session.expire_all()

    def claim_for_action(self, transaction_id: UUID, *, now: datetime, until: datetime) -> bool:
        """Lease the next poll/reconciliation step. Exactly one concurrent caller wins."""
        result = self._session.execute(
            update(BookingTransactionRow)
            .where(
                BookingTransactionRow.transaction_id == transaction_id,
                BookingTransactionRow.manual_review_reason.is_(None),
                or_(
                    BookingTransactionRow.next_action_at.is_(None),
                    BookingTransactionRow.next_action_at <= now,
                ),
            )
            .values(next_action_at=until)
        )
        self._session.expire_all()
        return result.rowcount == 1  # type: ignore[attr-defined]

    # ---- recovery failure tracking: single atomic statements, never touching next_action_at ----

    def increment_recovery_failures(self, transaction_id: UUID, *, error: str) -> int:
        """Atomic `recovery_failures + 1` (no read-modify-write, so concurrent workers cannot
        lose an increment). `error` is an exception class name, truncated to the column limit."""
        count = self._session.execute(
            update(BookingTransactionRow)
            .where(BookingTransactionRow.transaction_id == transaction_id)
            .values(
                recovery_failures=BookingTransactionRow.recovery_failures + 1,
                last_recovery_error=error[:200],
            )
            .returning(BookingTransactionRow.recovery_failures)
        ).scalar_one_or_none()
        if count is None:
            raise BookingNotFoundError(str(transaction_id))
        self._session.expire_all()
        return int(count)

    def set_recovery_backoff(
        self, transaction_id: UUID, *, retry_at: datetime | None, park_reason: str | None
    ) -> None:
        """Set the backoff; park only if not already parked (never overwrites an existing
        manual-review reason). Leaves `next_action_at` and the lifecycle untouched."""
        values: dict[str, object] = {"recovery_retry_at": retry_at}
        if park_reason is not None:
            values["manual_review_reason"] = func.coalesce(
                BookingTransactionRow.manual_review_reason, park_reason
            )
        result = self._session.execute(
            update(BookingTransactionRow)
            .where(BookingTransactionRow.transaction_id == transaction_id)
            .values(**values)
        )
        if result.rowcount != 1:  # type: ignore[attr-defined]
            raise BookingNotFoundError(str(transaction_id))
        self._session.expire_all()

    def clear_recovery_failures(self, transaction_id: UUID) -> bool:
        """A clean pass resets the streak. Writes nothing when there is nothing to clear."""
        result = self._session.execute(
            update(BookingTransactionRow)
            .where(
                BookingTransactionRow.transaction_id == transaction_id,
                or_(
                    BookingTransactionRow.recovery_failures > 0,
                    BookingTransactionRow.recovery_retry_at.is_not(None),
                ),
            )
            .values(recovery_failures=0, recovery_retry_at=None, last_recovery_error=None)
        )
        self._session.expire_all()
        return result.rowcount == 1  # type: ignore[attr-defined]

    def list_due(self, now: datetime, statuses: list[str], limit: int) -> list[UUID]:
        rows = self._session.scalars(
            select(BookingTransactionRow.transaction_id)
            .where(
                BookingTransactionRow.status.in_(statuses),
                BookingTransactionRow.manual_review_reason.is_(None),
                or_(
                    BookingTransactionRow.next_action_at.is_(None),
                    BookingTransactionRow.next_action_at <= now,
                ),
                or_(
                    BookingTransactionRow.recovery_retry_at.is_(None),
                    BookingTransactionRow.recovery_retry_at <= now,
                ),
            )
            .order_by(BookingTransactionRow.updated_at)
            .limit(limit)
        )
        return list(rows)

    def list_workflow_ready(
        self, now: datetime, limit: int, *, min_idle: timedelta
    ) -> list[UUID]:
        """CREATED / TRIP_CREATED bookings whose next write has no operation yet, oldest first.

        Only bookings whose last lifecycle change is at least `min_idle` old. Excludes parked, backing-off and leased bookings, and any with an intent, an attempt in
        flight or an unresolved (maybe executed) write. Due intents are `list_dispatchable`'s job.
        """

        def has_operation(*conditions: ColumnElement[bool]) -> ColumnElement[bool]:
            return exists().where(
                ProviderOperationRow.transaction_id == BookingTransactionRow.transaction_id,
                *conditions,
            )

        def next_step(status: S, write: OpType) -> ColumnElement[bool]:
            return and_(
                BookingTransactionRow.status == status.value,
                ~has_operation(ProviderOperationRow.operation_type == write.value),
            )

        rows = self._session.scalars(
            select(BookingTransactionRow.transaction_id)
            .where(
                or_(
                    next_step(S.CREATED, OpType.CREATE_TRIP),
                    next_step(S.TRIP_CREATED, OpType.INITIATE_CHECKOUT),
                ),
                ~has_operation(ProviderOperationRow.status == OpStatus.PENDING.value),
                ~has_operation(
                    ProviderOperationRow.operation_type != OpType.QUERY_STATUS.value,
                    ProviderOperationRow.side_effect_certainty
                    == SideEffectCertainty.MAYBE_EXECUTED.value,
                    ProviderOperationRow.status != OpStatus.SUCCEEDED.value,
                ),
                BookingTransactionRow.updated_at <= now - min_idle,
                BookingTransactionRow.manual_review_reason.is_(None),
                or_(
                    BookingTransactionRow.next_action_at.is_(None),
                    BookingTransactionRow.next_action_at <= now,
                ),
                or_(
                    BookingTransactionRow.recovery_retry_at.is_(None),
                    BookingTransactionRow.recovery_retry_at <= now,
                ),
            )
            .order_by(BookingTransactionRow.updated_at, BookingTransactionRow.transaction_id)
            .limit(limit)
        )
        return list(rows)

    def _refuse_over_open_writes(self, transaction_id: UUID, ruled_out: UUID | None) -> None:
        """No terminal status while a write may still be sent, or may have executed.

        `ruled_out` names the one write the caller's provider evidence settles. It cannot cover
        an attempt still in flight, nor a replayed write, whose earlier attempt stays open.
        The booking row is locked first, so a concurrent claim is either seen or waits.
        """
        self.get_for_update(transaction_id)
        row = ProviderOperationRow
        claimed = and_(row.status == OpStatus.PENDING.value, row.dispatched_at.is_not(None))
        replayed = and_(
            row.status != OpStatus.SUCCEEDED.value,
            row.response_summary.contains({"rearms": [{"kind": "REPLAY"}]}),
        )
        uncertain = row.side_effect_certainty == SideEffectCertainty.MAYBE_EXECUTED.value
        blocking = select(row.operation_id).where(
            row.transaction_id == transaction_id,
            row.operation_type != OpType.QUERY_STATUS.value,
            or_(claimed, replayed, uncertain),
        )
        if ruled_out is not None:
            blocking = blocking.where(or_(row.operation_id != ruled_out, claimed, replayed))
        found = self._session.scalars(blocking.limit(1)).first()
        if found is not None:
            raise UnresolvedWriteError(f"booking {transaction_id}: write {found} is unresolved")

    def update(
        self,
        booking: BookingTransaction,
        *,
        expected_version: int,
        provider_reference: str | None = None,
        ruled_out: UUID | None = None,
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
        if booking.status in TERMINAL_STATES:
            self._refuse_over_open_writes(booking.id, ruled_out)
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
