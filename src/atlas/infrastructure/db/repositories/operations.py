from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import ColumnElement, and_, exists, func, literal, not_, or_, select, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Session

from atlas.application.provider import SideEffectCertainty
from atlas.application.records import WRITE_ELIGIBLE, StoredOperation, is_unsupported_write
from atlas.domain.models import (
    ProviderOperation,
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
)
from atlas.infrastructure.db.canonical import ensure_no_sensitive_keys, validate_json
from atlas.infrastructure.db.errors import OperationNotFoundError
from atlas.infrastructure.db.orm import BookingTransactionRow as Booking
from atlas.infrastructure.db.orm import ProviderOperationRow as Row
from atlas.infrastructure.db.repositories._errors import translate_integrity_errors

_PENDING = OpStatus.PENDING.value
_WRITE_TYPES = ("CREATE_TRIP", "INITIATE_CHECKOUT", "CONFIRM_BOOKING", "CANCEL_BOOKING")
_UNCERTAIN = (OpStatus.UNKNOWN.value, OpStatus.TIMEOUT.value, OpStatus.TRANSIENT_FAILURE.value)


def _recovery_ready(now: datetime) -> tuple[Any, Any]:
    """Operations of a booking that is backing off after a recovery failure, or that recovery
    parked, are not offered again: a poisoned item must not occupy the head of every batch."""
    return (
        or_(Booking.recovery_retry_at.is_(None), Booking.recovery_retry_at <= now),
        not_(and_(Booking.recovery_failures > 0, Booking.manual_review_reason.is_not(None))),
    )


_UNSUPPORTED = [k.value for k in OpType if is_unsupported_write(k)]


def _sendable() -> ColumnElement[bool]:
    """The one rule for both listing and claiming intents (over Row joined to its Booking):
    lookups are read-only; a write goes only while the booking's status still calls for it."""
    return or_(
        Row.operation_type == "QUERY_STATUS",
        *(
            and_(Row.operation_type == kind.value, Booking.status.in_([s.value for s in statuses]))
            for kind, statuses in WRITE_ELIGIBLE.items()
        ),
    )


def _to_stored(row: Row) -> StoredOperation:
    return StoredOperation(
        operation=ProviderOperation(
            id=row.operation_id,
            booking_id=row.transaction_id,
            type=row.operation_type,  # type: ignore[arg-type]
            status=row.status,  # type: ignore[arg-type]
            idempotency_key=row.provider_request_id,
            provider_reference=row.provider_reference,
            reported_state=row.reported_state,  # type: ignore[arg-type]
            not_found_is_authoritative=row.not_found_is_authoritative,
            created_at=row.created_at,
            completed_at=row.completed_at,
        ),
        attempt_count=row.attempt_count,
        last_error=row.last_error,
        updated_at=row.updated_at,
        dispatched_at=row.dispatched_at,
        lease_expires_at=row.lease_expires_at,
        side_effect_certainty=(
            SideEffectCertainty(row.side_effect_certainty) if row.side_effect_certainty else None
        ),
        next_attempt_at=row.next_attempt_at,
        manual_review_reason=row.manual_review_reason,
        retry_round_start=row.retry_round_start,
        subject_operation_id=row.subject_operation_id,
        response_summary=dict(row.response_summary),
        request_expires_at=row.request_expires_at,
        finality_at=row.finality_at,
    )


def _clean(summary: dict[str, Any] | None) -> dict[str, Any]:
    out = dict(summary or {})
    validate_json(out)
    ensure_no_sensitive_keys(out)
    return out


class OperationRepository:
    """Primitives for the three-phase dispatch protocol. Never commits."""

    def __init__(self, session: Session) -> None:
        self._session = session

    # ---- basic CRUD (Milestone 1) ------------------------------------------------

    def add(self, operation: ProviderOperation, *, subject_operation_id: UUID | None = None) -> None:
        with translate_integrity_errors():
            self._session.add(
                Row(
                    operation_id=operation.id,
                    transaction_id=operation.booking_id,
                    operation_type=operation.type.value,
                    provider_request_id=operation.idempotency_key,
                    status=operation.status.value,
                    attempt_count=0,
                    last_error=None,
                    provider_reference=operation.provider_reference,
                    reported_state=operation.reported_state.value if operation.reported_state else None,
                    not_found_is_authoritative=operation.not_found_is_authoritative,
                    created_at=operation.created_at,
                    updated_at=operation.completed_at or operation.created_at,
                    completed_at=operation.completed_at,
                    subject_operation_id=subject_operation_id,
                    retry_round_start=0,
                    response_summary={},
                )
            )
            self._session.flush()

    def get(self, operation_id: UUID) -> StoredOperation | None:
        row = self._session.get(Row, operation_id, populate_existing=True)
        return _to_stored(row) if row else None

    def list_for_transaction(self, transaction_id: UUID) -> list[StoredOperation]:
        rows = self._session.scalars(
            select(Row)
            .where(Row.transaction_id == transaction_id)
            .order_by(Row.created_at, Row.operation_id)
            .execution_options(populate_existing=True)
        )
        return [_to_stored(r) for r in rows]

    def update(self, operation: ProviderOperation, *, now: datetime) -> None:
        """Milestone 1 outcome update (status, reference, flags, completion)."""
        with translate_integrity_errors():
            result = self._session.execute(
                update(Row)
                .where(Row.operation_id == operation.id)
                .values(
                    status=operation.status.value,
                    provider_reference=operation.provider_reference,
                    reported_state=operation.reported_state.value if operation.reported_state else None,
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
            update(Row)
            .where(Row.operation_id == operation_id)
            .values(attempt_count=Row.attempt_count + 1, last_error=error, updated_at=now)
        )
        if result.rowcount != 1:  # type: ignore[attr-defined]
            raise OperationNotFoundError(str(operation_id))
        self._session.expire_all()

    # ---- numbering / lookups ---------------------------------------------------------

    def count_of_type(self, transaction_id: UUID, operation_type: str) -> int:
        return (
            self._session.scalar(
                select(func.count())
                .select_from(Row)
                .where(Row.transaction_id == transaction_id, Row.operation_type == operation_type)
            )
            or 0
        )

    def has_dispatched(self, transaction_id: UUID) -> bool:
        """True if any provider operation was ever claimed for dispatch (blocks local fail/cancel)."""
        return bool(
            self._session.scalar(
                select(func.count())
                .select_from(Row)
                .where(Row.transaction_id == transaction_id, Row.attempt_count > 0)
            )
        )

    def uncertain_writes(self, transaction_id: UUID) -> list[StoredOperation]:
        """Write operations whose outcome is unresolved (maybe executed), newest first."""
        rows = self._session.scalars(
            select(Row)
            .where(
                Row.transaction_id == transaction_id,
                Row.operation_type.in_(_WRITE_TYPES),
                Row.status.in_(_UNCERTAIN),
                Row.side_effect_certainty == SideEffectCertainty.MAYBE_EXECUTED.value,
            )
            .order_by(Row.created_at.desc())
            .execution_options(populate_existing=True)
        )
        return [_to_stored(r) for r in rows]

    def list_orphaned(self, now: datetime, limit: int) -> list[StoredOperation]:
        """In flight with an expired lease: the result may have been lost in a crash."""
        rows = self._session.scalars(
            select(Row)
            .join(Booking, Booking.transaction_id == Row.transaction_id)
            .where(
                Row.status == _PENDING,
                Row.dispatched_at.is_not(None),
                Row.lease_expires_at <= now,
                *_recovery_ready(now),
            )
            .order_by(Row.lease_expires_at)
            .limit(limit)
        )
        return [_to_stored(r) for r in rows]

    def list_dispatchable(self, now: datetime, limit: int) -> list[StoredOperation]:
        """Persisted intents that are due, where neither the operation nor its booking is parked."""
        rows = self._session.scalars(
            select(Row)
            .join(Booking, Booking.transaction_id == Row.transaction_id)
            .where(
                Row.status == _PENDING,
                Row.dispatched_at.is_(None),
                Row.manual_review_reason.is_(None),
                Booking.manual_review_reason.is_(None),  # claim() would refuse it: don't fill the batch
                # likewise; unsupported writes are listed once so dispatch() can park them
                or_(_sendable(), Row.operation_type.in_(_UNSUPPORTED)),
                or_(Row.next_attempt_at.is_(None), Row.next_attempt_at <= now),
                *_recovery_ready(now),
            )
            .order_by(Row.created_at)
            .limit(limit)
        )
        return [_to_stored(r) for r in rows]

    # ---- dispatch protocol (compare-and-set everywhere) -----------------------------

    def claim(
        self,
        operation_id: UUID,
        *,
        now: datetime,
        lease_expires_at: datetime,
        request_expires_at: datetime | None = None,
        finality_at: datetime | None = None,
    ) -> StoredOperation | None:
        """Phase 2. Exactly one caller wins per attempt; None if not claimable.

        A write is claimable only while the booking's status calls for it. A lookup records the
        state of its subject, to recognise a stale answer later.

        Nothing of a booking in manual review is claimable. The booking row is locked first and
        stays locked until the caller's transaction ends, so a claim and a park are serialised:
        whichever commits first is seen by the other. Lock order is booking, then operation.

        `request_expires_at` / `finality_at` describe THIS attempt (they overwrite the previous
        attempt's values; `finality_at` stays NULL unless the provider enforces request expiry).
        """
        owner = select(Row.transaction_id).where(Row.operation_id == operation_id).scalar_subquery()
        booking = self._session.execute(
            select(Booking.manual_review_reason)
            .where(Booking.transaction_id == owner)
            .with_for_update()
        ).one_or_none()
        if booking is None or booking.manual_review_reason is not None:
            return None
        result = self._session.execute(
            update(Row)
            .where(
                Row.operation_id == operation_id,
                Row.status == _PENDING,
                Row.dispatched_at.is_(None),
                Row.manual_review_reason.is_(None),
                or_(Row.next_attempt_at.is_(None), Row.next_attempt_at <= now),
                # the booking row is locked above, so this cannot change before commit
                exists(
                    select(Booking.transaction_id).where(
                        Booking.transaction_id == Row.transaction_id, _sendable()
                    )
                ).correlate(Row),
            )
            .values(
                dispatched_at=now,
                lease_expires_at=lease_expires_at,
                request_expires_at=request_expires_at,
                finality_at=finality_at,
                attempt_count=Row.attempt_count + 1,
                side_effect_certainty=None,
                updated_at=now,
            )
        )
        if result.rowcount != 1:  # type: ignore[attr-defined]
            return None
        self._session.expire_all()
        self._snapshot_subject(operation_id)
        return self.get(operation_id)

    def _snapshot_subject(self, lookup_id: UUID) -> None:
        """Under the booking lock taken by claim(): what the lookup is about, as of now."""
        row = self._session.get(Row, lookup_id, populate_existing=True)
        if row is None or row.subject_operation_id is None:
            return
        subject = self.get(row.subject_operation_id)
        assert subject is not None
        row.response_summary = {**row.response_summary, "subject_at_claim": subject.execution_marker}
        self._session.flush()

    def record_result(
        self,
        operation_id: UUID,
        *,
        expected_attempt: int,
        now: datetime,
        status: OpStatus,
        certainty: SideEffectCertainty | None,
        provider_reference: str | None = None,
        reported_state: str | None = None,
        not_found_is_authoritative: bool = False,
        detail: str | None = None,
        summary: dict[str, Any] | None = None,
        manual_review_reason: str | None = None,
        rearm_at: datetime | None = None,
        lease_must_be_expired: bool = False,
    ) -> bool:
        """Phase 3 compare-and-set. False => late/duplicate result: nothing was changed.

        Succeeds only while the attempt is still in flight AND its lease is still valid
        (or, for orphan recovery, already expired).
        """
        lease_cond = Row.lease_expires_at <= now if lease_must_be_expired else Row.lease_expires_at > now
        values: dict[str, Any] = {
            "side_effect_certainty": certainty.value if certainty else None,
            "lease_expires_at": None,
            "updated_at": now,
            # merge, never replace: rearm / late-response / release history must survive
            "response_summary": Row.response_summary.op("||")(literal(_clean(summary), JSONB)),
            "last_error": detail if status is not OpStatus.SUCCEEDED else None,
        }
        if rearm_at is not None:  # provably not executed: back to INTENT for another attempt
            values.update(
                status=_PENDING,
                dispatched_at=None,
                request_expires_at=None,
                finality_at=None,
                completed_at=None,
                next_attempt_at=rearm_at,
            )
        else:
            values.update(
                status=status.value,
                provider_reference=provider_reference,
                reported_state=reported_state,
                not_found_is_authoritative=not_found_is_authoritative,
                completed_at=now,
                next_attempt_at=None,
                manual_review_reason=manual_review_reason,
            )
        with translate_integrity_errors():
            result = self._session.execute(
                update(Row)
                .where(
                    Row.operation_id == operation_id,
                    Row.status == _PENDING,
                    Row.dispatched_at.is_not(None),
                    Row.attempt_count == expected_attempt,
                    lease_cond,
                )
                .values(**values)
            )
        self._session.expire_all()
        return result.rowcount == 1  # type: ignore[attr-defined]

    def append_late_response(self, operation_id: UUID, note: dict[str, Any]) -> None:
        """Keep a discarded late response for forensics without touching status or outcome."""
        row = self._session.scalars(
            select(Row).where(Row.operation_id == operation_id).with_for_update()
        ).one_or_none()
        if row is None:
            raise OperationNotFoundError(str(operation_id))
        summary = dict(row.response_summary)
        summary["late_responses"] = [*summary.get("late_responses", []), _clean(note)]
        row.response_summary = summary
        self._session.flush()

    def rearm(
        self,
        operation_id: UUID,
        *,
        now: datetime,
        next_attempt_at: datetime,
        certainty: SideEffectCertainty,
        note: dict[str, Any],
    ) -> bool:
        """Reconciliation: put an *uncertain* write back to INTENT.

        Only used after authoritative NOT_FOUND (proven not executed) or for a provider that
        declares idempotent writes (replay). The note records why.
        """
        row = self._session.scalars(
            select(Row).where(Row.operation_id == operation_id).with_for_update()
        ).one_or_none()
        if (
            row is None
            or row.status not in _UNCERTAIN
            or row.side_effect_certainty != SideEffectCertainty.MAYBE_EXECUTED.value
            or row.manual_review_reason is not None
        ):
            return False
        summary = dict(row.response_summary)
        summary["rearms"] = [*summary.get("rearms", []), _clean(note)]
        with translate_integrity_errors():
            row.status = _PENDING
            row.dispatched_at = None
            row.lease_expires_at = None
            row.request_expires_at = None
            row.finality_at = None
            row.completed_at = None
            row.next_attempt_at = next_attempt_at
            row.side_effect_certainty = certainty.value
            row.response_summary = summary
            row.updated_at = now
            self._session.flush()
        return True

    def resolve_uncertain_as_succeeded(
        self, operation_id: UUID, *, now: datetime, provider_reference: str, resolved_by: UUID
    ) -> bool:
        """Reconciliation adoption: a lookup proved the uncertain write had succeeded."""
        row = self._session.scalars(
            select(Row).where(Row.operation_id == operation_id).with_for_update()
        ).one_or_none()
        if (
            row is None
            or row.status not in _UNCERTAIN
            or row.side_effect_certainty != SideEffectCertainty.MAYBE_EXECUTED.value
        ):
            return False
        summary = dict(row.response_summary)
        summary["resolved_by_operation_id"] = str(resolved_by)
        row.status = OpStatus.SUCCEEDED.value
        row.side_effect_certainty = SideEffectCertainty.EXECUTED.value
        row.provider_reference = provider_reference
        row.completed_at = now
        row.last_error = None
        row.response_summary = summary
        row.updated_at = now
        self._session.flush()
        return True

    def release_manual_review(self, operation_id: UUID, *, now: datetime) -> bool:
        """Explicit future recovery: un-park an exhausted NOT_EXECUTED operation.

        History (attempt_count, last_error) is kept; the retry budget restarts from here.
        There is deliberately no caller yet (no administrative API in this milestone).
        """
        row = self._session.scalars(
            select(Row).where(Row.operation_id == operation_id).with_for_update()
        ).one_or_none()
        if (
            row is None
            or row.manual_review_reason is None
            or row.status != OpStatus.TRANSIENT_FAILURE.value
            or row.side_effect_certainty != SideEffectCertainty.NOT_EXECUTED.value
            or _to_stored(row).replayed  # an earlier attempt may have executed
        ):
            return False
        summary = dict(row.response_summary)
        summary["released_from_manual_review"] = [
            *summary.get("released_from_manual_review", []),
            {"reason": row.manual_review_reason, "at": now.isoformat()},
        ]
        row.status = _PENDING
        row.dispatched_at = None
        row.request_expires_at = None
        row.finality_at = None
        row.completed_at = None
        row.manual_review_reason = None
        row.retry_round_start = row.attempt_count
        row.next_attempt_at = now
        row.response_summary = summary
        row.updated_at = now
        with translate_integrity_errors():
            self._session.flush()
        return True


__all__: Sequence[str] = ["OperationRepository"]
