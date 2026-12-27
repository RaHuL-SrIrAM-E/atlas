"""Opening a status-lookup intent (phase 1 for QUERY_STATUS), shared by polling and reconciliation."""

from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from typing import Any
from uuid import UUID

from atlas.application.audit import record_manual_review_park
from atlas.application.interpreter import (
    DecisionContext,
    Effects,
    RearmKind,
    inconclusive_effects,
    is_uncertain,
)
from atlas.application.ports import RetryPolicy, UnitOfWorkFactory
from atlas.application.provider import ProviderCapabilities, SideEffectCertainty
from atlas.domain.models import (
    ProviderOperation,
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
)
from atlas.domain.states import BookingStatus as S


class LookupKind(StrEnum):
    OPENED = "OPENED"  # an intent was persisted; the caller dispatches it
    SKIPPED = "SKIPPED"  # not claimable / not applicable / write already pending
    RESOLVED_WITHOUT_LOOKUP = "RESOLVED_WITHOUT_LOOKUP"  # no lookup possible: replay or manual review


@dataclass(frozen=True)
class LookupIntent:
    kind: LookupKind
    operation_id: UUID | None = None


def open_lookup_intent(
    uow_factory: UnitOfWorkFactory,
    booking_id: UUID,
    *,
    capabilities: ProviderCapabilities,
    write_policy: RetryPolicy,
    lookup_policy: RetryPolicy,
    poll_interval: timedelta,
    lease: timedelta,
) -> LookupIntent:
    """Claim the booking's next action (a lease), then persist a QUERY_STATUS intent.

    Persisting the intent happens BEFORE any provider call; the caller dispatches it afterwards.
    """
    with uow_factory() as u:
        # Database time. The claim itself takes the booking row lock, so `now` is re-read
        # afterwards: any timestamp written below is then never earlier than the booking's.
        claim_time = u.now()
        if not u.bookings.claim_for_action(booking_id, now=claim_time, until=claim_time + lease):
            return LookupIntent(LookupKind.SKIPPED)
        sb = u.bookings.get_for_update(booking_id)
        assert sb is not None
        now = u.now()
        ops = u.operations.list_for_transaction(booking_id)
        if any(
            o.operation.status is OpStatus.PENDING and o.operation.type is not OpType.QUERY_STATUS
            for o in ops
        ):
            return LookupIntent(LookupKind.SKIPPED)  # a write is pending dispatch / in flight

        subject: Any = None
        if sb.booking.status is S.AWAITING_CONFIRMATION:
            subject = next((o for o in ops if o.operation.type is OpType.INITIATE_CHECKOUT), None)
        elif sb.booking.status is S.RECONCILIATION_REQUIRED:
            uncertain = u.operations.uncertain_writes(booking_id)
            if not uncertain:
                # A replay may have resolved the uncertain write as SUCCEEDED: keep polling it.
                settled = [
                    o
                    for o in ops
                    if o.operation.type is OpType.INITIATE_CHECKOUT
                    and o.operation.status is OpStatus.SUCCEEDED
                ]
                uncertain = settled
            if not uncertain:
                reason = "reconciliation required but no uncertain operation found"
                u.bookings.set_schedule(booking_id, next_action_at=None, manual_review_reason=reason)
                record_manual_review_park(u, booking_id, reason, now=now, source="lookup")
                return LookupIntent(LookupKind.RESOLVED_WITHOUT_LOOKUP)
            subject = uncertain[0]
        else:
            return LookupIntent(LookupKind.SKIPPED)

        # A checkout can be named only by client reference or its own reference, never the trip's.
        own_reference = (
            subject.operation.provider_reference
            if subject is not None and subject.operation.type is OpType.INITIATE_CHECKOUT
            else sb.provider_reference
        )
        can_lookup = capabilities.lookup_by_client_reference or own_reference is not None
        if not can_lookup:
            ctx = DecisionContext(
                op_type=OpType.QUERY_STATUS,
                booking_status=sb.booking.status,
                attempts_in_round=0,
                capabilities=capabilities,
                write_policy=write_policy,
                lookup_policy=lookup_policy,
                poll_interval=poll_interval,
                lookup_attempts=sb.reconcile_attempts,
                subject_type=subject.operation.type if subject else None,
                subject_replayed=_replayed(subject),
                subject_attempts_in_round=subject.attempts_in_round if subject else 0,
                subject_uncertain=bool(subject and is_uncertain(subject)),
            )
            _apply_without_lookup(u, booking_id, subject, inconclusive_effects(ctx, force_exhausted=True), now)
            return LookupIntent(LookupKind.RESOLVED_WITHOUT_LOOKUP)

        ordinal = u.operations.count_of_type(booking_id, OpType.QUERY_STATUS.value) + 1
        op = ProviderOperation(
            booking_id=booking_id,
            type=OpType.QUERY_STATUS,
            status=OpStatus.PENDING,
            idempotency_key=f"{booking_id}:QUERY_STATUS:{ordinal}",
            created_at=now,
        )
        u.operations.add(op, subject_operation_id=subject.operation.id if subject else None)
        return LookupIntent(LookupKind.OPENED, op.id)


def _replayed(subject: Any) -> bool:
    return bool(
        subject
        and any(r.get("kind") == RearmKind.REPLAY for r in subject.response_summary.get("rearms", []))
    )


def _apply_without_lookup(u: Any, booking_id: UUID, subject: Any, e: Effects, now: Any) -> None:
    if e.rearm_subject is not None and subject is not None:
        u.operations.rearm(
            subject.operation.id,
            now=now,
            next_attempt_at=now,
            certainty=SideEffectCertainty.MAYBE_EXECUTED,
            note={"kind": e.rearm_subject.value, "by": "reconciliation without lookup"},
        )
    u.bookings.set_schedule(
        booking_id,
        next_action_at=None,
        reconcile_attempts=e.reconcile_attempts,
        manual_review_reason=e.booking_manual_review if e.booking_manual_review else ...,
    )
    if e.booking_manual_review:
        record_manual_review_park(
            u,
            booking_id,
            e.booking_manual_review,
            now=now,
            source="lookup",
            operation_id=subject.operation.id if subject is not None else None,
        )
