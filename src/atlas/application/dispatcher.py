"""OperationDispatcher: the ONLY code that calls a provider.

Three phases, never holding a database transaction across the network call:
  2. claim  (txn)   compare-and-set INTENT -> IN_FLIGHT with a lease
     ---- provider call (no transaction open) ----
  3. record (txn)   compare-and-set the result + the booking transition + its event, atomically
(Phase 1, persisting the intent, is done by the caller together with any state change.)
"""

from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from typing import Any

from atlas.application.audit import record_manual_review_park
from atlas.application.interpreter import (
    Decision,
    DecisionContext,
    Effects,
    RearmKind,
    decide,
    is_uncertain,
)
from atlas.application.ports import (
    Checkpoint,
    RetryPolicy,
    UnitOfWork,
    UnitOfWorkFactory,
    no_checkpoint,
)
from atlas.application.provider import (
    BookingProvider,
    ProviderRequest,
    ProviderResponse,
    SideEffectCertainty,
)
from atlas.application.records import (
    WRITE_ELIGIBLE,
    StoredBooking,
    StoredOperation,
    is_unsupported_write,
)
from atlas.domain.models import ProviderOperationStatus as OpStatus, ProviderOperationType as OpType
from atlas.domain.transitions import transition


DEFAULT_CLIENT_DEADLINE = timedelta(seconds=20)
DEFAULT_LEASE_MARGIN = timedelta(seconds=5)


class DispatchOutcome(StrEnum):
    NOT_CLAIMED = "NOT_CLAIMED"  # nothing sent: not an intent, not due, parked, or lost the race
    UNSUPPORTED = "UNSUPPORTED"  # a write type Atlas cannot perform: never sent, booking parked
    RECORDED = "RECORDED"
    DISCARDED_LATE = "DISCARDED_LATE"  # the result arrived too late; newer state was not touched


@dataclass(frozen=True)
class DispatchResult:
    outcome: DispatchOutcome
    operation: StoredOperation | None = None


def apply_transition(
    u: UnitOfWork,
    current: StoredBooking,
    target: Any,
    *,
    now: Any,
    evidence: Any,
    reason: str | None,
    metadata: dict[str, Any],
    provider_reference: str | None,
    ruled_out: Any = None,
) -> Any:
    """Validate with the domain, then persist booking update + event in the caller's transaction."""
    result = transition(
        current.booking,
        target,
        now=now,
        evidence=evidence,
        reason=reason,
        external_operation_dispatched=True,  # an operation was dispatched before any transition here
    )
    u.bookings.update(
        result.booking,
        expected_version=current.booking.version,
        provider_reference=provider_reference,
        ruled_out=ruled_out,
    )
    u.events.append(result.event, metadata)
    return result


class OperationDispatcher:
    def __init__(
        self,
        uow_factory: UnitOfWorkFactory,
        provider: BookingProvider,
        *,
        write_policy: RetryPolicy,
        lookup_policy: RetryPolicy,
        poll_interval: timedelta = timedelta(seconds=30),
        lease_duration: timedelta = timedelta(seconds=60),
        client_deadline: timedelta | None = None,
        lease_margin: timedelta = DEFAULT_LEASE_MARGIN,
        checkpoint: Checkpoint = no_checkpoint,
    ) -> None:
        self._uow = uow_factory
        self._provider = provider
        # The cooperative deadline handed to adapters. Advisory sizing only: the provider's
        # documented max_request_duration is used when no explicit deadline is configured.
        self.client_deadline = (
            client_deadline or provider.capabilities.max_request_duration or DEFAULT_CLIENT_DEADLINE
        )
        if lease_duration < self.client_deadline + lease_margin:
            raise ValueError(
                f"lease_duration ({lease_duration}) must be at least client_deadline "
                f"({self.client_deadline}) + lease_margin ({lease_margin}): a live attempt must "
                "not be declared orphaned before its own deadline"
            )
        self.write_policy = write_policy
        self.lookup_policy = lookup_policy
        self.poll_interval = poll_interval
        self.lease_duration = lease_duration
        self._checkpoint = checkpoint

    # ------------------------------------------------------------------ public

    def dispatch(self, operation_id: Any) -> DispatchResult:
        caps = self._provider.capabilities
        with self._uow() as u:  # phase 2: claim
            pending = u.operations.get(operation_id)
            if pending is None:
                return DispatchResult(DispatchOutcome.NOT_CLAIMED)
            # claim() needs the booking row lock; take it here so that time is read after any wait
            locked = u.bookings.get_for_update(pending.operation.booking_id)
            assert locked is not None
            now = u.now()  # database time: the lease is judged by the same clock everywhere
            if is_unsupported_write(pending.operation.type):
                self._park_unsupported(u, locked, operation_id, now)
                return DispatchResult(DispatchOutcome.UNSUPPORTED)
            if self._park_unsafe_replay(u, locked, operation_id, now):
                return DispatchResult(DispatchOutcome.NOT_CLAIMED)
            expires_at = now + self.client_deadline
            # Finality exists ONLY if the provider declared that it enforces request expiry,
            # and only for writes (a lookup is read-only: nothing to prove).
            finality_at = (
                expires_at + caps.request_expiry_tolerance
                if caps.enforces_request_expiry and pending.operation.type is not OpType.QUERY_STATUS
                else None
            )
            claimed = u.operations.claim(
                operation_id,
                now=now,
                lease_expires_at=now + self.lease_duration,
                request_expires_at=expires_at,
                finality_at=finality_at,
            )
            if claimed is None:
                return DispatchResult(DispatchOutcome.NOT_CLAIMED)
            booking = u.bookings.get(claimed.operation.booking_id)
            assert booking is not None
            subject = (
                u.operations.get(claimed.subject_operation_id)
                if claimed.subject_operation_id
                else None
            )
        self._checkpoint("after_claim")
        request = self._build_request(claimed, booking, subject)
        try:  # no transaction is open here
            response = self._call(request)
        except Exception as exc:  # adapter bug: fail safe, treat as maybe-executed
            response = ProviderResponse(
                status=OpStatus.UNKNOWN,
                certainty=SideEffectCertainty.MAYBE_EXECUTED,
                detail=f"adapter raised {type(exc).__name__}",
            )
        self._checkpoint("after_call")
        return self._record(claimed, response, orphan=False)

    def expire_orphan(self, operation_id: Any) -> bool:
        """An in-flight attempt whose lease expired: its result was never recorded.

        Treated as an UNCERTAIN outcome (never retried blindly, never failed).
        """
        with self._uow() as u:
            stored = u.operations.get(operation_id)
            now = u.now()
        if stored is None or not stored.is_in_flight or (
            stored.lease_expires_at is not None and stored.lease_expires_at > now
        ):
            return False
        is_lookup = stored.operation.type is OpType.QUERY_STATUS
        response = ProviderResponse(
            status=OpStatus.LOOKUP_FAILED if is_lookup else OpStatus.UNKNOWN,
            certainty=SideEffectCertainty.MAYBE_EXECUTED,
            detail=f"lease expired: result of attempt {stored.attempt_count} was never recorded",
        )
        return self._record(stored, response, orphan=True).outcome is DispatchOutcome.RECORDED

    # ----------------------------------------------------------------- internals

    def _park_unsafe_replay(
        self, u: UnitOfWork, booking: StoredBooking, operation_id: Any, now: Any
    ) -> bool:
        """A replay is safe only while the provider declares that write idempotent. One queued
        under a declaration that has since been withdrawn is parked, never sent."""
        op = u.operations.get(operation_id)  # re-read under the booking lock
        if (
            op is None
            or not op.is_intent
            or not op.replayed
            or op.operation.type in self._provider.capabilities.idempotent_writes
            or booking.manual_review_reason is not None
            or booking.booking.status not in WRITE_ELIGIBLE.get(op.operation.type, frozenset())
        ):
            return False
        booking_id = booking.booking.id
        reason = f"queued replay of {op.operation.type} not sent: idempotency is no longer declared"
        u.bookings.set_schedule(booking_id, next_action_at=None, manual_review_reason=reason)
        record_manual_review_park(
            u, booking_id, reason, now=now, source="dispatcher", operation_id=operation_id
        )
        return True

    def _park_unsupported(
        self, u: UnitOfWork, booking: StoredBooking, operation_id: Any, now: Any
    ) -> None:
        """Someone queued something Atlas cannot do. Stop the booking and ask a human: going
        on could act against it (e.g. checking out a booking with a cancellation queued)."""
        op = u.operations.get(operation_id)  # re-read under the booking lock
        if op is None or not op.is_intent or booking.manual_review_reason is not None:
            return
        booking_id = booking.booking.id
        reason = f"unsupported operation {op.operation.type} is queued: never sent"
        u.bookings.set_schedule(booking_id, next_action_at=None, manual_review_reason=reason)
        record_manual_review_park(
            u, booking_id, reason, now=now, source="dispatcher", operation_id=operation_id
        )

    def _call(self, request: ProviderRequest) -> ProviderResponse:
        if request.operation_type is OpType.CREATE_TRIP:
            return self._provider.create_trip(request)
        if request.operation_type is OpType.INITIATE_CHECKOUT:
            return self._provider.initiate_checkout(request)
        if request.operation_type is OpType.QUERY_STATUS:
            return self._provider.get_status(request)
        raise ValueError(f"unsupported operation type {request.operation_type}")

    def _build_request(
        self, op: StoredOperation, booking: StoredBooking, subject: StoredOperation | None
    ) -> ProviderRequest:
        deadline = self.client_deadline
        o = op.operation
        return ProviderRequest(
            operation_type=o.type,
            provider_request_id=o.idempotency_key,
            booking_id=o.booking_id,
            provider_reference=self._query_reference(o.type, booking, subject),
            subject_request_id=subject.operation.idempotency_key if subject else None,
            subject_operation_type=subject.operation.type if subject else None,
            payload=booking.request_payload if o.type is not OpType.QUERY_STATUS else {},
            deadline=deadline,
            expires_at=op.request_expires_at,
        )

    @staticmethod
    def _query_reference(
        op_type: OpType, booking: StoredBooking, subject: StoredOperation | None
    ) -> str | None:
        if op_type is OpType.CREATE_TRIP:
            return None
        if subject is not None and subject.operation.type is OpType.INITIATE_CHECKOUT:
            # only the checkout's own reference names it; the booking's may still be the trip's
            return subject.operation.provider_reference
        return booking.provider_reference

    def _context(
        self, u: UnitOfWork, op: StoredOperation, booking: StoredBooking
    ) -> DecisionContext:
        subject = u.operations.get(op.subject_operation_id) if op.subject_operation_id else None
        return DecisionContext(
            replayed=op.replayed,
            subject_changed=bool(
                subject
                and (
                    subject.operation.status is OpStatus.PENDING
                    or op.response_summary.get("subject_at_claim") != subject.execution_marker
                )
            ),
            op_type=op.operation.type,
            booking_status=booking.booking.status,
            attempts_in_round=op.attempts_in_round,
            capabilities=self._provider.capabilities,
            write_policy=self.write_policy,
            lookup_policy=self.lookup_policy,
            poll_interval=self.poll_interval,
            lookup_attempts=booking.reconcile_attempts,
            subject_type=subject.operation.type if subject else None,
            subject_replayed=bool(subject and subject.replayed),
            subject_attempts_in_round=subject.attempts_in_round if subject else 0,
            subject_uncertain=bool(subject and is_uncertain(subject)),
            subject_finality_reached=self._finality_reached(op, subject),
            subject_request_id=subject.operation.idempotency_key if subject else None,
            subject_reference=subject.operation.provider_reference if subject else None,
            subject_named=bool(
                subject
                and (
                    self._provider.capabilities.lookup_by_client_reference
                    or subject.operation.provider_reference
                )
            ),
        )

    def _finality_reached(self, lookup: StoredOperation, subject: StoredOperation | None) -> bool:
        """True only if this lookup's answer can prove whether the subject write ever executed.

        Requires (1) a provider that declares request expiry, (2) that declares consistent
        lookups, so an execution committed before the lookup arrived is visible to it, (3) a
        finality instant recorded for the subject's latest attempt, and (4) that THIS lookup was
        dispatched at/after that instant, when the subject could no longer newly execute.

        Only the LATEST attempt's finality is stored. A replayed write has an earlier attempt that
        may still execute, so it can never be proven absent.
        """
        return bool(
            self._provider.capabilities.enforces_request_expiry
            and self._provider.capabilities.consistent_lookups
            and subject is not None
            and not subject.replayed
            and subject.finality_at is not None
            and lookup.dispatched_at is not None
            and lookup.dispatched_at >= subject.finality_at
        )

    def _record(self, claimed: StoredOperation, response: ProviderResponse, *, orphan: bool) -> DispatchResult:
        op_id = claimed.operation.id
        with self._uow() as u:  # phase 3: one transaction for result + transition + event
            booking = u.bookings.get_for_update(claimed.operation.booking_id)
            assert booking is not None
            # Read AFTER the booking row lock: never earlier than the booking's updated_at
            # (a writer blocked on the lock would otherwise carry a stale timestamp).
            now = u.now()
            current = u.operations.get(op_id)
            assert current is not None
            ctx = self._context(u, current, booking)
            decision = decide(ctx, response)
            eff = decision.effects
            ok = u.operations.record_result(
                op_id,
                expected_attempt=claimed.attempt_count,
                now=now,
                status=decision.status,
                certainty=decision.certainty,
                provider_reference=decision.provider_reference,
                reported_state=decision.reported_state.value if decision.reported_state else None,
                not_found_is_authoritative=decision.not_found_authoritative,
                detail=decision.detail,
                summary={
                    "outcome": decision.status.value,
                    **({"orphaned": True} if orphan else {}),
                    **({"not_applied": decision.not_applied} if decision.not_applied else {}),
                },
                manual_review_reason=eff.park_reason,
                rearm_at=now + eff.rearm_self_delay if eff.rearm_self_delay is not None else None,
                lease_must_be_expired=orphan,
            )
            if not ok:
                # Late/duplicate result (the attempt was already resolved, or its lease expired).
                # Never overwrite newer state: keep only a forensic note on the operation.
                if not orphan:
                    u.operations.append_late_response(
                        op_id,
                        {
                            "status": response.status.value,
                            "detail": response.detail,
                            "received_at": now.isoformat(),
                        },
                    )
                return DispatchResult(DispatchOutcome.DISCARDED_LATE, u.operations.get(op_id))
            self._apply(u, booking, current, decision, now)
            self._checkpoint("before_commit_record")
            return DispatchResult(DispatchOutcome.RECORDED, u.operations.get(op_id))

    def _apply(
        self, u: UnitOfWork, booking: StoredBooking, op: StoredOperation, d: Decision, now: Any
    ) -> None:
        e: Effects = d.effects
        booking_id = booking.booking.id
        evidence_id = op.operation.id

        if e.adopt_subject:
            assert op.subject_operation_id is not None and d.provider_reference
            adopted = u.operations.resolve_uncertain_as_succeeded(
                op.subject_operation_id,
                now=now,
                provider_reference=d.provider_reference,
                resolved_by=op.operation.id,
            )
            if not adopted:  # the subject was resolved by someone else meanwhile: do not force it
                e = Effects(set_schedule=True)
            elif e.evidence_from_subject:
                evidence_id = op.subject_operation_id
        if e.rearm_subject is not None and op.subject_operation_id is not None:
            u.operations.rearm(
                op.subject_operation_id,
                now=now,
                next_attempt_at=now,
                certainty=(
                    SideEffectCertainty.NOT_EXECUTED
                    if e.rearm_subject is RearmKind.PROVEN_NOT_EXECUTED
                    else SideEffectCertainty.MAYBE_EXECUTED
                ),
                note={"kind": e.rearm_subject.value, "by_operation_id": str(op.operation.id)},
            )
        if e.target is not None:
            evidence = u.operations.get(evidence_id)
            assert evidence is not None
            apply_transition(
                u,
                booking,
                e.target,
                now=now,
                evidence=evidence.operation,
                reason=e.reason,
                metadata={
                    "operation_id": str(evidence_id),
                    "operation_type": evidence.operation.type.value,
                    "operation_status": evidence.operation.status.value,
                },
                provider_reference=d.provider_reference,
                # a lookup reaches a terminal state only on proof about its subject
                ruled_out=op.subject_operation_id,
            )
        if e.set_schedule or e.booking_manual_review:
            u.bookings.set_schedule(
                booking_id,
                next_action_at=None if e.next_action_delay is None else now + e.next_action_delay,
                reconcile_attempts=e.reconcile_attempts,
                manual_review_reason=e.booking_manual_review if e.booking_manual_review else ...,
            )
        if e.booking_manual_review:
            record_manual_review_park(
                u,
                booking_id,
                e.booking_manual_review,
                now=now,
                source="dispatcher",
                operation_id=op.operation.id,
            )
