"""Pure decision logic: provider response + context -> what to record and what to do.

No I/O. Every rule about retrying, uncertainty, FAILED and confirmation lives here so it can
be tested exhaustively. See docs/failure-handling.md.
"""

from dataclasses import dataclass, field
from datetime import timedelta
from enum import StrEnum

from atlas.application.ports import RetryPolicy
from atlas.application.records import WRITE_ELIGIBLE, StoredOperation
from atlas.application.provider import (
    ProviderCapabilities,
    ProviderResponse,
    SideEffectCertainty,
)
from atlas.domain.models import (
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
    ReportedState,
)
from atlas.domain.states import BookingStatus as S

WRITE_TYPES = frozenset({OpType.CREATE_TRIP, OpType.INITIATE_CHECKOUT})
# Booking statuses in which a lookup's answer may act on the booking.
_AWAITING_ANSWER = frozenset({S.AWAITING_CONFIRMATION, S.RECONCILIATION_REQUIRED})


class RearmKind(StrEnum):
    PROVEN_NOT_EXECUTED = "PROVEN_NOT_EXECUTED"  # authoritative NOT_FOUND
    REPLAY = "REPLAY"  # provider declares idempotent writes


@dataclass(frozen=True)
class Effects:
    target: S | None = None  # booking transition to apply
    evidence_from_subject: bool = False
    adopt_subject: bool = False  # lookup proved the uncertain write had succeeded
    reason: str | None = None
    rearm_self_delay: timedelta | None = None  # provably not executed: retry this operation
    park_reason: str | None = None  # retries exhausted: stop automatic dispatch
    rearm_subject: RearmKind | None = None
    set_schedule: bool = False  # touch booking.next_action_at / reconcile_attempts
    next_action_delay: timedelta | None = None  # None with set_schedule => due immediately
    reconcile_attempts: int | None = None
    booking_manual_review: str | None = None


@dataclass(frozen=True)
class Decision:
    status: OpStatus
    certainty: SideEffectCertainty | None
    provider_reference: str | None
    reported_state: ReportedState | None
    not_found_authoritative: bool
    detail: str | None
    effects: Effects = field(default_factory=Effects)
    not_applied: str | None = None  # why a lookup's answer was recorded but not acted on


@dataclass(frozen=True)
class DecisionContext:
    op_type: OpType
    booking_status: S
    attempts_in_round: int  # attempts of this operation in the current retry round (incl. this one)
    capabilities: ProviderCapabilities
    write_policy: RetryPolicy
    lookup_policy: RetryPolicy
    poll_interval: timedelta
    lookup_attempts: int = 0  # consecutive inconclusive lookups before this one
    subject_type: OpType | None = None
    subject_replayed: bool = False
    subject_attempts_in_round: int = 0
    subject_uncertain: bool = False  # the subject write is genuinely unresolved (maybe executed)
    # The subject attempt can no longer execute: the provider enforces request expiry AND this
    # lookup was dispatched at/after the attempt's finality_at. Without it, NOT_FOUND only says
    # "not found yet" and never licenses a resend or a FAILED verdict. Default: fail closed.
    subject_finality_reached: bool = False
    subject_request_id: str | None = None
    subject_reference: str | None = None  # a reference the subject write itself returned
    # The query named the subject write (by its client reference or by its own reference).
    subject_named: bool = False
    # The subject is queued, or changed since this lookup was claimed (or the claim recorded
    # nothing to compare with): the answer is about a state that no longer exists.
    subject_changed: bool = False
    replayed: bool = False  # the write being answered was queued as a replay at some point


def is_uncertain(op: "StoredOperation") -> bool:
    return (
        op.operation.status in (OpStatus.UNKNOWN, OpStatus.TIMEOUT, OpStatus.TRANSIENT_FAILURE)
        and op.side_effect_certainty is SideEffectCertainty.MAYBE_EXECUTED
    )


# ---------------------------------------------------------------- writes


def _normalise_write(op_type: OpType, r: ProviderResponse) -> tuple[OpStatus, SideEffectCertainty, str | None]:
    detail = r.detail
    if r.status is OpStatus.SUCCEEDED:
        if r.provider_reference:
            return OpStatus.SUCCEEDED, SideEffectCertainty.EXECUTED, detail
        return OpStatus.UNKNOWN, SideEffectCertainty.MAYBE_EXECUTED, "success without provider reference"
    if r.status is OpStatus.REJECTED:
        return OpStatus.REJECTED, SideEffectCertainty.EXECUTED, detail
    if r.status is OpStatus.TRANSIENT_FAILURE:
        # NOT_EXECUTED is honoured only for TRANSIENT_FAILURE; anything else is downgraded.
        if r.certainty is SideEffectCertainty.NOT_EXECUTED:
            return OpStatus.TRANSIENT_FAILURE, SideEffectCertainty.NOT_EXECUTED, detail
        return OpStatus.TRANSIENT_FAILURE, SideEffectCertainty.MAYBE_EXECUTED, detail
    if r.status in (OpStatus.TIMEOUT, OpStatus.UNKNOWN):
        return r.status, SideEffectCertainty.MAYBE_EXECUTED, detail
    return (
        OpStatus.UNKNOWN,
        SideEffectCertainty.MAYBE_EXECUTED,
        f"unexpected {r.status} for a write operation",
    )


def _decide_write(ctx: DecisionContext, r: ProviderResponse) -> Decision:
    status, certainty, detail = _normalise_write(ctx.op_type, r)
    if ctx.replayed and certainty is SideEffectCertainty.NOT_EXECUTED:
        # Only THIS attempt did not execute. An earlier one is still unresolved.
        certainty = SideEffectCertainty.MAYBE_EXECUTED
        detail = f"replay not executed; an earlier attempt is unresolved: {detail or status}"
    elif ctx.replayed and status is OpStatus.REJECTED:
        status, certainty = OpStatus.UNKNOWN, SideEffectCertainty.MAYBE_EXECUTED
        detail = f"replay rejected; an earlier attempt is unresolved: {detail or 'rejected'}"
    ref = r.provider_reference if status is OpStatus.SUCCEEDED else None
    b = ctx.booking_status
    expected = b in WRITE_ELIGIBLE.get(ctx.op_type, frozenset())
    eff = Effects()

    if status is OpStatus.SUCCEEDED:
        if expected and ctx.op_type is OpType.CREATE_TRIP:
            eff = Effects(target=S.TRIP_CREATED, reason="trip created", set_schedule=True)
        elif expected and ctx.op_type is OpType.INITIATE_CHECKOUT:
            if b is S.CHECKOUT_INITIATED:
                eff = Effects(
                    target=S.AWAITING_CONFIRMATION,
                    reason="checkout accepted; awaiting confirmation",
                    set_schedule=True,
                )
            else:  # replayed during reconciliation: keep reconciling, poll now
                eff = Effects(set_schedule=True, reconcile_attempts=0)
    elif status is OpStatus.REJECTED:
        if expected:
            eff = Effects(target=S.FAILED, reason="provider rejected the operation")
    elif certainty is SideEffectCertainty.NOT_EXECUTED:
        if ctx.attempts_in_round < ctx.write_policy.max_attempts:
            eff = Effects(rearm_self_delay=ctx.write_policy.delay(ctx.attempts_in_round))
        else:
            reason = f"retries exhausted after {ctx.attempts_in_round} attempts: {detail or status}"
            eff = Effects(park_reason=reason, booking_manual_review=reason, set_schedule=True)
    else:  # uncertain: never retried, never failed
        if expected and b in (S.CREATED, S.CHECKOUT_INITIATED):
            eff = Effects(
                target=S.OUTCOME_UNKNOWN,
                reason=f"outcome of {ctx.op_type} unknown: {detail or status}",
                set_schedule=True,
            )
        elif expected:  # already reconciling
            eff = Effects(set_schedule=True)
    return Decision(status, certainty, ref, None, False, detail, eff)


# ---------------------------------------------------------------- lookups


class _Kind(StrEnum):
    CONFIRMED = "CONFIRMED"
    PENDING = "PENDING"
    FAILED = "FAILED"
    NOT_FOUND_AUTHORITATIVE = "NOT_FOUND_AUTHORITATIVE"
    NOT_FOUND = "NOT_FOUND"
    INCONCLUSIVE = "INCONCLUSIVE"


def _classify_lookup(
    ctx: DecisionContext, r: ProviderResponse
) -> tuple[_Kind, OpStatus, ReportedState | None, bool, str | None]:
    if r.status is OpStatus.SUCCEEDED:
        if r.reported_state is None:
            return _Kind.INCONCLUSIVE, OpStatus.LOOKUP_FAILED, None, False, "lookup succeeded without a reported state"
        if r.reported_state is ReportedState.CONFIRMED and not r.provider_reference:
            return _Kind.INCONCLUSIVE, OpStatus.LOOKUP_FAILED, None, False, "confirmed without provider reference"
        kind = _Kind(r.reported_state.value)
        return kind, OpStatus.SUCCEEDED, r.reported_state, False, r.detail
    if r.status is OpStatus.NOT_FOUND:
        # Authoritative only when the response claims it AND the provider declared the guarantee.
        auth = r.not_found_authoritative and ctx.capabilities.not_found_is_authoritative
        kind = _Kind.NOT_FOUND_AUTHORITATIVE if auth else _Kind.NOT_FOUND
        return kind, OpStatus.NOT_FOUND, None, auth, r.detail
    if r.status in (OpStatus.TIMEOUT, OpStatus.TRANSIENT_FAILURE, OpStatus.UNKNOWN, OpStatus.LOOKUP_FAILED):
        return _Kind.INCONCLUSIVE, r.status, None, False, r.detail
    return _Kind.INCONCLUSIVE, OpStatus.LOOKUP_FAILED, None, False, f"unexpected {r.status} for a lookup"


def inconclusive_effects(ctx: DecisionContext, *, force_exhausted: bool = False) -> Effects:
    """An inconclusive lookup (or no lookup possible): back off, then replay-or-manual-review."""
    attempts = ctx.lookup_attempts + 1
    if not force_exhausted and attempts < ctx.lookup_policy.max_attempts:
        return Effects(
            set_schedule=True,
            next_action_delay=ctx.lookup_policy.delay(attempts),
            reconcile_attempts=attempts,
        )
    can_replay = (
        ctx.booking_status is S.RECONCILIATION_REQUIRED
        and ctx.subject_type is not None
        and ctx.subject_uncertain  # replay only an operation that is genuinely unresolved
        and ctx.subject_type in ctx.capabilities.idempotent_writes  # declared, never assumed
        and not ctx.subject_replayed
        and ctx.subject_attempts_in_round < ctx.write_policy.max_attempts
    )
    if can_replay:
        return Effects(
            rearm_subject=RearmKind.REPLAY, set_schedule=True, next_action_delay=None, reconcile_attempts=0
        )
    reason = (
        f"status lookups inconclusive after {attempts} attempt(s); "
        f"no safe automatic resolution for {ctx.subject_type or 'booking'}"
    )
    return Effects(
        set_schedule=True, reconcile_attempts=attempts, booking_manual_review=reason
    )


def _attribution_failure(ctx: DecisionContext, r: ProviderResponse) -> str | None:
    """Why a reported state cannot be attributed to the subject write; None if it can."""
    if ctx.subject_type not in ctx.capabilities.operation_scoped_status:
        return "provider does not guarantee operation-scoped status"
    if not ctx.subject_named:
        return "the query did not name the write"
    if ctx.subject_request_id is None or r.subject_request_id != ctx.subject_request_id:
        return "the answer does not carry the write's request id"
    if r.reported_state in (ReportedState.PENDING, ReportedState.CONFIRMED) and not r.provider_reference:
        return "the answer has no provider reference"
    if r.provider_reference and ctx.subject_reference and r.provider_reference != ctx.subject_reference:
        return "the answer's reference conflicts with the accepted one"
    return None


def _names_subject(ctx: DecisionContext, r: ProviderResponse) -> bool:
    """Does a NOT_FOUND provably describe the subject write? A missing id never does."""
    return (
        ctx.subject_type in ctx.capabilities.operation_scoped_status
        and ctx.capabilities.lookup_by_client_reference
        and ctx.subject_request_id is not None
        and r.subject_request_id == ctx.subject_request_id
    )


def _decide_lookup(ctx: DecisionContext, r: ProviderResponse) -> Decision:
    kind, status, reported, auth, detail = _classify_lookup(ctx, r)
    ref = r.provider_reference if status is OpStatus.SUCCEEDED else None
    b = ctx.booking_status
    subject = ctx.subject_type
    eff = Effects()

    stale = None
    if ctx.subject_changed:
        stale = "the write changed or is queued for a resend since this was asked"
    elif b not in _AWAITING_ANSWER:
        stale = "the booking changed and no longer awaits this answer"
    if stale:  # recorded on the lookup only: no transition, budget, schedule or park
        return Decision(status, None, ref, reported, auth, detail, Effects(), not_applied=stale)

    # Every reported state must prove it is about the write being reconciled, trip or checkout.
    if kind in (_Kind.PENDING, _Kind.CONFIRMED, _Kind.FAILED):
        refused = _attribution_failure(ctx, r)
        if refused:
            return Decision(
                status, None, ref, reported, auth, detail, inconclusive_effects(ctx), not_applied=refused
            )

    # An earlier attempt of a replayed write may still execute, whatever is reported now.
    if kind is _Kind.FAILED and ctx.subject_replayed:
        refused = "FAILED reported for a replayed write: an earlier attempt is unresolved"
        return Decision(
            status, None, ref, reported, auth, detail, inconclusive_effects(ctx), not_applied=refused
        )

    if b is S.AWAITING_CONFIRMATION:
        if kind is _Kind.CONFIRMED:
            eff = Effects(target=S.CONFIRMED, reason="provider confirmed the booking", set_schedule=True, reconcile_attempts=0)
        elif kind is _Kind.PENDING:
            eff = Effects(set_schedule=True, next_action_delay=ctx.poll_interval, reconcile_attempts=0)
        elif kind is _Kind.FAILED:
            eff = Effects(target=S.FAILED, reason="provider reports the booking failed", set_schedule=True)
        else:
            eff = inconclusive_effects(ctx)
    elif b is S.RECONCILIATION_REQUIRED and subject is OpType.CREATE_TRIP:
        if kind is _Kind.CONFIRMED:
            # Atlas has not checked out, so this contradicts what it knows: adopting it would
            # send a checkout for something the provider says is already confirmed.
            reason = "provider reports CONFIRMED for a trip that Atlas has not checked out"
            return Decision(
                status, None, ref, reported, auth, detail,
                Effects(set_schedule=True, booking_manual_review=reason), not_applied=reason,
            )
        elif kind is _Kind.PENDING and ref:
            eff = Effects(
                target=S.TRIP_CREATED,
                evidence_from_subject=True,
                adopt_subject=True,
                reason="reconciliation found the trip",
                set_schedule=True,
                reconcile_attempts=0,
            )
        elif kind is _Kind.FAILED:
            eff = Effects(target=S.FAILED, reason="provider reports trip creation failed", set_schedule=True)
        elif kind is _Kind.NOT_FOUND_AUTHORITATIVE and not (
            ctx.subject_uncertain and ctx.subject_finality_reached and _names_subject(ctx, r)
        ):
            # Authoritative, but NOT proof that the original request can no longer execute:
            # stay uncertain (bounded lookups, declared-idempotent replay, then manual review).
            eff = inconclusive_effects(ctx)
        elif kind is _Kind.NOT_FOUND_AUTHORITATIVE:
            if ctx.subject_attempts_in_round < ctx.write_policy.max_attempts:
                eff = Effects(
                    rearm_subject=RearmKind.PROVEN_NOT_EXECUTED,
                    set_schedule=True,
                    reconcile_attempts=0,
                )
            else:
                reason = "trip creation proven not executed but retry budget exhausted"
                eff = Effects(set_schedule=True, booking_manual_review=reason)
        else:
            eff = inconclusive_effects(ctx)
    elif b is S.RECONCILIATION_REQUIRED:  # checkout (or unknown) subject
        adopt = subject is OpType.INITIATE_CHECKOUT and ctx.subject_uncertain
        if kind is _Kind.CONFIRMED:
            eff = Effects(
                target=S.CONFIRMED, adopt_subject=adopt, reason="reconciliation: provider confirmed",
                set_schedule=True, reconcile_attempts=0,
            )
        elif kind is _Kind.PENDING:
            eff = Effects(
                adopt_subject=adopt, set_schedule=True, next_action_delay=ctx.poll_interval,
                reconcile_attempts=0,
            )
        elif kind is _Kind.FAILED:
            eff = Effects(target=S.FAILED, reason="provider reports the booking failed", set_schedule=True)
        elif kind is _Kind.NOT_FOUND_AUTHORITATIVE and (
            ctx.subject_uncertain and ctx.subject_finality_reached and _names_subject(ctx, r)
        ):
            eff = Effects(
                target=S.FAILED,
                reason="provider guarantees no such booking exists and the request has expired",
                set_schedule=True,
            )
        else:
            eff = inconclusive_effects(ctx)
    return Decision(status, None, ref, reported, auth, detail, eff)


def decide(ctx: DecisionContext, response: ProviderResponse) -> Decision:
    if ctx.op_type is OpType.QUERY_STATUS:
        return _decide_lookup(ctx, response)
    return _decide_write(ctx, response)
