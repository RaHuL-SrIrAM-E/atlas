"""Pure decision logic: no database, no provider."""

from datetime import timedelta

from dataclasses import replace

import pytest

from atlas.application.interpreter import (
    Decision,
    DecisionContext,
    RearmKind,
    decide,
    inconclusive_effects,
)
from atlas.application.provider import ProviderCapabilities, ProviderResponse, SideEffectCertainty as C
from atlas.application.retry import ExponentialBackoff
from atlas.domain.models import (
    ProviderOperation,
    ProviderOperationStatus as St,
    ProviderOperationType as Op,
    ReportedState as RS,
)
from atlas.domain.states import BookingStatus as S
from atlas.domain.transitions import is_definitive_failure
from datetime import datetime, timezone
from uuid import UUID

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def ctx(op: Op, booking: S, *, attempts: int = 1, caps: ProviderCapabilities | None = None, **kw) -> DecisionContext:  # type: ignore[no-untyped-def]
    if booking is S.AWAITING_CONFIRMATION:
        kw.setdefault("subject_type", Op.INITIATE_CHECKOUT)
    kw.setdefault("subject_request_id", "W")
    kw.setdefault("subject_named", True)
    return DecisionContext(
        op_type=op,
        booking_status=booking,
        attempts_in_round=attempts,
        capabilities=replace(
            caps or ProviderCapabilities(),
            operation_scoped_status=frozenset({Op.CREATE_TRIP, Op.INITIATE_CHECKOUT}),
        ),
        write_policy=ExponentialBackoff(3, timedelta(seconds=1), timedelta(seconds=8)),
        lookup_policy=ExponentialBackoff(3, timedelta(seconds=5), timedelta(seconds=60)),
        poll_interval=timedelta(seconds=30),
        **kw,
    )


def ok(ref: str | None = "R1") -> ProviderResponse:
    return ProviderResponse(St.SUCCEEDED, C.EXECUTED, provider_reference=ref)


def lookup(state: RS | None, ref: str | None = "R1") -> ProviderResponse:
    return ProviderResponse(
        St.SUCCEEDED, C.EXECUTED, provider_reference=ref, reported_state=state, subject_request_id="W"
    )


# ----------------------------------------------------------------- writes


@pytest.mark.parametrize("booking", [S.CREATED, S.RECONCILIATION_REQUIRED])
def test_create_trip_success_advances_to_trip_created(booking: S) -> None:
    d = decide(ctx(Op.CREATE_TRIP, booking), ok())
    assert (d.status, d.certainty, d.effects.target) == (St.SUCCEEDED, C.EXECUTED, S.TRIP_CREATED)


def test_checkout_success_awaits_confirmation_but_never_confirms() -> None:
    d = decide(ctx(Op.INITIATE_CHECKOUT, S.CHECKOUT_INITIATED), ok("BKG-1"))
    assert d.effects.target is S.AWAITING_CONFIRMATION


def test_checkout_success_while_reconciling_only_schedules_a_poll() -> None:
    d = decide(ctx(Op.INITIATE_CHECKOUT, S.RECONCILIATION_REQUIRED), ok("BKG-1"))
    assert d.effects.target is None and d.effects.set_schedule


def test_success_without_reference_is_uncertain_not_success() -> None:
    d = decide(ctx(Op.CREATE_TRIP, S.CREATED), ok(None))
    assert d.status is St.UNKNOWN and d.certainty is C.MAYBE_EXECUTED
    assert d.effects.target is S.OUTCOME_UNKNOWN


@pytest.mark.parametrize(
    ("op", "booking"),
    [(Op.CREATE_TRIP, S.CREATED), (Op.INITIATE_CHECKOUT, S.CHECKOUT_INITIATED), (Op.CREATE_TRIP, S.RECONCILIATION_REQUIRED)],
)
def test_definitive_rejection_fails_the_booking(op: Op, booking: S) -> None:
    d = decide(ctx(op, booking), ProviderResponse(St.REJECTED, C.EXECUTED))
    assert (d.status, d.effects.target) == (St.REJECTED, S.FAILED)


@pytest.mark.parametrize("status", [St.TIMEOUT, St.UNKNOWN, St.TRANSIENT_FAILURE])
@pytest.mark.parametrize("op", [Op.CREATE_TRIP, Op.INITIATE_CHECKOUT])
def test_uncertain_write_is_never_failed_and_never_retried(status: St, op: Op) -> None:
    booking = S.CREATED if op is Op.CREATE_TRIP else S.CHECKOUT_INITIATED
    d = decide(ctx(op, booking), ProviderResponse(status, C.MAYBE_EXECUTED))
    assert d.certainty is C.MAYBE_EXECUTED
    assert d.effects.target is S.OUTCOME_UNKNOWN
    assert d.effects.rearm_self_delay is None and d.effects.park_reason is None


def test_timeout_claiming_not_executed_is_downgraded_to_maybe_executed() -> None:
    d = decide(ctx(Op.CREATE_TRIP, S.CREATED), ProviderResponse(St.TIMEOUT, C.NOT_EXECUTED))
    assert d.certainty is C.MAYBE_EXECUTED and d.effects.rearm_self_delay is None


def test_provably_not_executed_transient_is_retried_with_backoff() -> None:
    delays = []
    for attempt in (1, 2):
        d = decide(
            ctx(Op.CREATE_TRIP, S.CREATED, attempts=attempt),
            ProviderResponse(St.TRANSIENT_FAILURE, C.NOT_EXECUTED),
        )
        assert d.effects.target is None and d.effects.park_reason is None
        delays.append(d.effects.rearm_self_delay)
    assert delays == [timedelta(seconds=1), timedelta(seconds=2)]


def test_exhausted_not_executed_is_parked_not_failed_not_uncertain() -> None:
    d = decide(
        ctx(Op.INITIATE_CHECKOUT, S.CHECKOUT_INITIATED, attempts=3),
        ProviderResponse(St.TRANSIENT_FAILURE, C.NOT_EXECUTED, detail="503"),
    )
    assert d.status is St.TRANSIENT_FAILURE and d.certainty is C.NOT_EXECUTED
    assert d.effects.target is None
    assert d.effects.rearm_self_delay is None
    assert d.effects.park_reason and "retries exhausted" in d.effects.park_reason
    assert d.effects.booking_manual_review == d.effects.park_reason


def test_result_for_a_booking_that_moved_on_changes_nothing() -> None:
    d = decide(ctx(Op.INITIATE_CHECKOUT, S.OUTCOME_UNKNOWN), ok("BKG-1"))
    assert d.status is St.SUCCEEDED and d.effects.target is None


# ----------------------------------------------------------------- lookups: awaiting confirmation


def test_confirmed_report_confirms() -> None:
    d = decide(ctx(Op.QUERY_STATUS, S.AWAITING_CONFIRMATION), lookup(RS.CONFIRMED))
    assert (d.status, d.reported_state, d.effects.target) == (St.SUCCEEDED, RS.CONFIRMED, S.CONFIRMED)


def test_successful_pending_lookup_does_not_confirm() -> None:
    d = decide(ctx(Op.QUERY_STATUS, S.AWAITING_CONFIRMATION), lookup(RS.PENDING))
    assert d.status is St.SUCCEEDED and d.reported_state is RS.PENDING
    assert d.effects.target is None
    assert d.effects.next_action_delay == timedelta(seconds=30)


@pytest.mark.parametrize("state", [None, RS.CONFIRMED])
def test_lookup_without_state_or_reference_is_inconclusive(state: RS | None) -> None:
    resp = lookup(state, ref=None)
    d = decide(ctx(Op.QUERY_STATUS, S.AWAITING_CONFIRMATION), resp)
    assert d.status is St.LOOKUP_FAILED and d.effects.target is None


def test_lookup_reporting_failed_fails_with_definitive_evidence() -> None:
    d = decide(ctx(Op.QUERY_STATUS, S.AWAITING_CONFIRMATION), lookup(RS.FAILED, None))
    assert d.effects.target is S.FAILED


@pytest.mark.parametrize(
    "resp",
    [
        ProviderResponse(St.NOT_FOUND),
        ProviderResponse(St.NOT_FOUND, not_found_authoritative=True),  # capability not declared
        ProviderResponse(St.TIMEOUT),
        ProviderResponse(St.TRANSIENT_FAILURE),
        ProviderResponse(St.LOOKUP_FAILED),
        ProviderResponse(St.UNKNOWN),
        ProviderResponse(St.REJECTED),
    ],
)
def test_inconclusive_lookups_never_fail_or_confirm_and_back_off(resp: ProviderResponse) -> None:
    d = decide(ctx(Op.QUERY_STATUS, S.AWAITING_CONFIRMATION), resp)
    assert d.effects.target is None
    assert d.effects.reconcile_attempts == 1
    assert d.effects.next_action_delay == timedelta(seconds=5)
    assert not d.not_found_authoritative


def test_lookups_exhausted_go_to_manual_review() -> None:
    d = decide(ctx(Op.QUERY_STATUS, S.AWAITING_CONFIRMATION, lookup_attempts=2), ProviderResponse(St.LOOKUP_FAILED))
    assert d.effects.target is None and d.effects.booking_manual_review


# ----------------------------------------------------------------- NOT_FOUND authority


def test_not_found_is_authoritative_only_if_claimed_and_declared() -> None:
    claim = ProviderResponse(St.NOT_FOUND, not_found_authoritative=True)
    declared = ProviderCapabilities(not_found_is_authoritative=True)
    base = (Op.QUERY_STATUS, S.RECONCILIATION_REQUIRED)
    kw = {"subject_type": Op.INITIATE_CHECKOUT}
    assert not decide(ctx(*base, caps=ProviderCapabilities(), **kw), claim).not_found_authoritative
    assert not decide(ctx(*base, caps=declared, **kw), ProviderResponse(St.NOT_FOUND)).not_found_authoritative
    assert decide(ctx(*base, caps=declared, **kw), claim).not_found_authoritative


# ----------------------------------------------------------------- reconciliation of CREATE_TRIP


TRIP = {"subject_type": Op.CREATE_TRIP, "subject_uncertain": True}
RECON = (Op.QUERY_STATUS, S.RECONCILIATION_REQUIRED)
AUTH = ProviderCapabilities(not_found_is_authoritative=True, lookup_by_client_reference=True)
AUTH_NF = ProviderResponse(St.NOT_FOUND, not_found_authoritative=True, subject_request_id="W")


@pytest.mark.parametrize("state", [RS.PENDING])
def test_found_trip_is_adopted_and_resumes_to_trip_created(state: RS) -> None:
    e = decide(ctx(*RECON, **TRIP), lookup(state)).effects
    assert (e.target, e.adopt_subject, e.evidence_from_subject) == (S.TRIP_CREATED, True, True)


def test_a_trip_reported_confirmed_is_not_adopted_and_needs_manual_review() -> None:
    d = decide(ctx(*RECON, **TRIP), lookup(RS.CONFIRMED))
    e = d.effects
    assert e.target is None and not e.adopt_subject and e.rearm_subject is None
    assert e.booking_manual_review and d.not_applied


def test_found_trip_without_reference_cannot_be_adopted() -> None:
    e = decide(ctx(*RECON, **TRIP), lookup(RS.PENDING, ref=None)).effects
    assert e.target is None and not e.adopt_subject


def test_authoritative_not_found_permits_safe_rearm_of_trip_creation() -> None:
    # (only once finality is reached: see test_request_expiry_rules below)
    e = decide(ctx(*RECON, caps=AUTH, subject_finality_reached=True, **TRIP), AUTH_NF).effects
    assert e.rearm_subject is RearmKind.PROVEN_NOT_EXECUTED and e.target is None


def test_authoritative_not_found_with_exhausted_budget_is_manual() -> None:
    e = decide(
        ctx(*RECON, caps=AUTH, subject_attempts_in_round=3, subject_finality_reached=True, **TRIP), AUTH_NF
    ).effects
    assert e.rearm_subject is None and e.booking_manual_review


def test_plain_not_found_never_rearms_or_fails_trip_creation() -> None:
    e = decide(ctx(*RECON, **TRIP), ProviderResponse(St.NOT_FOUND)).effects
    assert e.rearm_subject is None and e.target is None and e.next_action_delay


# ----------------------------------------------------------------- reconciliation of checkout


CHK = {"subject_type": Op.INITIATE_CHECKOUT, "subject_uncertain": True}


def test_authoritative_not_found_fails_an_uncertain_checkout() -> None:
    d = decide(ctx(*RECON, caps=AUTH, subject_finality_reached=True, **CHK), AUTH_NF)
    assert d.effects.target is S.FAILED
    op = ProviderOperation(
        booking_id=UUID(int=1), type=Op.QUERY_STATUS, status=d.status, idempotency_key="k",
        not_found_is_authoritative=d.not_found_authoritative, created_at=T0,
    )
    assert is_definitive_failure(op)  # the domain agrees this is sufficient evidence


def test_plain_not_found_never_fails_an_uncertain_checkout() -> None:
    assert decide(ctx(*RECON, **CHK), ProviderResponse(St.NOT_FOUND)).effects.target is None


def test_reconciliation_confirm_and_pending() -> None:
    assert decide(ctx(*RECON, **CHK), lookup(RS.CONFIRMED)).effects.target is S.CONFIRMED
    pending = decide(ctx(*RECON, **CHK), lookup(RS.PENDING)).effects
    assert pending.target is None and pending.next_action_delay == timedelta(seconds=30)


# ----------------------------------------------------------------- replay is opt-in


def exhausted(op: Op, caps: ProviderCapabilities, **kw) -> object:  # type: ignore[no-untyped-def]
    return inconclusive_effects(
        ctx(Op.QUERY_STATUS, S.RECONCILIATION_REQUIRED, caps=caps, subject_type=op, subject_uncertain=True, lookup_attempts=2, **kw)
    )


def test_replay_only_when_the_provider_declares_idempotency_for_that_operation() -> None:
    declared = ProviderCapabilities(idempotent_writes=frozenset({Op.INITIATE_CHECKOUT}))
    assert exhausted(Op.INITIATE_CHECKOUT, declared).rearm_subject is RearmKind.REPLAY  # type: ignore[attr-defined]
    for caps, subject in [
        (ProviderCapabilities(), Op.INITIATE_CHECKOUT),  # nothing declared
        (declared, Op.CREATE_TRIP),  # declared for a different operation
    ]:
        e = exhausted(subject, caps)
        assert e.rearm_subject is None and e.booking_manual_review  # type: ignore[attr-defined]


def test_replay_is_allowed_once() -> None:
    declared = ProviderCapabilities(idempotent_writes=frozenset({Op.INITIATE_CHECKOUT}))
    e = exhausted(Op.INITIATE_CHECKOUT, declared, subject_replayed=True)
    assert e.rearm_subject is None and e.booking_manual_review  # type: ignore[attr-defined]


def test_a_settled_subject_is_never_replayed() -> None:
    declared = ProviderCapabilities(idempotent_writes=frozenset({Op.INITIATE_CHECKOUT}))
    settled = ctx(
        Op.QUERY_STATUS, S.RECONCILIATION_REQUIRED, caps=declared,
        subject_type=Op.INITIATE_CHECKOUT, subject_uncertain=False, lookup_attempts=2,
    )
    e = inconclusive_effects(settled)
    assert e.rearm_subject is None and e.booking_manual_review


def test_no_lookup_possible_goes_straight_to_replay_or_manual() -> None:
    declared = ProviderCapabilities(idempotent_writes=frozenset({Op.CREATE_TRIP}))
    base = ctx(Op.QUERY_STATUS, S.RECONCILIATION_REQUIRED, caps=declared, **TRIP)
    assert inconclusive_effects(base, force_exhausted=True).rearm_subject is RearmKind.REPLAY
    none = ctx(Op.QUERY_STATUS, S.RECONCILIATION_REQUIRED, **TRIP)
    e = inconclusive_effects(none, force_exhausted=True)
    assert e.rearm_subject is None and e.booking_manual_review


# ----------------------------------------------------------------- safety property


ALL_STATUSES = list(St)
CONTEXTS = [
    ctx(Op.CREATE_TRIP, S.CREATED),
    ctx(Op.INITIATE_CHECKOUT, S.CHECKOUT_INITIATED),
    ctx(Op.QUERY_STATUS, S.AWAITING_CONFIRMATION),
    ctx(Op.QUERY_STATUS, S.RECONCILIATION_REQUIRED, caps=AUTH, **CHK),
    ctx(Op.QUERY_STATUS, S.RECONCILIATION_REQUIRED, caps=AUTH, **TRIP),
]


@pytest.mark.parametrize("c", CONTEXTS)
@pytest.mark.parametrize("status", ALL_STATUSES)
@pytest.mark.parametrize("certainty", list(C))
@pytest.mark.parametrize("state", [None, *RS])
@pytest.mark.parametrize("auth", [False, True])
def test_failed_is_only_ever_decided_on_definitive_evidence(
    c: DecisionContext, status: St, certainty: C, state: RS | None, auth: bool
) -> None:
    d: Decision = decide(
        c,
        ProviderResponse(
            status, certainty, provider_reference="R", reported_state=state, not_found_authoritative=auth
        ),
    )
    if d.effects.target is S.FAILED:
        reported = d.reported_state
        op = ProviderOperation(
            booking_id=UUID(int=1),
            type=c.op_type,
            status=d.status,
            idempotency_key="k",
            provider_reference=d.provider_reference,
            reported_state=reported,
            not_found_is_authoritative=d.not_found_authoritative,
            created_at=T0,
        )
        assert is_definitive_failure(op), (c, status, d)
    if d.effects.target is S.CONFIRMED:
        assert d.status is St.SUCCEEDED and d.reported_state is RS.CONFIRMED and d.provider_reference


# ----------------------------------------------------------------- request expiry / finality (I1)
# Authoritative NOT_FOUND is a statement about NOW. It licenses a resend (trip) or a FAILED
# verdict (checkout) only when the subject attempt provably can no longer execute.


@pytest.mark.parametrize("subject", [TRIP, CHK], ids=["trip", "checkout"])
def test_authoritative_not_found_without_finality_never_resends_or_fails(subject: dict) -> None:  # type: ignore[type-arg]
    e = decide(ctx(*RECON, caps=AUTH, **subject), AUTH_NF).effects  # subject_finality_reached=False
    assert e.rearm_subject is None and e.target is None
    assert e.next_action_delay is not None  # stays uncertain: keep looking, within the budget


@pytest.mark.parametrize("subject", [TRIP, CHK], ids=["trip", "checkout"])
def test_without_finality_exhausted_lookups_end_in_manual_review_not_a_resend(subject: dict) -> None:  # type: ignore[type-arg]
    e = decide(ctx(*RECON, caps=AUTH, lookup_attempts=2, **subject), AUTH_NF).effects
    assert e.rearm_subject is None and e.target is None and e.booking_manual_review


def test_finality_requires_an_uncertain_subject() -> None:
    chk_settled = {"subject_type": Op.INITIATE_CHECKOUT, "subject_uncertain": False}
    e = decide(ctx(*RECON, caps=AUTH, subject_finality_reached=True, **chk_settled), AUTH_NF).effects
    assert e.target is None  # never FAILED on a checkout that is not genuinely unresolved


def test_declared_idempotent_replay_remains_available_without_finality() -> None:
    caps_ = ProviderCapabilities(
        idempotent_writes=frozenset({Op.CREATE_TRIP}), lookup_by_client_reference=True,
        not_found_is_authoritative=True,
    )
    e = decide(ctx(*RECON, caps=caps_, lookup_attempts=2, **TRIP), AUTH_NF).effects
    assert e.rearm_subject is RearmKind.REPLAY  # the existing replay rules, not NOT_FOUND, justify it


# ----------------------------------------------------------------- operation-scoped attribution


@pytest.mark.parametrize("state", [RS.PENDING, RS.CONFIRMED, RS.FAILED])
@pytest.mark.parametrize(
    "broken",
    [{"subject_named": False}, {"subject_request_id": "X"}, {"subject_reference": "OTHER"}],
    ids=["queried-by-trip-reference", "other-request-id", "conflicting-reference"],
)
def test_an_unattributed_checkout_answer_has_no_effect_on_the_write_or_booking(
    state: RS, broken: dict  # type: ignore[type-arg]
) -> None:
    d = decide(ctx(*RECON, **CHK, **broken), lookup(state))
    assert d.effects.target is None and not d.effects.adopt_subject and d.not_applied


@pytest.mark.parametrize("state", [RS.PENDING, RS.CONFIRMED])
def test_an_attributed_uncertain_checkout_is_adopted(state: RS) -> None:
    d = decide(ctx(*RECON, **CHK), lookup(state))
    assert d.effects.adopt_subject and not d.effects.evidence_from_subject and not d.not_applied
