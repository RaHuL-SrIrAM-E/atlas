"""Timeouts, lost responses, reconciliation and the provider-capability rules."""

from datetime import timedelta

import pytest
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.orchestrator import BookingView
from atlas.application.provider import SideEffectCertainty as C
from atlas.domain.models import (
    ProviderOperationStatus as St,
    ProviderOperationType as Op,
    ReportedState as RS,
)
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.providers.mock import Lookup, ScriptedMockProvider, Write
from tests.harness import IDEMPOTENT_ALL, Harness, assert_invariants, caps


def ops(view: BookingView, type_: Op):  # type: ignore[no-untyped-def]
    return [o for o in view.operations if o.operation.type is type_]


def status(h: Harness, bid) -> S:  # type: ignore[no-untyped-def]
    return h.orchestrator.get_status(bid).booking.booking.status


def build(factory: sessionmaker[Session], provider: ScriptedMockProvider, **kw) -> Harness:  # type: ignore[no-untyped-def]
    return Harness.build(factory, provider=provider, **kw)


# ---- timeout / lost response on trip creation ---------------------------------------------


@pytest.mark.parametrize("behaviour", [Write.TIMEOUT_BEFORE_EXECUTION, Write.SUCCESS_LOST_RESPONSE])
def test_uncertain_create_trip_enters_reconciliation_and_is_not_silently_created(
    session_factory: sessionmaker[Session], behaviour: Write
) -> None:
    h = build(session_factory, ScriptedMockProvider(caps()))
    h.provider.script_writes(Op.CREATE_TRIP, behaviour)
    bid = h.new_booking()
    view = h.orchestrator.advance(bid)

    assert view.booking.booking.status is S.OUTCOME_UNKNOWN  # NOT CREATED, NOT FAILED
    trip = ops(view, Op.CREATE_TRIP)[0]
    assert trip.operation.status is St.TIMEOUT and trip.side_effect_certainty is C.MAYBE_EXECUTED
    assert view.events[-1].event.provider_operation_id == trip.operation.id

    # advancing again must not resend the uncertain write
    h.orchestrator.advance(bid)
    assert len(h.provider.calls_of(Op.CREATE_TRIP)) == 1

    h.reconciliation.run_once()
    assert status(h, bid) in (S.RECONCILIATION_REQUIRED, S.TRIP_CREATED)
    assert_invariants(h.orchestrator.get_status(bid))


def test_successful_reconciliation_adopts_the_trip_and_advances_to_trip_created(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory, ScriptedMockProvider(caps()))
    h.provider.script_writes(Op.CREATE_TRIP, Write.SUCCESS_LOST_RESPONSE)  # executed, response lost
    bid = h.new_booking()
    h.orchestrator.advance(bid)

    report = h.reconciliation.run_once()
    assert report.lookups_dispatched == 1
    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.TRIP_CREATED
    trip = ops(view, Op.CREATE_TRIP)[0]
    assert trip.operation.status is St.SUCCEEDED and trip.operation.provider_reference
    assert trip.side_effect_certainty is C.EXECUTED
    assert trip.response_summary["resolved_by_operation_id"] == str(ops(view, Op.QUERY_STATUS)[0].operation.id)
    # the transition into TRIP_CREATED cites CREATE_TRIP evidence
    assert view.events[-1].event.provider_operation_id == trip.operation.id
    assert view.events[-2].event.to_status is S.RECONCILIATION_REQUIRED

    # and the workflow completes, without ever re-sending CREATE_TRIP
    done = h.orchestrator.advance(bid)
    assert done.booking.booking.status is S.CONFIRMED
    assert len(h.provider.calls_of(Op.CREATE_TRIP)) == 1
    assert h.provider.executions_of(trip.operation.operation.idempotency_key if False else trip.operation.idempotency_key) == 1
    assert_invariants(done)


def test_authoritative_not_found_permits_safe_rearm_of_trip_creation(
    session_factory: sessionmaker[Session],
) -> None:
    # Authoritative NOT_FOUND alone is not enough (see test_request_expiry.py): the provider
    # must also enforce request expiry, and the lookup must be issued after finality.
    h = build(session_factory, ScriptedMockProvider(caps(authoritative=True, finality=timedelta(seconds=10))))
    h.provider.script_writes(Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION)  # truly never executed
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    assert h.provider.total_executions() == 0
    h.clock.advance(seconds=60)  # past the attempt's finality_at

    h.reconciliation.run_once()  # lookup: authoritative NOT_FOUND after finality -> re-armed
    view = h.orchestrator.get_status(bid)
    trip = ops(view, Op.CREATE_TRIP)[0]
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED
    assert trip.is_intent and trip.side_effect_certainty is C.NOT_EXECUTED  # proven, not assumed
    lookup = ops(view, Op.QUERY_STATUS)[0].operation
    assert lookup.status is St.NOT_FOUND and lookup.not_found_is_authoritative

    h.reconciliation.run_once()  # the re-armed intent is dispatched
    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.TRIP_CREATED
    assert len(h.provider.calls_of(Op.CREATE_TRIP)) == 2 and h.provider.total_executions(Op.CREATE_TRIP) == 1
    assert ops(view, Op.CREATE_TRIP)[0].attempt_count == 2
    assert h.orchestrator.advance(bid).booking.booking.status is S.CONFIRMED
    assert h.provider.total_executions(Op.CREATE_TRIP) == 1


def test_non_authoritative_not_found_never_causes_a_blind_write_retry(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory, ScriptedMockProvider(caps(authoritative=False)))
    h.provider.script_writes(Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION)
    bid = h.new_booking()
    h.orchestrator.advance(bid)

    for _ in range(6):  # many passes, long waits
        h.clock.advance(minutes=10)
        h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    assert len(h.provider.calls_of(Op.CREATE_TRIP)) == 1  # never re-sent
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED  # never FAILED
    assert view.booking.manual_review_reason  # automation stopped
    assert all(o.operation.status is St.NOT_FOUND for o in ops(view, Op.QUERY_STATUS))
    assert not any(o.operation.not_found_is_authoritative for o in view.operations)
    assert len(ops(view, Op.QUERY_STATUS)) == 3  # bounded by the lookup policy
    assert_invariants(view)


def test_provider_claiming_authority_it_never_declared_is_not_believed(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory, ScriptedMockProvider(caps(authoritative=False)))
    h.provider.script_writes(Op.INITIATE_CHECKOUT, Write.TIMEOUT_BEFORE_EXECUTION)
    h.provider.script_lookups(*[Lookup.NOT_FOUND_CLAIMING_AUTHORITY] * 3)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    for _ in range(4):
        h.clock.advance(minutes=10)
        h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED  # NOT failed
    assert not any(o.operation.not_found_is_authoritative for o in view.operations)


# ---- timeout / lost response on checkout ----------------------------------------------------


def test_lost_checkout_response_is_reconciled_to_confirmed_without_a_second_execution(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory, ScriptedMockProvider(caps()))
    h.provider.script_writes(Op.INITIATE_CHECKOUT, Write.SUCCESS_LOST_RESPONSE)
    bid = h.new_booking()
    view = h.orchestrator.advance(bid)
    assert view.booking.booking.status is S.OUTCOME_UNKNOWN
    h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.CONFIRMED
    assert [e.event.to_status for e in view.events][-3:] == [
        S.OUTCOME_UNKNOWN, S.RECONCILIATION_REQUIRED, S.CONFIRMED
    ]
    assert h.provider.total_executions(Op.INITIATE_CHECKOUT) == 1
    assert len(h.provider.calls_of(Op.INITIATE_CHECKOUT)) == 1
    assert_invariants(view)


def test_uncertain_checkout_that_is_still_pending_stays_in_reconciliation_until_confirmed(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory, ScriptedMockProvider(caps(), confirm_after_polls=1))
    h.provider.script_writes(Op.INITIATE_CHECKOUT, Write.SUCCESS_LOST_RESPONSE)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    h.reconciliation.run_once()
    assert status(h, bid) is S.RECONCILIATION_REQUIRED  # lookup said PENDING: not confirmed
    h.reconciliation.run_once()  # not due yet
    assert status(h, bid) is S.RECONCILIATION_REQUIRED
    h.clock.advance(seconds=31)
    h.reconciliation.run_once()
    assert status(h, bid) is S.CONFIRMED


def test_authoritative_not_found_fails_an_uncertain_checkout_only_with_declared_authority(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory, ScriptedMockProvider(caps(authoritative=True, finality=timedelta(seconds=10))))
    h.provider.script_writes(Op.INITIATE_CHECKOUT, Write.TIMEOUT_BEFORE_EXECUTION)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    h.clock.advance(seconds=60)  # past the attempt's finality_at
    h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.FAILED
    ev = view.events[-1].event.provider_operation_id
    lookup = ops(view, Op.QUERY_STATUS)[0].operation
    assert ev == lookup.id and lookup.not_found_is_authoritative
    assert h.provider.total_executions(Op.INITIATE_CHECKOUT) == 0
    assert_invariants(view)


# ---- provider status lookup failures -----------------------------------------------------------


@pytest.mark.parametrize("failure", [Lookup.LOOKUP_FAILED, Lookup.TIMEOUT])
def test_lookup_failures_never_fail_or_confirm_and_end_in_manual_review(
    session_factory: sessionmaker[Session], failure: Lookup
) -> None:
    h = build(session_factory, ScriptedMockProvider(caps()))
    h.provider.script_writes(Op.INITIATE_CHECKOUT, Write.SUCCESS_LOST_RESPONSE)
    h.provider.script_lookups(*[failure] * 3)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    seen = []
    for _ in range(5):
        h.clock.advance(minutes=10)
        h.reconciliation.run_once()
        seen.append(h.orchestrator.get_status(bid).booking.reconcile_attempts)
    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED
    assert view.booking.manual_review_reason and "inconclusive" in view.booking.manual_review_reason
    assert seen[:3] == [1, 2, 3]
    assert len(ops(view, Op.QUERY_STATUS)) == 3  # the real lookups after that are not attempted
    assert h.provider.total_executions(Op.INITIATE_CHECKOUT) == 1 and len(h.provider.calls_of(Op.INITIATE_CHECKOUT)) == 1
    assert_invariants(view)


def test_lookup_backoff_is_honoured(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory, ScriptedMockProvider(caps()))
    h.provider.script_writes(Op.INITIATE_CHECKOUT, Write.SUCCESS_LOST_RESPONSE)
    h.provider.script_lookups(Lookup.LOOKUP_FAILED)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    h.reconciliation.run_once()
    sb = h.orchestrator.get_status(bid).booking
    assert sb.next_action_at == h.clock.now() + timedelta(seconds=5) and sb.reconcile_attempts == 1
    assert h.reconciliation.run_once().bookings_examined == 0  # not due: no lookup
    h.clock.advance(seconds=5)
    h.reconciliation.run_once()
    assert status(h, bid) is S.CONFIRMED


# ---- provider-side idempotency is respected only when declared -------------------------------------


def lost_checkout_with_failing_lookups(factory, provider) -> tuple[Harness, object]:  # type: ignore[no-untyped-def]
    h = build(factory, provider)
    provider.script_writes(Op.INITIATE_CHECKOUT, Write.SUCCESS_LOST_RESPONSE)
    provider.script_lookups(*[Lookup.LOOKUP_FAILED] * 3)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    for _ in range(4):
        h.clock.advance(minutes=10)
        h.reconciliation.run_once()
    return h, bid


def test_declared_idempotency_allows_one_safe_replay_with_the_same_request_id(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps(idempotent=frozenset({Op.INITIATE_CHECKOUT})))
    h, bid = lost_checkout_with_failing_lookups(session_factory, provider)
    view = h.orchestrator.get_status(bid)  # type: ignore[arg-type]
    assert view.booking.booking.status is S.CONFIRMED  # replay result + a confirming lookup
    checkout = ops(view, Op.INITIATE_CHECKOUT)[0]
    assert checkout.attempt_count == 2  # same operation, same provider_request_id
    assert provider.replays == 1 and provider.total_executions(Op.INITIATE_CHECKOUT) == 1
    assert [c.provider_request_id for c in provider.calls_of(Op.INITIATE_CHECKOUT)] == [
        checkout.operation.idempotency_key
    ] * 2
    assert checkout.response_summary["rearms"][0]["kind"] == "REPLAY"
    assert_invariants(view)


def test_undeclared_idempotency_is_never_assumed(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())  # nothing declared
    h, bid = lost_checkout_with_failing_lookups(session_factory, provider)
    view = h.orchestrator.get_status(bid)  # type: ignore[arg-type]
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED and view.booking.manual_review_reason
    assert len(provider.calls_of(Op.INITIATE_CHECKOUT)) == 1  # no replay
    assert provider.replays == 0


def test_idempotency_declared_for_another_operation_does_not_license_a_checkout_replay(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps(idempotent=frozenset({Op.CREATE_TRIP})))
    h, bid = lost_checkout_with_failing_lookups(session_factory, provider)
    assert len(provider.calls_of(Op.INITIATE_CHECKOUT)) == 1
    assert h.orchestrator.get_status(bid).booking.manual_review_reason  # type: ignore[arg-type]


def test_a_non_idempotent_provider_would_double_execute_if_replayed(
    session_factory: sessionmaker[Session],
) -> None:
    """Sanity check of the mock itself: this is the damage the capability rule prevents."""
    from atlas.application.provider import ProviderRequest
    from uuid import uuid4

    p = ScriptedMockProvider(caps())
    req = ProviderRequest(Op.INITIATE_CHECKOUT, "same-key", uuid4())
    p.initiate_checkout(req)
    p.initiate_checkout(req)
    assert p.executions_of("same-key") == 2


def test_no_lookup_possible_and_idempotent_declared_replays_trip_creation(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps(idempotent=frozenset({Op.CREATE_TRIP}), lookup=False))
    h = build(session_factory, provider)
    provider.script_writes(Op.CREATE_TRIP, Write.SUCCESS_LOST_RESPONSE)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    h.reconciliation.run_once()  # cannot look up (no capability, no reference) -> replay
    h.reconciliation.run_once()  # dispatch the re-armed intent
    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.TRIP_CREATED
    assert provider.replays == 1 and provider.total_executions(Op.CREATE_TRIP) == 1
    assert ops(view, Op.QUERY_STATUS) == []


def test_no_lookup_possible_and_nothing_declared_means_manual_review(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps(lookup=False))
    h = build(session_factory, provider)
    provider.script_writes(Op.CREATE_TRIP, Write.SUCCESS_LOST_RESPONSE)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    report = h.reconciliation.run_once()
    assert report.resolved_without_lookup == 1
    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED and view.booking.manual_review_reason
    assert len(provider.calls_of(Op.CREATE_TRIP)) == 1 and provider.calls_of(Op.QUERY_STATUS) == []


def test_success_without_a_provider_reference_is_treated_as_uncertain(
    session_factory: sessionmaker[Session],
) -> None:
    from atlas.application.provider import ProviderResponse

    class NoRef(ScriptedMockProvider):
        def create_trip(self, request):  # type: ignore[no-untyped-def]
            super().create_trip(request)
            return ProviderResponse(St.SUCCEEDED, C.EXECUTED)  # claims success, gives no reference

    h = build(session_factory, NoRef(caps()))
    view = h.orchestrator.advance(h.new_booking())
    assert view.booking.booking.status is S.OUTCOME_UNKNOWN
    assert ops(view, Op.CREATE_TRIP)[0].operation.status is St.UNKNOWN


def test_adapter_exception_is_treated_as_uncertain_never_as_failure(
    session_factory: sessionmaker[Session],
) -> None:
    class Exploding(ScriptedMockProvider):
        def initiate_checkout(self, request):  # type: ignore[no-untyped-def]
            raise RuntimeError("socket blew up")

    h = build(session_factory, Exploding(caps()))
    view = h.orchestrator.advance(h.new_booking())
    assert view.booking.booking.status is S.OUTCOME_UNKNOWN
    checkout = ops(view, Op.INITIATE_CHECKOUT)[0]
    assert checkout.operation.status is St.UNKNOWN and checkout.side_effect_certainty is C.MAYBE_EXECUTED
