"""Crash at every boundary between transactions, "restart", recover. No operation is lost,
and no uncertain write is ever re-sent."""

from datetime import timedelta

import pytest
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.provider import SideEffectCertainty as C
from atlas.domain.models import ProviderOperationStatus as St, ProviderOperationType as Op
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.db.engine import create_db_engine, create_session_factory
from atlas.infrastructure.providers.mock import ScriptedMockProvider
from tests.harness import CrashAt, Harness, SimulatedCrash, assert_invariants, caps

LEASE = timedelta(seconds=60)


def crashing(factory: sessionmaker[Session], at: str, **kw) -> Harness:  # type: ignore[no-untyped-def]
    return Harness.build(factory, provider=ScriptedMockProvider(caps(), **kw), crash=CrashAt(at))


def crash_during_advance(h: Harness, bid) -> None:  # type: ignore[no-untyped-def]
    with pytest.raises(SimulatedCrash):
        h.orchestrator.advance(bid)
    assert h.crash.fired


def op(view, t: Op):  # type: ignore[no-untyped-def]
    return next(o for o in view.operations if o.operation.type is t)


# ---- crash after the intent is persisted, before anything is sent ------------------------------


def test_crash_after_trip_intent_is_recovered_by_dispatching_the_unsent_intent(
    session_factory: sessionmaker[Session],
) -> None:
    h = crashing(session_factory, "after_intent")
    bid = h.new_booking()
    crash_during_advance(h, bid)

    view = h.orchestrator.get_status(bid)
    trip = op(view, Op.CREATE_TRIP)
    assert trip.is_intent and trip.attempt_count == 0  # intent survived the crash
    assert h.provider.calls == []  # nothing was sent

    restarted = h.restart()
    report = restarted.reconciliation.run_once()  # provably unsent -> safe to dispatch
    assert report.intents_dispatched == 1
    assert restarted.orchestrator.get_status(bid).booking.booking.status is S.TRIP_CREATED
    assert restarted.orchestrator.advance(bid).booking.booking.status is S.CONFIRMED
    assert h.provider.executions_of(f"{bid}:CREATE_TRIP:1") == 1
    assert_invariants(restarted.orchestrator.get_status(bid))


def test_crash_after_checkout_intent_is_recovered(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())
    h = Harness.build(session_factory, provider=provider, crash=CrashAt("after_intent", nth=2))
    bid = h.new_booking()
    with pytest.raises(SimulatedCrash):  # 1st intent = trip (sent), 2nd intent = checkout (crash)
        h.orchestrator.advance(bid)

    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.CHECKOUT_INITIATED  # state change + intent committed together
    assert op(view, Op.INITIATE_CHECKOUT).is_intent
    assert provider.calls_of(Op.INITIATE_CHECKOUT) == []

    r = h.restart()
    r.reconciliation.run_once()
    assert r.orchestrator.get_status(bid).booking.booking.status is S.CONFIRMED
    assert provider.executions_of(f"{bid}:INITIATE_CHECKOUT:1") == 1
    assert_invariants(r.orchestrator.get_status(bid))


def test_crash_after_lookup_intent_is_recovered(session_factory: sessionmaker[Session]) -> None:
    h = Harness.build(
        session_factory, provider=ScriptedMockProvider(caps(), confirm_after_polls=1)
    )
    bid = h.new_booking()
    h.orchestrator.advance(bid)  # AWAITING, first poll PENDING
    h.clock.advance(seconds=31)
    crashed = h.restart(crash=CrashAt("after_intent"))
    with pytest.raises(SimulatedCrash):
        crashed.orchestrator.advance(bid)
    pending = [o for o in crashed.orchestrator.get_status(bid).operations if o.is_intent]
    assert len(pending) == 1 and pending[0].operation.type is Op.QUERY_STATUS
    crashed.restart().reconciliation.run_once()  # dispatches the persisted lookup intent
    assert crashed.orchestrator.get_status(bid).booking.booking.status is S.CONFIRMED


# ---- crash after claim: nothing was sent, but we cannot know that --------------------------------


def test_expired_dispatched_operation_is_treated_as_uncertain_and_never_resent(
    session_factory: sessionmaker[Session],
) -> None:
    h = crashing(session_factory, "after_claim")
    bid = h.new_booking()
    crash_during_advance(h, bid)
    view = h.orchestrator.get_status(bid)
    trip = op(view, Op.CREATE_TRIP)
    assert trip.is_in_flight and trip.attempt_count == 1 and trip.lease_expires_at
    assert h.provider.calls == []

    r = h.restart()
    assert r.reconciliation.run_once().orphans_expired == 0  # lease still valid: hands off
    assert r.orchestrator.get_status(bid).booking.booking.status is S.CREATED

    r.clock.advance(seconds=61)  # lease expired
    report = r.reconciliation.run_once()
    assert report.orphans_expired == 1
    view = r.orchestrator.get_status(bid)
    trip = op(view, Op.CREATE_TRIP)
    assert trip.operation.status is St.UNKNOWN and trip.side_effect_certainty is C.MAYBE_EXECUTED
    assert trip.response_summary.get("orphaned") is True
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED
    assert S.OUTCOME_UNKNOWN in [e.event.to_status for e in view.events]

    for _ in range(6):  # lookups find nothing; never a blind resend
        r.clock.advance(minutes=10)
        r.reconciliation.run_once()
    assert h.provider.calls_of(Op.CREATE_TRIP) == []
    final = r.orchestrator.get_status(bid)
    assert final.booking.booking.status is S.RECONCILIATION_REQUIRED and final.booking.manual_review_reason
    assert_invariants(final)


# ---- THE scenario: provider executed, Atlas crashed before persisting the response -----------------


@pytest.mark.parametrize("point", ["after_call", "before_commit_record"])
def test_crash_after_provider_success_before_response_is_persisted(
    session_factory: sessionmaker[Session], point: str
) -> None:
    h = crashing(session_factory, point)
    bid = h.new_booking()
    crash_during_advance(h, bid)
    assert h.provider.total_executions(Op.CREATE_TRIP) == 1  # the provider DID execute it

    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.CREATED  # nothing of the result was recorded...
    assert len(view.events) == 1  # ...atomically: no partial transition
    assert op(view, Op.CREATE_TRIP).is_in_flight

    r = h.restart()
    assert r.reconciliation.run_once().orphans_expired == 0  # too early to judge
    r.clock.advance(seconds=61)
    r.reconciliation.run_once()  # orphan -> uncertain -> reconcile via status lookup

    view = r.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.TRIP_CREATED  # the trip is adopted, not re-created
    assert op(view, Op.CREATE_TRIP).operation.status is St.SUCCEEDED
    done = r.orchestrator.advance(bid)
    assert done.booking.booking.status is S.CONFIRMED
    assert h.provider.total_executions(Op.CREATE_TRIP) == 1  # executed exactly once
    assert len(h.provider.calls_of(Op.CREATE_TRIP)) == 1  # and never re-sent
    assert_invariants(done)


def test_checkout_executed_then_crash_recovers_to_confirmed_without_resending(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps())
    h = Harness.build(session_factory, provider=provider, crash=CrashAt("after_call", nth=2))
    bid = h.new_booking()
    with pytest.raises(SimulatedCrash):  # 1st call = trip (recorded), 2nd = checkout (crash)
        h.orchestrator.advance(bid)
    assert provider.executions_of(f"{bid}:INITIATE_CHECKOUT:1") == 1  # it did execute
    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.CHECKOUT_INITIATED
    assert op(view, Op.INITIATE_CHECKOUT).is_in_flight

    r = h.restart()
    r.clock.advance(seconds=61)
    r.reconciliation.run_once()
    view = r.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.CONFIRMED
    assert len(provider.calls_of(Op.INITIATE_CHECKOUT)) == 1  # never re-sent
    assert provider.executions_of(f"{bid}:INITIATE_CHECKOUT:1") == 1
    assert_invariants(view)


def test_crash_while_a_lookup_is_in_flight_is_recovered(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps(), confirm_after_polls=1)
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)  # AWAITING; first poll said PENDING
    h.clock.advance(seconds=31)

    c = h.restart(crash=CrashAt("after_call"))
    with pytest.raises(SimulatedCrash):  # the 2nd poll is sent, then Atlas dies
        c.orchestrator.advance(bid)
    lookups = [o for o in c.orchestrator.get_status(bid).operations if o.operation.type is Op.QUERY_STATUS]
    assert any(o.is_in_flight for o in lookups)

    r = c.restart()
    r.clock.advance(seconds=61)
    r.reconciliation.run_once()  # orphaned lookup -> LOOKUP_FAILED: inconclusive, not a failure
    assert r.orchestrator.get_status(bid).booking.booking.status in (S.AWAITING_CONFIRMATION, S.CONFIRMED)
    r.clock.advance(minutes=5)
    r.reconciliation.run_once()
    final = r.orchestrator.get_status(bid)
    assert final.booking.booking.status is S.CONFIRMED
    assert any(o.operation.status is St.LOOKUP_FAILED for o in final.operations)
    assert_invariants(final)


def test_recovery_survives_a_full_engine_restart(
    db_url: str, session_factory: sessionmaker[Session]
) -> None:
    h = crashing(session_factory, "after_call")
    bid = h.new_booking()
    crash_during_advance(h, bid)

    new_engine = create_db_engine(db_url, pool_size=3)  # a brand-new process, new connections
    try:
        restarted = Harness.build(create_session_factory(new_engine), provider=h.provider, clock=h.clock)
        restarted.clock.advance(seconds=61)
        restarted.reconciliation.run_once()
        assert restarted.orchestrator.advance(bid).booking.booking.status is S.CONFIRMED
        assert h.provider.total_executions(Op.CREATE_TRIP) == 1
    finally:
        new_engine.dispose()


def test_recovery_run_is_idempotent(session_factory: sessionmaker[Session]) -> None:
    h = crashing(session_factory, "after_call")
    bid = h.new_booking()
    crash_during_advance(h, bid)
    r = h.restart()
    r.clock.advance(seconds=61)
    r.reconciliation.run_once()
    version = r.orchestrator.get_status(bid).booking.booking.version
    for _ in range(3):
        report = r.reconciliation.run_once()
        assert report.orphans_expired == 0 and report.intents_dispatched == 0
    assert r.orchestrator.get_status(bid).booking.booking.version == version
