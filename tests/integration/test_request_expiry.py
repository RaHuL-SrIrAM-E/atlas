"""Milestone 2 hardening, increment 1: an uncertain write is never resent unless it provably
cannot execute (provider-enforced request expiry), or the provider declared idempotency.

Includes the regression for review probe E8 (a provider call that outlives its lease).
"""

import threading
import time
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.dispatcher import DispatchOutcome, OperationDispatcher
from atlas.application.orchestrator import BookingOrchestrator
from atlas.application.provider import ProviderResponse, SideEffectCertainty as C
from atlas.application.reconciliation import ReconciliationService
from atlas.application.retry import ExponentialBackoff
from atlas.domain.models import ProviderOperationStatus as St, ProviderOperationType as Op
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from atlas.infrastructure.providers.mock import Lookup, ScriptedMockProvider, Write
from tests.harness import PAYLOAD, T0, CrashAt, FakeClock, Harness, SimulatedCrash, assert_invariants, caps
from tests.integration.helpers import run_concurrently

FINALITY = timedelta(seconds=10)  # expiry tolerance used by the "provider enforces expiry" cases


def trip(view):  # type: ignore[no-untyped-def]
    return next(o for o in view.operations if o.operation.type is Op.CREATE_TRIP)


def lookups(view):  # type: ignore[no-untyped-def]
    return [o for o in view.operations if o.operation.type is Op.QUERY_STATUS]


class LateCreateTrip:
    """The first CREATE_TRIP request is still in flight at the provider while the caller waits.

    While it is, `cycles` recovery passes run in ANOTHER process (the clock passes the lease),
    then the original request is finally processed by the provider. Deterministic: nothing
    sleeps and nothing is cancelled.
    """

    def __init__(self, other: Harness, *, cycles: int, lapse_seconds: int = 61) -> None:
        self.other, self.cycles, self.lapse, self.fired = other, cycles, lapse_seconds, False

    def __call__(self, request) -> None:  # type: ignore[no-untyped-def]
        if request.operation_type is not Op.CREATE_TRIP or self.fired:
            return
        self.fired = True
        self.other.clock.advance(seconds=self.lapse)
        for _ in range(self.cycles):
            self.other.reconciliation.run_once()
            self.other.clock.advance(seconds=10)


def late_scenario(factory, capabilities, cycles):  # type: ignore[no-untyped-def]
    provider = ScriptedMockProvider(capabilities)
    h = Harness.build(factory, provider=provider)
    provider.before_execute = LateCreateTrip(h.restart(), cycles=cycles)
    bid = h.new_booking()
    h.orchestrator.advance(bid)  # the original call returns only after the other process acted
    return h, provider, bid


# ====================================================================================================
# E8: the original duplicate-write probe, as a regression
# ====================================================================================================


def test_e8_authoritative_not_found_alone_never_licenses_a_resend(
    session_factory: sessionmaker[Session],
) -> None:
    """Non-idempotent provider, authoritative NOT_FOUND declared, NO expiry guarantee, and a call
    that outlives its lease. Before the fix the trip was created twice."""
    h, provider, bid = late_scenario(session_factory, caps(authoritative=True), cycles=4)

    assert len(provider.calls_of(Op.CREATE_TRIP)) == 1  # never resent
    assert provider.total_executions(Op.CREATE_TRIP) == 1
    view = h.orchestrator.get_status(bid)
    # The lookups said NOT_FOUND (authoritative) before the slow request landed; that is not
    # proof, so the booking stayed uncertain and ended in manual review. Fail closed.
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED
    assert view.booking.manual_review_reason
    assert trip(view).operation.status is St.UNKNOWN
    assert [o.operation.not_found_is_authoritative for o in lookups(view)][0] is True
    assert trip(view).response_summary["late_responses"]  # the late answer was kept, not applied
    assert_invariants(view)


def test_e8_without_manual_review_the_late_execution_is_adopted_not_duplicated(
    session_factory: sessionmaker[Session],
) -> None:
    """Fewer lookups than the budget: the slow request lands, a later lookup FINDS it and the
    booking resumes. Still exactly one execution."""
    h, provider, bid = late_scenario(session_factory, caps(authoritative=True), cycles=2)
    for _ in range(4):
        h.clock.advance(minutes=1)
        h.reconciliation.run_once()
    view = h.orchestrator.advance(bid)
    assert view.booking.booking.status is S.CONFIRMED
    assert provider.total_executions(Op.CREATE_TRIP) == 1 and len(provider.calls_of(Op.CREATE_TRIP)) == 1
    assert trip(view).operation.status is St.SUCCEEDED  # adopted from the lookup
    assert_invariants(view)


def test_e8_with_provider_enforced_expiry_the_late_request_is_refused_and_resend_is_safe(
    session_factory: sessionmaker[Session],
) -> None:
    """The provider declares request expiry. The in-flight original is refused when it finally
    arrives (it is past expires_at), so a resend after finality cannot duplicate it."""
    h, provider, bid = late_scenario(
        session_factory, caps(authoritative=True, finality=FINALITY), cycles=2
    )
    assert provider.expired_refusals == 1  # the original request was refused, not executed
    assert provider.total_executions(Op.CREATE_TRIP) == 1  # only the (safe) resend executed
    assert len(provider.calls_of(Op.CREATE_TRIP)) == 2
    ids = {c.provider_request_id for c in provider.calls_of(Op.CREATE_TRIP)}
    assert len(ids) == 1  # the same stable provider_request_id
    view = h.orchestrator.advance(bid)
    assert view.booking.booking.status is S.CONFIRMED
    assert trip(view).attempt_count == 2
    assert_invariants(view)


# ====================================================================================================
# finality: every condition, one by one
# ====================================================================================================


def uncertain_trip(factory, capabilities, **kw):  # type: ignore[no-untyped-def]
    provider = ScriptedMockProvider(capabilities)
    provider.script_writes(Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION)
    h = Harness.build(factory, provider=provider, **kw)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    return h, bid


def test_lookup_before_finality_is_not_usable_then_a_later_one_is(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid = uncertain_trip(
        session_factory, caps(authoritative=True, finality=timedelta(seconds=300))
    )
    h.clock.advance(seconds=40)  # past the client deadline (20s) but before finality (20+300s)
    h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    assert lookups(view)[0].operation.not_found_is_authoritative  # authoritative, yet...
    assert not trip(view).is_intent and trip(view).operation.status is St.TIMEOUT  # ...not usable
    assert len(h.provider.calls_of(Op.CREATE_TRIP)) == 1

    h.clock.advance(seconds=400)  # now beyond finality_at
    h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    assert trip(view).is_intent and trip(view).side_effect_certainty is C.NOT_EXECUTED
    h.reconciliation.run_once()
    assert h.orchestrator.get_status(bid).booking.booking.status is S.TRIP_CREATED


def test_finality_requires_the_provider_to_declare_authoritative_not_found(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid = uncertain_trip(session_factory, caps(finality=FINALITY))  # expiry, but NF not authoritative
    for _ in range(6):
        h.clock.advance(minutes=10)
        h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    assert len(h.provider.calls_of(Op.CREATE_TRIP)) == 1  # never resent
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED and view.booking.manual_review_reason


def test_finality_requires_a_provider_that_enforces_expiry(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid = uncertain_trip(session_factory, caps(authoritative=True))
    for _ in range(6):
        h.clock.advance(minutes=10)
        h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    assert trip(view).finality_at is None  # no guarantee was ever recorded
    assert len(h.provider.calls_of(Op.CREATE_TRIP)) == 1
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED and view.booking.manual_review_reason


@pytest.mark.parametrize("write", [Op.CREATE_TRIP, Op.INITIATE_CHECKOUT])
def test_finality_requires_consistent_lookups(
    session_factory: sessionmaker[Session], write: Op
) -> None:
    """The write EXECUTED, its response was lost, and the lookup lags behind the provider's own
    commit: it answers an authoritative NOT_FOUND. Request expiry says nothing new can execute,
    not that the earlier execution is visible, so this must neither resend nor fail."""
    provider = ScriptedMockProvider(
        caps(authoritative=True, finality=FINALITY, consistent=False)
    )
    provider.script_writes(write, Write.SUCCESS_LOST_RESPONSE)
    provider.script_lookups(*[Lookup.NOT_FOUND] * 6)
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    for _ in range(6):
        h.clock.advance(minutes=10)  # every lookup is well past finality_at
        h.reconciliation.run_once()

    view = h.orchestrator.get_status(bid)
    operation = next(o for o in view.operations if o.operation.type is write)
    assert operation.finality_at is not None  # the expiry guarantee itself was recorded
    assert all(o.operation.not_found_is_authoritative for o in lookups(view))
    assert not operation.is_intent and operation.side_effect_certainty is C.MAYBE_EXECUTED
    assert len(provider.calls_of(write)) == 1 and provider.total_executions(write) == 1
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED
    assert view.booking.manual_review_reason
    assert_invariants(view)


def test_consistent_lookups_alone_is_not_finality(session_factory: sessionmaker[Session]) -> None:
    h, bid = uncertain_trip(session_factory, caps(authoritative=True, consistent=True))
    for _ in range(6):
        h.clock.advance(minutes=10)
        h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    assert len(h.provider.calls_of(Op.CREATE_TRIP)) == 1
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED and view.booking.manual_review_reason


def test_checkout_is_failed_only_after_finality(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps(authoritative=True, finality=timedelta(seconds=300)))
    provider.script_writes(Op.INITIATE_CHECKOUT, Write.TIMEOUT_BEFORE_EXECUTION)
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    h.clock.advance(seconds=40)
    h.reconciliation.run_once()  # authoritative NOT_FOUND, but before finality
    assert h.orchestrator.get_status(bid).booking.booking.status is S.RECONCILIATION_REQUIRED
    h.clock.advance(seconds=400)
    h.reconciliation.run_once()
    assert h.orchestrator.get_status(bid).booking.booking.status is S.FAILED


def test_a_crash_after_claim_recovers_automatically_only_with_provable_finality(
    session_factory: sessionmaker[Session],
) -> None:
    # With provider-enforced expiry: the never-sent attempt is provably dead, so a resend is safe.
    provider = ScriptedMockProvider(caps(authoritative=True, finality=FINALITY))
    h = Harness.build(session_factory, provider=provider, crash=CrashAt("after_claim"))
    bid = h.new_booking()
    with pytest.raises(SimulatedCrash):
        h.orchestrator.advance(bid)
    r = h.restart()
    r.clock.advance(seconds=61)
    for _ in range(3):
        r.reconciliation.run_once()
        r.clock.advance(seconds=10)
    assert r.orchestrator.advance(bid).booking.booking.status is S.CONFIRMED
    assert len(provider.calls_of(Op.CREATE_TRIP)) == 1 and provider.total_executions(Op.CREATE_TRIP) == 1


def test_a_crash_after_claim_without_finality_stays_fail_closed(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps(authoritative=True))
    h = Harness.build(session_factory, provider=provider, crash=CrashAt("after_claim"))
    bid = h.new_booking()
    with pytest.raises(SimulatedCrash):
        h.orchestrator.advance(bid)
    r = h.restart()
    r.clock.advance(seconds=61)
    for _ in range(6):
        r.reconciliation.run_once()
        r.clock.advance(minutes=10)
    view = r.orchestrator.get_status(bid)
    assert provider.calls_of(Op.CREATE_TRIP) == []  # the write is never sent (only read-only lookups)
    assert view.booking.manual_review_reason  # parked, never guessed


def test_declared_idempotent_replay_is_still_allowed_without_finality(
    session_factory: sessionmaker[Session],
) -> None:
    from tests.harness import IDEMPOTENT_ALL

    provider = ScriptedMockProvider(caps(idempotent=IDEMPOTENT_ALL, authoritative=True))
    provider.script_writes(Op.CREATE_TRIP, Write.SUCCESS_LOST_RESPONSE)
    provider.script_lookups(*[Lookup.LOOKUP_FAILED] * 3)
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    for _ in range(6):
        h.clock.advance(minutes=1)
        h.reconciliation.run_once()
    assert h.orchestrator.advance(bid).booking.booking.status is S.CONFIRMED
    assert provider.total_executions(Op.CREATE_TRIP) == 1 and provider.replays == 1


# ====================================================================================================
# persisted attempt data and the cooperative deadline
# ====================================================================================================


def test_request_expiry_and_finality_are_recorded_per_attempt(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid = uncertain_trip(session_factory, caps(authoritative=True, finality=FINALITY))
    t = trip(h.orchestrator.get_status(bid))
    assert t.dispatched_at == T0
    assert t.request_expires_at == T0 + h.dispatcher.client_deadline == T0 + timedelta(seconds=20)
    assert t.finality_at == t.request_expires_at + FINALITY


def test_no_finality_is_recorded_without_the_capability_and_never_for_lookups(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid = uncertain_trip(session_factory, caps(authoritative=True))
    h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    assert trip(view).request_expires_at is not None and trip(view).finality_at is None
    assert all(o.finality_at is None for o in lookups(view))  # lookups are read-only

    h2 = Harness.build(session_factory, provider=ScriptedMockProvider(caps(finality=FINALITY)))
    b2 = h2.new_booking("other")
    h2.orchestrator.advance(b2)
    assert all(
        o.finality_at is None for o in h2.orchestrator.get_status(b2).operations
        if o.operation.type is Op.QUERY_STATUS
    )


def test_the_adapter_receives_the_cooperative_deadline_and_expiry(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps(finality=FINALITY))
    h = Harness.build(session_factory, provider=provider, client_deadline=timedelta(seconds=15))
    h.orchestrator.advance(h.new_booking())
    first = provider.calls[0]
    assert first.deadline == timedelta(seconds=15) and first.expires_at == T0 + timedelta(seconds=15)


def test_max_request_duration_sizes_the_default_client_deadline(
    session_factory: sessionmaker[Session],
) -> None:
    h = Harness.build(
        session_factory, provider=ScriptedMockProvider(caps(max_duration=timedelta(seconds=30)))
    )
    assert h.dispatcher.client_deadline == timedelta(seconds=30)  # advisory sizing, never proof


@pytest.mark.parametrize(
    ("lease", "deadline", "margin"),
    [(60, 56, 5), (30, None, 15), (10, None, 5)],  # lease < deadline + margin
)
def test_a_lease_shorter_than_the_deadline_is_a_configuration_error(
    session_factory: sessionmaker[Session], lease: int, deadline: int | None, margin: int
) -> None:
    with pytest.raises(ValueError, match="lease_duration"):
        Harness.build(
            session_factory,
            lease=timedelta(seconds=lease),
            client_deadline=timedelta(seconds=deadline) if deadline else None,
            lease_margin=timedelta(seconds=margin),
        )


def test_a_timed_out_call_is_maybe_executed_a_deadline_is_never_proof(
    session_factory: sessionmaker[Session],
) -> None:
    """An adapter that gives up at the deadline reports TIMEOUT/MAYBE_EXECUTED; Atlas keeps the
    write uncertain (OUTCOME_UNKNOWN) and never resends it."""
    provider = ScriptedMockProvider(caps())
    provider.script_writes(Op.CREATE_TRIP, Write.SUCCESS_LOST_RESPONSE)  # executed AFTER the caller gave up
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    view = h.orchestrator.advance(bid)
    assert view.booking.booking.status is S.OUTCOME_UNKNOWN
    assert trip(view).side_effect_certainty is C.MAYBE_EXECUTED
    assert provider.total_executions(Op.CREATE_TRIP) == 1 and len(provider.calls_of(Op.CREATE_TRIP)) == 1


# ====================================================================================================
# persistence: claim stores the attempt's expiry, every return-to-intent clears it, the DB checks it
# ====================================================================================================


def test_rearm_and_release_clear_the_previous_attempts_expiry(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid = uncertain_trip(session_factory, caps(authoritative=True, finality=FINALITY))
    h.clock.advance(seconds=60)
    h.reconciliation.run_once()  # proven not executed -> back to INTENT
    t = trip(h.orchestrator.get_status(bid))
    assert t.is_intent and t.request_expires_at is None and t.finality_at is None


def test_database_rejects_inconsistent_expiry_data(session_factory: sessionmaker[Session]) -> None:
    from sqlalchemy import text
    from sqlalchemy.exc import DBAPIError

    h, bid = uncertain_trip(session_factory, caps(authoritative=True, finality=FINALITY))
    bad = [
        "UPDATE provider_operations SET finality_at = request_expires_at - interval '1 second'",
        "UPDATE provider_operations SET request_expires_at = dispatched_at - interval '1 second'",
        "UPDATE provider_operations SET dispatched_at = NULL, lease_expires_at = NULL",
        "UPDATE provider_operations SET request_expires_at = NULL",  # finality without expiry
    ]
    for sql in bad:
        with pytest.raises(DBAPIError) as info, SqlAlchemyUnitOfWork(session_factory) as u:
            u.operations._session.execute(text(sql))  # type: ignore[attr-defined]
        assert getattr(info.value.orig, "sqlstate", None) == "23514", sql


# ====================================================================================================
# database-authoritative time
# ====================================================================================================


@pytest.mark.parametrize("start_year", [2019, 2031])
def test_behaviour_is_identical_whatever_the_applications_wall_clock_says(
    session_factory: sessionmaker[Session], start_year: int
) -> None:
    """The only time source is the database clock; its absolute value is irrelevant."""
    clock = FakeClock(datetime(start_year, 6, 1, tzinfo=timezone.utc))
    provider = ScriptedMockProvider(caps(authoritative=True, finality=FINALITY))
    provider.script_writes(Op.CREATE_TRIP, Write.SUCCESS_LOST_RESPONSE)
    h = Harness.build(session_factory, provider=provider, clock=clock)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    clock.advance(seconds=90)
    h.reconciliation.run_once()
    assert h.orchestrator.advance(bid).booking.booking.status is S.CONFIRMED
    assert provider.total_executions(Op.CREATE_TRIP) == 1


def test_the_skewed_host_scenario_of_probe_e4_no_longer_exists(
    session_factory: sessionmaker[Session],
) -> None:
    """E4: a fast host stamped the booking, a slow host then could not record (timestamp error)
    and run_once aborted. Every process now shares the database clock, so both just work."""
    clock = FakeClock(T0 + timedelta(seconds=300))  # "a fast host": any value, shared by all
    provider = ScriptedMockProvider(caps())
    fast = Harness.build(session_factory, provider=provider, clock=clock)
    slow = Harness.build(session_factory, provider=provider, clock=clock)
    bid = fast.new_booking()
    assert slow.orchestrator.advance(bid).booking.booking.status is S.CONFIRMED
    slow.reconciliation.run_once()  # and recovery runs cleanly


class TickingClock(FakeClock):
    """A database clock that moves on every read, like a real one."""

    def now(self, session=None):  # type: ignore[no-untyped-def]
        with self._lock:
            value = self._now
            self._now += timedelta(milliseconds=1)
            return value


def test_timestamps_are_read_after_the_row_lock_so_blocked_writers_never_go_backwards(
    session_factory: sessionmaker[Session],
) -> None:
    clock = TickingClock(T0)
    provider = ScriptedMockProvider(caps())
    harnesses = [Harness.build(session_factory, provider=provider, clock=clock) for _ in range(8)]
    bids = [harnesses[0].new_booking(f"k{i}") for i in range(6)]
    fns = [
        (lambda h=h, b=b: h.orchestrator.advance(b))  # type: ignore[misc]
        for h in harnesses for b in bids
    ]
    results = run_concurrently(fns)
    errors = [r for r in results if isinstance(r, BaseException)]
    assert errors == []  # in particular: no InvalidTimestampError
    for b in bids:
        assert harnesses[0].orchestrator.advance(b).booking.booking.status is S.CONFIRMED


# ---- the real PostgreSQL clock -------------------------------------------------------------------


def real_time_stack(factory, provider, *, lease, deadline, margin):  # type: ignore[no-untyped-def]
    uow = lambda: SqlAlchemyUnitOfWork(factory)  # noqa: E731  (PostgresTime)
    d = OperationDispatcher(
        uow, provider,
        write_policy=ExponentialBackoff(3, timedelta(seconds=1), timedelta(seconds=8)),
        lookup_policy=ExponentialBackoff(3, timedelta(seconds=1), timedelta(seconds=5)),
        lease_duration=lease, client_deadline=deadline, lease_margin=margin,
    )
    return d, BookingOrchestrator(uow, provider, d), ReconciliationService(uow, provider, d)


def test_postgres_time_is_timezone_aware_utc_and_monotonic(session_factory: sessionmaker[Session]) -> None:
    with SqlAlchemyUnitOfWork(session_factory) as u:
        a, b = u.now(), u.now()
    assert a.tzinfo is not None and a.utcoffset() == timedelta(0) and b >= a
    assert abs((a - datetime.now(timezone.utc)).total_seconds()) < 5  # sanity: it is real time


def test_real_database_clock_expires_a_slow_attempts_lease(session_factory: sessionmaker[Session]) -> None:
    """No fake clock: the lease is judged by PostgreSQL. A request outliving it is discarded as
    late, then recovered by lookup; the write still executes exactly once."""
    provider = ScriptedMockProvider(caps(authoritative=True))
    provider.before_execute = lambda request: time.sleep(1.4) if request.operation_type is Op.CREATE_TRIP else None
    d, orch, recon = real_time_stack(
        session_factory, provider,
        lease=timedelta(seconds=1), deadline=timedelta(milliseconds=300), margin=timedelta(milliseconds=300),
    )
    bid = orch.create_booking(idempotency_key="rt", payload=PAYLOAD).stored.booking.id
    view = orch.advance(bid)
    assert view.booking.booking.status is S.CREATED  # the late success was not applied
    assert trip(view).response_summary["late_responses"]

    recon.run_once()  # orphan -> uncertain -> lookup finds the executed trip -> adopted
    view = orch.advance(bid)
    assert view.booking.booking.status in (S.TRIP_CREATED, S.CHECKOUT_INITIATED, S.AWAITING_CONFIRMATION, S.CONFIRMED)
    assert provider.total_executions(Op.CREATE_TRIP) == 1 and len(provider.calls_of(Op.CREATE_TRIP)) == 1


# ====================================================================================================
# concurrent lease handling
# ====================================================================================================


def claimed_trip(h: Harness, bid):  # type: ignore[no-untyped-def]
    op_id = h.orchestrator._open_trip_intent(bid)
    with SqlAlchemyUnitOfWork(h.factory, h.clock) as u:
        now = u.now()
        return u.operations.claim(
            op_id, now=now, lease_expires_at=now + timedelta(seconds=60), request_expires_at=now + timedelta(seconds=20)
        )


SUCCESS = ProviderResponse(St.SUCCEEDED, C.EXECUTED, provider_reference="TRIP-X")


@pytest.mark.parametrize("round_", range(3))
def test_at_the_exact_lease_boundary_only_the_orphan_path_can_win(
    session_factory: sessionmaker[Session], round_: int
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid = h.new_booking(f"b{round_}")
    claimed = claimed_trip(h, bid)
    h.clock.advance(seconds=60)  # now == lease_expires_at: the lease is over
    fns = [lambda: h.dispatcher._record(claimed, SUCCESS, orphan=False) for _ in range(4)] + [
        lambda: h.dispatcher.expire_orphan(claimed.operation.id) for _ in range(4)
    ]
    results = run_concurrently(fns)  # type: ignore[arg-type]
    assert not [r for r in results if isinstance(r, BaseException)], results
    late = [r for r in results[:4] if r.outcome is DispatchOutcome.DISCARDED_LATE]  # type: ignore[union-attr]
    assert len(late) == 4  # a response is never accepted once the lease has ended
    assert results[4:].count(True) == 1  # exactly one recovery
    view = h.orchestrator.get_status(bid)
    assert trip(view).operation.status is St.UNKNOWN and view.booking.booking.status is S.OUTCOME_UNKNOWN
    assert_invariants(view)


@pytest.mark.parametrize("round_", range(3))
def test_just_before_the_boundary_only_one_response_is_recorded_and_recovery_is_refused(
    session_factory: sessionmaker[Session], round_: int
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid = h.new_booking(f"b{round_}")
    claimed = claimed_trip(h, bid)
    h.clock.advance(seconds=59)  # lease still valid
    fns = [lambda: h.dispatcher._record(claimed, SUCCESS, orphan=False) for _ in range(5)] + [
        lambda: h.dispatcher.expire_orphan(claimed.operation.id) for _ in range(5)
    ]
    results = run_concurrently(fns)  # type: ignore[arg-type]
    assert not [r for r in results if isinstance(r, BaseException)], results
    outcomes = [r.outcome for r in results[:5]]  # type: ignore[union-attr]
    assert outcomes.count(DispatchOutcome.RECORDED) == 1 and outcomes.count(DispatchOutcome.DISCARDED_LATE) == 4
    assert results[5:].count(True) == 0  # a live lease cannot be expired
    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.TRIP_CREATED and trip(view).operation.status is St.SUCCEEDED
    assert_invariants(view)


def test_many_real_clock_dispatchers_claim_an_intent_once(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())
    d, orch, _ = real_time_stack(
        session_factory, provider, lease=timedelta(seconds=60),
        deadline=timedelta(seconds=20), margin=timedelta(seconds=5),
    )
    bid = orch.create_booking(idempotency_key="c", payload=PAYLOAD).stored.booking.id
    op_id = orch._open_trip_intent(bid)
    results = run_concurrently([lambda: d.dispatch(op_id) for _ in range(10)])  # type: ignore[misc]
    outcomes = [r.outcome for r in results if not isinstance(r, BaseException)]
    assert outcomes.count(DispatchOutcome.RECORDED) == 1 and outcomes.count(DispatchOutcome.NOT_CLAIMED) == 9
    assert provider.total_executions(Op.CREATE_TRIP) == 1


# ====================================================================================================
# regression guards found by mutation testing
# ====================================================================================================


def test_a_recorded_finality_is_not_trusted_once_the_provider_stops_declaring_expiry(
    session_factory: sessionmaker[Session],
) -> None:
    """finality_at was recorded while the provider declared expiry. If the deployed adapter no
    longer declares it, that guarantee is gone: the stored instant must not license a resend."""
    h, bid = uncertain_trip(session_factory, caps(authoritative=True, finality=FINALITY))
    assert trip(h.orchestrator.get_status(bid)).finality_at is not None

    downgraded = ScriptedMockProvider(caps(authoritative=True))  # same bookings, weaker contract
    r = Harness.build(session_factory, provider=downgraded, clock=h.clock)
    for _ in range(6):
        r.clock.advance(minutes=10)
        r.reconciliation.run_once()
    view = r.orchestrator.get_status(bid)
    assert downgraded.calls_of(Op.CREATE_TRIP) == [] and not trip(view).is_intent
    assert view.booking.manual_review_reason


def test_a_lifecycle_timestamp_is_read_after_the_lock_not_before_waiting_for_it(
    session_factory: sessionmaker[Session],
) -> None:
    """Deterministic version of the lock-ordering race. While `_record` waits for the booking
    lock, another writer commits a change stamped LATER. A timestamp read before the wait would
    precede the booking's updated_at and the (strictly validated) transition would be rejected."""
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid = h.new_booking()
    claimed = claimed_trip(h, bid)
    outcome: dict[str, object] = {}

    def record() -> None:
        try:
            outcome["result"] = h.dispatcher._record(claimed, SUCCESS, orphan=False)
        except BaseException as exc:  # noqa: BLE001 - the test inspects it
            outcome["error"] = exc

    from sqlalchemy import text

    with SqlAlchemyUnitOfWork(session_factory, h.clock) as holder:
        holder.bookings.get_for_update(bid)  # take the booking lock first
        worker = threading.Thread(target=record)
        worker.start()
        time.sleep(0.6)  # the worker is now blocked waiting for the lock
        h.clock.advance(seconds=5)
        holder.bookings._session.execute(  # type: ignore[attr-defined]
            text("UPDATE booking_transactions SET updated_at = :t WHERE transaction_id = :i"),
            {"t": h.clock.now(), "i": bid},
        )  # another writer's later-stamped change, committed on exit
        h.clock.advance(seconds=5)
    worker.join(30)

    assert "error" not in outcome, outcome.get("error")
    assert outcome["result"].outcome is DispatchOutcome.RECORDED  # type: ignore[union-attr]
    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.TRIP_CREATED
    assert view.booking.booking.updated_at >= T0 + timedelta(seconds=10)


# ====================================================================================================
# release_from_manual_review uses database time too
# ====================================================================================================


def parked_trip(factory):  # type: ignore[no-untyped-def]
    """A trip that exhausted its (provably NOT_EXECUTED) retries and is parked for manual review."""
    provider = ScriptedMockProvider(caps())
    provider.script_writes(Op.CREATE_TRIP, *[Write.TRANSIENT] * 2)  # = max_write_attempts
    h = Harness.build(factory, provider=provider, max_write_attempts=2)
    bid = h.new_booking()
    for _ in range(3):
        h.orchestrator.advance(bid)
        h.clock.advance(seconds=30)
    assert h.orchestrator.get_status(bid).booking.manual_review_reason
    return h, bid


class WildlyWrongClock:
    """A process-local clock that is years off. Nothing may ever persist its value."""

    def now(self) -> datetime:
        return datetime(1999, 1, 1, tzinfo=timezone.utc)


def test_a_wrong_process_local_clock_cannot_influence_the_persisted_release_timestamps(
    session_factory: sessionmaker[Session],
) -> None:
    from atlas.application.manual_review import release_from_manual_review

    h, bid = parked_trip(session_factory)
    db_now = h.clock.now()
    released = release_from_manual_review(
        lambda: SqlAlchemyUnitOfWork(session_factory, h.clock), WildlyWrongClock(), bid
    )
    assert released == 1
    t = trip(h.orchestrator.get_status(bid))
    assert t.next_attempt_at == db_now  # the database clock, not 1999
    release_note = t.response_summary["released_from_manual_review"][0]
    assert datetime.fromisoformat(release_note["at"]) == db_now
    assert t.updated_at == db_now
    assert "1999" not in str(release_note) and t.next_attempt_at.year != 1999
    assert h.orchestrator.advance(bid).booking.booking.status is S.CONFIRMED  # and it resumes


def test_release_ignores_the_clock_argument_entirely(session_factory: sessionmaker[Session]) -> None:
    from atlas.application.manual_review import release_from_manual_review

    h, bid = parked_trip(session_factory)
    db_now = h.clock.now()
    release_from_manual_review(lambda: SqlAlchemyUnitOfWork(session_factory, h.clock), None, bid)
    assert trip(h.orchestrator.get_status(bid)).next_attempt_at == db_now


def test_release_reads_its_timestamp_after_the_booking_row_lock(
    session_factory: sessionmaker[Session],
) -> None:
    from atlas.application.manual_review import release_from_manual_review

    h, bid = parked_trip(session_factory)
    uow = lambda: SqlAlchemyUnitOfWork(session_factory, h.clock)  # noqa: E731
    outcome: dict[str, object] = {}

    def release() -> None:
        try:
            outcome["released"] = release_from_manual_review(uow, None, bid)
        except BaseException as exc:  # noqa: BLE001 - the test inspects it
            outcome["error"] = exc

    with uow() as holder:
        holder.bookings.get_for_update(bid)  # hold the booking lock
        worker = threading.Thread(target=release)
        worker.start()
        time.sleep(0.6)  # the release is now blocked waiting for the lock
        h.clock.advance(seconds=100)  # database time moves on while it waits
        later = h.clock.now()
    worker.join(30)

    assert "error" not in outcome, outcome.get("error")
    t = trip(h.orchestrator.get_status(bid))
    assert t.next_attempt_at == later  # stamped AFTER the wait, not before it
