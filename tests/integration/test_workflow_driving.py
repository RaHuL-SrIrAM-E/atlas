"""Hardening I4: run_once() discovers and drives CREATED / TRIP_CREATED bookings.

A fresh process finishes an interrupted workflow with no advance() call; parked, leased,
backing-off and unresolved bookings are left alone; concurrent passes never send a write twice.
"""

from datetime import timedelta
from threading import Barrier
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.errors import InfrastructureUnavailableError
from atlas.application.intents import open_next_intent
from atlas.application.reconciliation import (
    DEFAULT_MIN_IDLE as IDLE,
    ItemKind,
    ItemOutcome,
    ReconciliationService,
)
from atlas.domain.models import AnnotationKind as K, ProviderOperationStatus as St, ProviderOperationType as Op
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from atlas.infrastructure.providers.mock import ScriptedMockProvider, Write
from tests.harness import CrashAt, Harness, SimulatedCrash, assert_invariants, caps
from tests.integration.helpers import run_concurrently


class Boom(Exception):
    pass


def build(f: sessionmaker[Session], **kw: Any) -> Harness:
    kw.setdefault("provider", ScriptedMockProvider(caps()))
    return Harness.build(f, **kw)


def uow(h: Harness) -> SqlAlchemyUnitOfWork:
    return SqlAlchemyUnitOfWork(h.factory, h.clock)


def idle(h: Harness) -> None:
    """Let exactly `min_idle` pass on the database clock."""
    h.clock.advance(seconds=IDLE.total_seconds())


def created(h: Harness, n: int) -> list[UUID]:
    """n bookings with strictly increasing age."""
    out = []
    for i in range(n):
        out.append(h.new_booking(f"k{i}"))
        h.clock.advance(seconds=1)
    idle(h)
    return out


def ready(h: Harness, limit: int = 100) -> list[UUID]:
    with uow(h) as u:
        return u.bookings.list_workflow_ready(u.now(), limit, min_idle=IDLE)


def status(h: Harness, bid: UUID) -> S:
    return h.orchestrator.get_status(bid).booking.booking.status


def workflow_items(report) -> list[UUID]:  # type: ignore[no-untyped-def]
    return [i.booking_id for i in report.items if i.kind is ItemKind.WORKFLOW]


def settle(h: Harness, passes: int = 10) -> None:
    for _ in range(passes):
        h.reconciliation.run_once()
        h.clock.advance(seconds=61)


def executed_once(h: Harness, bid: UUID) -> None:
    for write in ("CREATE_TRIP", "INITIATE_CHECKOUT"):
        assert h.provider.executions_of(f"{bid}:{write}:1") == 1, write


# ---- driving, one write step per pass --------------------------------------------------------


def test_run_once_alone_takes_a_new_booking_to_confirmed(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    bid = h.new_booking()  # crash boundary: after booking creation
    r = h.restart()
    idle(r)

    first = r.reconciliation.run_once()
    assert status(r, bid) is S.TRIP_CREATED and first.workflows_advanced == 1
    assert workflow_items(first) == [bid]

    idle(r)
    second = r.restart().reconciliation.run_once()  # checkout; its confirmation poll is next pass
    assert status(r, bid) is S.AWAITING_CONFIRMATION and second.workflows_advanced == 1

    third = r.restart().reconciliation.run_once()
    assert status(r, bid) is S.CONFIRMED and third.workflows_advanced == 0

    assert r.restart().reconciliation.run_once().items == []
    executed_once(r, bid)
    assert_invariants(r.orchestrator.get_status(bid))


# ---- crash / restart at each boundary -------------------------------------------------------


def test_resume_after_the_trip_was_created(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    bid = h.new_booking()
    h.orchestrator.advance(bid, max_steps=1)  # the process dies here
    assert status(h, bid) is S.TRIP_CREATED

    r = h.restart()
    settle(r)
    assert status(r, bid) is S.CONFIRMED
    executed_once(r, bid)
    assert_invariants(r.orchestrator.get_status(bid))


def test_resume_after_reconciliation_adopted_the_trip(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())
    provider.script_writes(Op.CREATE_TRIP, Write.SUCCESS_LOST_RESPONSE)
    h = build(session_factory, provider=provider)
    bid = h.new_booking()
    idle(h)
    h.reconciliation.run_once()
    assert status(h, bid) is S.OUTCOME_UNKNOWN
    h.restart().reconciliation.run_once()  # lookup adopts the trip, then the process dies
    assert status(h, bid) is S.TRIP_CREATED

    r = h.restart()
    settle(r)
    assert status(r, bid) is S.CONFIRMED
    executed_once(r, bid)
    assert_invariants(r.orchestrator.get_status(bid))


@pytest.mark.parametrize("step", [1, 2], ids=["trip", "checkout"])
def test_resume_after_a_crash_between_intent_and_send(session_factory: sessionmaker[Session], step: int) -> None:
    h = build(session_factory, crash=CrashAt("after_intent", nth=step))
    bid = h.new_booking()
    with pytest.raises(SimulatedCrash):
        settle(h)
    assert status(h, bid) is (S.CREATED if step == 1 else S.CHECKOUT_INITIATED)
    assert len(h.provider.calls_of(Op.INITIATE_CHECKOUT)) == 0

    r = h.restart()
    settle(r)
    assert status(r, bid) is S.CONFIRMED
    executed_once(r, bid)
    assert_invariants(r.orchestrator.get_status(bid))


@pytest.mark.parametrize("point", ["after_call", "before_commit_record"])
@pytest.mark.parametrize("step", [1, 2], ids=["trip", "checkout"])
def test_resume_after_a_crash_that_lost_an_executed_result(
    session_factory: sessionmaker[Session], step: int, point: str
) -> None:
    h = build(session_factory, crash=CrashAt(point, nth=step))
    bid = h.new_booking()
    with pytest.raises(SimulatedCrash):
        settle(h)

    r = h.restart()
    settle(r)
    assert status(r, bid) is S.CONFIRMED  # orphan -> lookup -> adopted; never re-sent
    executed_once(r, bid)
    assert_invariants(r.orchestrator.get_status(bid))


@pytest.mark.parametrize("step", [1, 2], ids=["trip", "checkout"])
def test_a_crash_after_claim_is_never_resent(session_factory: sessionmaker[Session], step: int) -> None:
    h = build(session_factory, crash=CrashAt("after_claim", nth=step))
    bid = h.new_booking()
    with pytest.raises(SimulatedCrash):
        settle(h)
    write = Op.CREATE_TRIP if step == 1 else Op.INITIATE_CHECKOUT

    r = h.restart()
    settle(r)
    view = r.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED and view.booking.manual_review_reason
    assert r.provider.calls_of(write) == []
    assert bid not in ready(r)
    assert_invariants(view)


def test_resume_after_the_checkout_result_was_committed(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    bid = h.new_booking()
    h.orchestrator.advance(bid, max_steps=2)
    assert status(h, bid) is S.AWAITING_CONFIRMATION
    r = h.restart()
    settle(r)
    assert status(r, bid) is S.CONFIRMED
    executed_once(r, bid)


# ---- exclusions ------------------------------------------------------------------------------


def assert_left_alone(h: Harness, bid: UUID) -> None:
    before = h.orchestrator.get_status(bid)
    assert ready(h) == []
    assert open_next_intent(lambda: uow(h), bid, min_idle=IDLE) is None  # the locked re-check agrees
    after = h.orchestrator.get_status(bid)
    assert (after.booking, after.operations) == (before.booking, before.operations)


@pytest.mark.parametrize("trip_created", [False, True])
@pytest.mark.parametrize("why", ["parked", "backing_off", "leased"])
def test_ineligible_bookings_are_left_alone(
    session_factory: sessionmaker[Session], why: str, trip_created: bool
) -> None:
    h = build(session_factory)
    bid = h.new_booking()
    if trip_created:
        h.orchestrator.advance(bid, max_steps=1)
    idle(h)
    later = h.clock.now() + timedelta(minutes=5)
    with uow(h) as u:
        if why == "parked":
            u.bookings.set_schedule(bid, next_action_at=None, manual_review_reason="operator")
        elif why == "backing_off":
            u.bookings.set_recovery_backoff(bid, retry_at=later, park_reason=None)
        else:
            u.bookings.set_schedule(bid, next_action_at=later)
    assert_left_alone(h, bid)


@pytest.mark.parametrize("state", ["intent", "in_flight", "uncertain", "terminal", "missing"])
def test_bookings_with_existing_work_or_a_final_state_are_not_discovered(
    session_factory: sessionmaker[Session], state: str
) -> None:
    provider = ScriptedMockProvider(caps())
    h = build(session_factory, provider=provider, crash=CrashAt("after_claim"))
    bid = h.new_booking()
    if state == "intent":
        h.orchestrator._open_trip_intent(bid)
    elif state == "in_flight":
        with pytest.raises(SimulatedCrash):
            h.orchestrator.advance(bid)
    elif state == "uncertain":
        provider.script_writes(Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION)
        h.restart().orchestrator.advance(bid)
    elif state == "terminal":
        provider.script_writes(Op.CREATE_TRIP, Write.REJECT)
        h.restart().orchestrator.advance(bid)
    else:
        assert open_next_intent(lambda: uow(h), UUID(int=1), min_idle=IDLE) is None
        return
    idle(h)
    assert_left_alone(h, bid)


def test_a_booking_parked_after_discovery_is_skipped(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    bid = h.new_booking()
    idle(h)
    real = h.reconciliation._drive

    def park_then_drive(report: Any, booking_id: UUID) -> Any:
        with uow(h) as u:
            u.bookings.set_schedule(booking_id, next_action_at=None, manual_review_reason="operator")
        return real(report, booking_id)

    h.reconciliation._drive = park_then_drive  # type: ignore[method-assign]
    report = h.reconciliation.run_once()
    assert (report.skipped, report.workflows_advanced) == (1, 0)
    assert h.provider.calls == [] and h.orchestrator.get_status(bid).operations == []


# ---- bounded batches -------------------------------------------------------------------------


def test_the_batch_is_bounded_and_oldest_first(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    bids = created(h, 7)
    assert workflow_items(h.reconciliation.run_once(limit=3)) == bids[:3]
    assert [status(h, b) for b in bids] == [S.TRIP_CREATED] * 3 + [S.CREATED] * 4
    for _ in range(12):
        report = h.reconciliation.run_once(limit=3)
        assert len(workflow_items(report)) <= 3
        idle(h)
    assert all(status(h, b) is S.CONFIRMED for b in bids)
    for bid in bids:
        executed_once(h, bid)


# ---- per-item isolation (I3) -----------------------------------------------------------------


def poison_drive(h: Harness, bad: UUID, make: Any = Boom) -> None:
    real = h.reconciliation._drive

    def drive(report: Any, booking_id: UUID) -> Any:
        if booking_id == bad:
            raise make()
        return real(report, booking_id)

    h.reconciliation._drive = drive  # type: ignore[method-assign]


def test_a_poisoned_workflow_item_backs_off_without_starving_the_batch(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory)
    first, second = created(h, 2)
    poison_drive(h, first)
    bad = h.reconciliation.run_once(limit=1).items[0]
    assert (bad.kind, bad.outcome, bad.failure_recorded) == (ItemKind.WORKFLOW, ItemOutcome.FAILED, True)
    with uow(h) as u:
        (note,) = u.annotations.list_for_transaction(first)
    assert note.kind is K.RECOVERY_ITEM_FAILED and note.operation_id is None
    h.reconciliation.run_once(limit=1)
    assert status(h, second) is S.TRIP_CREATED and status(h, first) is S.CREATED


def test_an_infrastructure_failure_while_driving_charges_nobody(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    first, second = created(h, 2)
    poison_drive(h, first, lambda: InfrastructureUnavailableError("down"))
    report = h.reconciliation.run_once()
    assert (report.infrastructure_failures, report.processed) == (1, 1)
    assert h.orchestrator.get_status(first).booking.recovery_failures == 0
    assert first in ready(h)


def test_a_failure_after_the_intent_commits_is_resumed_by_the_intent_phase(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory)
    bid = h.new_booking()
    idle(h)

    def fail(_: Any) -> Any:
        raise Boom()

    h.dispatcher.dispatch = fail  # type: ignore[method-assign]
    assert h.reconciliation.run_once().failed == 1
    h.clock.advance(seconds=31)
    r = h.restart()
    assert r.reconciliation.run_once().intents_dispatched == 1
    assert status(r, bid) is S.TRIP_CREATED and len(r.provider.calls_of(Op.CREATE_TRIP)) == 1


# ---- concurrency ------------------------------------------------------------------------------


@pytest.mark.parametrize("trip_created", [False, True])
def test_workers_holding_the_same_booking_send_its_write_once(
    session_factory: sessionmaker[Session], trip_created: bool
) -> None:
    base = build(session_factory)
    bid = base.new_booking()
    if trip_created:
        base.orchestrator.advance(bid, max_steps=1)
    idle(base)
    hs = [build(session_factory, provider=base.provider, clock=base.clock) for _ in range(8)]
    gate = Barrier(8)
    for h in hs:
        def drive(report: Any, booking_id: UUID, real: Any = h.reconciliation._drive) -> Any:
            gate.wait(timeout=30)  # all eight have discovered it before any of them acts
            return real(report, booking_id)

        h.reconciliation._drive = drive  # type: ignore[method-assign]
    reports = run_concurrently([h.reconciliation.run_once for h in hs])
    assert not [r for r in reports if isinstance(r, BaseException)], reports
    assert sum(r.workflows_advanced for r in reports) == 1  # type: ignore[union-attr]
    assert sum(r.skipped for r in reports) == 7 and sum(r.failed for r in reports) == 0  # type: ignore[union-attr]
    write = Op.INITIATE_CHECKOUT if trip_created else Op.CREATE_TRIP
    assert len(base.provider.calls_of(write)) == 1
    assert_invariants(base.orchestrator.get_status(bid))


@pytest.mark.parametrize("limit", [2, 50])
def test_concurrent_passes_over_many_bookings_never_duplicate_a_write(
    session_factory: sessionmaker[Session], limit: int
) -> None:
    base = build(session_factory)
    bids = created(base, 10)
    hs = [build(session_factory, provider=base.provider, clock=base.clock) for _ in range(6)]
    for _ in range(15):
        reports = run_concurrently([lambda h=h: h.reconciliation.run_once(limit=limit) for h in hs])  # type: ignore[misc]
        assert not [r for r in reports if isinstance(r, BaseException)], reports
        assert sum(r.failed for r in reports) == 0, reports  # type: ignore[union-attr]
        assert all(len(workflow_items(r)) <= limit for r in reports)
        idle(base)
    for bid in bids:
        assert status(base, bid) is S.CONFIRMED
        executed_once(base, bid)
        assert_invariants(base.orchestrator.get_status(bid))
    assert len(base.provider.calls_of(Op.CREATE_TRIP)) == 10
    assert len(base.provider.calls_of(Op.INITIATE_CHECKOUT)) == 10


def test_advance_and_run_once_racing_on_new_bookings(session_factory: sessionmaker[Session]) -> None:
    base = build(session_factory)
    bids = created(base, 4)
    hs = [build(session_factory, provider=base.provider, clock=base.clock) for _ in range(8)]
    fns = [lambda h=h, b=b: h.orchestrator.advance(b) for h, b in zip(hs[:4], bids)]
    fns += [h.reconciliation.run_once for h in hs[4:]]
    results = run_concurrently(fns)  # type: ignore[arg-type]
    assert not [r for r in results if isinstance(r, BaseException)], results
    settle(base)
    for bid in bids:
        assert status(base, bid) is S.CONFIRMED
        executed_once(base, bid)
        ops = base.orchestrator.get_status(bid).operations
        assert all(o.operation.status is St.SUCCEEDED for o in ops)
    assert len(base.provider.calls_of(Op.CREATE_TRIP)) == 4
    assert len(base.provider.calls_of(Op.INITIATE_CHECKOUT)) == 4


# ---- min_idle: leave a booking that somebody else is working on --------------------------------


@pytest.mark.parametrize("trip_created", [False, True])
def test_a_booking_is_driven_only_once_it_has_been_idle_for_min_idle(
    session_factory: sessionmaker[Session], trip_created: bool
) -> None:
    h = build(session_factory)
    bid = h.new_booking()
    if trip_created:  # another caller advanced it immediately before this pass
        h.orchestrator.advance(bid, max_steps=1)
    sent = len(h.provider.calls)

    for seconds in (0, IDLE.total_seconds() - 0.000001):
        h.clock.advance(seconds=seconds)
        assert workflow_items(h.reconciliation.run_once()) == [] and ready(h) == []
    assert len(h.provider.calls) == sent

    h.clock.advance(seconds=0.000001)  # exactly min_idle: updated_at <= now - min_idle
    assert workflow_items(h.reconciliation.run_once()) == [bid]
    assert len(h.provider.calls) == sent + 1


def test_a_booking_advanced_between_discovery_and_the_lock_is_left_to_its_caller(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory)
    bid = h.new_booking()
    idle(h)
    real = h.reconciliation._drive

    def advance_then_drive(report: Any, booking_id: UUID) -> Any:
        h.restart().orchestrator.advance(booking_id, max_steps=1)  # now TRIP_CREATED, just touched
        return real(report, booking_id)

    h.reconciliation._drive = advance_then_drive  # type: ignore[method-assign]
    report = h.reconciliation.run_once()
    assert (report.skipped, report.workflows_advanced) == (1, 0)
    assert status(h, bid) is S.TRIP_CREATED and h.provider.calls_of(Op.INITIATE_CHECKOUT) == []


@pytest.mark.parametrize("write", [Op.CREATE_TRIP, Op.INITIATE_CHECKOUT])
def test_run_once_during_another_callers_provider_call_does_nothing_to_that_booking(
    session_factory: sessionmaker[Session], write: Op
) -> None:
    provider = ScriptedMockProvider(caps())
    h = build(session_factory, provider=provider)
    bid = h.new_booking()
    reports = []

    def run_during_call(request: Any) -> None:
        if request.operation_type is write:
            reports.append(h.restart(min_idle=timedelta(0)).reconciliation.run_once())

    provider.before_execute = run_during_call
    assert h.orchestrator.advance(bid).booking.booking.status is S.CONFIRMED
    assert len(reports) == 1 and reports[0].items == []  # excluded even without min_idle
    executed_once(h, bid)


def test_min_idle_is_configurable_and_must_not_be_negative(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory, min_idle=timedelta(hours=1))
    bid = h.new_booking()
    h.clock.advance(minutes=59)
    assert h.reconciliation.run_once().items == []
    h.clock.advance(minutes=1)
    assert workflow_items(h.reconciliation.run_once()) == [bid]

    eager = build(session_factory, min_idle=timedelta(0))
    other = eager.new_booking("eager")
    assert workflow_items(eager.reconciliation.run_once()) == [other]

    with pytest.raises(ValueError):
        build(session_factory, min_idle=timedelta(seconds=-1))


def test_idleness_is_judged_by_the_postgresql_clock(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())

    def real_uow() -> SqlAlchemyUnitOfWork:
        return SqlAlchemyUnitOfWork(session_factory)  # no fake time source

    base = build(session_factory, provider=provider)
    dispatcher = base.dispatcher
    dispatcher._uow = real_uow
    provider.now_fn = None
    with real_uow() as u:
        bid = u.create_booking_idempotent(
            provider=provider.name, idempotency_key="real", payload={"a": 1}, now=u.now()
        ).stored.booking.id

    def service(min_idle: timedelta) -> ReconciliationService:
        return ReconciliationService(real_uow, provider, dispatcher, min_idle=min_idle)

    assert service(timedelta(hours=1)).run_once().items == []
    assert service(timedelta(0)).run_once().workflows_advanced == 1
    assert status(base, bid) is S.TRIP_CREATED
