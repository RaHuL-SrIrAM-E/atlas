"""A booking in manual review sends nothing: enforced by the claim, under the booking row lock."""

import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.dispatcher import DispatchOutcome
from atlas.application.manual_review import release_from_manual_review
from atlas.application.reconciliation import DEFAULT_MIN_IDLE
from atlas.domain.models import ProviderOperationType as Op
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.db.repositories import OperationRepository
from atlas.infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from atlas.infrastructure.providers.mock import ScriptedMockProvider
from tests.harness import CrashAt, Harness, SimulatedCrash, assert_invariants, caps
from tests.integration.helpers import run_concurrently

KINDS = [Op.CREATE_TRIP, Op.INITIATE_CHECKOUT, Op.QUERY_STATUS]


def uow(h: Harness) -> SqlAlchemyUnitOfWork:
    return SqlAlchemyUnitOfWork(h.factory, h.clock)


def park(h: Harness, bid: UUID) -> None:
    """A manual park: only the booking is flagged, not its operations."""
    with uow(h) as u:
        u.bookings.get_for_update(bid)
        u.bookings.set_schedule(bid, next_action_at=None, manual_review_reason="operator")


def release(h: Harness, bid: UUID) -> None:
    release_from_manual_review(lambda: uow(h), None, bid)


def queued(factory: sessionmaker[Session], kind: Op) -> tuple[Harness, UUID, UUID]:
    """A booking with one persisted, never sent intent of `kind`."""
    nth = KINDS.index(kind) + 1
    h = Harness.build(factory, provider=ScriptedMockProvider(caps()), crash=CrashAt("after_intent", nth=nth))
    bid = h.new_booking()
    with pytest.raises(SimulatedCrash):
        h.orchestrator.advance(bid)
    r = h.restart()
    (op,) = [o for o in r.orchestrator.get_status(bid).operations if o.is_intent]
    assert op.operation.type is kind
    return r, bid, op.operation.id


def assert_untouched(h: Harness, bid: UUID, op_id: UUID) -> None:
    view = h.orchestrator.get_status(bid)
    op = next(o for o in view.operations if o.operation.id == op_id)
    assert op.is_intent and op.attempt_count == 0 and op.lease_expires_at is None
    assert op.manual_review_reason is None  # the operation's own flag played no part
    assert_invariants(view)


@pytest.mark.parametrize("kind", KINDS)
def test_a_queued_operation_of_a_parked_booking_cannot_be_sent_by_any_route(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    h, bid, op_id = queued(session_factory, kind)
    park(h, bid)
    sent = len(h.provider.calls)

    assert h.dispatcher.dispatch(op_id).outcome is DispatchOutcome.NOT_CLAIMED
    with uow(h) as u:  # the repository primitive itself refuses
        now = u.now()
        assert u.operations.claim(op_id, now=now, lease_expires_at=now + h.dispatcher.lease_duration) is None
        assert u.operations.list_dispatchable(now, 10) == []
    h.orchestrator.advance(bid)
    for _ in range(3):
        h.clock.advance(hours=1)
        report = h.restart().reconciliation.run_once()
        assert report.items == [] and report.intents_dispatched == 0

    assert len(h.provider.calls) == sent
    assert_untouched(h, bid, op_id)


@pytest.mark.parametrize("kind", KINDS)
def test_release_lets_the_queued_operation_be_sent_once(session_factory: sessionmaker[Session], kind: Op) -> None:
    h, bid, op_id = queued(session_factory, kind)
    park(h, bid)
    assert h.dispatcher.dispatch(op_id).outcome is DispatchOutcome.NOT_CLAIMED
    sent = len(h.provider.calls_of(kind))

    release(h, bid)
    assert h.reconciliation.run_once().intents_dispatched == 1
    assert len(h.provider.calls_of(kind)) == sent + 1
    assert h.orchestrator.advance(bid).booking.booking.status is S.CONFIRMED
    assert_invariants(h.orchestrator.get_status(bid))


@pytest.mark.parametrize("route", ["advance", "workflow"])
@pytest.mark.parametrize("step", [1, 2], ids=["trip", "checkout"])
def test_a_park_between_queuing_and_claiming_stops_the_send(
    session_factory: sessionmaker[Session], route: str, step: int
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid = h.new_booking()
    if step == 2:
        h.orchestrator.advance(bid, max_steps=1)
    h.clock.advance(seconds=DEFAULT_MIN_IDLE.total_seconds())
    sent = len(h.provider.calls)

    def park_at_intent(name: str) -> None:
        if name == "after_intent":
            park(h, bid)

    h.orchestrator._checkpoint = h.reconciliation._checkpoint = park_at_intent
    if route == "advance":
        h.orchestrator.advance(bid)
    else:
        report = h.reconciliation.run_once()
        assert (report.workflows_advanced, report.skipped) == (0, 1)
    assert len(h.provider.calls) == sent
    (op,) = [o for o in h.orchestrator.get_status(bid).operations if o.is_intent]
    assert_untouched(h, bid, op.operation.id)


def test_a_park_after_the_intent_was_listed_stops_the_send(session_factory: sessionmaker[Session]) -> None:
    h, bid, op_id = queued(session_factory, Op.CREATE_TRIP)
    real = h.dispatcher.dispatch

    def park_then_dispatch(operation_id: Any) -> Any:
        park(h, bid)
        return real(operation_id)

    h.dispatcher.dispatch = park_then_dispatch  # type: ignore[method-assign]
    report = h.reconciliation.run_once()
    assert (report.skipped, report.intents_dispatched) == (1, 0) and h.provider.calls == []
    assert_untouched(h, bid, op_id)


def test_parked_intents_do_not_fill_the_batch(session_factory: sessionmaker[Session]) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    first, second = h.new_booking("a"), h.new_booking("b")
    h.orchestrator._open_trip_intent(first)
    h.clock.advance(seconds=1)
    h.orchestrator._open_trip_intent(second)
    park(h, first)  # the older intent
    assert h.reconciliation.run_once(limit=1).intents_dispatched == 1
    assert [c.booking_id for c in h.provider.calls] == [second]


# ---- the park and the claim are serialised by the booking row lock -----------------------------


def wait_for_blocked_backend(factory: sessionmaker[Session]) -> None:
    sql = text("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'")
    for _ in range(500):
        with factory() as s:
            if s.execute(sql).scalar_one():
                return
        time.sleep(0.01)
    raise AssertionError("nothing is waiting for the booking lock")


def test_a_claim_waits_for_an_uncommitted_park_and_then_refuses(session_factory: sessionmaker[Session]) -> None:
    h, bid, op_id = queued(session_factory, Op.CREATE_TRIP)
    with ThreadPoolExecutor(1) as pool:
        with uow(h) as u:
            u.bookings.get_for_update(bid)
            u.bookings.set_schedule(bid, next_action_at=None, manual_review_reason="operator")
            future = pool.submit(h.dispatcher.dispatch, op_id)
            wait_for_blocked_backend(session_factory)
            assert not future.done()
        assert future.result(timeout=30).outcome is DispatchOutcome.NOT_CLAIMED
    assert h.provider.calls == []
    assert_untouched(h, bid, op_id)


def test_a_park_waits_for_an_uncommitted_claim(session_factory: sessionmaker[Session]) -> None:
    h, bid, op_id = queued(session_factory, Op.CREATE_TRIP)
    with ThreadPoolExecutor(1) as pool:
        with uow(h) as u:
            now = u.now()
            assert u.operations.claim(op_id, now=now, lease_expires_at=now + h.dispatcher.lease_duration)
            future = pool.submit(park, h, bid)
            wait_for_blocked_backend(session_factory)
            assert not future.done()
        future.result(timeout=30)
    view = h.orchestrator.get_status(bid)  # claim first, then park: both visible, in that order
    assert view.booking.manual_review_reason == "operator" and view.operations[0].is_in_flight


def test_racing_park_and_claim_always_agree(session_factory: sessionmaker[Session]) -> None:
    """Whatever the parker sees under its lock is what happens: unsent stays unsent."""
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    for i in range(30):
        bid = h.new_booking(f"k{i}")
        op_id = h.orchestrator._open_trip_intent(bid)
        assert op_id is not None

        def parker() -> int:
            with uow(h) as u:
                u.bookings.get_for_update(bid)
                attempts = u.operations.get(op_id).attempt_count  # type: ignore[union-attr]
                u.bookings.set_schedule(bid, next_action_at=None, manual_review_reason="operator")
            return attempts

        seen, result = run_concurrently([parker, lambda: h.dispatcher.dispatch(op_id)])
        assert not isinstance(seen, BaseException) and not isinstance(result, BaseException), (seen, result)
        calls = sum(1 for c in h.provider.calls if c.booking_id == bid)
        assert calls == seen
        assert result.outcome is (DispatchOutcome.RECORDED if seen else DispatchOutcome.NOT_CLAIMED)  # type: ignore[union-attr]


# ---- advance() never queues work or moves the lifecycle of a parked booking --------------------

# advance() steps already taken -> the operation its next step would queue
STEPS = [(0, Op.CREATE_TRIP), (1, Op.INITIATE_CHECKOUT), (2, Op.QUERY_STATUS)]
STEP_IDS = ["trip", "checkout", "poll"]


def at_step(factory: sessionmaker[Session], steps: int) -> tuple[Harness, UUID]:
    h = Harness.build(factory, provider=ScriptedMockProvider(caps()))
    bid = h.new_booking()
    if steps:
        h.orchestrator.advance(bid, max_steps=steps)
    return h, bid


def snapshot(h: Harness, bid: UUID) -> tuple[Any, ...]:
    view = h.orchestrator.get_status(bid)
    return view.booking.booking, view.operations, view.events, len(h.provider.calls)


def assert_resumes_without_duplicates(h: Harness, bid: UUID) -> None:
    release(h, bid)
    view = h.restart().orchestrator.advance(bid)
    assert view.booking.booking.status is S.CONFIRMED and not view.needs_manual_review
    assert sorted(o.operation.type for o in view.operations) == sorted(k for _, k in STEPS)
    assert sorted(c.operation_type for c in h.provider.calls) == sorted(k for _, k in STEPS)
    assert_invariants(view)


@pytest.mark.parametrize("steps,kind", STEPS, ids=STEP_IDS)
def test_advance_on_a_parked_booking_changes_nothing(
    session_factory: sessionmaker[Session], steps: int, kind: Op
) -> None:
    h, bid = at_step(session_factory, steps)
    park(h, bid)
    before = snapshot(h, bid)

    view = h.orchestrator.advance(bid)
    assert view.needs_manual_review and view.booking.manual_review_reason == "operator"
    assert snapshot(h, bid) == before
    assert_resumes_without_duplicates(h, bid)


@pytest.mark.parametrize("steps,kind", STEPS, ids=STEP_IDS)
def test_a_park_that_wins_the_race_stops_advance_from_queuing(
    session_factory: sessionmaker[Session], steps: int, kind: Op
) -> None:
    h, bid = at_step(session_factory, steps)
    before = snapshot(h, bid)
    with ThreadPoolExecutor(1) as pool:
        with uow(h) as u:
            u.bookings.get_for_update(bid)
            u.bookings.set_schedule(bid, next_action_at=None, manual_review_reason="operator")
            future = pool.submit(h.orchestrator.advance, bid)  # it still reads "not parked"
            wait_for_blocked_backend(session_factory)
            assert not future.done()
        assert future.result(timeout=30).needs_manual_review
    assert snapshot(h, bid) == before
    assert_resumes_without_duplicates(h, bid)


@pytest.mark.parametrize("steps,kind", STEPS[:2], ids=STEP_IDS[:2])
def test_an_advance_that_wins_the_race_commits_its_step_before_the_park(
    session_factory: sessionmaker[Session], monkeypatch: pytest.MonkeyPatch, steps: int, kind: Op
) -> None:
    h, bid = at_step(session_factory, steps)
    sent = len(h.provider.calls)
    real_add = OperationRepository.add
    with ThreadPoolExecutor(1) as pool:
        parking: list[Any] = []

        def add_while_a_park_waits(self: Any, *args: Any, **kwargs: Any) -> None:
            real_add(self, *args, **kwargs)
            parking.append(pool.submit(park, h, bid))
            wait_for_blocked_backend(session_factory)
            assert not parking[0].done()  # advance holds the booking lock

        monkeypatch.setattr(OperationRepository, "add", add_while_a_park_waits)
        h.orchestrator._checkpoint = lambda name: parking[0].result(timeout=30)
        view = h.orchestrator.advance(bid)
    monkeypatch.undo()

    # the whole step committed, then the park; the send that follows is refused by the claim
    assert view.needs_manual_review and len(h.provider.calls) == sent
    assert view.booking.booking.status is (S.CREATED if kind is Op.CREATE_TRIP else S.CHECKOUT_INITIATED)
    (queued_op,) = [o for o in view.operations if o.is_intent]
    assert queued_op.operation.type is kind
    assert_untouched(h, bid, queued_op.operation.id)
    h.orchestrator._checkpoint = h.crash
    assert_resumes_without_duplicates(h, bid)


def test_an_advance_completed_before_the_park_keeps_its_result(session_factory: sessionmaker[Session]) -> None:
    h, bid = at_step(session_factory, 0)
    h.orchestrator.advance(bid, max_steps=1)
    park(h, bid)
    assert h.orchestrator.get_status(bid).booking.booking.status is S.TRIP_CREATED
    assert h.orchestrator._open_checkout_intent(bid) is None  # no new checkout for a parked booking
    assert [o.operation.type for o in h.orchestrator.get_status(bid).operations] == [Op.CREATE_TRIP]
    assert_resumes_without_duplicates(h, bid)


def test_racing_park_and_advance_never_add_work_after_the_park(session_factory: sessionmaker[Session]) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    for i in range(30):
        bid = h.new_booking(f"k{i}")
        h.orchestrator.advance(bid, max_steps=1)  # TRIP_CREATED

        def parker() -> set[UUID]:
            with uow(h) as u:
                u.bookings.get_for_update(bid)
                seen = {o.operation.id for o in u.operations.list_for_transaction(bid)}
                u.bookings.set_schedule(bid, next_action_at=None, manual_review_reason="operator")
            return seen

        seen, view = run_concurrently([parker, lambda: h.orchestrator.advance(bid)])
        assert not isinstance(seen, BaseException) and not isinstance(view, BaseException), (seen, view)
        final = h.orchestrator.get_status(bid)
        assert {o.operation.id for o in final.operations} == seen
        assert_invariants(final)
