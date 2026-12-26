import threading

import pytest
from sqlalchemy.orm import Session, sessionmaker

from atlas.domain.states import BookingStatus as S
from atlas.domain.transitions import transition
from atlas.infrastructure.db.engine import session_scope
from atlas.infrastructure.db.errors import ConcurrentModificationError
from atlas.infrastructure.db.idempotency import IdempotentBookingCreator
from atlas.infrastructure.db.lifecycle import persist_transition
from atlas.infrastructure.db.repositories import BookingRepository, EventRepository
from tests.integration.helpers import PAYLOAD, T0, T1, counts, run_concurrently

Factory = sessionmaker[Session]


def make(factory: Factory):  # type: ignore[no-untyped-def]
    return IdempotentBookingCreator(factory).create(
        provider="mock", idempotency_key="k", payload=PAYLOAD, now=T0
    ).stored.booking


def test_transition_and_event_persist_together(session_factory: Factory) -> None:
    booking = make(session_factory)
    result = transition(booking, S.TRIP_CREATED, now=T1, reason="ok")
    with session_scope(session_factory) as s:
        persist_transition(s, expected_version=0, result=result, metadata={"attempt": 1})
    with session_scope(session_factory) as s:
        stored = BookingRepository(s).get(booking.id)
        events = EventRepository(s).list_for_transaction(booking.id)
    assert stored is not None and stored.booking == result.booking
    assert [e.event.sequence for e in events] == [0, 1]
    assert events[1].event == result.event and events[1].metadata["attempt"] == 1
    assert stored.booking.version == events[-1].event.sequence


def test_event_failure_rolls_back_the_state_update(
    session_factory: Factory, monkeypatch: pytest.MonkeyPatch
) -> None:
    booking = make(session_factory)
    result = transition(booking, S.TRIP_CREATED, now=T1)

    def boom(*_a: object, **_k: object) -> None:
        raise RuntimeError("event insert failed")

    monkeypatch.setattr(EventRepository, "append", boom)
    with pytest.raises(RuntimeError), session_scope(session_factory) as s:
        persist_transition(s, expected_version=0, result=result)
    monkeypatch.undo()
    with session_scope(session_factory) as s:
        stored = BookingRepository(s).get(booking.id)
    assert stored is not None and stored.booking == booking  # unchanged: still CREATED, v0
    assert counts(session_factory)["events"] == 1


def test_state_update_failure_leaves_no_event(session_factory: Factory) -> None:
    booking = make(session_factory)
    winner = transition(booking, S.TRIP_CREATED, now=T1)
    stale = transition(booking, S.CANCELLED, now=T1)  # computed from the same version 0
    with session_scope(session_factory) as s:
        persist_transition(s, expected_version=0, result=winner)
    with pytest.raises(ConcurrentModificationError), session_scope(session_factory) as s:
        persist_transition(s, expected_version=0, result=stale)
    with session_scope(session_factory) as s:
        events = EventRepository(s).list_for_transaction(booking.id)
    assert [e.event.to_status for e in events] == [S.CREATED, S.TRIP_CREATED]  # no stale event


def test_mismatched_event_sequence_rejected(session_factory: Factory) -> None:
    booking = make(session_factory)
    good = transition(booking, S.TRIP_CREATED, now=T1)
    bad = good._replace(event=good.event.model_copy(update={"sequence": 5}))
    with pytest.raises(ValueError), session_scope(session_factory) as s:
        persist_transition(s, expected_version=0, result=bad)


def test_full_lifecycle_sequences_stay_consistent(session_factory: Factory) -> None:
    booking = make(session_factory)
    current = booking
    for target in (S.TRIP_CREATED, S.CHECKOUT_INITIATED, S.AWAITING_CONFIRMATION, S.OUTCOME_UNKNOWN):
        result = transition(current, target, now=T1)
        with session_scope(session_factory) as s:
            persist_transition(s, expected_version=current.version, result=result)
        current = result.booking
    with session_scope(session_factory) as s:
        events = EventRepository(s).list_for_transaction(booking.id)
        stored = BookingRepository(s).get(booking.id)
    assert [e.event.sequence for e in events] == [0, 1, 2, 3, 4]
    assert stored is not None and stored.booking.version == 4
    assert [e.event.from_status for e in events[1:]] == [e.event.to_status for e in events[:-1]]


# ---- optimistic concurrency --------------------------------------------------


@pytest.mark.parametrize("round_", range(5))
def test_concurrent_updates_exactly_one_wins(session_factory: Factory, round_: int) -> None:
    booking = make(session_factory)
    targets = [S.TRIP_CREATED, S.FAILED, S.CANCELLED] * 4  # all legal and evidence-free from CREATED

    def attempt(target: S):  # type: ignore[no-untyped-def]
        result = transition(booking, target, now=T1)
        with session_scope(session_factory) as s:
            persist_transition(s, expected_version=0, result=result)
        return target

    results = run_concurrently([lambda t=t: attempt(t) for t in targets])  # type: ignore[misc]
    winners = [r for r in results if not isinstance(r, BaseException)]
    losers = [r for r in results if isinstance(r, ConcurrentModificationError)]
    assert len(winners) == 1 and len(losers) == len(targets) - 1, results

    with session_scope(session_factory) as s:
        stored = BookingRepository(s).get(booking.id)
        events = EventRepository(s).list_for_transaction(booking.id)
    assert stored is not None
    assert stored.booking.version == 1 and stored.booking.status is winners[0]
    assert [e.event.sequence for e in events] == [0, 1]  # no event from any loser
    assert events[1].event.to_status is winners[0]


def test_second_writer_blocks_then_fails_on_version(session_factory: Factory) -> None:
    booking = make(session_factory)
    a = transition(booking, S.TRIP_CREATED, now=T1)
    b = transition(booking, S.CANCELLED, now=T1)
    holding, release, outcome = threading.Event(), threading.Event(), {}

    def writer_a() -> None:
        with session_scope(session_factory) as s:
            persist_transition(s, expected_version=0, result=a)
            holding.set()  # row locked, not yet committed
            assert release.wait(30)

    def writer_b() -> None:
        try:
            with session_scope(session_factory) as s:
                persist_transition(s, expected_version=0, result=b)
            outcome["b"] = "committed"
        except ConcurrentModificationError:
            outcome["b"] = "conflict"

    ta = threading.Thread(target=writer_a)
    ta.start()
    assert holding.wait(30)
    tb = threading.Thread(target=writer_b)
    tb.start()
    tb.join(timeout=1.0)
    assert tb.is_alive(), "second writer must wait for the row lock"
    release.set()
    ta.join(30)
    tb.join(30)
    assert outcome == {"b": "conflict"}
    with session_scope(session_factory) as s:
        stored = BookingRepository(s).get(booking.id)
    assert stored is not None and stored.booking.status is S.TRIP_CREATED
    assert counts(session_factory)["events"] == 2


def test_concurrent_attempt_counter_increments_are_not_lost(session_factory: Factory) -> None:
    from atlas.infrastructure.db.repositories import OperationRepository
    from tests.integration.helpers import operation

    booking = make(session_factory)
    op = operation(booking.id)
    with session_scope(session_factory) as s:
        OperationRepository(s).add(op)

    def bump() -> None:
        with session_scope(session_factory) as s:
            OperationRepository(s).record_attempt(op.id, now=T1, error="e")

    results = run_concurrently([bump for _ in range(20)])
    assert not [r for r in results if isinstance(r, BaseException)], results
    with session_scope(session_factory) as s:
        got = OperationRepository(s).get(op.id)
    assert got is not None and got.attempt_count == 20
