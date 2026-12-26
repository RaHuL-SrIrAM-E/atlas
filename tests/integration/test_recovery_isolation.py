"""Hardening I3: run_once() isolates every item.

Poisoned items back off and park without starving others; infrastructure failures are never
charged to a booking; BaseException propagates; concurrent workers lose no increments; a
failure that cannot be recorded is surfaced, never reported as parked.
"""

from collections.abc import Callable
from threading import Barrier
from datetime import timedelta
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.dispatcher import DispatchOutcome, DispatchResult
from atlas.application.errors import InfrastructureUnavailableError
from atlas.application.reconciliation import ItemKind, ItemOutcome
from atlas.application.retry import ExponentialBackoff
from atlas.domain.models import AnnotationKind as K, ProviderOperationType as Op
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.db.engine import create_db_engine, create_session_factory
from atlas.infrastructure.db.errors import ConcurrentModificationError
from atlas.infrastructure.db.repositories import AnnotationRepository
from atlas.infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from atlas.infrastructure.providers.mock import ScriptedMockProvider, Write
from tests.harness import CrashAt, FakeClock, Harness, SimulatedCrash, caps
from tests.integration.helpers import run_concurrently

POLICY = ExponentialBackoff(max_attempts=5, base=timedelta(seconds=30), cap=timedelta(minutes=10))


class Boom(Exception):
    pass


def build(f: sessionmaker[Session], **kw: Any) -> Harness:
    kw.setdefault("provider", ScriptedMockProvider(caps()))
    return Harness.build(f, **kw)


def intents(h: Harness, n: int, prefix: str = "k") -> list[tuple[UUID, UUID]]:
    """n bookings, each with a due CREATE_TRIP intent; created_at strictly increasing."""
    out = []
    for i in range(n):
        bid = h.new_booking(f"{prefix}{i}")
        op_id = h.orchestrator._open_trip_intent(bid)
        assert op_id is not None
        out.append((bid, op_id))
        h.clock.advance(seconds=1)
    return out


def poison_dispatch(
    h: Harness, bad: set[UUID], make: Callable[[], BaseException] = Boom, barrier: Barrier | None = None
) -> None:
    real = h.dispatcher.dispatch

    def dispatch(op_id: Any) -> Any:
        if op_id in bad:
            if barrier is not None:
                barrier.wait(timeout=30)  # every worker holds the item before any of them fails it
            raise make()
        return real(op_id)

    h.dispatcher.dispatch = dispatch  # type: ignore[method-assign]


def booking(h: Harness, bid: UUID):  # type: ignore[no-untyped-def]
    with SqlAlchemyUnitOfWork(h.factory, h.clock) as u:
        return u.bookings.get(bid)


def notes(h: Harness, bid: UUID, kind: K | None = None):  # type: ignore[no-untyped-def]
    with SqlAlchemyUnitOfWork(h.factory, h.clock) as u:
        return [a for a in u.annotations.list_for_transaction(bid) if kind is None or a.kind is kind]


def trip_calls(h: Harness) -> int:
    return len(h.provider.calls_of(Op.CREATE_TRIP))


def result_for(report, subject: UUID):  # type: ignore[no-untyped-def]
    return next(i for i in report.items if i.subject_id == subject)


# ====================================================================================================
# isolation + accurate report
# ====================================================================================================


def test_a_failing_item_does_not_stop_the_others_and_is_reported_accurately(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory, failure_policy=POLICY)
    (b1, o1), (b2, o2), (b3, o3) = intents(h, 3)
    poison_dispatch(h, {o2})
    report = h.reconciliation.run_once()

    assert (report.processed, report.failed, report.skipped, report.infrastructure_failures) == (2, 1, 0, 0)
    assert report.intents_dispatched == 2 and not report.aborted
    assert trip_calls(h) == 2  # the healthy bookings were served
    bad = result_for(report, o2)
    assert (bad.kind, bad.outcome, bad.booking_id) == (ItemKind.INTENT, ItemOutcome.FAILED, b2)
    assert bad.error == "Boom" and bad.failure_recorded and not bad.parked
    assert bad.recovery_failures == 1 and bad.retry_at == h.clock.now() + timedelta(seconds=30)
    for bid in (b1, b3):
        assert booking(h, bid).recovery_failures == 0  # type: ignore[union-attr]
    stored = booking(h, b2)
    assert (stored.recovery_failures, stored.last_recovery_error, stored.manual_review_reason) == (1, "Boom", None)  # type: ignore[union-attr]
    (a,) = notes(h, b2)
    assert a.kind is K.RECOVERY_ITEM_FAILED and a.operation_id == o2
    assert a.detail["error"] == "Boom" and a.detail["recovery_failures"] == 1 and a.detail["parked"] is False


def test_a_failure_message_is_never_stored_only_the_class_name(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    ((b, o),) = intents(h, 1)
    poison_dispatch(h, {o}, lambda: Boom("card 4111111111111111 for Jane Doe"))
    h.reconciliation.run_once()
    assert booking(h, b).last_recovery_error == "Boom"  # type: ignore[union-attr]
    assert "4111" not in str(notes(h, b)[0].detail)


def test_skipped_outcomes_are_not_failures(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    (b1, o1), (b2, o2), (b3, o3) = intents(h, 3)
    real = h.dispatcher.dispatch

    def dispatch(op_id: Any) -> Any:
        if op_id == o1:
            raise ConcurrentModificationError("lost")  # a concurrent worker won
        if op_id == o2:
            return DispatchResult(DispatchOutcome.NOT_CLAIMED)
        return real(op_id)

    h.dispatcher.dispatch = dispatch  # type: ignore[method-assign]
    report = h.reconciliation.run_once()
    assert (report.processed, report.skipped, report.failed) == (1, 2, 0)
    assert result_for(report, o1).outcome is ItemOutcome.SKIPPED
    assert result_for(report, o2).detail == "NOT_CLAIMED"
    assert all(booking(h, b).recovery_failures == 0 for b in (b1, b2, b3))  # type: ignore[union-attr]
    assert notes(h, b1) == [] and notes(h, b2) == []


def test_a_data_error_is_a_poisoned_item_not_infrastructure(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    ((b, o),) = intents(h, 1)
    poison_dispatch(h, {o}, lambda: IntegrityError("stmt", {}, Exception("duplicate key")))
    report = h.reconciliation.run_once()
    assert report.failed == 1 and report.infrastructure_failures == 0
    assert booking(h, b).recovery_failures == 1  # type: ignore[union-attr]


def test_healthy_runs_report_only_processed_items_and_write_nothing_extra(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory)
    intents(h, 3)
    report = h.reconciliation.run_once()
    assert (report.processed, report.skipped, report.failed, report.infrastructure_failures) == (3, 0, 0, 0)
    assert report.unrecorded_failures == 0 and report.parked_bookings == [] and not report.aborted


def test_run_once_rejects_a_non_positive_limit_and_bad_policies(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    with pytest.raises(ValueError):
        h.reconciliation.run_once(limit=0)
    with pytest.raises(ValueError):
        build(session_factory, failure_policy=ExponentialBackoff(max_attempts=0))
    with pytest.raises(ValueError):
        build(session_factory, max_infra_streak=0)


# ====================================================================================================
# bounded backoff, parking, no head-of-line starvation
# ====================================================================================================


def test_a_poisoned_booking_backs_off_exponentially_then_parks(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory, failure_policy=POLICY)
    ((b, o),) = intents(h, 1)
    poison_dispatch(h, {o})
    delays = []
    for expected in range(1, 5):
        report = h.reconciliation.run_once()
        item = result_for(report, o)
        assert item.recovery_failures == expected and not item.parked
        delays.append(item.retry_at - h.clock.now())  # type: ignore[operator]
        assert h.reconciliation.run_once().items == []  # backing off: not offered again
        h.clock.advance(seconds=int(delays[-1].total_seconds()) - 1)
        assert h.reconciliation.run_once().items == []  # still one second early
        h.clock.advance(seconds=1)
    assert delays == [timedelta(seconds=s) for s in (30, 60, 120, 240)]

    report = h.reconciliation.run_once()  # the 5th failure parks
    item = result_for(report, o)
    assert item.parked and item.recovery_failures == 5 and item.retry_at is None
    assert report.parked_bookings == [b]
    stored = booking(h, b)
    assert stored.manual_review_reason and "recovery failed 5 consecutive times" in stored.manual_review_reason  # type: ignore[union-attr]
    assert [a.kind for a in notes(h, b)] == [K.RECOVERY_ITEM_FAILED] * 4 + [K.RECOVERY_ITEM_FAILED, K.MANUAL_REVIEW_PARKED]
    assert notes(h, b)[-1].detail["source"] == "recovery" and notes(h, b)[-1].operation_id == o

    h.clock.advance(hours=5)
    assert h.reconciliation.run_once().items == []  # parked: automation has stopped
    assert booking(h, b).recovery_failures == 5  # type: ignore[union-attr]


def test_the_backoff_is_capped(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory, failure_policy=ExponentialBackoff(50, timedelta(seconds=30), timedelta(minutes=10)))
    ((b, o),) = intents(h, 1)
    poison_dispatch(h, {o})
    last = None
    for _ in range(8):
        item = result_for(h.reconciliation.run_once(), o)
        last = item.retry_at - h.clock.now()  # type: ignore[operator]
        h.clock.advance(seconds=int(last.total_seconds()))
    assert last == timedelta(minutes=10)


def test_a_poisoned_intent_at_the_head_cannot_starve_the_batch(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory, failure_policy=POLICY)
    (b1, o1), (b2, o2), (b3, o3) = intents(h, 3)  # o1 is the oldest: the head of every batch
    poison_dispatch(h, {o1})
    h.reconciliation.run_once(limit=1)  # the head fails and is the whole batch
    assert trip_calls(h) == 0
    h.reconciliation.run_once(limit=1)  # ...but is no longer offered: the next item is served
    assert trip_calls(h) == 1
    h.reconciliation.run_once(limit=1)
    assert trip_calls(h) == 2
    assert booking(h, b1).recovery_failures == 1  # type: ignore[union-attr]


def test_a_poisoned_due_booking_at_the_head_cannot_starve_the_batch(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())
    provider.script_writes(Op.CREATE_TRIP, *[Write.SUCCESS_LOST_RESPONSE] * 3)
    h = build(session_factory, provider=provider, failure_policy=POLICY)
    bids = []
    for i in range(3):
        bid = h.new_booking(f"k{i}")
        h.orchestrator.advance(bid)
        assert h.orchestrator.get_status(bid).booking.booking.status is S.OUTCOME_UNKNOWN
        bids.append(bid)
        h.clock.advance(seconds=1)
    real = h.reconciliation._enter_reconciliation

    def enter(booking_id: UUID) -> None:
        if booking_id == bids[0]:
            raise Boom()
        real(booking_id)

    h.reconciliation._enter_reconciliation = enter  # type: ignore[method-assign]
    r1 = h.reconciliation.run_once(limit=1)
    assert [i.booking_id for i in r1.items] == [bids[0]] and r1.items[0].outcome is ItemOutcome.FAILED
    r2 = h.reconciliation.run_once(limit=1)
    assert [i.booking_id for i in r2.items] == [bids[1]] and r2.items[0].outcome is ItemOutcome.PROCESSED
    assert booking(h, bids[0]).recovery_failures == 1  # type: ignore[union-attr]
    assert booking(h, bids[1]).recovery_failures == 0  # type: ignore[union-attr]


def test_a_poisoned_orphan_cannot_starve_orphan_recovery(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory, crash=CrashAt("after_claim"), failure_policy=POLICY)
    first = h.new_booking("k0")
    with pytest.raises(SimulatedCrash):
        h.orchestrator.advance(first)
    h.clock.advance(seconds=1)
    r = h.restart(failure_policy=POLICY)
    second = r.new_booking("k1")
    r2 = Harness.build(session_factory, provider=r.provider, clock=r.clock, crash=CrashAt("after_claim"), failure_policy=POLICY)
    with pytest.raises(SimulatedCrash):
        r2.orchestrator.advance(second)
    r.clock.advance(seconds=120)  # both leases expired
    orphans = {o.operation.booking_id: o.operation.id for b in (first, second) for o in r.orchestrator.get_status(b).operations}
    real = r.dispatcher.expire_orphan

    def expire(op_id: Any) -> bool:
        if op_id == orphans[first]:
            raise Boom()
        return real(op_id)

    r.dispatcher.expire_orphan = expire  # type: ignore[method-assign]
    one = r.reconciliation.run_once(limit=1)
    assert one.failed == 1 and one.orphans_expired == 0
    two = r.reconciliation.run_once(limit=1)
    assert two.orphans_expired == 1 and result_for(two, orphans[second]).outcome is ItemOutcome.PROCESSED


def test_a_clean_pass_resets_the_streak(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory, failure_policy=POLICY)
    ((b, o),) = intents(h, 1)
    real = h.dispatcher.dispatch
    h.dispatcher.dispatch = lambda op_id: (_ for _ in ()).throw(Boom())  # type: ignore[method-assign]
    h.reconciliation.run_once()
    assert booking(h, b).recovery_failures == 1  # type: ignore[union-attr]
    h.clock.advance(seconds=30)
    h.dispatcher.dispatch = real  # type: ignore[method-assign]
    assert h.reconciliation.run_once().processed == 1
    stored = booking(h, b)
    assert (stored.recovery_failures, stored.recovery_retry_at, stored.last_recovery_error) == (0, None, None)  # type: ignore[union-attr]


def test_releasing_a_recovery_parked_booking_restarts_the_streak_and_makes_it_eligible(
    session_factory: sessionmaker[Session],
) -> None:
    from atlas.application.manual_review import release_from_manual_review

    h = build(session_factory, failure_policy=ExponentialBackoff(2, timedelta(seconds=1), timedelta(seconds=1)))
    ((b, o),) = intents(h, 1)
    real = h.dispatcher.dispatch
    poison_dispatch(h, {o})
    for _ in range(2):
        h.reconciliation.run_once()
        h.clock.advance(seconds=2)
    assert booking(h, b).manual_review_reason  # type: ignore[union-attr]
    h.clock.advance(seconds=2)
    release_from_manual_review(lambda: SqlAlchemyUnitOfWork(session_factory, h.clock), None, b)
    stored = booking(h, b)
    assert (stored.manual_review_reason, stored.recovery_failures, stored.recovery_retry_at) == (None, 0, None)  # type: ignore[union-attr]
    h.dispatcher.dispatch = real  # type: ignore[method-assign]
    assert h.reconciliation.run_once().processed == 1  # eligible again


# ====================================================================================================
# BaseException propagation
# ====================================================================================================


@pytest.mark.parametrize("exc", [SimulatedCrash, KeyboardInterrupt, SystemExit])
def test_base_exceptions_propagate_and_record_nothing(session_factory: sessionmaker[Session], exc: type[BaseException]) -> None:
    h = build(session_factory)
    (b1, o1), (b2, o2) = intents(h, 2)
    poison_dispatch(h, {o1}, exc)
    with pytest.raises(exc):
        h.reconciliation.run_once()
    for b in (b1, b2):
        stored = booking(h, b)
        assert (stored.recovery_failures, stored.recovery_retry_at, stored.manual_review_reason) == (0, None, None)  # type: ignore[union-attr]
        assert notes(h, b) == []
    assert trip_calls(h) == 0  # the crash was the first item: nothing after it ran


def test_a_crash_inside_the_failure_recording_also_propagates(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    ((b, o),) = intents(h, 1)
    poison_dispatch(h, {o})

    def crash(*a: Any, **k: Any) -> Any:
        raise SimulatedCrash("kill -9 while recording")

    h.reconciliation._record_failure = crash  # type: ignore[method-assign]
    with pytest.raises(SimulatedCrash):
        h.reconciliation.run_once()
    assert booking(h, b).recovery_failures == 0  # type: ignore[union-attr]


def test_a_simulated_crash_at_a_normal_checkpoint_still_propagates(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())
    provider.script_writes(Op.CREATE_TRIP, Write.SUCCESS_LOST_RESPONSE)
    h = build(session_factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)  # trip response lost: OUTCOME_UNKNOWN
    r = h.restart(crash=CrashAt("after_intent"))  # reconciliation opens a lookup intent, then dies
    with pytest.raises(SimulatedCrash):
        r.reconciliation.run_once()
    assert r.crash.fired and booking(h, bid).recovery_failures == 0  # type: ignore[union-attr]


# ====================================================================================================
# infrastructure failures are never charged to a booking
# ====================================================================================================


def real_connection_loss(h: Harness) -> Callable[[], BaseException]:
    """Genuinely kill the database connection inside a Unit of Work, so the real translation runs."""

    def make() -> BaseException:
        try:
            with SqlAlchemyUnitOfWork(h.factory, h.clock) as u:
                u._session.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))  # type: ignore[union-attr]
        except InfrastructureUnavailableError as exc:
            return exc
        raise AssertionError("the connection was not lost")

    return make


def test_infrastructure_failures_do_not_count_back_off_or_park_the_booking(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory, failure_policy=POLICY)
    (b1, o1), (b2, o2) = intents(h, 2)
    poison_dispatch(h, {o1}, real_connection_loss(h))
    report = h.reconciliation.run_once()
    bad = result_for(report, o1)
    assert bad.outcome is ItemOutcome.INFRASTRUCTURE_FAILURE and bad.infrastructure_trouble
    assert bad.recovery_failures is None and bad.retry_at is None and not bad.parked
    assert report.processed == 1 and report.failed == 0 and report.infrastructure_failures == 1
    stored = booking(h, b1)
    assert (stored.recovery_failures, stored.recovery_retry_at, stored.manual_review_reason, stored.last_recovery_error) == (0, None, None, None)  # type: ignore[union-attr]
    assert notes(h, b1) == []
    assert h.reconciliation.run_once().intents_dispatched == 0  # not backed off: offered again at once
    assert len(h.reconciliation.run_once().items) == 1


def test_many_infrastructure_failures_over_many_passes_never_park_a_healthy_booking(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory, failure_policy=ExponentialBackoff(2, timedelta(seconds=1), timedelta(seconds=1)))
    ((b, o),) = intents(h, 1)
    poison_dispatch(h, {o}, real_connection_loss(h))
    for _ in range(25):  # far past the parking threshold
        assert h.reconciliation.run_once().infrastructure_failures == 1
    stored = booking(h, b)
    assert (stored.recovery_failures, stored.manual_review_reason) == (0, None)  # type: ignore[union-attr]
    h.dispatcher.dispatch = type(h.dispatcher).dispatch.__get__(h.dispatcher)  # type: ignore[method-assign]
    assert h.reconciliation.run_once().processed == 1  # the database is back: it just works


def down() -> BaseException:
    return InfrastructureUnavailableError("down")


def test_isolated_infrastructure_failures_do_not_stop_the_pass(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory, max_infra_streak=3)
    ops = [o for _, o in intents(h, 6)]
    poison_dispatch(h, {ops[0], ops[2]}, down)  # fail, ok, fail, ok, ok, ok
    report = h.reconciliation.run_once()
    assert report.infrastructure_failures == 2 and report.processed == 4 and not report.aborted


def test_consecutive_infrastructure_failures_stop_the_pass(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory, max_infra_streak=3)
    items = intents(h, 6)
    poison_dispatch(h, {o for _, o in items[1:]}, down)  # the first works, then 5 in a row
    report = h.reconciliation.run_once()
    assert report.aborted and report.abort_reason == "3 consecutive infrastructure failures"
    assert report.infrastructure_failures == 3 and report.processed == 1
    assert len(report.items) == 4  # the remaining items were not even attempted
    assert all(booking(h, b).recovery_failures == 0 for b, _ in items)  # type: ignore[union-attr]


def test_an_unreachable_database_aborts_the_pass_with_a_report_and_charges_nobody(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory)
    ((b, o),) = intents(h, 1)
    dead = create_session_factory(create_db_engine("postgresql+psycopg://atlas:atlas@localhost:1/atlas_test", pool_size=1))
    down = Harness.build(dead, provider=h.provider, clock=h.clock)
    report = down.reconciliation.run_once()
    assert report.aborted and report.abort_reason == "database unavailable while listing orphaned attempts"
    assert report.items == [] and report.failed == 0
    stored = booking(h, b)
    assert (stored.recovery_failures, stored.manual_review_reason) == (0, None)  # type: ignore[union-attr]
    assert h.reconciliation.run_once().processed == 1  # the real database: all is well


def test_the_unit_of_work_translates_real_database_failures(session_factory: sessionmaker[Session]) -> None:
    clock = FakeClock()
    with pytest.raises(InfrastructureUnavailableError) as lost, SqlAlchemyUnitOfWork(session_factory, clock) as u:
        u._session.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))  # type: ignore[union-attr]
    assert isinstance(lost.value.__cause__, DBAPIError)

    with pytest.raises(InfrastructureUnavailableError), SqlAlchemyUnitOfWork(session_factory, clock) as u:
        u._session.execute(text("SET LOCAL statement_timeout = 50"))  # type: ignore[union-attr]
        u._session.execute(text("SELECT pg_sleep(2)"))  # type: ignore[union-attr]

    with pytest.raises(InfrastructureUnavailableError):  # a failing COMMIT is translated too
        with SqlAlchemyUnitOfWork(session_factory, clock) as u:
            u._session.execute(text("SELECT 1"))  # type: ignore[union-attr]
            u._session.connection().connection.driver_connection.close()  # type: ignore[union-attr]


def test_data_errors_inside_a_unit_of_work_are_not_translated(session_factory: sessionmaker[Session]) -> None:
    clock = FakeClock()
    with pytest.raises(DBAPIError) as info, SqlAlchemyUnitOfWork(session_factory, clock) as u:
        u._session.execute(text("SELECT 1/0"))  # type: ignore[union-attr]
    assert not isinstance(info.value, InfrastructureUnavailableError)


def test_an_original_error_is_not_masked_by_a_failing_rollback(session_factory: sessionmaker[Session]) -> None:
    clock = FakeClock()
    with pytest.raises(Boom), SqlAlchemyUnitOfWork(session_factory, clock) as u:
        u._session.execute(text("SELECT 1"))  # type: ignore[union-attr]
        u._session.connection().connection.driver_connection.close()  # type: ignore[union-attr]
        raise Boom()


# ====================================================================================================
# recording a failure can itself fail: surfaced, never reported as parked
# ====================================================================================================


def test_a_failure_that_cannot_be_recorded_is_surfaced_and_not_reported_as_parked(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory, failure_policy=ExponentialBackoff(1, timedelta(seconds=1), timedelta(seconds=1)))
    (b1, o1), (b2, o2) = intents(h, 2)
    poison_dispatch(h, {o1})

    def broken(*a: Any, **k: Any) -> Any:
        raise Boom("recording failed")

    h.reconciliation._record_failure = broken  # type: ignore[method-assign]
    report = h.reconciliation.run_once()
    bad = result_for(report, o1)
    assert bad.outcome is ItemOutcome.FAILED and not bad.failure_recorded and not bad.parked
    assert bad.recording_error == "Boom" and bad.error == "Boom" and "NOT backed off or parked" in bad.detail  # type: ignore[operator]
    assert report.unrecorded_failures == 1 and report.parked_bookings == []
    assert report.processed == 1  # the next item was still served
    assert booking(h, b1).manual_review_reason is None  # type: ignore[union-attr]


def test_recording_is_atomic_a_failing_annotation_leaves_no_count_backoff_or_park(
    session_factory: sessionmaker[Session], monkeypatch: pytest.MonkeyPatch
) -> None:
    h = build(session_factory, failure_policy=ExponentialBackoff(1, timedelta(seconds=1), timedelta(seconds=1)))
    ((b, o),) = intents(h, 1)
    poison_dispatch(h, {o})

    def failing_append(self: Any, *a: Any, **k: Any) -> Any:
        raise Boom("audit write failed")

    monkeypatch.setattr(AnnotationRepository, "append", failing_append)
    report = h.reconciliation.run_once()
    item = result_for(report, o)
    assert item.outcome is ItemOutcome.FAILED and not item.failure_recorded and not item.parked
    stored = booking(h, b)
    # the policy would park on the first failure, yet NOTHING of it is visible: count, backoff and park rolled back
    assert (stored.recovery_failures, stored.recovery_retry_at, stored.manual_review_reason) == (0, None, None)  # type: ignore[union-attr]


def test_losing_the_database_while_recording_is_reported_as_infrastructure_trouble(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory, max_infra_streak=2)
    items = intents(h, 4)
    poison_dispatch(h, {o for _, o in items})

    def lost(*a: Any, **k: Any) -> Any:
        raise InfrastructureUnavailableError("down while recording")

    h.reconciliation._record_failure = lost  # type: ignore[method-assign]
    report = h.reconciliation.run_once()
    assert report.aborted and len(report.items) == 2  # two in a row: the pass stopped
    assert all(i.infrastructure_trouble and not i.failure_recorded for i in report.items)
    assert all(booking(h, b).recovery_failures == 0 for b, _ in items)  # type: ignore[union-attr]


def test_failing_to_clear_the_streak_does_not_turn_finished_work_into_a_failure(
    session_factory: sessionmaker[Session],
) -> None:
    h = build(session_factory)
    ((b, o),) = intents(h, 1)
    # the service's own Units of Work, in order: list orphans, list intents, then the clear step
    uses = {"n": 0}

    def factory() -> SqlAlchemyUnitOfWork:
        uses["n"] += 1
        return _failing_exit(session_factory, h.clock) if uses["n"] >= 3 else SqlAlchemyUnitOfWork(session_factory, h.clock)

    h.reconciliation._uow = factory  # type: ignore[method-assign]
    report = h.reconciliation.run_once()
    item = result_for(report, o)
    assert item.outcome is ItemOutcome.PROCESSED and "recovery counters not cleared" in (item.detail or "")
    assert item.infrastructure_trouble and report.failed == 0 and trip_calls(h) == 1


def _failing_exit(f: sessionmaker[Session], clock: FakeClock) -> SqlAlchemyUnitOfWork:
    class Dead(SqlAlchemyUnitOfWork):
        def __exit__(self, *a: Any) -> None:  # type: ignore[override]
            super().__exit__(*a)
            raise InfrastructureUnavailableError("down while clearing")

    return Dead(f, clock)


# ====================================================================================================
# concurrent recovery workers
# ====================================================================================================


def workers(f: sessionmaker[Session], provider: ScriptedMockProvider, clock: FakeClock, n: int, **kw: Any) -> list[Harness]:
    return [Harness.build(f, provider=provider, clock=clock, **kw) for _ in range(n)]


@pytest.mark.parametrize("round_", range(3))
def test_concurrent_workers_lose_no_failure_increments(
    session_factory: sessionmaker[Session], round_: int
) -> None:
    base = build(session_factory)
    ((b, o),) = intents(base, 1)
    big = ExponentialBackoff(max_attempts=1000, base=timedelta(seconds=30), cap=timedelta(hours=1))
    hs = workers(session_factory, base.provider, base.clock, 8, failure_policy=big)
    gate = Barrier(8)
    for h in hs:
        poison_dispatch(h, {o}, barrier=gate)
    reports = run_concurrently([lambda h=h: h.reconciliation.run_once() for h in hs])  # type: ignore[misc]
    assert not [r for r in reports if isinstance(r, BaseException)], reports
    recorded = sum(1 for r in reports for i in r.items if i.failure_recorded)  # type: ignore[union-attr]
    stored = booking(base, b)
    assert recorded == 8 == stored.recovery_failures  # type: ignore[union-attr]  # every failure counted, none lost
    assert len(notes(base, b, K.RECOVERY_ITEM_FAILED)) == 8
    assert [a.sequence for a in notes(base, b)] == list(range(1, 9))
    counts = sorted(i.recovery_failures for r in reports for i in r.items)  # type: ignore[union-attr]
    assert counts == list(range(1, 9))  # each saw a distinct, consecutive value


@pytest.mark.parametrize("round_", range(3))
def test_concurrent_workers_park_exactly_once(session_factory: sessionmaker[Session], round_: int) -> None:
    base = build(session_factory)
    ((b, o),) = intents(base, 1)
    pol = ExponentialBackoff(max_attempts=3, base=timedelta(seconds=30), cap=timedelta(hours=1))
    hs = workers(session_factory, base.provider, base.clock, 8, failure_policy=pol)
    gate = Barrier(8)
    for h in hs:
        poison_dispatch(h, {o}, barrier=gate)
    reports = run_concurrently([lambda h=h: h.reconciliation.run_once() for h in hs])  # type: ignore[misc]
    assert not [r for r in reports if isinstance(r, BaseException)], reports
    items = [i for r in reports for i in r.items]  # type: ignore[union-attr]
    assert sum(1 for i in items if i.parked) == 1
    stored = booking(base, b)
    assert stored.recovery_failures == 3 and stored.manual_review_reason  # type: ignore[union-attr]
    assert len(notes(base, b, K.MANUAL_REVIEW_PARKED)) == 1
    assert len(notes(base, b, K.RECOVERY_ITEM_FAILED)) == 3  # workers after the park added nothing
    assert all(i.failure_recorded for i in items)
    assert sum(1 for i in items if i.detail == "booking already parked; nothing added") == 5


def test_recording_a_failure_never_overwrites_newer_scheduling_metadata(
    session_factory: sessionmaker[Session],
) -> None:
    base = build(session_factory)
    ((b, o),) = intents(base, 1)
    marker = base.clock.now() + timedelta(hours=3)
    with SqlAlchemyUnitOfWork(session_factory, base.clock) as u:
        u.bookings.set_schedule(b, next_action_at=marker, reconcile_attempts=2)
    big = ExponentialBackoff(max_attempts=1000, base=timedelta(seconds=30), cap=timedelta(hours=1))
    hs = workers(session_factory, base.provider, base.clock, 6, failure_policy=big)
    gate = Barrier(6)
    for h in hs:
        poison_dispatch(h, {o}, barrier=gate)
    run_concurrently([lambda h=h: h.reconciliation.run_once() for h in hs])  # type: ignore[misc]
    stored = booking(base, b)
    assert stored.recovery_failures == 6  # type: ignore[union-attr]
    assert stored.next_action_at == marker and stored.reconcile_attempts == 2  # type: ignore[union-attr]


def test_failures_racing_clean_passes_leave_a_coherent_state(session_factory: sessionmaker[Session]) -> None:
    """A worker that fails and a worker that succeeds on the same booking may finish in either
    order, but the streak, backoff and error always agree with each other."""
    base = build(session_factory)
    ((b, o),) = intents(base, 1)
    big = ExponentialBackoff(max_attempts=1000, base=timedelta(seconds=30), cap=timedelta(hours=1))
    failing = workers(session_factory, base.provider, base.clock, 4, failure_policy=big)
    for h in failing:
        poison_dispatch(h, {o})
    clean = workers(session_factory, base.provider, base.clock, 4, failure_policy=big)
    results = run_concurrently([lambda h=h: h.reconciliation.run_once() for h in failing + clean])  # type: ignore[misc]
    assert not [r for r in results if isinstance(r, BaseException)], results
    stored = booking(base, b)
    coherent_failed = stored.recovery_failures > 0 and stored.recovery_retry_at and stored.last_recovery_error == "Boom"  # type: ignore[union-attr]
    coherent_clean = stored.recovery_failures == 0 and stored.recovery_retry_at is None and stored.last_recovery_error is None  # type: ignore[union-attr]
    assert coherent_failed or coherent_clean
    assert trip_calls(base) == 1  # the provider was asked exactly once, whoever won


def test_the_repository_increment_is_atomic_without_any_outer_lock(session_factory: sessionmaker[Session]) -> None:
    clock = FakeClock()
    h = build(session_factory, clock=clock)
    bid = h.new_booking()

    def bump() -> None:
        for _ in range(5):
            with SqlAlchemyUnitOfWork(session_factory, clock) as u:
                u.bookings.increment_recovery_failures(bid, error="Boom")

    results = run_concurrently([bump for _ in range(16)])  # type: ignore[arg-type]
    assert not [r for r in results if isinstance(r, BaseException)], results
    assert booking(h, bid).recovery_failures == 80  # type: ignore[union-attr]


def test_backoff_and_park_never_overwrite_an_existing_manual_review_reason(session_factory: sessionmaker[Session]) -> None:
    h = build(session_factory)
    bid = h.new_booking()
    with SqlAlchemyUnitOfWork(session_factory, h.clock) as u:
        u.bookings.set_schedule(bid, next_action_at=None, manual_review_reason="operator parked this")
    with SqlAlchemyUnitOfWork(session_factory, h.clock) as u:
        u.bookings.set_recovery_backoff(bid, retry_at=None, park_reason="recovery parked this")
    assert booking(h, bid).manual_review_reason == "operator parked this"  # type: ignore[union-attr]


# ====================================================================================================
# schema
# ====================================================================================================


@pytest.mark.parametrize("sql", [
    "UPDATE booking_transactions SET recovery_failures = -1",
    "UPDATE booking_transactions SET last_recovery_error = repeat('x', 201)",
])
def test_recovery_columns_are_constrained(session_factory: sessionmaker[Session], sql: str) -> None:
    h = build(session_factory)
    h.new_booking()
    with pytest.raises(DBAPIError) as info, SqlAlchemyUnitOfWork(session_factory, h.clock) as u:
        u._session.execute(text(sql))  # type: ignore[union-attr]
    assert getattr(info.value.orig, "sqlstate", None) == "23514"
