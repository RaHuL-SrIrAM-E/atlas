"""Execution finality and stale answers.

- NOT_FOUND proves non-execution only if it provably describes the write, and every attempt is covered.
- A replay never erases the uncertainty of an earlier attempt.
- A lookup answer is applied only if its subject is as it was when the question was asked.
- A write is sent only while its booking still calls for it, and ineligible writes are not listed.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from threading import Event

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.dispatcher import DispatchOutcome
from atlas.application.manual_review import release_from_manual_review
from atlas.application.provider import SideEffectCertainty as C
from atlas.application.reconciliation import ReconciliationReport
from atlas.domain.models import (
    ProviderOperationStatus as St,
    ProviderOperationType as Op,
)
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from atlas.infrastructure.providers.mock import Lookup, ScriptedMockProvider, Write
from tests.harness import IDEMPOTENT_ALL, CrashAt, Harness, SimulatedCrash, assert_invariants, caps
from tests.integration.helpers import run_concurrently

FINALITY = timedelta(seconds=1)
WRITES = [Op.CREATE_TRIP, Op.INITIATE_CHECKOUT]
PROVING = dict(authoritative=True, finality=FINALITY)


class Tampered(ScriptedMockProvider):
    tamper: dict = {}  # type: ignore[type-arg]

    def get_status(self, request):  # type: ignore[no-untyped-def]
        return replace(super().get_status(request), **self.tamper)


class Hooked(ScriptedMockProvider):
    """The next lookup's answer is fixed, then delivered after `hook` has run."""

    hook = None

    def get_status(self, request):  # type: ignore[no-untyped-def]
        hook, self.hook = self.hook, None
        answer = super().get_status(request)
        if hook is not None:
            hook()
        return answer


def uow(h: Harness) -> SqlAlchemyUnitOfWork:
    return SqlAlchemyUnitOfWork(h.factory, h.clock)


def view(h: Harness, bid):  # type: ignore[no-untyped-def]
    return h.orchestrator.get_status(bid)


def op_of(h: Harness, bid, kind: Op):  # type: ignore[no-untyped-def]
    return next(o for o in view(h, bid).operations if o.operation.type is kind)


def lookups(h: Harness, bid):  # type: ignore[no-untyped-def]
    return [o for o in view(h, bid).operations if o.operation.type is Op.QUERY_STATUS]


def tick(h: Harness, passes: int = 1) -> None:
    for _ in range(passes):
        h.clock.advance(minutes=10)
        h.reconciliation.run_once()


def set_status(h: Harness, bid, status: S) -> None:  # type: ignore[no-untyped-def]
    with h.factory() as s:
        s.execute(
            text("UPDATE booking_transactions SET status = :s WHERE transaction_id = :i"),
            {"s": status.value, "i": bid},
        )
        s.commit()


def start(factory, provider, kind: Op, write: Write, **kw):  # type: ignore[no-untyped-def]
    provider.script_writes(kind, write)
    h = Harness.build(factory, provider=provider, **kw)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    return h, bid


# ---------------------------------------------------------------- A. what NOT_FOUND can prove

WEAK = {
    "no-scoping": ({}, {"scoped": False}),
    "no-client-reference-lookup": ({}, {"lookup": False}),
    "missing-id": ({"subject_request_id": None}, {}),
    "empty-id": ({"subject_request_id": ""}, {}),
    "wrong-id": ({"subject_request_id": "someone-else"}, {}),
}


@pytest.mark.parametrize("case", [c for c in WEAK if c != "no-client-reference-lookup"])
@pytest.mark.parametrize("kind", WRITES)
def test_a_weak_not_found_neither_resends_nor_fails(
    session_factory: sessionmaker[Session], kind: Op, case: str
) -> None:
    tamper, capability = WEAK[case]
    provider = Tampered(caps(**PROVING, **capability))
    provider.tamper = tamper
    provider.script_lookups(*[Lookup.NOT_FOUND] * 6)
    h, bid = start(session_factory, provider, kind, Write.SUCCESS_LOST_RESPONSE)
    tick(h, 6)

    assert view(h, bid).booking.booking.status is S.RECONCILIATION_REQUIRED
    assert view(h, bid).booking.manual_review_reason
    assert op_of(h, bid, kind).operation.status is St.TIMEOUT
    assert op_of(h, bid, kind).side_effect_certainty is C.MAYBE_EXECUTED
    assert len(provider.calls_of(kind)) == 1 and provider.total_executions(kind) == 1
    assert_invariants(view(h, bid))


@pytest.mark.parametrize("kind", WRITES)
def test_losing_client_reference_lookup_before_the_answer_proves_nothing(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    provider = Hooked(caps(**PROVING))
    provider.script_lookups(Lookup.NOT_FOUND)
    h, bid = start(session_factory, provider, kind, Write.TIMEOUT_BEFORE_EXECUTION)

    def withdraw() -> None:
        provider.capabilities = caps(lookup=False, **PROVING)

    provider.hook = withdraw
    tick(h)
    assert view(h, bid).booking.booking.status is S.RECONCILIATION_REQUIRED
    assert op_of(h, bid, kind).side_effect_certainty is C.MAYBE_EXECUTED


@pytest.mark.parametrize("kind", WRITES)
def test_a_replayed_write_is_never_proven_absent(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    """Attempt 1 had no expiry. The provider declaring one later says nothing about attempt 1."""
    provider = ScriptedMockProvider(caps(idempotent=IDEMPOTENT_ALL))
    provider.script_writes(kind, Write.TIMEOUT_BEFORE_EXECUTION, Write.TIMEOUT_BEFORE_EXECUTION)
    provider.script_lookups(*[Lookup.LOOKUP_FAILED] * 3)
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    tick(h, 3)  # lookups exhausted: replay queued
    provider.capabilities = caps(idempotent=IDEMPOTENT_ALL, **PROVING)
    tick(h, 2)

    assert view(h, bid).booking.booking.status is S.RECONCILIATION_REQUIRED
    assert op_of(h, bid, kind).side_effect_certainty is C.MAYBE_EXECUTED
    assert len(provider.calls_of(kind)) == 2  # the original and its one replay, nothing more

    provider._execute(provider.calls_of(kind)[0], "LATE")  # attempt 1 finally lands
    tick(h, 4)
    assert len(provider.calls_of(kind)) == 2 and provider.total_executions(kind) == 1


# ---------------------------------------------------------------- B. replay answers


def queued_replay(factory, kind: Op, *after: Write, **kw):  # type: ignore[no-untyped-def]
    """An uncertain write whose replay is queued but not sent (no lookup is possible)."""
    provider = ScriptedMockProvider(caps(idempotent=IDEMPOTENT_ALL, lookup=False))
    provider.script_writes(kind, Write.TIMEOUT_BEFORE_EXECUTION, *after)
    h = Harness.build(factory, provider=provider, **kw)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    tick(h)
    assert op_of(h, bid, kind).is_intent
    return h, bid


@pytest.mark.parametrize("answer", [Write.TRANSIENT, Write.UNAVAILABLE])
@pytest.mark.parametrize("kind", WRITES)
def test_a_not_executed_replay_leaves_the_operation_uncertain(
    session_factory: sessionmaker[Session], kind: Op, answer: Write
) -> None:
    h, bid = queued_replay(session_factory, kind, answer)
    tick(h)
    op = op_of(h, bid, kind)
    assert (op.operation.status, op.side_effect_certainty) == (St.TRANSIENT_FAILURE, C.MAYBE_EXECUTED)
    tick(h, 4)
    release_from_manual_review(lambda: uow(h), None, bid)
    tick(h, 4)
    assert len(h.provider.calls_of(kind)) == 2  # no self-retry, no second replay
    assert view(h, bid).booking.booking.status is S.RECONCILIATION_REQUIRED
    assert view(h, bid).booking.manual_review_reason
    assert_invariants(view(h, bid))


@pytest.mark.parametrize("kind", WRITES)
def test_release_never_resends_a_replayed_operation_labelled_not_executed(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    """A row relabelled by the previous code: parked, NOT_EXECUTED, but replayed."""
    h, bid = queued_replay(session_factory, kind)
    op_id = op_of(h, bid, kind).operation.id
    with h.factory() as s:
        s.execute(
            text(
                "UPDATE provider_operations SET status='TRANSIENT_FAILURE', "
                "side_effect_certainty='NOT_EXECUTED', manual_review_reason='retries exhausted' "
                "WHERE operation_id=:i"
            ),
            {"i": op_id},
        )
        s.commit()
    with uow(h) as u:
        assert not u.operations.release_manual_review(op_id, now=h.clock.now())


@pytest.mark.parametrize("kind", WRITES)
def test_a_queued_replay_is_not_sent_once_idempotency_is_withdrawn(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    h, bid = queued_replay(session_factory, kind)
    h.provider.capabilities = caps(lookup=False)
    tick(h, 3)
    assert len(h.provider.calls_of(kind)) == 1
    assert "idempoten" in (view(h, bid).booking.manual_review_reason or "")
    assert op_of(h, bid, kind).side_effect_certainty is C.MAYBE_EXECUTED
    assert [a.kind.value for a in view(h, bid).annotations].count("MANUAL_REVIEW_PARKED") == 1


# ---------------------------------------------------------------- C. stale answers


def overtaken(factory, kind: Op, old: Lookup, mode: str, dispatch_old: str = "before-resend"):  # type: ignore[no-untyped-def]
    """Lookup 1 is asked (or queued), lookup 2 queues a resend, then lookup 1 answers."""
    replaying = mode == "replay"
    provider = Hooked(caps(idempotent=IDEMPOTENT_ALL) if replaying else caps(**PROVING))
    provider.script_writes(kind, Write.TIMEOUT_BEFORE_EXECUTION)
    crash = CrashAt()
    budget = 1 if replaying else 3
    h = Harness.build(factory, provider=provider, crash=crash, max_lookup_attempts=budget)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    crash.name = "after_intent"
    h.clock.advance(minutes=10)
    with pytest.raises(SimulatedCrash):
        h.reconciliation.run_once()  # lookup 1 queued, unsent
    other = h.restart(max_lookup_attempts=budget)
    second = Lookup.LOOKUP_FAILED if replaying else Lookup.NOT_FOUND
    h.clock.advance(minutes=10)
    if dispatch_old == "before-resend":
        provider.script_lookups(old, second)
        provider.hook = other.reconciliation.run_once
        h.reconciliation.run_once()
    else:  # lookup 1 is dispatched only after the resend has been queued
        provider.script_lookups(second, old)
        other.reconciliation._reconcile(ReconciliationReport(), bid)
        assert op_of(h, bid, kind).is_intent
        h.dispatcher.dispatch(lookups(h, bid)[0].operation.id)
    return h, bid


STALE = [
    (Op.CREATE_TRIP, Lookup.FAILED, "absence"),
    (Op.CREATE_TRIP, Lookup.FAILED, "replay"),
    (Op.CREATE_TRIP, Lookup.PENDING, "replay"),
    (Op.CREATE_TRIP, Lookup.CONFIRMED, "replay"),
    (Op.INITIATE_CHECKOUT, Lookup.CONFIRMED, "replay"),
    (Op.INITIATE_CHECKOUT, Lookup.FAILED, "replay"),
]


@pytest.mark.parametrize("dispatch_old", ["before-resend", "after-resend"])
@pytest.mark.parametrize(("kind", "old", "mode"), STALE)
def test_an_overtaken_answer_has_no_effect_and_the_resend_proceeds(
    session_factory: sessionmaker[Session], kind: Op, old: Lookup, mode: str, dispatch_old: str
) -> None:
    h, bid = overtaken(session_factory, kind, old, mode, dispatch_old)

    assert view(h, bid).booking.booking.status is S.RECONCILIATION_REQUIRED
    assert view(h, bid).booking.manual_review_reason is None
    assert op_of(h, bid, kind).is_intent
    first = lookups(h, bid)[0]
    assert "changed" in first.response_summary["not_applied"]
    tick(h)
    assert len(h.provider.calls_of(kind)) == 2 and h.provider.total_executions(kind) == 1
    assert_invariants(view(h, bid))


@pytest.mark.parametrize("old", [Lookup.LOOKUP_FAILED, Lookup.NOT_FOUND, Lookup.TIMEOUT])
def test_an_overtaken_inconclusive_answer_spends_no_budget_and_parks_nothing(
    session_factory: sessionmaker[Session], old: Lookup
) -> None:
    h, bid = overtaken(session_factory, Op.CREATE_TRIP, old, "replay")
    booking = view(h, bid).booking
    assert booking.manual_review_reason is None and booking.reconcile_attempts == 0
    assert op_of(h, bid, Op.CREATE_TRIP).is_intent


@pytest.mark.parametrize("change", ["in-flight", "uncertain-again", "succeeded"])
def test_a_later_attempt_makes_the_earlier_question_stale(
    session_factory: sessionmaker[Session], change: str
) -> None:
    provider = Hooked(caps(idempotent=IDEMPOTENT_ALL))
    provider.script_writes(Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION)
    h, bid = start(session_factory, provider, Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION)
    provider.script_lookups(Lookup.FAILED)
    op_id = op_of(h, bid, Op.CREATE_TRIP).operation.id

    def move_the_subject() -> None:
        with uow(h) as u:
            u.bookings.get_for_update(bid)
            now = u.now()
            assert u.operations.rearm(
                op_id, now=now, next_attempt_at=now, certainty=C.MAYBE_EXECUTED, note={"kind": "REPLAY"}
            )
        with uow(h) as u:
            now = u.now()
            claimed = u.operations.claim(op_id, now=now, lease_expires_at=now + timedelta(minutes=5))
            assert claimed is not None
        if change != "in-flight":
            with uow(h) as u:
                u.bookings.get_for_update(bid)
                ok = change == "succeeded"
                assert u.operations.record_result(
                    op_id,
                    expected_attempt=claimed.attempt_count,
                    now=u.now(),
                    status=St.SUCCEEDED if ok else St.TIMEOUT,
                    certainty=C.EXECUTED if ok else C.MAYBE_EXECUTED,
                    provider_reference="TRIP-9" if ok else None,
                )

    provider.hook = move_the_subject
    tick(h)
    assert view(h, bid).booking.booking.status is S.RECONCILIATION_REQUIRED
    assert "changed" in lookups(h, bid)[0].response_summary["not_applied"]


def test_a_lookup_with_no_record_of_what_it_asked_about_is_ignored(
    session_factory: sessionmaker[Session],
) -> None:
    """A lookup claimed by the previous code has no snapshot: fail closed."""
    provider = Hooked(caps())
    provider.script_lookups(Lookup.FAILED)
    h, bid = start(session_factory, provider, Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION)

    def forget() -> None:
        with h.factory() as s:
            s.execute(text("UPDATE provider_operations SET response_summary = '{}' WHERE operation_type = 'QUERY_STATUS'"))
            s.commit()

    provider.hook = forget
    tick(h)
    assert view(h, bid).booking.booking.status is S.RECONCILIATION_REQUIRED


@pytest.mark.parametrize("status", [S.CONFIRMED, S.FAILED])
def test_an_answer_for_a_finished_booking_cannot_park_it(
    session_factory: sessionmaker[Session], status: S
) -> None:
    provider = Hooked(caps(scoped=False))
    provider.script_lookups(Lookup.FAILED)
    h, bid = start(
        session_factory, provider, Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION, max_lookup_attempts=1
    )
    provider.hook = lambda: set_status(h, bid, status)
    tick(h)
    booking = view(h, bid).booking
    assert booking.booking.status is status and booking.manual_review_reason is None


# ---------------------------------------------------------------- D. the send guard

ELIGIBLE = {
    Op.CREATE_TRIP: {S.CREATED, S.RECONCILIATION_REQUIRED},
    Op.INITIATE_CHECKOUT: {S.CHECKOUT_INITIATED, S.RECONCILIATION_REQUIRED},
}


def queued_write(h: Harness, kind: Op, key: str):  # type: ignore[no-untyped-def]
    bid = h.new_booking(key)
    if kind is Op.CREATE_TRIP:
        return bid, h.orchestrator._open_trip_intent(bid)
    h.orchestrator.advance(bid, max_steps=1)
    return bid, h.orchestrator._open_checkout_intent(bid)


@pytest.mark.parametrize("status", list(S))
@pytest.mark.parametrize("kind", WRITES)
def test_the_listing_and_the_claim_agree_on_every_booking_status(
    session_factory: sessionmaker[Session], kind: Op, status: S
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid, op_id = queued_write(h, kind, "k")
    set_status(h, bid, status)
    sent = len(h.provider.calls)
    with uow(h) as u:
        listed = [o.operation.id for o in u.operations.list_dispatchable(u.now(), 10)]
    outcome = h.dispatcher.dispatch(op_id).outcome

    assert (op_id in listed) is (status in ELIGIBLE[kind])
    if status not in ELIGIBLE[kind]:
        assert outcome is DispatchOutcome.NOT_CLAIMED and len(h.provider.calls) == sent
        assert op_of(h, bid, kind).is_intent


@pytest.mark.parametrize("status", [S.CONFIRMED, S.FAILED, S.CANCELLED])
def test_advance_and_recovery_send_nothing_for_a_finished_booking(
    session_factory: sessionmaker[Session], status: S
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid, _ = queued_write(h, Op.CREATE_TRIP, "k")
    set_status(h, bid, status)
    h.orchestrator.advance(bid)
    tick(h, 2)
    assert h.provider.calls == []


@pytest.mark.parametrize("kind", WRITES)
def test_ineligible_writes_cannot_starve_eligible_ones(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    blocked = []
    for i in range(5):  # all older than the eligible one
        bid, op_id = queued_write(h, kind, f"blocked-{i}")
        set_status(h, bid, S.FAILED)
        blocked.append(op_id)
        h.clock.advance(seconds=1)
    good, _ = queued_write(h, kind, "good")
    sent = len(h.provider.calls_of(kind))

    report = h.reconciliation.run_once(limit=1)

    assert report.intents_dispatched == 1
    assert [c.booking_id for c in h.provider.calls_of(kind)[sent:]] == [good]


def test_queued_lookups_are_listed_whatever_the_booking_status(
    session_factory: sessionmaker[Session],
) -> None:
    crash = CrashAt()
    provider = ScriptedMockProvider(caps())
    h, bid = start(session_factory, provider, Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION, crash=crash)
    crash.name = "after_intent"
    h.clock.advance(minutes=10)
    with pytest.raises(SimulatedCrash):
        h.reconciliation.run_once()
    with uow(h) as u:
        assert [o.operation.type for o in u.operations.list_dispatchable(u.now(), 10)] == [Op.QUERY_STATUS]


# ---------------------------------------------------------------- concurrency


def wait_for_blocked_backend(factory: sessionmaker[Session]) -> None:
    sql = text(
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE datname = current_database() AND wait_event_type = 'Lock'"
    )
    for _ in range(500):
        with factory() as s:
            if s.execute(sql).scalar_one():
                return
        Event().wait(0.01)
    raise AssertionError("nothing is waiting for a lock")


@pytest.mark.parametrize("status", [S.FAILED, S.CONFIRMED])
def test_a_claim_waits_for_an_uncommitted_status_change_and_then_refuses(
    session_factory: sessionmaker[Session], status: S
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid, op_id = queued_write(h, Op.CREATE_TRIP, "k")
    with ThreadPoolExecutor(1) as pool:
        with h.factory() as s:
            s.execute(
                text("UPDATE booking_transactions SET status=:s WHERE transaction_id=:i"),
                {"s": status.value, "i": bid},
            )
            future = pool.submit(h.dispatcher.dispatch, op_id)
            wait_for_blocked_backend(session_factory)
            s.commit()
        assert future.result(timeout=30).outcome is DispatchOutcome.NOT_CLAIMED
    assert h.provider.calls == []


def test_a_resend_claim_waits_for_a_failing_answer_being_recorded(
    session_factory: sessionmaker[Session],
) -> None:
    """Answer first: the booking fails under the lock, and the waiting claim then refuses."""
    provider = ScriptedMockProvider(caps(idempotent=IDEMPOTENT_ALL))
    h, bid = start(session_factory, provider, Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION)
    trip = op_of(h, bid, Op.CREATE_TRIP).operation.id
    recording, release = Event(), Event()

    def pause(name: str) -> None:
        if name == "before_commit_record":
            recording.set()
            assert release.wait(30)

    provider.script_lookups(Lookup.FAILED)
    h.dispatcher._checkpoint = pause
    with ThreadPoolExecutor(2) as pool:
        h.clock.advance(minutes=10)
        answer = pool.submit(h.reconciliation.run_once)
        assert recording.wait(30)
        claim = pool.submit(h.restart().dispatcher.dispatch, trip)
        release.set()
        answer.result(timeout=30)
        assert claim.result(timeout=30).outcome is DispatchOutcome.NOT_CLAIMED
    assert view(h, bid).booking.booking.status is S.FAILED
    assert len(provider.calls_of(Op.CREATE_TRIP)) == 1


@pytest.mark.parametrize("kind", WRITES)
def test_many_dispatchers_send_a_queued_replay_once(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    h, bid = queued_replay(session_factory, kind)
    op_id = op_of(h, bid, kind).operation.id
    results = run_concurrently([lambda: h.restart().dispatcher.dispatch(op_id) for _ in range(12)])
    assert [r.outcome for r in results].count(DispatchOutcome.RECORDED) == 1  # type: ignore[union-attr]
    assert len(h.provider.calls_of(kind)) == 2


def test_racing_old_answers_and_resends_never_send_for_a_finished_booking(
    session_factory: sessionmaker[Session],
) -> None:
    for i in range(20):
        provider = ScriptedMockProvider(caps(idempotent=IDEMPOTENT_ALL))
        provider.script_writes(Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION)
        h = Harness.build(session_factory, provider=provider, max_lookup_attempts=1)
        bid = h.new_booking(f"race-{i}")
        h.orchestrator.advance(bid)
        provider.script_lookups(Lookup.FAILED, Lookup.LOOKUP_FAILED)
        h.clock.advance(minutes=10)
        workers = [h.restart(max_lookup_attempts=1) for _ in range(3)]
        errors = run_concurrently([w.reconciliation.run_once for w in workers])
        assert not [e for e in errors if isinstance(e, BaseException)]
        tick(h, 2)
        booking = view(h, bid)
        if booking.booking.booking.status is S.FAILED:
            assert len([c for c in provider.calls_of(Op.CREATE_TRIP) if c.booking_id == bid]) == 1
        assert_invariants(booking)


def test_an_answer_waits_for_an_uncommitted_resend_claim_and_is_then_stale(
    session_factory: sessionmaker[Session],
) -> None:
    """Claim first: the answer blocks on the booking lock and then sees the newer attempt."""
    provider = Hooked(caps(idempotent=IDEMPOTENT_ALL))
    h, bid = start(session_factory, provider, Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION)
    op_id = op_of(h, bid, Op.CREATE_TRIP).operation.id
    asked, deliver = Event(), Event()

    def hold_answer() -> None:
        asked.set()
        assert deliver.wait(30)

    provider.script_lookups(Lookup.FAILED)
    provider.hook = hold_answer
    with ThreadPoolExecutor(1) as pool:
        h.clock.advance(minutes=10)
        answer = pool.submit(h.reconciliation.run_once)
        assert asked.wait(30)
        with uow(h) as u:
            u.bookings.get_for_update(bid)
            now = u.now()
            assert u.operations.rearm(
                op_id, now=now, next_attempt_at=now, certainty=C.MAYBE_EXECUTED, note={"kind": "REPLAY"}
            )
            assert u.operations.claim(op_id, now=now, lease_expires_at=now + timedelta(minutes=5))
            deliver.set()
            wait_for_blocked_backend(session_factory)
            assert not answer.done()
        answer.result(timeout=30)
    assert view(h, bid).booking.booking.status is S.RECONCILIATION_REQUIRED
    assert "changed" in lookups(h, bid)[0].response_summary["not_applied"]


@pytest.mark.parametrize("kind", WRITES)
def test_a_rejected_replay_does_not_fail_the_booking(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    """A rejection of the replay says nothing about the attempt before it."""
    h, bid = queued_replay(session_factory, kind, Write.REJECT)
    tick(h)
    op = op_of(h, bid, kind)
    assert (op.operation.status, op.side_effect_certainty) == (St.UNKNOWN, C.MAYBE_EXECUTED)
    assert view(h, bid).booking.booking.status is S.RECONCILIATION_REQUIRED
    tick(h, 4)
    assert view(h, bid).booking.manual_review_reason
    assert len(h.provider.calls_of(kind)) == 2
    assert_invariants(view(h, bid))
