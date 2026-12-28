"""Closing hardening step 2.

- A lookup's FAILED never fails a replayed write: an earlier attempt may still execute.
- No booking becomes terminal while a write may still be sent or executed, unless evidence rules
  it out. (This cannot stop a worker that paused after claiming from sending later.)
- Write types Atlas does not support are never sent, and park their booking deterministically.
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Event

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.dispatcher import DispatchOutcome
from atlas.application.interpreter import DecisionContext, decide
from atlas.application.manual_review import release_from_manual_review
from atlas.application.provider import ProviderRequest, ProviderResponse, SideEffectCertainty as C
from atlas.application.retry import ExponentialBackoff
from atlas.domain.models import (
    ProviderOperation,
    ProviderOperationStatus as St,
    ProviderOperationType as Op,
    ReportedState as RS,
)
from atlas.domain.states import BookingStatus as S, TERMINAL_STATES
from atlas.infrastructure.db.errors import UnresolvedWriteError
from atlas.infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from atlas.infrastructure.providers.mock import Lookup, ScriptedMockProvider, Write
from tests.harness import IDEMPOTENT_ALL, Harness, SimulatedCrash, assert_invariants, caps

WRITES = [Op.CREATE_TRIP, Op.INITIATE_CHECKOUT]
UNSUPPORTED = [Op.CONFIRM_BOOKING, Op.CANCEL_BOOKING]
TERMINAL = sorted(TERMINAL_STATES)


def uow(h: Harness) -> SqlAlchemyUnitOfWork:
    return SqlAlchemyUnitOfWork(h.factory, h.clock)


def view(h: Harness, bid):  # type: ignore[no-untyped-def]
    return h.orchestrator.get_status(bid)


def status(h: Harness, bid) -> S:  # type: ignore[no-untyped-def]
    return view(h, bid).booking.booking.status


def op_of(h: Harness, bid, kind: Op):  # type: ignore[no-untyped-def]
    return next(o for o in view(h, bid).operations if o.operation.type is kind)


def tick(h: Harness, passes: int = 1) -> None:
    for _ in range(passes):
        h.clock.advance(minutes=10)
        h.reconciliation.run_once()


def queued(factory, kind: Op, provider: ScriptedMockProvider | None = None, key: str = "k1"):  # type: ignore[no-untyped-def]
    h = Harness.build(factory, provider=provider or ScriptedMockProvider(caps()))
    bid = h.new_booking(key)
    if kind is Op.CREATE_TRIP:
        return h, bid, h.orchestrator._open_trip_intent(bid)
    h.orchestrator.advance(bid, max_steps=1)
    return h, bid, h.orchestrator._open_checkout_intent(bid)


def claim(h: Harness, op_id):  # type: ignore[no-untyped-def]
    with uow(h) as u:
        now = u.now()
        got = u.operations.claim(op_id, now=now, lease_expires_at=now + h.dispatcher.lease_duration)
    assert got is not None
    return got


def force(h: Harness, bid, target: S, ruled_out=None) -> None:  # type: ignore[no-untyped-def]
    """Any writer of a terminal status, bypassing the domain's evidence rules."""
    with uow(h) as u:
        sb = u.bookings.get_for_update(bid)
        assert sb is not None
        moved = sb.booking.model_copy(update={"status": target, "version": sb.booking.version + 1})
        u.bookings.update(moved, expected_version=sb.booking.version, ruled_out=ruled_out)


def force_without_locking(h: Harness, bid, target: S) -> None:  # type: ignore[no-untyped-def]
    with uow(h) as u:
        sb = u.bookings.get(bid)
        assert sb is not None
        moved = sb.booking.model_copy(update={"status": target, "version": sb.booking.version + 1})
        u.bookings.update(moved, expected_version=sb.booking.version)


def refused(h: Harness, bid, ruled_out=None) -> None:  # type: ignore[no-untyped-def]
    before = status(h, bid)
    for target in TERMINAL:
        with pytest.raises(UnresolvedWriteError):
            force(h, bid, target, ruled_out)
    assert status(h, bid) is before


# ---------------------------------------------------------------- replayed writes and FAILED


def replayed(factory, kind: Op, answer: Write):  # type: ignore[no-untyped-def]
    """Attempt 1 unanswered, lookups exhausted, attempt 2 answers `answer`."""
    provider = ScriptedMockProvider(caps(idempotent=IDEMPOTENT_ALL))
    provider.script_writes(kind, Write.TIMEOUT_BEFORE_EXECUTION, answer)
    # scripted now: a lookup can follow the replay within the same pass
    provider.script_lookups(*[Lookup.LOOKUP_FAILED] * 3, *[Lookup.FAILED] * 8)
    h = Harness.build(factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    for _ in range(6):
        if len(provider.calls_of(kind)) == 2:
            break
        tick(h)
    assert len(provider.calls_of(kind)) == 2
    return h, bid


REPLAY_ANSWERS = [Write.TIMEOUT_BEFORE_EXECUTION, Write.TRANSIENT, Write.REJECT]


@pytest.mark.parametrize(
    ("kind", "answer"),
    [(k, a) for k in WRITES for a in REPLAY_ANSWERS] + [(Op.INITIATE_CHECKOUT, Write.SUCCESS)],
)
def test_a_failed_lookup_never_fails_a_replayed_write(
    session_factory: sessionmaker[Session], kind: Op, answer: Write
) -> None:
    h, bid = replayed(session_factory, kind, answer)
    before = h.provider.total_executions(kind)
    tick(h, 6)

    assert status(h, bid) is S.RECONCILIATION_REQUIRED
    assert view(h, bid).booking.manual_review_reason
    assert len(h.provider.calls_of(kind)) == 2
    lookup = [o for o in view(h, bid).operations if o.operation.type is Op.QUERY_STATUS][-1]
    assert "replayed" in lookup.response_summary["not_applied"]

    if answer is not Write.SUCCESS:  # attempt 1, still on its way, now executes
        h.provider._execute(h.provider.calls_of(kind)[0], "LATE")
        tick(h, 2)
        assert h.provider.total_executions(kind) == before + 1
        assert status(h, bid) not in TERMINAL_STATES
    assert_invariants(view(h, bid))


@pytest.mark.parametrize(
    ("booking", "subject"),
    [
        (S.AWAITING_CONFIRMATION, Op.INITIATE_CHECKOUT),
        (S.RECONCILIATION_REQUIRED, Op.INITIATE_CHECKOUT),
        (S.RECONCILIATION_REQUIRED, Op.CREATE_TRIP),
    ],
)
@pytest.mark.parametrize("was_replayed", [True, False])
def test_every_failed_branch_depends_on_the_write_never_having_been_replayed(
    booking: S, subject: Op, was_replayed: bool
) -> None:
    policy = ExponentialBackoff(3, timedelta(seconds=1), timedelta(seconds=8))
    ctx = DecisionContext(
        op_type=Op.QUERY_STATUS,
        booking_status=booking,
        attempts_in_round=1,
        capabilities=caps(),
        write_policy=policy,
        lookup_policy=policy,
        poll_interval=timedelta(seconds=30),
        subject_type=subject,
        subject_replayed=was_replayed,
        subject_uncertain=True,
        subject_request_id="W",
        subject_named=True,
    )
    response = ProviderResponse(St.SUCCEEDED, reported_state=RS.FAILED, subject_request_id="W")
    target = decide(ctx, response).effects.target
    assert target is (None if was_replayed else S.FAILED)


@pytest.mark.parametrize("kind", WRITES)
def test_a_write_never_replayed_still_fails_on_a_failed_lookup(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    provider = ScriptedMockProvider(caps())
    provider.script_writes(kind, Write.TIMEOUT_BEFORE_EXECUTION)
    provider.script_lookups(Lookup.FAILED)
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    tick(h)
    assert status(h, bid) is S.FAILED


@pytest.mark.parametrize("kind", WRITES)
def test_a_stalled_worker_cannot_execute_behind_a_terminal_booking(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    """The worker claims, pauses past its lease, and sends after recovery replayed the write.
    It still sends (that race cannot be closed here); the booking must not have been finalised."""
    provider = ScriptedMockProvider(caps(idempotent=IDEMPOTENT_ALL))
    h, bid, op_id = queued(session_factory, kind, provider)
    other = h.restart()

    def recover(name: str) -> None:
        if name != "after_claim":
            return
        h.dispatcher._checkpoint = lambda _: None
        provider.script_writes(kind, Write.TIMEOUT_BEFORE_EXECUTION)
        provider.script_lookups(*[Lookup.LOOKUP_FAILED] * 3, *[Lookup.FAILED] * 6)
        tick(other, 10)
        assert len(provider.calls_of(kind)) == 1  # the replay; the stalled send has not happened

    h.dispatcher._checkpoint = recover
    assert h.dispatcher.dispatch(op_id).outcome is DispatchOutcome.DISCARDED_LATE

    assert len(provider.calls_of(kind)) == 2 and provider.total_executions(kind) == 1
    assert status(h, bid) is S.RECONCILIATION_REQUIRED
    assert view(h, bid).booking.manual_review_reason


# ---------------------------------------------------------------- no terminal state over an open write


@pytest.mark.parametrize("kind", WRITES)
def test_an_active_claim_blocks_terminal_states(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    h, bid, op_id = queued(session_factory, kind)
    claim(h, op_id)
    refused(h, bid)
    refused(h, bid, ruled_out=op_id)  # nothing can rule out an attempt that is in flight


@pytest.mark.parametrize("kind", WRITES)
def test_an_expired_lease_is_not_proof_that_nothing_was_sent(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    h, bid, op_id = queued(session_factory, kind)
    claim(h, op_id)
    h.clock.advance(minutes=10)
    refused(h, bid)  # not yet expired by recovery
    assert h.dispatcher.expire_orphan(op_id)
    refused(h, bid)
    force(h, bid, S.FAILED, ruled_out=op_id)  # evidence about this write does rule it out
    assert status(h, bid) is S.FAILED


@pytest.mark.parametrize("kind", WRITES)
def test_a_replayed_write_blocks_terminal_states_even_with_evidence(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    provider = ScriptedMockProvider(caps(idempotent=IDEMPOTENT_ALL, lookup=False))
    provider.script_writes(kind, Write.TIMEOUT_BEFORE_EXECUTION)
    h, bid, op_id = queued(session_factory, kind, provider)
    h.dispatcher.dispatch(op_id)
    tick(h)  # replay queued, unsent
    assert op_of(h, bid, kind).is_intent
    refused(h, bid)
    refused(h, bid, ruled_out=op_id)


@pytest.mark.parametrize("kind", WRITES)
def test_an_old_replay_labelled_not_executed_still_blocks(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    """Rows written before replay answers stayed uncertain."""
    h, bid, op_id = queued(session_factory, kind)
    with h.factory() as s:
        s.execute(
            text(
                "UPDATE provider_operations SET status='TRANSIENT_FAILURE', "
                "side_effect_certainty='NOT_EXECUTED', "
                "response_summary='{\"rearms\": [{\"kind\": \"REPLAY\"}]}' WHERE operation_id=:i"
            ),
            {"i": op_id},
        )
        s.commit()
    refused(h, bid)
    refused(h, bid, ruled_out=op_id)


@pytest.mark.parametrize("kind", WRITES)
def test_parking_does_not_make_an_unresolved_write_safe(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    provider = ScriptedMockProvider(caps(lookup=False))
    provider.script_writes(kind, Write.TIMEOUT_BEFORE_EXECUTION)
    h, bid, op_id = queued(session_factory, kind, provider)
    h.dispatcher.dispatch(op_id)
    tick(h, 2)
    assert view(h, bid).booking.manual_review_reason
    refused(h, bid)


@pytest.mark.parametrize("kind", WRITES)
def test_writes_that_provably_did_not_execute_allow_terminal_states(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    provider = ScriptedMockProvider(caps())
    provider.script_writes(kind, *[Write.TRANSIENT] * 3)
    h, bid, op_id = queued(session_factory, kind, provider)
    for _ in range(3):  # ends parked, NOT_EXECUTED
        h.clock.advance(minutes=1)
        h.dispatcher.dispatch(op_id)
    assert op_of(h, bid, kind).manual_review_reason
    force(h, bid, S.FAILED)
    assert status(h, bid) is S.FAILED


@pytest.mark.parametrize("kind", WRITES)
def test_a_never_claimed_intent_allows_terminal_states(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    h, bid, _ = queued(session_factory, kind)
    force(h, bid, S.FAILED)


@pytest.mark.parametrize("kind", WRITES)
def test_authoritative_absence_after_expiry_still_resolves_the_booking(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    provider = ScriptedMockProvider(caps(authoritative=True, finality=timedelta(seconds=1)))
    h, bid, op_id = queued(session_factory, kind, provider)

    def die(name: str) -> None:
        if name == "after_claim":
            raise SimulatedCrash(name)

    h.dispatcher._checkpoint = die
    with pytest.raises(SimulatedCrash):
        h.dispatcher.dispatch(op_id)  # claimed, never sent
    h.dispatcher._checkpoint = lambda _: None
    provider.script_lookups(Lookup.NOT_FOUND)
    tick(h)
    tick(h)
    if kind is Op.INITIATE_CHECKOUT:
        assert status(h, bid) is S.FAILED
    else:  # proven absent, so sent again, safely
        assert provider.total_executions(Op.CREATE_TRIP) == 1
    assert_invariants(view(h, bid))


@pytest.mark.parametrize("kind", WRITES)
def test_a_direct_rejection_still_fails_the_booking(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    provider = ScriptedMockProvider(caps())
    provider.script_writes(kind, Write.REJECT)
    h, bid, op_id = queued(session_factory, kind, provider)
    h.dispatcher.dispatch(op_id)
    assert status(h, bid) is S.FAILED


def test_a_terminal_write_waits_for_an_uncommitted_claim_and_then_refuses(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid, op_id = queued(session_factory, Op.CREATE_TRIP)
    waiting = text(
        "SELECT count(*) FROM pg_stat_activity "
        "WHERE datname = current_database() AND wait_event_type = 'Lock'"
    )
    with ThreadPoolExecutor(1) as pool:
        with uow(h) as u:
            now = u.now()
            assert u.operations.claim(op_id, now=now, lease_expires_at=now + timedelta(minutes=5))
            future = pool.submit(force_without_locking, h, bid, S.CANCELLED)
            for _ in range(500):
                with h.factory() as s:
                    if s.execute(waiting).scalar_one():
                        break
                Event().wait(0.01)
            assert not future.done()
        with pytest.raises(UnresolvedWriteError):
            future.result(timeout=30)
    assert status(h, bid) is S.CREATED


# ---------------------------------------------------------------- unsupported write types


def add_unsupported(h: Harness, bid, kind: Op):  # type: ignore[no-untyped-def]
    op = ProviderOperation(
        booking_id=bid, type=kind, status=St.PENDING, idempotency_key=f"{bid}:{kind}",
        created_at=h.clock.now(),
    )
    with uow(h) as u:
        u.operations.add(op)
    return op.id


def assert_parked_unsent(h: Harness, bid, kind: Op, calls: int) -> None:  # type: ignore[no-untyped-def]
    op = op_of(h, bid, kind)
    assert op.is_intent and op.attempt_count == 0
    assert "unsupported" in (view(h, bid).booking.manual_review_reason or "")
    assert [a.kind.value for a in view(h, bid).annotations].count("MANUAL_REVIEW_PARKED") == 1
    assert len([c for c in h.provider.calls if c.booking_id == bid]) == calls


def calls_for(h: Harness, bid) -> int:  # type: ignore[no-untyped-def]
    return len([c for c in h.provider.calls if c.booking_id == bid])


@pytest.mark.parametrize("kind", UNSUPPORTED)
def test_dispatching_an_unsupported_write_parks_and_sends_nothing(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid = h.new_booking()
    op_id = add_unsupported(h, bid, kind)
    with uow(h) as u:
        now = u.now()
        assert u.operations.claim(op_id, now=now, lease_expires_at=now + timedelta(minutes=1)) is None
    for _ in range(2):
        assert h.dispatcher.dispatch(op_id).outcome is DispatchOutcome.UNSUPPORTED
    assert_parked_unsent(h, bid, kind, calls=0)


@pytest.mark.parametrize("kind", UNSUPPORTED)
@pytest.mark.parametrize("route", ["advance", "run_once"])
@pytest.mark.parametrize("stage", ["created", "trip_created", "awaiting"])
def test_a_queued_unsupported_write_parks_its_booking_without_errors(
    session_factory: sessionmaker[Session], kind: Op, route: str, stage: str
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()), min_idle=timedelta(0))
    bid = h.new_booking("target")
    if stage != "created":
        h.orchestrator.advance(bid, max_steps=1 if stage == "trip_created" else 2)
    add_unsupported(h, bid, kind)
    other = h.new_booking("other")
    before, sent = status(h, bid), calls_for(h, bid)

    if route == "advance":
        h.orchestrator.advance(bid)
        h.orchestrator.advance(other)
    else:
        h.clock.advance(minutes=10)
        report = h.reconciliation.run_once()
        assert report.failed == 0

    assert status(h, bid) is before
    assert_parked_unsent(h, bid, kind, calls=sent)
    assert status(h, other) is not S.CREATED  # unrelated bookings proceed


@pytest.mark.parametrize("kind", UNSUPPORTED)
def test_releasing_an_unsupported_write_parks_it_again(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid = h.new_booking()
    add_unsupported(h, bid, kind)
    h.orchestrator.advance(bid)
    release_from_manual_review(lambda: uow(h), None, bid)
    h.orchestrator.advance(bid)
    assert "unsupported" in (view(h, bid).booking.manual_review_reason or "")
    assert h.provider.calls == []


@pytest.mark.parametrize("opener", ["_open_trip_intent", "_open_checkout_intent"])
def test_no_write_intent_is_added_beside_a_pending_one(
    session_factory: sessionmaker[Session], opener: str
) -> None:
    """A write queued between advance() reading and opening must not raise."""
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid = h.new_booking()
    if opener == "_open_checkout_intent":
        h.orchestrator.advance(bid, max_steps=1)
    add_unsupported(h, bid, Op.CANCEL_BOOKING)
    assert getattr(h.orchestrator, opener)(bid) is None


@pytest.mark.parametrize("kind", UNSUPPORTED)
def test_the_provider_call_refuses_unsupported_types_instead_of_looking_up(
    session_factory: sessionmaker[Session], kind: Op
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    request = ProviderRequest(operation_type=kind, provider_request_id="x", booking_id=h.new_booking())
    with pytest.raises(ValueError):
        h.dispatcher._call(request)
    assert h.provider.calls == []
