from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.dispatcher import DispatchOutcome, apply_transition
from atlas.application.manual_review import release_from_manual_review
from atlas.application.orchestrator import BookingNotFound, BookingView
from atlas.application.provider import SideEffectCertainty as C
from atlas.domain.models import (
    ProviderOperationStatus as St,
    ProviderOperationType as Op,
    ReportedState as RS,
)
from atlas.domain.states import BookingStatus as S
from atlas.domain.transitions import InvalidTransitionError
from atlas.infrastructure.db.engine import session_scope
from atlas.infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from atlas.infrastructure.providers.mock import Lookup, ScriptedMockProvider, Write
from tests.harness import Harness, assert_invariants, caps
from tests.integration.helpers import counts


def op_of(view: BookingView, type_: Op):  # type: ignore[no-untyped-def]
    found = [o for o in view.operations if o.operation.type is type_]
    assert found, f"no {type_} operation"
    return found[-1] if len(found) == 1 else found


def statuses(view: BookingView) -> list[S]:
    return [e.event.to_status for e in view.events]


# ---- normal workflow --------------------------------------------------------------


def test_normal_booking_workflow(harness: Harness) -> None:
    bid = harness.new_booking()
    view = harness.orchestrator.advance(bid)

    assert view.booking.booking.status is S.CONFIRMED
    assert statuses(view) == [
        S.CREATED, S.TRIP_CREATED, S.CHECKOUT_INITIATED, S.AWAITING_CONFIRMATION, S.CONFIRMED
    ]
    trip, checkout, lookup = (op_of(view, t) for t in (Op.CREATE_TRIP, Op.INITIATE_CHECKOUT, Op.QUERY_STATUS))
    assert trip.operation.status is St.SUCCEEDED and trip.operation.provider_reference
    assert checkout.operation.status is St.SUCCEEDED
    assert lookup.operation.status is St.SUCCEEDED and lookup.operation.reported_state is RS.CONFIRMED
    assert lookup.subject_operation_id == checkout.operation.id
    # the confirming event references the lookup that proved it
    assert view.events[-1].event.provider_operation_id == lookup.operation.id
    # each write executed exactly once; every operation was persisted before it was sent
    assert harness.provider.executions_of(trip.operation.idempotency_key) == 1
    assert harness.provider.executions_of(checkout.operation.idempotency_key) == 1
    assert all(o.attempt_count == 1 for o in view.operations)
    assert view.booking.provider_reference == checkout.operation.provider_reference
    assert_invariants(view)


def test_create_booking_is_idempotent_and_calls_no_provider(harness: Harness) -> None:
    a = harness.orchestrator.create_booking(idempotency_key="k", payload={"a": 1})
    b = harness.orchestrator.create_booking(idempotency_key="k", payload={"a": 1})
    assert a.created and not b.created and a.stored.booking.id == b.stored.booking.id
    assert harness.provider.calls == []
    assert counts(harness.factory)["operations"] == 0


def test_get_status_and_unknown_booking(harness: Harness) -> None:
    bid = harness.new_booking()
    view = harness.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.CREATED and view.operations == []
    with pytest.raises(BookingNotFound):
        harness.orchestrator.get_status(uuid4())
    with pytest.raises(BookingNotFound):
        harness.orchestrator.advance(uuid4())


def test_advancing_a_finished_booking_is_a_no_op(harness: Harness) -> None:
    bid = harness.new_booking()
    first = harness.orchestrator.advance(bid)
    calls = len(harness.provider.calls)
    again = harness.orchestrator.advance(bid)
    assert len(harness.provider.calls) == calls
    assert again.booking.booking.version == first.booking.booking.version


# ---- delayed confirmation ----------------------------------------------------------


def test_successful_pending_lookup_does_not_confirm_the_booking(
    session_factory: sessionmaker[Session],
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(confirm_after_polls=2))
    bid = h.new_booking()

    view = h.orchestrator.advance(bid)
    assert view.booking.booking.status is S.AWAITING_CONFIRMATION
    first = op_of(view, Op.QUERY_STATUS)
    assert first.operation.status is St.SUCCEEDED  # the lookup itself worked...
    assert first.operation.reported_state is RS.PENDING  # ...but reported PENDING
    assert view.booking.next_action_at == h.clock.now() + timedelta(seconds=30)

    # not due yet: no further lookup
    calls = len(h.provider.calls_of(Op.QUERY_STATUS))
    assert h.orchestrator.advance(bid).booking.booking.status is S.AWAITING_CONFIRMATION
    assert len(h.provider.calls_of(Op.QUERY_STATUS)) == calls

    h.clock.advance(seconds=31)
    assert h.orchestrator.advance(bid).booking.booking.status is S.AWAITING_CONFIRMATION  # 2nd PENDING
    h.clock.advance(seconds=31)
    view = h.orchestrator.advance(bid)
    assert view.booking.booking.status is S.CONFIRMED
    lookups = op_of(view, Op.QUERY_STATUS)
    assert [o.operation.reported_state for o in lookups] and len(lookups) == 3
    assert sorted(o.operation.reported_state.value for o in lookups) == ["CONFIRMED", "PENDING", "PENDING"]
    assert_invariants(view)


def test_delayed_confirmation_is_completed_by_reconciliation_run(
    session_factory: sessionmaker[Session],
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(confirm_after_polls=1))
    bid = h.new_booking()
    assert h.orchestrator.advance(bid).booking.booking.status is S.AWAITING_CONFIRMATION
    h.clock.advance(seconds=31)
    report = h.reconciliation.run_once()
    assert report.bookings_examined == 1
    assert h.orchestrator.get_status(bid).booking.booking.status is S.CONFIRMED


def test_lookup_reporting_failed_fails_the_booking_with_evidence(harness: Harness) -> None:
    harness.provider.script_lookups(Lookup.FAILED)
    view = harness.orchestrator.advance(harness.new_booking())
    assert view.booking.booking.status is S.FAILED
    lookup = op_of(view, Op.QUERY_STATUS)
    assert lookup.operation.reported_state is RS.FAILED
    assert view.events[-1].event.provider_operation_id == lookup.operation.id
    assert_invariants(view)


# ---- definitive rejection -------------------------------------------------------------


@pytest.mark.parametrize("step", [Op.CREATE_TRIP, Op.INITIATE_CHECKOUT])
def test_definitive_rejection_fails_with_evidence(harness: Harness, step: Op) -> None:
    harness.provider.script_writes(step, Write.REJECT)
    view = harness.orchestrator.advance(harness.new_booking())
    assert view.booking.booking.status is S.FAILED
    rejected = op_of(view, step)
    assert rejected.operation.status is St.REJECTED and rejected.side_effect_certainty is C.EXECUTED
    assert view.events[-1].event.provider_operation_id == rejected.operation.id
    assert harness.provider.total_executions(step) == 0
    if step is Op.CREATE_TRIP:
        assert harness.provider.calls_of(Op.INITIATE_CHECKOUT) == []
    assert_invariants(view)


# ---- transient failures: provably not executed -> retry the same operation ------------


@pytest.mark.parametrize("behaviour", [Write.TRANSIENT, Write.UNAVAILABLE])
def test_transient_failure_is_retried_with_backoff_without_a_new_operation(
    harness: Harness, behaviour: Write
) -> None:
    harness.provider.script_writes(Op.CREATE_TRIP, behaviour, behaviour)  # then SUCCESS
    bid = harness.new_booking()

    view = harness.orchestrator.advance(bid)
    trip = op_of(view, Op.CREATE_TRIP)
    assert view.booking.booking.status is S.CREATED  # NOT failed, NOT unknown
    assert trip.is_intent and trip.attempt_count == 1
    assert trip.next_attempt_at == harness.clock.now() + timedelta(seconds=1)
    assert trip.side_effect_certainty is C.NOT_EXECUTED and trip.last_error

    harness.orchestrator.advance(bid)  # backoff not elapsed: nothing is sent
    assert len(harness.provider.calls_of(Op.CREATE_TRIP)) == 1

    harness.clock.advance(seconds=1)
    view = harness.orchestrator.advance(bid)
    assert op_of(view, Op.CREATE_TRIP).attempt_count == 2
    assert view.booking.booking.status is S.CREATED

    harness.clock.advance(seconds=2)
    view = harness.orchestrator.advance(bid)
    assert view.booking.booking.status is S.CONFIRMED
    assert len(op_of(view, Op.CREATE_TRIP) if False else [o for o in view.operations if o.operation.type is Op.CREATE_TRIP]) == 1
    assert harness.provider.executions_of(f"{bid}:CREATE_TRIP:1") == 1
    assert_invariants(view)


def test_retry_can_also_be_driven_by_the_reconciliation_run(harness: Harness) -> None:
    harness.provider.script_writes(Op.CREATE_TRIP, Write.TRANSIENT)
    bid = harness.new_booking()
    harness.orchestrator.advance(bid)
    harness.clock.advance(seconds=1)
    report = harness.reconciliation.run_once()
    assert report.intents_dispatched == 1
    assert harness.orchestrator.advance(bid).booking.booking.status is S.CONFIRMED


# ---- D4: exhausted retries -> manual review -----------------------------------------


def parked(session_factory: sessionmaker[Session], step: Op = Op.CREATE_TRIP):  # type: ignore[no-untyped-def]
    h = Harness.build(session_factory, max_write_attempts=2)
    h.provider.script_writes(step, Write.TRANSIENT, Write.TRANSIENT)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    h.clock.advance(seconds=1)
    return h, bid, h.orchestrator.advance(bid)


@pytest.mark.parametrize("step", [Op.CREATE_TRIP, Op.INITIATE_CHECKOUT])
def test_exhausted_not_executed_operation_is_parked_for_manual_review(
    session_factory: sessionmaker[Session], step: Op
) -> None:
    h, bid, view = parked(session_factory, step)
    operation = op_of(view, step)
    expected_status = S.CREATED if step is Op.CREATE_TRIP else S.CHECKOUT_INITIATED
    assert view.booking.booking.status is expected_status  # not FAILED, not OUTCOME_UNKNOWN
    assert operation.operation.status is St.TRANSIENT_FAILURE  # not misrepresented as uncertain
    assert operation.side_effect_certainty is C.NOT_EXECUTED
    assert operation.manual_review_reason and "retries exhausted" in operation.manual_review_reason
    assert view.booking.manual_review_reason == operation.manual_review_reason
    assert view.needs_manual_review
    assert operation.attempt_count == 2 and operation.last_error  # history preserved
    assert operation.next_attempt_at is None
    assert_invariants(view)


def test_parked_operation_is_never_dispatched_again_automatically(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid, _ = parked(session_factory)
    sent = len(h.provider.calls)
    for _ in range(3):
        h.clock.advance(hours=1)
        h.orchestrator.advance(bid)
        report = h.reconciliation.run_once()
        assert report.intents_dispatched == 0
    assert len(h.provider.calls) == sent


def test_explicit_release_resumes_a_parked_operation_and_keeps_history(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid, _ = parked(session_factory)
    # (setup: the unit of work uses the harness's database clock, as every other component does)
    released = release_from_manual_review(
        lambda: SqlAlchemyUnitOfWork(session_factory, h.clock), h.clock, bid
    )
    assert released == 1
    view = h.orchestrator.get_status(bid)
    trip = op_of(view, Op.CREATE_TRIP)
    assert trip.is_intent and trip.manual_review_reason is None and view.booking.manual_review_reason is None
    assert trip.attempt_count == 2 and trip.retry_round_start == 2 and trip.attempts_in_round == 0
    assert trip.last_error  # history kept
    assert "released_from_manual_review" in trip.response_summary

    view = h.orchestrator.advance(bid)  # provider recovered: script exhausted -> SUCCESS
    assert view.booking.booking.status is S.CONFIRMED
    assert op_of(view, Op.CREATE_TRIP).attempt_count == 3
    assert_invariants(view)


# ---- invalid lifecycle transitions & intents ---------------------------------------------


def test_invalid_transition_is_rejected_and_nothing_persists(harness: Harness) -> None:
    bid = harness.new_booking()
    sb = harness.orchestrator.get_status(bid).booking
    with pytest.raises(InvalidTransitionError):
        with SqlAlchemyUnitOfWork(harness.factory) as u:
            apply_transition(
                u, sb, S.CONFIRMED, now=harness.clock.now(), evidence=None, reason=None,
                metadata={}, provider_reference=None,
            )
    view = harness.orchestrator.get_status(bid)
    assert view.booking.booking.version == 0 and len(view.events) == 1


def test_dispatching_a_missing_intent_sends_nothing(harness: Harness) -> None:
    result = harness.dispatcher.dispatch(uuid4())
    assert result.outcome is DispatchOutcome.NOT_CLAIMED
    assert harness.provider.calls == []


class ProbingProvider(ScriptedMockProvider):
    """Checks, at the instant of every provider call, that the intent and claim are COMMITTED
    (visible to another connection) and that no application transaction is open."""

    def __init__(self, engine, **kw):  # type: ignore[no-untyped-def]
        super().__init__(**kw)
        self.engine = engine
        self.probes: list[dict] = []  # type: ignore[type-arg]

    def _probe(self, request):  # type: ignore[no-untyped-def]
        with self.engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT status, attempt_count, dispatched_at IS NOT NULL AS dispatched, "
                    "lease_expires_at IS NOT NULL AS leased FROM provider_operations "
                    "WHERE provider_request_id = :k"
                ),
                {"k": request.provider_request_id},
            ).one()
            idle_in_tx = conn.execute(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                    "AND state IN ('idle in transaction', 'idle in transaction (aborted)') "
                    "AND pid <> pg_backend_pid()"
                )
            ).scalar_one()
            conn.rollback()
        self.probes.append({"op": request.operation_type, "row": tuple(row), "idle_in_tx": idle_in_tx})

    def create_trip(self, request):  # type: ignore[no-untyped-def]
        self._probe(request)
        return super().create_trip(request)

    def initiate_checkout(self, request):  # type: ignore[no-untyped-def]
        self._probe(request)
        return super().initiate_checkout(request)

    def get_status(self, request):  # type: ignore[no-untyped-def]
        self._probe(request)
        return super().get_status(request)


def test_every_provider_call_follows_a_committed_intent_and_claim_with_no_open_transaction(
    engine, session_factory: sessionmaker[Session]  # type: ignore[no-untyped-def]
) -> None:
    provider = ProbingProvider(engine)
    h = Harness.build(session_factory, provider=provider)
    h.orchestrator.advance(h.new_booking())
    assert [p["op"] for p in provider.probes] == [Op.CREATE_TRIP, Op.INITIATE_CHECKOUT, Op.QUERY_STATUS]
    for p in provider.probes:
        status, attempts, dispatched, leased = p["row"]
        assert (status, attempts, dispatched, leased) == ("PENDING", 1, True, True)
        assert p["idle_in_tx"] == 0, "a database transaction was open during the provider call"
