"""Concurrent orchestration: duplicate dispatch and duplicate state changes must not happen."""

import pytest
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.dispatcher import DispatchOutcome
from atlas.domain.models import ProviderOperationStatus as St, ProviderOperationType as Op
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.providers.mock import ScriptedMockProvider, Write
from tests.harness import Harness, assert_invariants, caps
from tests.integration.helpers import run_concurrently


def writes(view, t: Op):  # type: ignore[no-untyped-def]
    return [o for o in view.operations if o.operation.type is t]


@pytest.mark.parametrize("round_", range(5))
def test_concurrent_advance_executes_each_step_exactly_once(
    session_factory: sessionmaker[Session], round_: int
) -> None:
    provider = ScriptedMockProvider(caps())
    base = Harness.build(session_factory, provider=provider)
    bid = base.new_booking(f"k{round_}")
    harnesses = [Harness.build(session_factory, provider=provider, clock=base.clock) for _ in range(8)]

    results = run_concurrently([lambda h=h: h.orchestrator.advance(bid) for h in harnesses])  # type: ignore[misc]
    assert not [r for r in results if isinstance(r, BaseException)], results

    view = base.orchestrator.advance(bid)  # settle anything a racing thread left
    assert view.booking.booking.status is S.CONFIRMED
    assert len(writes(view, Op.CREATE_TRIP)) == 1 and len(writes(view, Op.INITIATE_CHECKOUT)) == 1
    assert provider.total_executions(Op.CREATE_TRIP) == 1
    assert provider.total_executions(Op.INITIATE_CHECKOUT) == 1
    assert len(provider.calls_of(Op.CREATE_TRIP)) == 1 and len(provider.calls_of(Op.INITIATE_CHECKOUT)) == 1
    assert all(o.attempt_count == 1 for o in view.operations)
    assert_invariants(view)


def test_only_one_dispatcher_claims_a_given_intent(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    op_id = h.orchestrator._open_trip_intent(bid)  # intent persisted, nothing sent yet
    assert op_id is not None

    results = run_concurrently([lambda: h.dispatcher.dispatch(op_id) for _ in range(12)])  # type: ignore[misc]
    outcomes = [r.outcome for r in results if not isinstance(r, BaseException)]
    assert len(outcomes) == 12
    assert outcomes.count(DispatchOutcome.RECORDED) == 1
    assert outcomes.count(DispatchOutcome.NOT_CLAIMED) == 11
    assert len(provider.calls_of(Op.CREATE_TRIP)) == 1 and provider.total_executions() == 1


def test_concurrent_intent_creation_yields_one_operation(session_factory: sessionmaker[Session]) -> None:
    h = Harness.build(session_factory)
    bid = h.new_booking()
    ids = run_concurrently([lambda: h.orchestrator._open_trip_intent(bid) for _ in range(10)])  # type: ignore[misc]
    assert not [r for r in ids if isinstance(r, BaseException)], ids
    assert len([r for r in ids if r is not None]) == 1
    assert len(writes(h.orchestrator.get_status(bid), Op.CREATE_TRIP)) == 1


def test_concurrent_creation_with_the_same_key_then_advance_books_once(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps())
    harnesses = [Harness.build(session_factory, provider=provider) for _ in range(8)]

    def go(h: Harness):  # type: ignore[no-untyped-def]
        out = h.orchestrator.create_booking(idempotency_key="same", payload={"a": 1})
        h.orchestrator.advance(out.stored.booking.id)
        return out

    results = run_concurrently([lambda h=h: go(h) for h in harnesses])  # type: ignore[misc]
    assert not [r for r in results if isinstance(r, BaseException)], results
    assert len({r.stored.booking.id for r in results}) == 1  # type: ignore[union-attr]
    assert sum(r.created for r in results) == 1  # type: ignore[union-attr]
    bid = results[0].stored.booking.id  # type: ignore[union-attr]
    final = harnesses[0].orchestrator.advance(bid)
    assert final.booking.booking.status is S.CONFIRMED
    assert provider.total_executions(Op.CREATE_TRIP) == 1 and provider.total_executions(Op.INITIATE_CHECKOUT) == 1


@pytest.mark.parametrize("round_", range(3))
def test_concurrent_reconciliation_runs_do_not_duplicate_lookups_or_writes(
    session_factory: sessionmaker[Session], round_: int
) -> None:
    provider = ScriptedMockProvider(caps())
    provider.script_writes(Op.INITIATE_CHECKOUT, Write.SUCCESS_LOST_RESPONSE)
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking(f"k{round_}")
    h.orchestrator.advance(bid)
    assert h.orchestrator.get_status(bid).booking.booking.status is S.OUTCOME_UNKNOWN

    others = [Harness.build(session_factory, provider=provider, clock=h.clock) for _ in range(8)]
    results = run_concurrently([lambda o=o: o.reconciliation.run_once() for o in others])  # type: ignore[misc]
    assert not [r for r in results if isinstance(r, BaseException)], results

    view = h.orchestrator.get_status(bid)
    assert view.booking.booking.status is S.CONFIRMED
    lookups = writes(view, Op.QUERY_STATUS)
    assert len(lookups) == 1 and lookups[0].operation.status is St.SUCCEEDED
    assert len(provider.calls_of(Op.INITIATE_CHECKOUT)) == 1 and provider.total_executions(Op.INITIATE_CHECKOUT) == 1
    assert_invariants(view)


def test_advance_and_reconciliation_racing_on_one_booking(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    runners = [Harness.build(session_factory, provider=provider, clock=h.clock) for _ in range(6)]
    fns = [lambda r=r: r.orchestrator.advance(bid) for r in runners[:3]] + [
        lambda r=r: r.reconciliation.run_once() for r in runners[3:]
    ]
    results = run_concurrently(fns)  # type: ignore[arg-type]
    assert not [r for r in results if isinstance(r, BaseException)], results
    final = h.orchestrator.advance(bid)
    assert final.booking.booking.status is S.CONFIRMED
    assert provider.total_executions(Op.CREATE_TRIP) == 1 and provider.total_executions(Op.INITIATE_CHECKOUT) == 1
    assert_invariants(final)
