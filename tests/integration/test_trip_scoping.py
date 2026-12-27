"""Safety correction: a trip status answer counts only if it provably describes that trip write.

The same rule as for checkout. In addition, a trip reported CONFIRMED is never adopted: Atlas has
not checked out, so the answer contradicts what Atlas knows and a human has to look.
"""

from dataclasses import replace
from datetime import timedelta

import pytest
from sqlalchemy.orm import Session, sessionmaker

from atlas.domain.models import (
    ProviderOperationStatus as St,
    ProviderOperationType as Op,
)
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.providers.mock import Lookup, ScriptedMockProvider, Write
from tests.harness import IDEMPOTENT_ALL, Harness, assert_invariants, caps


class Tampered(ScriptedMockProvider):
    """A provider whose lookup answers have some fields replaced."""

    tamper: dict = {}  # type: ignore[type-arg]

    def get_status(self, request):  # type: ignore[no-untyped-def]
        return replace(super().get_status(request), **self.tamper)


def op_of(view, kind):  # type: ignore[no-untyped-def]
    return next(o for o in view.operations if o.operation.type is kind)


def lookups(view):  # type: ignore[no-untyped-def]
    return [o for o in view.operations if o.operation.type is Op.QUERY_STATUS]


def run(h, bid, passes: int = 6):  # type: ignore[no-untyped-def]
    for _ in range(passes):
        h.clock.advance(minutes=10)
        h.reconciliation.run_once()
    return h.orchestrator.get_status(bid)


def uncertain_trip(factory, provider, write: Write = Write.SUCCESS_LOST_RESPONSE, key: str = "k1"):  # type: ignore[no-untyped-def]
    provider.script_writes(Op.CREATE_TRIP, write)
    h = Harness.build(factory, provider=provider)
    bid = h.new_booking(key)
    h.orchestrator.advance(bid)
    return h, bid


def assert_untouched(h, view):  # type: ignore[no-untyped-def]
    """The answer changed neither the trip write nor the booking, and nothing further was sent."""
    trip = op_of(view, Op.CREATE_TRIP)
    assert trip.operation.status is St.TIMEOUT
    assert trip.operation.provider_reference is None
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED
    assert view.booking.provider_reference is None
    assert len(h.provider.calls_of(Op.CREATE_TRIP)) == 1
    assert h.provider.calls_of(Op.INITIATE_CHECKOUT) == []
    assert_invariants(view)


BAD_ANSWERS = {
    "missing-request-id": ({"subject_request_id": None}, {}),
    "wrong-request-id": ({"subject_request_id": "someone-else"}, {}),
    "capability-off": ({}, {"scoped": False}),
}
STATES = [Lookup.PENDING, Lookup.CONFIRMED, Lookup.FAILED]


@pytest.mark.parametrize("state", STATES)
@pytest.mark.parametrize("case", BAD_ANSWERS)
def test_an_unattributable_trip_answer_changes_nothing(
    session_factory: sessionmaker[Session], case: str, state: Lookup
) -> None:
    tamper, capability = BAD_ANSWERS[case]
    provider = Tampered(caps(**capability))
    provider.tamper = tamper
    provider.script_lookups(*[state] * 6)
    h, bid = uncertain_trip(session_factory, provider)
    view = run(h, bid)

    assert_untouched(h, view)
    assert view.booking.manual_review_reason  # the existing bounded path ran out
    assert len(lookups(view)) == 3  # the lookup budget
    assert all(o.response_summary.get("not_applied") for o in lookups(view))


@pytest.mark.parametrize("state", STATES)
def test_scoping_declared_only_for_checkout_does_not_cover_trips(
    session_factory: sessionmaker[Session], state: Lookup
) -> None:
    capabilities = replace(caps(), operation_scoped_status=frozenset({Op.INITIATE_CHECKOUT}))
    provider = ScriptedMockProvider(capabilities)
    provider.script_lookups(*[state] * 6)
    h, bid = uncertain_trip(session_factory, provider)
    assert_untouched(h, run(h, bid))


@pytest.mark.parametrize("state", [Lookup.PENDING, Lookup.CONFIRMED])
def test_a_trip_answer_without_a_reference_changes_nothing(
    session_factory: sessionmaker[Session], state: Lookup
) -> None:
    provider = Tampered(caps())
    provider.tamper = {"provider_reference": None}
    provider.script_lookups(*[state] * 6)
    h, bid = uncertain_trip(session_factory, provider)
    assert_untouched(h, run(h, bid))


@pytest.mark.parametrize("state", STATES)
def test_an_answer_about_another_bookings_trip_affects_neither_booking(
    session_factory: sessionmaker[Session], state: Lookup
) -> None:
    provider = Tampered(caps())
    h, other = uncertain_trip(session_factory, provider, Write.SUCCESS, key="other")
    other_before = h.orchestrator.get_status(other)
    other_trip = op_of(other_before, Op.CREATE_TRIP).operation

    provider.script_writes(Op.CREATE_TRIP, Write.SUCCESS_LOST_RESPONSE)
    bid = h.new_booking("mine")
    h.orchestrator.advance(bid)
    provider.tamper = {
        "subject_request_id": other_trip.idempotency_key,
        "provider_reference": other_trip.provider_reference,
    }
    provider.script_lookups(state)
    h.clock.advance(minutes=10)
    h.reconciliation.run_once()

    view = h.orchestrator.get_status(bid)
    assert op_of(view, Op.CREATE_TRIP).operation.status is St.TIMEOUT
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED
    assert view.booking.provider_reference is None
    assert lookups(view)[0].response_summary["not_applied"]
    other_after = h.orchestrator.get_status(other)
    assert other_after.booking == other_before.booking
    assert other_after.operations == other_before.operations


def test_a_scoped_pending_answer_adopts_the_trip(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())
    h, bid = uncertain_trip(session_factory, provider)
    view = run(h, bid, 1)
    trip = op_of(view, Op.CREATE_TRIP)
    assert trip.operation.status is St.SUCCEEDED and trip.operation.provider_reference
    assert view.booking.booking.status is S.TRIP_CREATED
    assert provider.total_executions(Op.CREATE_TRIP) == 1
    assert_invariants(view)


def test_a_scoped_failed_answer_fails_the_booking(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())
    provider.script_lookups(Lookup.FAILED)
    h, bid = uncertain_trip(session_factory, provider)
    view = run(h, bid, 1)
    assert view.booking.booking.status is S.FAILED
    assert_invariants(view)


@pytest.mark.parametrize("idempotent", [frozenset(), IDEMPOTENT_ALL], ids=["no-replay", "replay-declared"])
def test_a_scoped_confirmed_trip_is_not_adopted_and_parks_the_booking(
    session_factory: sessionmaker[Session], idempotent: frozenset[Op]
) -> None:
    provider = ScriptedMockProvider(caps(idempotent=idempotent))
    provider.script_lookups(Lookup.CONFIRMED)
    h, bid = uncertain_trip(session_factory, provider)
    view = run(h, bid)

    assert_untouched(h, view)
    assert "CONFIRMED" in (view.booking.manual_review_reason or "")
    assert len(lookups(view)) == 1  # parked at once: no further lookup, no replay
    assert lookups(view)[0].response_summary["not_applied"]
    parks = [a for a in view.annotations if a.kind.value == "MANUAL_REVIEW_PARKED"]
    assert len(parks) == 1


@pytest.mark.parametrize("request_id", ["someone-else", ""], ids=["wrong", "empty"])
def test_a_trip_not_found_naming_another_request_never_licenses_a_resend(
    session_factory: sessionmaker[Session], request_id: str
) -> None:
    provider = Tampered(caps(authoritative=True, finality=timedelta(seconds=1)))
    provider.tamper = {"subject_request_id": request_id}
    h, bid = uncertain_trip(session_factory, provider, Write.TIMEOUT_BEFORE_EXECUTION)
    view = run(h, bid)
    assert_untouched(h, view)
    assert view.booking.manual_review_reason


def test_checkout_is_still_scoped_after_a_reconciled_trip(
    session_factory: sessionmaker[Session],
) -> None:
    """Adopting a scoped trip does not let a later, unattributable checkout answer through."""
    provider = Tampered(caps())
    provider.script_writes(Op.INITIATE_CHECKOUT, Write.SUCCESS_LOST_RESPONSE)
    h, bid = uncertain_trip(session_factory, provider)
    run(h, bid, 1)
    h.orchestrator.advance(bid)
    provider.tamper = {"subject_request_id": f"{bid}:CREATE_TRIP:1"}  # the trip, not the checkout
    view = run(h, bid)
    assert op_of(view, Op.INITIATE_CHECKOUT).operation.status is St.TIMEOUT
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED
    assert view.booking.manual_review_reason
    assert provider.total_executions(Op.INITIATE_CHECKOUT) == 1
    assert_invariants(view)
