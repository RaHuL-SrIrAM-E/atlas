"""Safety correction: a checkout status answer counts only if it provably describes that checkout.

A trip reference is never enough. An answer that cannot be attributed is recorded on the lookup
and neither adopts the checkout write nor moves the booking.
"""

from dataclasses import replace
from datetime import timedelta

import pytest
from sqlalchemy.orm import Session, sessionmaker

from atlas.domain.models import (
    ProviderOperationStatus as St,
    ProviderOperationType as Op,
    ReportedState as RS,
)
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.providers.mock import Lookup, ScriptedMockProvider, Write
from tests.harness import IDEMPOTENT_ALL, Harness, assert_invariants, caps


class Tampered(ScriptedMockProvider):
    """A provider whose lookup answers have some fields replaced."""

    tamper: dict = {}  # type: ignore[type-arg]

    def get_status(self, request):  # type: ignore[no-untyped-def]
        return replace(super().get_status(request), **self.tamper)


def checkout(view):  # type: ignore[no-untyped-def]
    return next(o for o in view.operations if o.operation.type is Op.INITIATE_CHECKOUT)


def lookups(view):  # type: ignore[no-untyped-def]
    return [o for o in view.operations if o.operation.type is Op.QUERY_STATUS]


def run(h, bid, passes: int = 6):  # type: ignore[no-untyped-def]
    for _ in range(passes):
        h.clock.advance(minutes=10)
        h.reconciliation.run_once()
    return h.orchestrator.get_status(bid)


def start(factory, provider, write: Write | None = None):  # type: ignore[no-untyped-def]
    if write:
        provider.script_writes(Op.INITIATE_CHECKOUT, write)
    h = Harness.build(factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    return h, bid


BAD_ANSWERS = {
    "no-request-id": ({"subject_request_id": None}, {}),
    "wrong-request-id": ({"subject_request_id": "someone-else"}, {}),
    "no-reference": ({"provider_reference": None}, {}),
    "capability-off": ({}, {"scoped": False}),
}


@pytest.mark.parametrize("state", [Lookup.PENDING, Lookup.CONFIRMED])
@pytest.mark.parametrize("case", BAD_ANSWERS)
def test_an_unattributable_answer_neither_adopts_nor_transitions(
    session_factory: sessionmaker[Session], case: str, state: Lookup
) -> None:
    tamper, capability = BAD_ANSWERS[case]
    provider = Tampered(caps(**capability))
    provider.tamper = tamper
    provider.script_lookups(*[state] * 6)
    h, bid = start(session_factory, provider, Write.SUCCESS_LOST_RESPONSE)
    view = run(h, bid)

    assert checkout(view).operation.status is St.TIMEOUT
    assert checkout(view).operation.provider_reference is None
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED
    assert view.booking.manual_review_reason  # the existing bounded path ran out
    assert len(lookups(view)) == 3  # the lookup budget
    # recorded on each lookup with the reason (CONFIRMED without a reference was already refused)
    assert all(o.response_summary.get("not_applied") or o.last_error for o in lookups(view))
    assert provider.total_executions(Op.INITIATE_CHECKOUT) == 1
    assert_invariants(view)


@pytest.mark.parametrize(
    ("tamper", "capability"),
    [({"subject_request_id": None}, {}), ({"subject_request_id": "other"}, {}), ({}, {"scoped": False})],
    ids=["no-request-id", "wrong-request-id", "capability-off"],
)
def test_an_unattributable_failed_cannot_fail_the_booking(
    session_factory: sessionmaker[Session], tamper: dict, capability: dict  # type: ignore[type-arg]
) -> None:
    provider = Tampered(caps(**capability))
    provider.tamper = tamper
    provider.script_lookups(*[Lookup.FAILED] * 6)
    h, bid = start(session_factory, provider, Write.SUCCESS_LOST_RESPONSE)
    view = run(h, bid)
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED and view.booking.manual_review_reason
    assert checkout(view).operation.status is St.TIMEOUT


def test_an_attributable_failed_does_fail_the_booking(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps())
    provider.script_lookups(Lookup.FAILED)
    h, bid = start(session_factory, provider, Write.SUCCESS_LOST_RESPONSE)
    assert run(h, bid, 1).booking.booking.status is S.FAILED


def test_a_scoped_pending_adopts_then_confirms(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps(), confirm_after_polls=1)
    h, bid = start(session_factory, provider, Write.SUCCESS_LOST_RESPONSE)
    view = run(h, bid, 1)
    assert checkout(view).operation.status is St.SUCCEEDED
    assert checkout(view).operation.provider_reference
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED  # PENDING moves no status
    view = run(h, bid, 1)
    assert view.booking.booking.status is S.CONFIRMED
    assert view.booking.provider_reference == checkout(view).operation.provider_reference
    assert_invariants(view)


def test_a_scoped_confirmed_adopts_and_confirms(session_factory: sessionmaker[Session]) -> None:
    h, bid = start(session_factory, ScriptedMockProvider(caps()), Write.SUCCESS_LOST_RESPONSE)
    view = run(h, bid, 1)
    assert checkout(view).operation.status is St.SUCCEEDED
    assert view.booking.booking.status is S.CONFIRMED
    assert_invariants(view)


@pytest.mark.parametrize("state", [Lookup.PENDING, Lookup.CONFIRMED])
def test_without_client_lookup_an_uncertain_checkout_is_never_queried_by_trip_reference(
    session_factory: sessionmaker[Session], state: Lookup
) -> None:
    provider = ScriptedMockProvider(caps(lookup=False))
    provider.script_lookups(state)
    h, bid = start(session_factory, provider, Write.TIMEOUT_BEFORE_EXECUTION)
    view = run(h, bid)
    assert provider.calls_of(Op.QUERY_STATUS) == []
    assert view.booking.booking.status is S.RECONCILIATION_REQUIRED and view.booking.manual_review_reason
    assert checkout(view).operation.status is St.TIMEOUT


def test_after_a_replay_the_checkouts_own_reference_names_it(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps(lookup=False, idempotent=IDEMPOTENT_ALL))
    h, bid = start(session_factory, provider, Write.SUCCESS_LOST_RESPONSE)
    view = run(h, bid)
    assert view.booking.booking.status is S.CONFIRMED
    own = checkout(view).operation.provider_reference
    assert own and [c.provider_reference for c in provider.calls_of(Op.QUERY_STATUS)] == [own]
    assert_invariants(view)


@pytest.mark.parametrize("state", [Lookup.CONFIRMED, Lookup.PENDING, Lookup.FAILED])
def test_a_conflicting_reference_cannot_replace_the_accepted_one(
    session_factory: sessionmaker[Session], state: Lookup
) -> None:
    provider = Tampered(caps())
    provider.tamper = {"provider_reference": "BKG-OTHER"}
    provider.script_lookups(*[state] * 6)
    h, bid = start(session_factory, provider)  # checkout accepted: AWAITING_CONFIRMATION
    accepted = checkout(h.orchestrator.get_status(bid)).operation.provider_reference
    view = run(h, bid)
    assert view.booking.booking.status is S.AWAITING_CONFIRMATION and view.booking.manual_review_reason
    assert view.booking.provider_reference == accepted
    assert checkout(view).operation.provider_reference == accepted


@pytest.mark.parametrize("case", ["no-request-id", "wrong-request-id", "capability-off"])
def test_polling_an_accepted_checkout_needs_the_same_attribution(
    session_factory: sessionmaker[Session], case: str
) -> None:
    tamper, capability = BAD_ANSWERS[case]
    provider = Tampered(caps(**capability))
    provider.tamper = tamper
    h, bid = start(session_factory, provider)
    view = run(h, bid)
    assert view.booking.booking.status is S.AWAITING_CONFIRMATION and view.booking.manual_review_reason
