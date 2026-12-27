"""A late provider response must never overwrite newer transaction state."""

from sqlalchemy.orm import Session, sessionmaker

from atlas.application.dispatcher import apply_transition
from atlas.domain.models import ProviderOperationStatus as St, ProviderOperationType as Op
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from atlas.infrastructure.providers.mock import ScriptedMockProvider
from tests.harness import Harness, assert_invariants, caps


class SlowCheckout(ScriptedMockProvider):
    """The checkout executes, then `during` runs (time passes / other actors act) before the
    response is returned to Atlas."""

    def __init__(self, during, **kw):  # type: ignore[no-untyped-def]
        super().__init__(**kw)
        self.during = during

    def initiate_checkout(self, request):  # type: ignore[no-untyped-def]
        response = super().initiate_checkout(request)
        self.during(self)
        return response


def checkout_op(view):  # type: ignore[no-untyped-def]
    return next(o for o in view.operations if o.operation.type is Op.INITIATE_CHECKOUT)


def test_response_after_lease_expiry_is_discarded_and_reconciled(
    session_factory: sessionmaker[Session],
) -> None:
    holder: dict[str, Harness] = {}
    provider = SlowCheckout(lambda p: holder["h"].clock.advance(seconds=120), capabilities=caps())
    h = holder["h"] = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()

    view = h.orchestrator.advance(bid)
    assert view.booking.booking.status is S.CHECKOUT_INITIATED  # the late success was NOT applied
    checkout = checkout_op(view)
    assert checkout.is_in_flight  # still unresolved...
    assert checkout.response_summary["late_responses"][0]["status"] == "SUCCEEDED"  # ...but remembered

    h.reconciliation.run_once()  # lease expired -> uncertain -> reconciled from the provider's truth
    final = h.orchestrator.get_status(bid)
    assert final.booking.booking.status is S.CONFIRMED
    assert provider.executions_of(f"{bid}:INITIATE_CHECKOUT:1") == 1
    assert len(provider.calls_of(Op.INITIATE_CHECKOUT)) == 1
    assert_invariants(final)


def test_response_arriving_after_reconciliation_finished_cannot_overwrite_it(
    session_factory: sessionmaker[Session],
) -> None:
    holder: dict[str, Harness] = {}

    def meanwhile(_: ScriptedMockProvider) -> None:
        h = holder["h"]
        h.clock.advance(seconds=120)
        other = h.restart()  # another process runs recovery while the first is still waiting
        other.reconciliation.run_once()

    provider = SlowCheckout(meanwhile, capabilities=caps())
    h = holder["h"] = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()

    view = h.orchestrator.advance(bid)  # the late SUCCEEDED arrives after CONFIRMED
    assert view.booking.booking.status is S.CONFIRMED
    events_before = [e.event.id for e in view.events]
    assert S.AWAITING_CONFIRMATION not in [e.event.to_status for e in view.events]  # never regressed

    checkout = checkout_op(view)
    assert checkout.operation.status is St.SUCCEEDED  # adopted from the scoped lookup, not the late answer
    assert checkout.response_summary["late_responses"]
    again = h.orchestrator.get_status(bid)
    assert [e.event.id for e in again.events] == events_before
    assert provider.executions_of(f"{bid}:INITIATE_CHECKOUT:1") == 1
    assert_invariants(again)


def test_result_for_a_booking_another_actor_already_moved_does_not_overwrite_its_state(
    session_factory: sessionmaker[Session],
) -> None:
    holder: dict[str, Harness] = {}

    def other_actor_declares_uncertainty(_: ScriptedMockProvider) -> None:
        h = holder["h"]
        with SqlAlchemyUnitOfWork(session_factory) as u:
            sb = u.bookings.get_for_update(bid_box["id"])
            assert sb is not None
            apply_transition(
                u, sb, S.OUTCOME_UNKNOWN, now=h.clock.now(), evidence=None,
                reason="another process gave up waiting", metadata={}, provider_reference=None,
            )

    bid_box: dict = {}
    provider = SlowCheckout(other_actor_declares_uncertainty, capabilities=caps())
    h = holder["h"] = Harness.build(session_factory, provider=provider)
    bid_box["id"] = bid = h.new_booking()

    view = h.orchestrator.advance(bid)
    # the (valid-lease) success is recorded on the operation but must not drag the booking back
    assert checkout_op(view).operation.status is St.SUCCEEDED
    assert view.booking.booking.status is S.OUTCOME_UNKNOWN
    assert S.AWAITING_CONFIRMATION not in [e.event.to_status for e in view.events]

    h.reconciliation.run_once()  # reconciles from the succeeded checkout and the provider's truth
    final = h.orchestrator.get_status(bid)
    assert final.booking.booking.status is S.CONFIRMED
    assert provider.executions_of(f"{bid}:INITIATE_CHECKOUT:1") == 1
    assert_invariants(final)
