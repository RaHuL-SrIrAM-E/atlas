"""ReconciliationService.run_once(): recovery and reconciliation, triggered explicitly.

No background loop, scheduler, CLI or API (Milestone 2, decision D5). One pass:
  1. expire orphaned in-flight attempts (expired lease => UNCERTAIN, never retried blindly);
  2. dispatch persisted intents that are due (crash after intent, or a scheduled retry);
  3. for bookings that are due: enter reconciliation, then read-only status lookups.
"""

from dataclasses import dataclass

from atlas.application.dispatcher import DispatchOutcome, OperationDispatcher, apply_transition
from atlas.application.lookups import LookupKind, open_lookup_intent
from atlas.application.ports import (
    Checkpoint,
    UnitOfWorkFactory,
    no_checkpoint,
)
from atlas.application.provider import BookingProvider
from atlas.domain.states import BookingStatus as S

_DUE_STATUSES = [S.AWAITING_CONFIRMATION.value, S.OUTCOME_UNKNOWN.value, S.RECONCILIATION_REQUIRED.value]


@dataclass
class ReconciliationReport:
    orphans_expired: int = 0
    intents_dispatched: int = 0
    bookings_examined: int = 0
    lookups_dispatched: int = 0
    resolved_without_lookup: int = 0


class ReconciliationService:
    def __init__(
        self,
        uow_factory: UnitOfWorkFactory,
        provider: BookingProvider,
        dispatcher: OperationDispatcher,
        *,
        checkpoint: Checkpoint = no_checkpoint,
    ) -> None:
        self._uow = uow_factory
        self._provider = provider
        self._dispatcher = dispatcher
        self._checkpoint = checkpoint

    def run_once(self, *, limit: int = 50) -> ReconciliationReport:
        report = ReconciliationReport()

        with self._uow() as u:
            now = u.now()
            orphans = [o.operation.id for o in u.operations.list_orphaned(now, limit)]
        for op_id in orphans:
            if self._dispatcher.expire_orphan(op_id):
                report.orphans_expired += 1

        with self._uow() as u:
            now = u.now()
            intents = [o.operation.id for o in u.operations.list_dispatchable(now, limit)]
        for op_id in intents:
            if self._dispatcher.dispatch(op_id).outcome is DispatchOutcome.RECORDED:
                report.intents_dispatched += 1

        with self._uow() as u:
            due = u.bookings.list_due(u.now(), _DUE_STATUSES, limit)
        for booking_id in due:
            report.bookings_examined += 1
            self._reconcile(booking_id, report)
        return report

    def _reconcile(self, booking_id, report: ReconciliationReport) -> None:  # type: ignore[no-untyped-def]
        self._enter_reconciliation(booking_id)
        intent = open_lookup_intent(
            self._uow,
            booking_id,
            capabilities=self._provider.capabilities,
            write_policy=self._dispatcher.write_policy,
            lookup_policy=self._dispatcher.lookup_policy,
            poll_interval=self._dispatcher.poll_interval,
            lease=self._dispatcher.lease_duration,
        )
        if intent.kind is LookupKind.RESOLVED_WITHOUT_LOOKUP:
            report.resolved_without_lookup += 1
        elif intent.kind is LookupKind.OPENED:
            self._checkpoint("after_intent")
            assert intent.operation_id is not None
            self._dispatcher.dispatch(intent.operation_id)
            report.lookups_dispatched += 1

    def _enter_reconciliation(self, booking_id) -> None:  # type: ignore[no-untyped-def]
        """OUTCOME_UNKNOWN -> RECONCILIATION_REQUIRED (the only exit), under the row lock."""
        with self._uow() as u:
            sb = u.bookings.get_for_update(booking_id)
            if sb is None or sb.booking.status is not S.OUTCOME_UNKNOWN:
                return
            now = u.now()  # after the lock
            apply_transition(
                u,
                sb,
                S.RECONCILIATION_REQUIRED,
                now=now,
                evidence=None,
                reason="reconciliation started",
                metadata={"trigger": "ReconciliationService.run_once"},
                provider_reference=None,
            )
            u.bookings.set_schedule(booking_id, next_action_at=None)
