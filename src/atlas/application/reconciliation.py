"""ReconciliationService.run_once(): recovery and reconciliation, triggered explicitly.

No background loop, scheduler, CLI or API (Milestone 2, decision D5). One pass:
  1. expire orphaned in-flight attempts (expired lease => UNCERTAIN, never retried blindly);
  2. dispatch persisted intents that are due (crash after intent, or a scheduled retry);
  3. for bookings that are due: enter reconciliation, then read-only status lookups;
  4. drive CREATED / TRIP_CREATED bookings with no operation for their next step (crash
     between steps, or nobody called advance()): persist that intent and dispatch it.
The bookings for step 4 are chosen before step 2 runs, so one pass never sends both writes of a
booking through steps 2 and 4.

Every item is isolated (hardening I3):
- an `Exception` in one item never stops the others; `BaseException` (SimulatedCrash, Ctrl-C)
  always propagates;
- a lost race is SKIPPED, not a failure;
- an infrastructure failure (database unreachable, pool timeout, deadlock, ...) is reported but
  NEVER counted against the booking and never parks it; after N consecutive ones the pass stops;
- any other exception is a poisoned item: it is counted on its booking (atomically), backs off
  exponentially (`recovery_retry_at`, so it cannot hold the head of the batch) and, after the
  policy's maximum, parks the booking for manual review with an append-only annotation;
- if recording that failure itself fails, the report says so (`failure_recorded=False`); the
  booking is never reported as parked unless the parking committed.
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from uuid import UUID

from atlas.application.audit import record_manual_review_park
from atlas.application.dispatcher import DispatchOutcome, OperationDispatcher, apply_transition
from atlas.application.errors import InfrastructureUnavailableError, LostRaceError
from atlas.application.intents import open_next_intent
from atlas.application.lookups import LookupKind, open_lookup_intent
from atlas.application.ports import (
    Checkpoint,
    UnitOfWorkFactory,
    no_checkpoint,
)
from atlas.application.provider import BookingProvider
from atlas.application.retry import ExponentialBackoff
from atlas.domain.models import AnnotationKind
from atlas.domain.states import BookingStatus as S

_DUE_STATUSES = [S.AWAITING_CONFIRMATION.value, S.OUTCOME_UNKNOWN.value, S.RECONCILIATION_REQUIRED.value]

# How long a CREATED / TRIP_CREATED booking must have been untouched before run_once drives it,
# so that a caller who is in the middle of advance() is left to finish.
DEFAULT_MIN_IDLE = timedelta(seconds=60)

DEFAULT_FAILURE_POLICY = ExponentialBackoff(
    max_attempts=5, base=timedelta(seconds=30), cap=timedelta(hours=1)
)


class ItemKind(StrEnum):
    ORPHAN = "ORPHAN"  # an in-flight attempt whose lease expired
    INTENT = "INTENT"  # a persisted intent that is due
    BOOKING = "BOOKING"  # a booking due for reconciliation
    WORKFLOW = "WORKFLOW"  # a CREATED / TRIP_CREATED booking waiting for its next write


class ItemOutcome(StrEnum):
    PROCESSED = "PROCESSED"  # the work was done
    SKIPPED = "SKIPPED"  # nothing to do or a concurrent worker won: not a failure
    FAILED = "FAILED"  # a poisoned item (the item raised); see `failure_recorded`
    INFRASTRUCTURE_FAILURE = "INFRASTRUCTURE_FAILURE"  # database trouble: nobody is blamed


@dataclass(frozen=True)
class ItemResult:
    kind: ItemKind
    subject_id: UUID  # operation id for ORPHAN/INTENT, else booking id
    booking_id: UUID | None
    outcome: ItemOutcome
    detail: str | None = None
    error: str | None = None  # exception class name only
    recovery_failures: int | None = None  # the booking's streak after this failure
    retry_at: datetime | None = None
    parked: bool = False  # True ONLY if the parking committed in this item's recording
    failure_recorded: bool = False  # FAILED only: was the failure durably recorded?
    recording_error: str | None = None  # FAILED and not recorded: why
    infrastructure_trouble: bool = False  # the database failed while handling this item


@dataclass
class ReconciliationReport:
    orphans_expired: int = 0
    intents_dispatched: int = 0
    bookings_examined: int = 0
    lookups_dispatched: int = 0
    resolved_without_lookup: int = 0
    workflows_advanced: int = 0
    items: list[ItemResult] = field(default_factory=list)
    aborted: bool = False  # the pass stopped early because the database is unavailable
    abort_reason: str | None = None

    def _count(self, outcome: ItemOutcome) -> int:
        return sum(1 for i in self.items if i.outcome is outcome)

    @property
    def processed(self) -> int:
        return self._count(ItemOutcome.PROCESSED)

    @property
    def skipped(self) -> int:
        return self._count(ItemOutcome.SKIPPED)

    @property
    def failed(self) -> int:
        return self._count(ItemOutcome.FAILED)

    @property
    def infrastructure_failures(self) -> int:
        return self._count(ItemOutcome.INFRASTRUCTURE_FAILURE)

    @property
    def unrecorded_failures(self) -> int:
        return sum(1 for i in self.items if i.outcome is ItemOutcome.FAILED and not i.failure_recorded)

    @property
    def parked_bookings(self) -> list[UUID]:
        return [i.booking_id for i in self.items if i.parked and i.booking_id is not None]


@dataclass(frozen=True)
class _Recorded:
    failures: int | None
    retry_at: datetime | None
    parked: bool
    note: str | None = None


class ReconciliationService:
    def __init__(
        self,
        uow_factory: UnitOfWorkFactory,
        provider: BookingProvider,
        dispatcher: OperationDispatcher,
        *,
        checkpoint: Checkpoint = no_checkpoint,
        failure_policy: ExponentialBackoff = DEFAULT_FAILURE_POLICY,
        max_consecutive_infrastructure_failures: int = 3,
        min_idle: timedelta = DEFAULT_MIN_IDLE,
    ) -> None:
        if failure_policy.max_attempts < 1:
            raise ValueError("failure_policy.max_attempts must be >= 1")
        if max_consecutive_infrastructure_failures < 1:
            raise ValueError("max_consecutive_infrastructure_failures must be >= 1")
        if min_idle < timedelta(0):
            raise ValueError("min_idle must not be negative")
        self._min_idle = min_idle
        self._uow = uow_factory
        self._provider = provider
        self._dispatcher = dispatcher
        self._checkpoint = checkpoint
        self._failure_policy = failure_policy
        self._max_infra_streak = max_consecutive_infrastructure_failures

    # ------------------------------------------------------------------ the pass

    def run_once(self, *, limit: int = 50) -> ReconciliationReport:
        """One bounded pass: at most `limit` items per phase."""
        if limit < 1:
            raise ValueError("limit must be >= 1")
        report = ReconciliationReport()
        streak = 0

        def process(
            kind: ItemKind,
            subject_id: UUID,
            booking_id: UUID | None,
            work: Callable[[], tuple[ItemOutcome, str | None]],
        ) -> bool:
            """Run one isolated item. Returns False when the pass must stop."""
            nonlocal streak
            result = self._run_item(kind, subject_id, booking_id, work)
            report.items.append(result)
            streak = streak + 1 if result.infrastructure_trouble else 0
            if streak >= self._max_infra_streak:
                report.aborted = True
                report.abort_reason = f"{streak} consecutive infrastructure failures"
                return False
            return True

        def abort(reason: str) -> ReconciliationReport:
            report.aborted = True
            report.abort_reason = reason
            return report

        try:
            with self._uow() as u:
                now = u.now()
                orphans = [(o.operation.id, o.operation.booking_id) for o in u.operations.list_orphaned(now, limit)]
        except InfrastructureUnavailableError:
            return abort("database unavailable while listing orphaned attempts")
        for op_id, booking_id in orphans:
            if not process(ItemKind.ORPHAN, op_id, booking_id, lambda op_id=op_id: self._expire(report, op_id)):
                return report

        try:
            with self._uow() as u:
                now = u.now()
                intents = [(o.operation.id, o.operation.booking_id) for o in u.operations.list_dispatchable(now, limit)]
                workflows = u.bookings.list_workflow_ready(now, limit, min_idle=self._min_idle)
        except InfrastructureUnavailableError:
            return abort("database unavailable while listing due intents")
        for op_id, booking_id in intents:
            if not process(ItemKind.INTENT, op_id, booking_id, lambda op_id=op_id: self._dispatch(report, op_id)):
                return report

        try:
            with self._uow() as u:
                due = u.bookings.list_due(u.now(), _DUE_STATUSES, limit)
        except InfrastructureUnavailableError:
            return abort("database unavailable while listing due bookings")
        for booking_id in due:
            report.bookings_examined += 1
            if not process(ItemKind.BOOKING, booking_id, booking_id, lambda b=booking_id: self._reconcile(report, b)):
                return report

        for booking_id in workflows:
            if not process(ItemKind.WORKFLOW, booking_id, booking_id, lambda b=booking_id: self._drive(report, b)):
                return report
        return report

    # ------------------------------------------------------------------ items

    def _expire(self, report: ReconciliationReport, op_id: UUID) -> tuple[ItemOutcome, str | None]:
        if self._dispatcher.expire_orphan(op_id):
            report.orphans_expired += 1
            return ItemOutcome.PROCESSED, None
        return ItemOutcome.SKIPPED, "not an expired in-flight attempt"

    def _dispatch(self, report: ReconciliationReport, op_id: UUID) -> tuple[ItemOutcome, str | None]:
        outcome = self._dispatcher.dispatch(op_id).outcome
        if outcome is DispatchOutcome.RECORDED:
            report.intents_dispatched += 1
            return ItemOutcome.PROCESSED, None
        return ItemOutcome.SKIPPED, outcome.value

    def _drive(self, report: ReconciliationReport, booking_id: UUID) -> tuple[ItemOutcome, str | None]:
        op_id = open_next_intent(self._uow, booking_id, min_idle=self._min_idle)
        if op_id is None:
            return ItemOutcome.SKIPPED, "no longer eligible"
        self._checkpoint("after_intent")
        outcome = self._dispatcher.dispatch(op_id).outcome
        if outcome is DispatchOutcome.RECORDED:
            report.workflows_advanced += 1
            return ItemOutcome.PROCESSED, None
        return ItemOutcome.SKIPPED, outcome.value

    def _reconcile(self, report: ReconciliationReport, booking_id: UUID) -> tuple[ItemOutcome, str | None]:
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
            return ItemOutcome.PROCESSED, "resolved without a lookup"
        if intent.kind is LookupKind.OPENED:
            self._checkpoint("after_intent")
            assert intent.operation_id is not None
            result = self._dispatcher.dispatch(intent.operation_id)
            report.lookups_dispatched += 1
            if result.outcome is DispatchOutcome.RECORDED:
                return ItemOutcome.PROCESSED, None
            return ItemOutcome.SKIPPED, result.outcome.value
        return ItemOutcome.SKIPPED, "not claimable or not applicable"

    def _enter_reconciliation(self, booking_id: UUID) -> None:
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

    # ------------------------------------------------------------------ isolation

    def _run_item(
        self,
        kind: ItemKind,
        subject_id: UUID,
        booking_id: UUID | None,
        work: Callable[[], tuple[ItemOutcome, str | None]],
    ) -> ItemResult:
        try:
            outcome, detail = work()
        except LostRaceError:
            return ItemResult(kind, subject_id, booking_id, ItemOutcome.SKIPPED, "lost a race with a concurrent worker")
        except InfrastructureUnavailableError as exc:
            cause = exc.__cause__
            return ItemResult(
                kind, subject_id, booking_id, ItemOutcome.INFRASTRUCTURE_FAILURE,
                "database unavailable; nothing recorded against the booking",
                error=type(cause).__name__ if cause else type(exc).__name__,
                infrastructure_trouble=True,
            )
        except Exception as exc:  # noqa: BLE001 - isolation: BaseException (crash, Ctrl-C) propagates
            return self._poisoned(kind, subject_id, booking_id, exc)
        trouble = False
        if outcome is ItemOutcome.PROCESSED and booking_id is not None:
            try:
                with self._uow() as u:
                    u.bookings.clear_recovery_failures(booking_id)
            except Exception as exc:  # noqa: BLE001 - the work is done; say that the reset was not
                note = f"recovery counters not cleared: {type(exc).__name__}"
                detail = f"{detail}; {note}" if detail else note
                trouble = isinstance(exc, InfrastructureUnavailableError)
        return ItemResult(kind, subject_id, booking_id, outcome, detail, infrastructure_trouble=trouble)

    def _poisoned(
        self, kind: ItemKind, subject_id: UUID, booking_id: UUID | None, exc: Exception
    ) -> ItemResult:
        error = type(exc).__name__
        if booking_id is None:
            return ItemResult(
                kind, subject_id, None, ItemOutcome.FAILED, "no booking to record the failure on",
                error=error, recording_error="NoBooking",
            )
        try:
            rec = self._record_failure(kind, subject_id, booking_id, error)
        except Exception as rec_exc:  # noqa: BLE001 - surfaced, never hidden or reported as parked
            return ItemResult(
                kind, subject_id, booking_id, ItemOutcome.FAILED,
                "the failure could not be recorded; the booking was NOT backed off or parked",
                error=error, failure_recorded=False, recording_error=type(rec_exc).__name__,
                infrastructure_trouble=isinstance(rec_exc, InfrastructureUnavailableError),
            )
        return ItemResult(
            kind, subject_id, booking_id, ItemOutcome.FAILED, rec.note, error=error,
            recovery_failures=rec.failures, retry_at=rec.retry_at, parked=rec.parked,
            failure_recorded=True,
        )

    def _record_failure(self, kind: ItemKind, subject_id: UUID, booking_id: UUID, error: str) -> _Recorded:
        """Count, back off and (at the limit) park, atomically with the audit annotations."""
        with self._uow() as u:
            sb = u.bookings.get_for_update(booking_id)
            if sb is None:
                return _Recorded(None, None, False)
            if sb.manual_review_reason is not None:  # already parked by someone: nothing to add
                return _Recorded(sb.recovery_failures, None, False, "booking already parked; nothing added")
            now = u.now()  # after the lock
            count = u.bookings.increment_recovery_failures(booking_id, error=error)
            parked = count >= self._failure_policy.max_attempts
            retry_at = None if parked else now + self._failure_policy.delay(count)
            reason = (
                f"recovery failed {count} consecutive times (last: {error}); automatic recovery stopped"
                if parked
                else None
            )
            u.bookings.set_recovery_backoff(booking_id, retry_at=retry_at, park_reason=reason)
            operation_id = subject_id if kind in (ItemKind.ORPHAN, ItemKind.INTENT) else None
            u.annotations.append(
                booking_id,
                AnnotationKind.RECOVERY_ITEM_FAILED,
                now=now,
                operation_id=operation_id,
                detail={
                    "item": kind.value,
                    "subject_id": str(subject_id),
                    "error": error,
                    "recovery_failures": count,
                    "retry_at": retry_at.isoformat() if retry_at else None,
                    "parked": parked,
                },
            )
            if parked and reason is not None:
                record_manual_review_park(
                    u, booking_id, reason, now=now, source="recovery", operation_id=operation_id
                )
            return _Recorded(count, retry_at, parked)
