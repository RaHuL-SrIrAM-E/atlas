"""BookingOrchestrator: drives a booking through trip creation, checkout and confirmation.

Every provider call goes through OperationDispatcher. Any process may call advance();
correctness comes from row locks + compare-and-set, not from ownership.
"""

from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from atlas.application.dispatcher import DispatchOutcome, OperationDispatcher, apply_transition
from atlas.application.history import HistoryEntry, merge_history
from atlas.application.lookups import LookupKind, open_lookup_intent
from atlas.application.ports import (
    Checkpoint,
    UnitOfWorkFactory,
    no_checkpoint,
)
from atlas.application.provider import BookingProvider
from atlas.application.records import CreateOutcome, StoredBooking, StoredEvent, StoredOperation
from atlas.domain.models import (
    BookingAnnotation,
    ProviderOperation,
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
)
from atlas.domain.states import BookingStatus as S


class BookingNotFound(Exception):
    pass


@dataclass(frozen=True)
class BookingView:
    booking: StoredBooking
    operations: list[StoredOperation]
    events: list[StoredEvent]
    annotations: list[BookingAnnotation] = field(default_factory=list)

    @property
    def history(self) -> list[HistoryEntry]:
        """Lifecycle events and annotations in one deterministic, causal order."""
        return merge_history(self.events, self.annotations)

    @property
    def needs_manual_review(self) -> bool:
        return self.booking.manual_review_reason is not None or any(
            o.manual_review_reason for o in self.operations
        )


class BookingOrchestrator:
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

    # ------------------------------------------------------------------ public API

    def create_booking(self, *, idempotency_key: str, payload: dict[str, Any]) -> CreateOutcome:
        """Idempotent creation (Milestone 1 guarantees). Does not call the provider."""
        with self._uow() as u:
            return u.create_booking_idempotent(
                provider=self._provider.name,
                idempotency_key=idempotency_key,
                payload=payload,
                now=u.now(),
            )

    def advance(self, booking_id: UUID, *, max_steps: int = 8) -> BookingView:
        """Drive the booking until it reaches a resting state (waiting, uncertain, terminal, parked)."""
        for _ in range(max_steps):
            if not self._step(booking_id):
                break
        return self.get_status(booking_id)

    def get_status(self, booking_id: UUID) -> BookingView:
        with self._uow() as u:
            sb = u.bookings.get(booking_id)
            if sb is None:
                raise BookingNotFound(str(booking_id))
            return BookingView(
                sb,
                u.operations.list_for_transaction(booking_id),
                u.events.list_for_transaction(booking_id),
                u.annotations.list_for_transaction(booking_id),
            )

    # ------------------------------------------------------------------ steps

    def _step(self, booking_id: UUID) -> bool:
        with self._uow() as u:
            sb = u.bookings.get(booking_id)
            ops = u.operations.list_for_transaction(booking_id)
        if sb is None:
            raise BookingNotFound(str(booking_id))
        if sb.manual_review_reason:
            return False
        by_type = {o.operation.type: o for o in ops if o.operation.type is not OpType.QUERY_STATUS}
        status = sb.booking.status

        if status is S.CREATED:
            trip = by_type.get(OpType.CREATE_TRIP)
            if trip is None:
                op_id = self._open_trip_intent(booking_id)
                if op_id is None:
                    return False
                self._checkpoint("after_intent")
                return self._dispatch(op_id)
            return trip.is_intent and self._dispatch(trip.operation.id)
        if status is S.TRIP_CREATED:
            op_id = self._open_checkout_intent(booking_id)
            if op_id is None:
                return False
            self._checkpoint("after_intent")
            return self._dispatch(op_id)
        if status is S.CHECKOUT_INITIATED:
            checkout = by_type.get(OpType.INITIATE_CHECKOUT)
            return bool(checkout and checkout.is_intent and self._dispatch(checkout.operation.id))
        if status is S.AWAITING_CONFIRMATION:
            return self._poll(booking_id)
        return False  # CONFIRMED / FAILED / CANCELLED / OUTCOME_UNKNOWN / RECONCILIATION_REQUIRED

    def _dispatch(self, operation_id: UUID) -> bool:
        return self._dispatcher.dispatch(operation_id).outcome is DispatchOutcome.RECORDED

    # ---- phase 1: persist intent (before any side effect) ------------------------

    def _open_trip_intent(self, booking_id: UUID) -> UUID | None:
        with self._uow() as u:
            sb = u.bookings.get_for_update(booking_id)  # serialises concurrent advancers
            assert sb is not None
            now = u.now()  # after the lock: never earlier than the booking's updated_at
            if sb.booking.status is not S.CREATED or u.operations.count_of_type(
                booking_id, OpType.CREATE_TRIP.value
            ):
                return None
            op = ProviderOperation(
                booking_id=booking_id,
                type=OpType.CREATE_TRIP,
                status=OpStatus.PENDING,
                idempotency_key=f"{booking_id}:CREATE_TRIP:1",
                created_at=now,
            )
            u.operations.add(op)
            return op.id

    def _open_checkout_intent(self, booking_id: UUID) -> UUID | None:
        """The state change to CHECKOUT_INITIATED and the intent row commit together."""
        with self._uow() as u:
            sb = u.bookings.get_for_update(booking_id)
            assert sb is not None
            now = u.now()  # after the lock
            if sb.booking.status is not S.TRIP_CREATED or u.operations.count_of_type(
                booking_id, OpType.INITIATE_CHECKOUT.value
            ):
                return None
            op = ProviderOperation(
                booking_id=booking_id,
                type=OpType.INITIATE_CHECKOUT,
                status=OpStatus.PENDING,
                idempotency_key=f"{booking_id}:INITIATE_CHECKOUT:1",
                created_at=now,
            )
            u.operations.add(op)
            apply_transition(
                u,
                sb,
                S.CHECKOUT_INITIATED,
                now=now,
                evidence=None,
                reason="checkout intent recorded",
                metadata={"operation_id": str(op.id), "operation_type": op.type.value},
                provider_reference=None,
            )
            return op.id

    def _poll(self, booking_id: UUID) -> bool:
        intent = open_lookup_intent(
            self._uow,
            booking_id,
            capabilities=self._provider.capabilities,
            write_policy=self._dispatcher.write_policy,
            lookup_policy=self._dispatcher.lookup_policy,
            poll_interval=self._dispatcher.poll_interval,
            lease=self._dispatcher.lease_duration,
        )
        if intent.kind is not LookupKind.OPENED:
            return False
        self._checkpoint("after_intent")
        assert intent.operation_id is not None
        self._dispatcher.dispatch(intent.operation_id)
        return True
