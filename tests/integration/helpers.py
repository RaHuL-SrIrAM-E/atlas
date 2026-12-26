from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Barrier
from typing import Any, TypeVar
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from atlas.domain.models import (
    BookingEvent,
    BookingEventType,
    ProviderOperation,
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
)
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.db.engine import session_scope
from atlas.infrastructure.db.orm import (
    BookingTransactionRow,
    IdempotencyRecordRow,
    ProviderOperationRow,
    TransactionEventRow,
)

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
T1 = T0 + timedelta(minutes=1)
PAYLOAD: dict[str, Any] = {"origin": "BLR", "dest": "DEL", "pax": 2, "flex": False}

R = TypeVar("R")


def counts(factory: sessionmaker[Session]) -> dict[str, int]:
    with session_scope(factory) as s:
        return {
            name: s.scalar(select(func.count()).select_from(model)) or 0
            for name, model in {
                "bookings": BookingTransactionRow,
                "events": TransactionEventRow,
                "operations": ProviderOperationRow,
                "idempotency": IdempotencyRecordRow,
            }.items()
        }


def run_concurrently(fns: list[Callable[[], R]]) -> list[R | BaseException]:
    """Start all callables together (barrier) and collect results or exceptions."""
    barrier = Barrier(len(fns))

    def wrap(fn: Callable[[], R]) -> R | BaseException:
        barrier.wait(timeout=30)
        try:
            return fn()
        except BaseException as exc:  # noqa: BLE001 - collected for assertions
            return exc

    with ThreadPoolExecutor(max_workers=len(fns)) as pool:
        return list(pool.map(wrap, fns))


def operation(booking_id: UUID, key: str = "op-1", type_: OpType = OpType.CREATE_TRIP) -> ProviderOperation:
    return ProviderOperation(
        booking_id=booking_id,
        type=type_,
        status=OpStatus.PENDING,
        idempotency_key=key,
        created_at=T0,
    )


def transition_event(
    booking_id: UUID, sequence: int = 1, operation_id: UUID | None = None
) -> BookingEvent:
    return BookingEvent(
        booking_id=booking_id,
        type=BookingEventType.STATE_TRANSITION,
        sequence=sequence,
        from_status=S.CREATED,
        to_status=S.TRIP_CREATED,
        occurred_at=T1,
        provider_operation_id=operation_id,
    )
