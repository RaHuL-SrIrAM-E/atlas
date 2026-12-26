"""Small helpers that turn operational decisions into append-only annotations."""

from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from atlas.application.ports import UnitOfWork
from atlas.domain.models import AnnotationKind


def record_manual_review_park(
    u: UnitOfWork,
    booking_id: UUID,
    reason: str,
    *,
    now: datetime,
    source: str,
    operation_id: UUID | None = None,
) -> None:
    """The booking was parked for manual review. Call in the same transaction as the park,
    after the booking row lock, with database time."""
    u.annotations.append(
        booking_id,
        AnnotationKind.MANUAL_REVIEW_PARKED,
        now=now,
        operation_id=operation_id,
        detail={"reason": reason, "source": source},
    )


def record_manual_review_release(
    u: UnitOfWork,
    booking_id: UUID,
    *,
    previous_reason: str | None,
    released_operations: Sequence[UUID],
    now: datetime,
) -> None:
    u.annotations.append(
        booking_id,
        AnnotationKind.MANUAL_REVIEW_RELEASED,
        now=now,
        detail={
            "previous_reason": previous_reason,
            "released_operations": [str(i) for i in released_operations],
        },
    )
