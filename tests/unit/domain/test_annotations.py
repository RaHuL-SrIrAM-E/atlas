from datetime import datetime, timezone
from uuid import UUID

import pytest
from pydantic import ValidationError

from atlas.domain.models import AnnotationKind, BookingAnnotation
from atlas.domain.states import BookingStatus as S

T = datetime(2026, 1, 1, tzinfo=timezone.utc)


def make(**kw):  # type: ignore[no-untyped-def]
    base = dict(
        booking_id=UUID(int=1), sequence=1, kind=AnnotationKind.MANUAL_REVIEW_PARKED,
        booking_status=S.CREATED, booking_version=0, occurred_at=T,
    )
    return BookingAnnotation(**{**base, **kw})


def test_a_valid_annotation() -> None:
    a = make(detail={"reason": "x"})
    assert a.sequence == 1 and a.operation_id is None and a.detail == {"reason": "x"}


@pytest.mark.parametrize("bad", [{"sequence": 0}, {"booking_version": -1}, {"kind": "NOPE"}])
def test_invalid_annotations_are_rejected(bad: dict) -> None:  # type: ignore[type-arg]
    with pytest.raises(ValidationError):
        make(**bad)


def test_annotations_need_timezone_aware_timestamps() -> None:
    with pytest.raises(ValidationError):
        make(occurred_at=datetime(2026, 1, 1))


def test_annotations_are_immutable() -> None:
    with pytest.raises(ValidationError):
        make().sequence = 5  # type: ignore[misc]


def test_every_planned_kind_exists() -> None:
    assert {k.value for k in AnnotationKind} == {
        "MANUAL_REVIEW_PARKED", "MANUAL_REVIEW_RELEASED", "CONTRADICTION_DETECTED",
        "LATE_RESPONSE_CONTRADICTS_STATE", "OPERATOR_RESOLUTION", "OPERATION_SUPERSEDED",
        "POLLING_DEADLINE_EXCEEDED", "RECOVERY_ITEM_FAILED",
    }
