"""The merge of lifecycle events and annotations is deterministic and causal, never temporal."""

import random
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from atlas.application.history import HistoryKind, merge_history
from atlas.application.records import StoredEvent
from atlas.domain.models import AnnotationKind, BookingAnnotation, BookingEvent, BookingEventType
from atlas.domain.states import BookingStatus as S

T = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
B = UUID(int=1)
CHAIN = [S.CREATED, S.TRIP_CREATED, S.CHECKOUT_INITIATED, S.AWAITING_CONFIRMATION, S.CONFIRMED]


def events(n: int, at: datetime = T, step: timedelta = timedelta(0)) -> list[StoredEvent]:
    out = [
        StoredEvent(
            BookingEvent(
                booking_id=B, type=BookingEventType.BOOKING_CREATED, sequence=0,
                to_status=S.CREATED, occurred_at=at,
            )
        )
    ]
    for i in range(1, n + 1):
        out.append(
            StoredEvent(
                BookingEvent(
                    booking_id=B, sequence=i, from_status=CHAIN[i - 1], to_status=CHAIN[i],
                    occurred_at=at + step * i,
                )
            )
        )
    return out


def note(seq: int, version: int, at: datetime = T) -> BookingAnnotation:
    return BookingAnnotation(
        booking_id=B, sequence=seq, kind=AnnotationKind.MANUAL_REVIEW_PARKED,
        booking_status=CHAIN[version], booking_version=version, occurred_at=at,
    )


def labels(merged) -> list[str]:  # type: ignore[no-untyped-def]
    return [("E" if e.kind is HistoryKind.EVENT else "A") + str(e.sequence) for e in merged]


def test_an_annotation_sorts_right_after_the_event_that_produced_its_version() -> None:
    merged = merge_history(events(3), [note(1, 1), note(2, 3)])
    assert labels(merged) == ["E0", "E1", "A1", "E2", "E3", "A2"]


def test_at_the_same_version_the_lifecycle_event_precedes_its_annotations_in_sequence_order() -> None:
    merged = merge_history(events(2), [note(2, 1), note(1, 1), note(3, 1)])
    assert labels(merged) == ["E0", "E1", "A1", "A2", "A3", "E2"]


def test_a_version_zero_annotation_follows_booking_created() -> None:
    assert labels(merge_history(events(1), [note(1, 0)])) == ["E0", "A1", "E1"]


def test_identical_timestamps_do_not_make_the_order_ambiguous() -> None:
    evs, notes = events(4), [note(i + 1, v) for i, v in enumerate([0, 1, 1, 2, 4, 4])]
    expected = labels(merge_history(evs, notes))
    assert expected == ["E0", "A1", "E1", "A2", "A3", "E2", "A4", "E3", "E4", "A5", "A6"]
    assert len({e.occurred_at for e in merge_history(evs, notes)}) == 1  # every timestamp tied


def test_timestamps_never_drive_the_order() -> None:
    """Annotation timestamps may be earlier or later than the events around them."""
    evs = events(3, at=T, step=timedelta(seconds=10))
    skewed = [note(1, 1, T - timedelta(days=1)), note(2, 2, T + timedelta(days=1))]
    assert labels(merge_history(evs, skewed)) == ["E0", "E1", "A1", "E2", "A2", "E3"]


def test_the_result_is_independent_of_input_order() -> None:
    evs = events(4)
    notes = [note(i + 1, v) for i, v in enumerate([0, 0, 1, 2, 2, 3, 4, 4])]
    expected = labels(merge_history(evs, notes))
    for seed in range(50):
        rng = random.Random(seed)
        e2, n2 = evs[:], notes[:]
        rng.shuffle(e2)
        rng.shuffle(n2)
        assert labels(merge_history(e2, n2)) == expected


def test_empty_streams() -> None:
    assert merge_history([], []) == []
    assert labels(merge_history(events(0), [])) == ["E0"]
    assert labels(merge_history([], [note(1, 0)])) == ["A1"]


def test_entries_expose_their_causal_position_and_stable_identity() -> None:
    merged = merge_history(events(1), [note(1, 1)])
    assert [e.booking_version for e in merged] == [0, 1, 1]
    assert all(isinstance(e.id, str) and UUID(e.id) for e in merged)
    assert merged[-1].annotation is not None and merged[-1].event is None


def test_the_id_is_only_a_last_stable_tiebreak() -> None:
    a1 = note(1, 1)
    a2 = BookingAnnotation(**{**a1.model_dump(), "id": uuid4()})  # same version AND sequence
    evs = events(1)
    m1 = merge_history(evs, [a1, a2])
    m2 = merge_history(list(reversed(evs)), [a2, a1])
    assert [e.id for e in m1] == [e.id for e in m2]  # total order, even for a malformed pair
