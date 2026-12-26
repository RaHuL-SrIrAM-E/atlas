"""Deterministic merge of the two append-only streams: lifecycle events and annotations.

Order is CAUSAL, not temporal. Every annotation records the booking `version` that was current
when it was written (read under the booking row lock), and a lifecycle event's `sequence` IS the
version it produced. So:

    sort key = (booking_version, kind rank, sequence, id)

- an annotation written after transition N (and before N+1) sorts right after event N;
- at the same version, the lifecycle event comes before the annotations;
- annotations at the same version keep their own gapless `sequence` order;
- the id is a last, arbitrary-but-stable tie-break so the order is total.

Timestamps are display data only: equal, reversed or skewed timestamps cannot change the order,
and the result does not depend on the order of the inputs.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from atlas.application.records import StoredEvent
from atlas.domain.models import BookingAnnotation, BookingEvent


class HistoryKind(StrEnum):
    EVENT = "EVENT"
    ANNOTATION = "ANNOTATION"


@dataclass(frozen=True)
class HistoryEntry:
    kind: HistoryKind
    booking_version: int
    occurred_at: datetime
    event: BookingEvent | None = None
    annotation: BookingAnnotation | None = None

    @property
    def sequence(self) -> int:
        item = self.event if self.event is not None else self.annotation
        assert item is not None
        return item.sequence

    @property
    def id(self) -> str:
        item = self.event if self.event is not None else self.annotation
        assert item is not None
        return str(item.id)


def _key(entry: HistoryEntry) -> tuple[int, int, int, str]:
    rank = 0 if entry.kind is HistoryKind.EVENT else 1
    return (entry.booking_version, rank, entry.sequence, entry.id)


def merge_history(
    events: Iterable[StoredEvent], annotations: Iterable[BookingAnnotation]
) -> list[HistoryEntry]:
    entries = [
        HistoryEntry(HistoryKind.EVENT, e.event.sequence, e.event.occurred_at, event=e.event)
        for e in events
    ] + [
        HistoryEntry(
            HistoryKind.ANNOTATION, a.booking_version, a.occurred_at, annotation=a
        )
        for a in annotations
    ]
    return sorted(entries, key=_key)
