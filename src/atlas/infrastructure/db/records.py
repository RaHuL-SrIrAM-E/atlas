"""Infrastructure wrappers: domain objects plus persistence-only fields."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from atlas.domain.models import BookingEvent, BookingTransaction, ProviderOperation


@dataclass(frozen=True)
class StoredBooking:
    booking: BookingTransaction
    provider: str
    provider_reference: str | None
    request_payload: dict[str, Any]


@dataclass(frozen=True)
class StoredEvent:
    event: BookingEvent
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class StoredOperation:
    operation: ProviderOperation
    attempt_count: int
    last_error: str | None
    updated_at: datetime
