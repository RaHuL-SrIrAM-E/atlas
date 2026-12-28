"""Provider port: the only way the application talks to an external provider.

Provider-independent. Semantics differ between providers, so every guarantee is *declared*
in ProviderCapabilities and never assumed.
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID

from atlas.domain.models import (
    ProviderOperationStatus,
    ProviderOperationType,
    ReportedState,
)


class SideEffectCertainty(StrEnum):
    NOT_EXECUTED = "NOT_EXECUTED"  # provably never processed (e.g. connection refused)
    MAYBE_EXECUTED = "MAYBE_EXECUTED"  # timeout / ambiguous: the provider may have executed it
    EXECUTED = "EXECUTED"  # the provider gave a definitive answer


@dataclass(frozen=True)
class ProviderCapabilities:
    # Operation types for which re-sending the same provider_request_id is guaranteed to
    # return the original result without executing twice.
    idempotent_writes: frozenset[ProviderOperationType] = frozenset()
    # The provider can find an operation by the client reference we sent with it.
    lookup_by_client_reference: bool = False
    # A NOT_FOUND status answer is a guarantee that nothing exists *at the time of the answer*.
    # On its own it never proves that an earlier, uncertain write can no longer execute.
    not_found_is_authoritative: bool = False
    # A status lookup reflects every write execution the provider committed before it received
    # that lookup, WHETHER OR NOT Atlas ever received the write's response (no replica lag, no
    # delayed indexing). Required, with request expiry, before an authoritative NOT_FOUND can
    # prove that an uncertain write never executed.
    consistent_lookups: bool = False
    # Operation types for which a status answer about a named write (named by its client
    # reference, or by a reference that write itself returned) describes THAT write and nothing
    # else (including NOT_FOUND, which without this proves nothing): PENDING/CONFIRMED only if the provider accepted it, FAILED only if it failed, never
    # derived from a parent (e.g. a checkout's state from its trip). The response must also carry
    # the write's `subject_request_id`. Without this, a checkout status answer changes nothing.
    operation_scoped_status: frozenset[ProviderOperationType] = frozenset()
    # ADVISORY: the provider's documented upper bound for processing one request it has received.
    # Used to size the client deadline and to validate the lease. It is NEVER proof of anything:
    # a request can still execute after any client-side timeout.
    max_request_duration: timedelta | None = None
    # PROOF OF FINALITY: Atlas sends ProviderRequest.expires_at; the provider guarantees it will
    # not begin or commit execution of a request after `expires_at + request_expiry_tolerance`
    # (the tolerance covers provider clock error and in-flight processing). This is the only
    # capability that lets Atlas conclude that an uncertain write can no longer execute. It does
    # not by itself say that an earlier execution is visible to lookups (`consistent_lookups`).
    enforces_request_expiry: bool = False
    request_expiry_tolerance: timedelta = timedelta(0)

    def __post_init__(self) -> None:
        if self.request_expiry_tolerance < timedelta(0):
            raise ValueError("request_expiry_tolerance must not be negative")
        if self.max_request_duration is not None and self.max_request_duration <= timedelta(0):
            raise ValueError("max_request_duration must be positive")


@dataclass(frozen=True)
class ProviderRequest:
    operation_type: ProviderOperationType
    provider_request_id: str  # our stable client reference for this operation
    booking_id: UUID
    provider_reference: str | None = None  # e.g. the trip reference, when known
    # For QUERY_STATUS: the client reference of the write operation being looked up.
    subject_request_id: str | None = None
    subject_operation_type: ProviderOperationType | None = None
    payload: dict[str, Any] = field(default_factory=dict)
    # Cooperative deadline contract. `deadline` is how long Atlas is willing to wait for the
    # answer; `expires_at` is the absolute (database-authoritative) instant after which Atlas
    # no longer wants the request processed. Adapters SHOULD enforce both where their transport
    # supports it, and MUST classify a call whose execution cannot be ruled out as
    # MAYBE_EXECUTED. Only a provider declaring `enforces_request_expiry` is bound by expires_at.
    deadline: timedelta | None = None
    expires_at: datetime | None = None


@dataclass(frozen=True)
class ProviderResponse:
    """Adapter's classification of one call. Never raises for classified outcomes."""

    status: ProviderOperationStatus
    certainty: SideEffectCertainty = SideEffectCertainty.MAYBE_EXECUTED
    provider_reference: str | None = None
    reported_state: ReportedState | None = None
    not_found_authoritative: bool = False  # honoured only if capabilities also declare it
    detail: str | None = None
    # For QUERY_STATUS: the client reference of the write this answer describes, as stated by the
    # provider. Adapters MUST take it from the provider's answer, never copy it from the request.
    # For NOT_FOUND: set it only if the provider states which client reference it searched for.
    subject_request_id: str | None = None


class BookingProvider(Protocol):
    name: str
    capabilities: ProviderCapabilities

    def create_trip(self, request: ProviderRequest) -> ProviderResponse: ...

    def initiate_checkout(self, request: ProviderRequest) -> ProviderResponse: ...

    def get_status(self, request: ProviderRequest) -> ProviderResponse:
        """Read-only; always safe to repeat."""
        ...
