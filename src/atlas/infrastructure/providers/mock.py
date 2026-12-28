"""ScriptedMockProvider: a deterministic, in-memory provider for development and tests.

It keeps a ledger of REAL executions (the "world"), separate from what it tells the caller,
so tests can tell "executed but the response was lost" from "never executed", and can prove
that nothing was executed twice. No randomness, no sleeping: timeouts are returned, not waited.
"""

import threading
from collections import defaultdict, deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum

from atlas.application.provider import (
    ProviderCapabilities,
    ProviderRequest,
    ProviderResponse,
    SideEffectCertainty,
)
from atlas.domain.models import (
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
    ReportedState,
)


class Write(StrEnum):
    SUCCESS = "SUCCESS"  # executes, caller sees success
    REJECT = "REJECT"  # definitive rejection, nothing executed
    TRANSIENT = "TRANSIENT"  # 503 before processing: provably not executed
    UNAVAILABLE = "UNAVAILABLE"  # connection refused: provably not executed
    TIMEOUT_BEFORE_EXECUTION = "TIMEOUT_BEFORE_EXECUTION"  # nothing executed; caller cannot know
    SUCCESS_LOST_RESPONSE = "SUCCESS_LOST_RESPONSE"  # executed; caller sees a timeout


class Lookup(StrEnum):
    TRUTH = "TRUTH"  # answer from the ledger (delayed confirmation honoured)
    CONFIRMED = "CONFIRMED"
    PENDING = "PENDING"
    FAILED = "FAILED"
    NOT_FOUND = "NOT_FOUND"  # authoritative iff the capabilities declare it
    NOT_FOUND_CLAIMING_AUTHORITY = "NOT_FOUND_CLAIMING_AUTHORITY"  # claims it regardless
    LOOKUP_FAILED = "LOOKUP_FAILED"
    TIMEOUT = "TIMEOUT"


@dataclass
class _Record:
    kind: OpType
    reference: str
    request_id: str
    parent_reference: str | None = None  # a checkout is made against a trip
    polls_seen: int = 0


@dataclass
class ScriptedMockProvider:
    # The mock's lookups are strict (see _find), so by default it declares what that guarantees.
    capabilities: ProviderCapabilities = field(
        default_factory=lambda: ProviderCapabilities(
            operation_scoped_status=frozenset({OpType.CREATE_TRIP, OpType.INITIATE_CHECKOUT})
        )
    )
    confirm_after_polls: int = 0  # status lookups answering PENDING before CONFIRMED
    name: str = "mock"
    # Deterministic delayed execution. `before_execute` runs when a write request *arrives at
    # the provider*, before it is processed: a test uses it to let (fake) time pass or other
    # processes run while the caller is still waiting. Nothing sleeps; nothing is cancelled.
    # The provider's own notion of "now" (for request expiry) is `now_fn`.
    before_execute: Callable[[ProviderRequest], None] | None = None
    now_fn: Callable[[], datetime] | None = None

    def __post_init__(self) -> None:
        self._lock = threading.Lock()
        self._write_script: dict[OpType, deque[Write]] = defaultdict(deque)
        self._lookup_script: deque[Lookup] = deque()
        self._records: list[_Record] = []
        self._by_request: dict[str, list[_Record]] = defaultdict(list)
        self._counter = 0
        self.calls: list[ProviderRequest] = []
        self.replays = 0  # idempotent replays served without executing again
        self.expired_refusals = 0  # writes refused because request.expires_at had passed

    # ---------------------------------------------------------------- scripting

    def script_writes(self, op_type: OpType, *behaviours: Write) -> None:
        self._write_script[op_type].extend(behaviours)

    def script_lookups(self, *behaviours: Lookup) -> None:
        self._lookup_script.extend(behaviours)

    # ---------------------------------------------------------------- ledger

    def executions_of(self, request_id: str) -> int:
        return len(self._by_request[request_id])

    def total_executions(self, op_type: OpType | None = None) -> int:
        return sum(1 for r in self._records if op_type is None or r.kind is op_type)

    def calls_of(self, op_type: OpType) -> list[ProviderRequest]:
        return [c for c in self.calls if c.operation_type is op_type]

    # ---------------------------------------------------------------- port

    def create_trip(self, request: ProviderRequest) -> ProviderResponse:
        return self._write(request, "TRIP")

    def initiate_checkout(self, request: ProviderRequest) -> ProviderResponse:
        return self._write(request, "BKG")

    def get_status(self, request: ProviderRequest) -> ProviderResponse:
        with self._lock:
            self.calls.append(request)
            behaviour = self._lookup_script.popleft() if self._lookup_script else Lookup.TRUTH
            return self._lookup(request, behaviour)

    # ---------------------------------------------------------------- internals

    def _write(self, request: ProviderRequest, prefix: str) -> ProviderResponse:
        if self.before_execute is not None:
            self.before_execute(request)  # the request spends time in flight (outside the lock)
        with self._lock:
            self.calls.append(request)
            kind = request.operation_type
            if (
                self.capabilities.enforces_request_expiry
                and request.expires_at is not None
                and self.now_fn is not None
                and self.now_fn() > request.expires_at
            ):
                # A provider that declares request expiry never executes an expired request.
                self.expired_refusals += 1
                return ProviderResponse(
                    OpStatus.TRANSIENT_FAILURE, SideEffectCertainty.NOT_EXECUTED, detail="request expired"
                )
            if kind in self.capabilities.idempotent_writes and self._by_request[request.provider_request_id]:
                # Declared idempotency: same key => original result, no second execution.
                self.replays += 1
                rec = self._by_request[request.provider_request_id][0]
                return self._ok(rec.reference)
            queue = self._write_script[kind]
            behaviour = queue.popleft() if queue else Write.SUCCESS
            if behaviour is Write.REJECT:
                return ProviderResponse(OpStatus.REJECTED, SideEffectCertainty.EXECUTED, detail="rejected")
            if behaviour is Write.TRANSIENT:
                return ProviderResponse(
                    OpStatus.TRANSIENT_FAILURE, SideEffectCertainty.NOT_EXECUTED, detail="503 before processing"
                )
            if behaviour is Write.UNAVAILABLE:
                return ProviderResponse(
                    OpStatus.TRANSIENT_FAILURE, SideEffectCertainty.NOT_EXECUTED, detail="connection refused"
                )
            if behaviour is Write.TIMEOUT_BEFORE_EXECUTION:
                return ProviderResponse(OpStatus.TIMEOUT, SideEffectCertainty.MAYBE_EXECUTED, detail="timeout")
            rec = self._execute(request, prefix)
            if behaviour is Write.SUCCESS_LOST_RESPONSE:
                return ProviderResponse(OpStatus.TIMEOUT, SideEffectCertainty.MAYBE_EXECUTED, detail="timeout")
            return self._ok(rec.reference)

    def _execute(self, request: ProviderRequest, prefix: str) -> _Record:
        self._counter += 1
        rec = _Record(
            request.operation_type,
            f"{prefix}-{self._counter}",
            request.provider_request_id,
            parent_reference=request.provider_reference,
        )
        self._records.append(rec)
        self._by_request[request.provider_request_id].append(rec)
        return rec

    @staticmethod
    def _ok(reference: str) -> ProviderResponse:
        return ProviderResponse(OpStatus.SUCCEEDED, SideEffectCertainty.EXECUTED, provider_reference=reference)

    def _find(self, request: ProviderRequest) -> _Record | None:
        """Find what the lookup is about. Strict: a trip is never reported as a checkout."""
        kind = request.subject_operation_type
        if self.capabilities.lookup_by_client_reference and request.subject_request_id:
            found = self._by_request.get(request.subject_request_id)
            return found[-1] if found else None  # absence is meaningful for such a provider
        if request.provider_reference:
            for rec in reversed(self._records):
                if kind is not None and rec.kind is not kind:
                    continue
                if request.provider_reference in (rec.reference, rec.parent_reference):
                    return rec
        return None

    def _lookup(self, request: ProviderRequest, behaviour: Lookup) -> ProviderResponse:
        if behaviour is Lookup.LOOKUP_FAILED:
            return ProviderResponse(OpStatus.LOOKUP_FAILED, detail="lookup failed")
        if behaviour is Lookup.TIMEOUT:
            return ProviderResponse(OpStatus.TIMEOUT, detail="lookup timeout")
        if behaviour in (Lookup.NOT_FOUND, Lookup.NOT_FOUND_CLAIMING_AUTHORITY):
            return ProviderResponse(
                OpStatus.NOT_FOUND,
                subject_request_id=request.subject_request_id,  # "I searched for this key"
                not_found_authoritative=(
                    behaviour is Lookup.NOT_FOUND_CLAIMING_AUTHORITY
                    or self.capabilities.not_found_is_authoritative
                ),
            )
        rec = self._find(request)
        ref = rec.reference if rec else "BKG-SCRIPTED"
        # A scripted answer with no ledger record stands for a provider describing the named write.
        about = rec.request_id if rec else request.subject_request_id
        if behaviour is Lookup.CONFIRMED:
            return ProviderResponse(
                OpStatus.SUCCEEDED, provider_reference=ref, reported_state=ReportedState.CONFIRMED,
                subject_request_id=about,
            )
        if behaviour is Lookup.PENDING:
            return ProviderResponse(
                OpStatus.SUCCEEDED, provider_reference=ref, reported_state=ReportedState.PENDING,
                subject_request_id=about,
            )
        if behaviour is Lookup.FAILED:
            return ProviderResponse(
                OpStatus.SUCCEEDED, reported_state=ReportedState.FAILED, subject_request_id=about
            )
        # TRUTH
        if rec is None:
            return ProviderResponse(
                OpStatus.NOT_FOUND,
                not_found_authoritative=self.capabilities.not_found_is_authoritative,
                subject_request_id=request.subject_request_id,
            )
        if rec.kind is OpType.INITIATE_CHECKOUT:
            rec.polls_seen += 1
            state = (
                ReportedState.CONFIRMED
                if rec.polls_seen > self.confirm_after_polls
                else ReportedState.PENDING
            )
            return ProviderResponse(
                OpStatus.SUCCEEDED, provider_reference=rec.reference, reported_state=state,
                subject_request_id=about,
            )
        return ProviderResponse(
            OpStatus.SUCCEEDED, provider_reference=rec.reference, reported_state=ReportedState.PENDING,
            subject_request_id=about,
        )
