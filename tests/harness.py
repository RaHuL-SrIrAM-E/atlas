"""Shared test harness for orchestration tests (fake clock, wiring, crash injection)."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from threading import Lock
from typing import Any

from sqlalchemy.orm import Session, sessionmaker

from atlas.application.dispatcher import OperationDispatcher
from atlas.application.orchestrator import BookingOrchestrator
from atlas.application.provider import ProviderCapabilities
from atlas.application.reconciliation import ReconciliationService
from atlas.application.retry import ExponentialBackoff
from atlas.domain.models import ProviderOperationType as OpType
from atlas.infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from atlas.infrastructure.providers.mock import ScriptedMockProvider

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
PAYLOAD: dict[str, Any] = {"origin": "BLR", "dest": "DEL", "pax": 2}

IDEMPOTENT_ALL = frozenset({OpType.CREATE_TRIP, OpType.INITIATE_CHECKOUT})


class FakeClock:
    """The test stand-in for THE DATABASE'S CLOCK, shared by every simulated process.

    It implements the persistence TimeSource (`now(session)`), so every persisted timestamp,
    lease and schedule in a Harness comes from here, exactly as production time comes from
    PostgreSQL. A process-local clock cannot exist in the application any more.
    """

    def __init__(self, start: datetime = T0) -> None:
        self._now = start
        self._lock = Lock()

    def now(self, session: Any = None) -> datetime:
        with self._lock:
            return self._now

    def advance(self, **kwargs: float) -> None:
        with self._lock:
            self._now += timedelta(**kwargs)


class SimulatedCrash(BaseException):
    """Not an Exception: no handler in the application may swallow it."""


@dataclass
class CrashAt:
    """Checkpoint callable that raises SimulatedCrash the first time `name` is reached."""

    name: str | None = None
    nth: int = 1  # crash on the nth time this checkpoint is reached
    fired: bool = False
    count: int = 0
    seen: list[str] = field(default_factory=list)

    def __call__(self, name: str) -> None:
        self.seen.append(name)
        if name == self.name and not self.fired:
            self.count += 1
            if self.count == self.nth:
                self.fired = True
                raise SimulatedCrash(name)


@dataclass
class Harness:
    factory: sessionmaker[Session]
    provider: ScriptedMockProvider
    clock: FakeClock
    crash: CrashAt
    dispatcher: OperationDispatcher
    orchestrator: BookingOrchestrator
    reconciliation: ReconciliationService

    @classmethod
    def build(
        cls,
        factory: sessionmaker[Session],
        *,
        provider: ScriptedMockProvider | None = None,
        clock: FakeClock | None = None,
        crash: CrashAt | None = None,
        max_write_attempts: int = 3,
        max_lookup_attempts: int = 3,
        lease: timedelta = timedelta(seconds=60),
        client_deadline: timedelta | None = None,
        lease_margin: timedelta = timedelta(seconds=5),
        failure_policy: ExponentialBackoff | None = None,
        max_infra_streak: int = 3,
        min_idle: timedelta | None = None,  # None: the production default
    ) -> "Harness":
        provider = provider or ScriptedMockProvider()
        clock = clock or FakeClock()
        crash = crash or CrashAt()
        if provider.now_fn is None:
            provider.now_fn = clock.now  # the provider judges request expiry on the same timeline
        uow = lambda: SqlAlchemyUnitOfWork(factory, clock)  # noqa: E731
        dispatcher = OperationDispatcher(
            uow,
            provider,
            write_policy=ExponentialBackoff(max_write_attempts, timedelta(seconds=1), timedelta(seconds=8)),
            lookup_policy=ExponentialBackoff(max_lookup_attempts, timedelta(seconds=5), timedelta(seconds=60)),
            poll_interval=timedelta(seconds=30),
            lease_duration=lease,
            client_deadline=client_deadline,
            lease_margin=lease_margin,
            checkpoint=crash,
        )
        return cls(
            factory,
            provider,
            clock,
            crash,
            dispatcher,
            BookingOrchestrator(uow, provider, dispatcher, checkpoint=crash),
            ReconciliationService(
                uow,
                provider,
                dispatcher,
                checkpoint=crash,
                **({"failure_policy": failure_policy} if failure_policy else {}),
                max_consecutive_infrastructure_failures=max_infra_streak,
                **({} if min_idle is None else {"min_idle": min_idle}),
            ),
        )

    def new_booking(self, key: str = "k1", payload: dict[str, Any] | None = None):  # type: ignore[no-untyped-def]
        return self.orchestrator.create_booking(idempotency_key=key, payload=payload or PAYLOAD).stored.booking.id

    def restart(self, **kwargs: Any) -> "Harness":
        """A new 'process': fresh orchestrator/dispatcher over the same database and provider."""
        return Harness.build(
            self.factory, provider=self.provider, clock=self.clock, **kwargs
        )


def caps(
    *,
    idempotent: frozenset[OpType] = frozenset(),
    lookup: bool = True,
    authoritative: bool = False,
    finality: timedelta | None = None,
    consistent: bool | None = None,
    scoped: bool = True,
    max_duration: timedelta | None = None,
) -> ProviderCapabilities:
    """`finality` = the provider enforces request expiry, with this tolerance.

    `consistent` = lookups reflect every committed write; by default declared together with
    `finality`, pass False to withhold just that guarantee."""
    return ProviderCapabilities(
        idempotent_writes=idempotent,
        lookup_by_client_reference=lookup,
        not_found_is_authoritative=authoritative,
        consistent_lookups=finality is not None if consistent is None else consistent,
        operation_scoped_status=(
            frozenset({OpType.CREATE_TRIP, OpType.INITIATE_CHECKOUT}) if scoped else frozenset()
        ),
        max_request_duration=max_duration,
        enforces_request_expiry=finality is not None,
        request_expiry_tolerance=finality or timedelta(0),
    )


def assert_invariants(view) -> None:  # type: ignore[no-untyped-def]
    """Global safety invariants that must hold after ANY scenario."""
    from atlas.domain.models import ProviderOperationStatus as OpStatus, ReportedState
    from atlas.domain.states import BookingStatus as S
    from atlas.domain.transitions import is_definitive_failure

    events = view.events
    seqs = [e.event.sequence for e in events]
    assert seqs == list(range(len(seqs))), f"event sequence not contiguous: {seqs}"
    assert view.booking.booking.version == seqs[-1], "version must equal the last event sequence"
    for prev, nxt in zip(events, events[1:]):
        assert nxt.event.from_status is prev.event.to_status, "event chain broken"
    assert events[-1].event.to_status is view.booking.booking.status

    ops = {o.operation.id: o for o in view.operations}
    last = events[-1].event
    status = view.booking.booking.status
    if status is S.CONFIRMED:
        ev = ops[last.provider_operation_id].operation
        assert ev.type.value == "QUERY_STATUS" and ev.status is OpStatus.SUCCEEDED
        assert ev.reported_state is ReportedState.CONFIRMED and ev.provider_reference
    if status is S.FAILED and last.provider_operation_id is not None:
        assert is_definitive_failure(ops[last.provider_operation_id].operation)
    if status is S.FAILED and last.from_status is not S.CREATED:
        assert last.provider_operation_id is not None, "FAILED after dispatch needs evidence"
    # an unresolved write is never represented by a FAILED/CANCELLED booking
    for o in view.operations:
        if o.operation.status in (OpStatus.TIMEOUT, OpStatus.UNKNOWN):
            assert status is not S.FAILED or o.operation.id != last.provider_operation_id
    # never more than one unresolved write
    pending_writes = [
        o for o in view.operations
        if o.operation.status is OpStatus.PENDING and o.operation.type.value != "QUERY_STATUS"
    ]
    assert len(pending_writes) <= 1
