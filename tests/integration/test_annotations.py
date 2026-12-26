"""Hardening I2: the append-only `transaction_annotations` stream.

Covers: schema constraints, append-only enforcement, repository behaviour, locking, concurrent
sequence allocation, rollback atomicity, wiring of manual-review park/release, and the
deterministic merge with lifecycle events on real data.
"""

import threading
import time
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.dispatcher import apply_transition
from atlas.application.history import HistoryKind
from atlas.application.manual_review import release_from_manual_review
from atlas.domain.models import (
    AnnotationKind as K,
    ProviderOperation,
    ProviderOperationStatus as St,
    ProviderOperationType as Op,
)
from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.db.errors import (
    BookingNotFoundError,
    DuplicateRecordError,
    ForeignKeyViolationError,
    InvalidAnnotationError,
    InvalidPayloadError,
)
from atlas.infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from atlas.infrastructure.providers.mock import Lookup, ScriptedMockProvider, Write
from tests.harness import T0, CrashAt, FakeClock, Harness, SimulatedCrash, assert_invariants, caps
from tests.integration.helpers import run_concurrently


class TickingClock(FakeClock):
    """A database clock that moves on every read (strictly increasing), like a real one."""

    def now(self, session=None):  # type: ignore[no-untyped-def]
        with self._lock:
            value = self._now
            self._now += timedelta(milliseconds=1)
            return value


def uow(f: sessionmaker[Session], clock: FakeClock) -> SqlAlchemyUnitOfWork:
    return SqlAlchemyUnitOfWork(f, clock)


def new_booking(f, clock, key=None) -> UUID:  # type: ignore[no-untyped-def]
    with uow(f, clock) as u:
        out = u.create_booking_idempotent(
            provider="mock", idempotency_key=key or str(uuid4()), payload={"a": 1}, now=u.now()
        )
    return out.stored.booking.id


def new_operation(f, clock, bid, key="op-1") -> UUID:  # type: ignore[no-untyped-def]
    op = ProviderOperation(
        booking_id=bid, type=Op.CREATE_TRIP, status=St.PENDING, idempotency_key=key, created_at=T0
    )
    with uow(f, clock) as u:
        u.operations.add(op)
    return op.id


def annotate(f, clock, bid, kind=K.MANUAL_REVIEW_PARKED, **kw):  # type: ignore[no-untyped-def]
    """The correct calling convention: lock first, then read database time, then append."""
    with uow(f, clock) as u:
        u.bookings.get_for_update(bid)
        return u.annotations.append(bid, kind, now=u.now(), **kw)


def listed(f, clock, bid):  # type: ignore[no-untyped-def]
    with uow(f, clock) as u:
        return u.annotations.list_for_transaction(bid)


def count(f, table: str) -> int:  # type: ignore[no-untyped-def]
    with SqlAlchemyUnitOfWork(f) as u:
        return u.annotations._session.execute(text(f"SELECT count(*) FROM {table}")).scalar_one()  # type: ignore[attr-defined]


def raw(f, sql: str, params: dict | None = None):  # type: ignore[no-untyped-def,type-arg]
    with SqlAlchemyUnitOfWork(f) as u:
        return u.annotations._session.execute(text(sql), params or {})  # type: ignore[attr-defined]


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(T0)


# ====================================================================================================
# repository behaviour
# ====================================================================================================


def test_append_assigns_gapless_sequences_and_reads_status_and_version_from_the_locked_row(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    bid = new_booking(session_factory, clock)
    first = annotate(session_factory, clock, bid, detail={"reason": "x"})
    assert (first.sequence, first.booking_status, first.booking_version) == (1, S.CREATED, 0)

    with uow(session_factory, clock) as u:  # move the booking on, then annotate in the same txn
        sb = u.bookings.get_for_update(bid)
        apply_transition(
            u, sb, S.OUTCOME_UNKNOWN, now=u.now(), evidence=None, reason="t", metadata={}, provider_reference=None
        )
        second = u.annotations.append(bid, K.CONTRADICTION_DETECTED, now=u.now())
    assert (second.sequence, second.booking_status, second.booking_version) == (2, S.OUTCOME_UNKNOWN, 1)
    assert [a.sequence for a in listed(session_factory, clock, bid)] == [1, 2]


def test_sequences_are_per_booking(session_factory: sessionmaker[Session], clock: FakeClock) -> None:
    a, b = new_booking(session_factory, clock), new_booking(session_factory, clock)
    for bid in (a, a, b, a, b):
        annotate(session_factory, clock, bid)
    assert [x.sequence for x in listed(session_factory, clock, a)] == [1, 2, 3]
    assert [x.sequence for x in listed(session_factory, clock, b)] == [1, 2]


def test_append_stores_everything_it_is_given(session_factory: sessionmaker[Session], clock: FakeClock) -> None:
    bid = new_booking(session_factory, clock)
    op_id = new_operation(session_factory, clock, bid)
    given = uuid4()
    a = annotate(
        session_factory, clock, bid, K.OPERATOR_RESOLUTION, operation_id=op_id,
        detail={"reason": "checked with provider", "n": 3, "nested": {"ok": True}}, annotation_id=given,
    )
    (stored,) = listed(session_factory, clock, bid)
    assert stored == a and stored.id == given and stored.operation_id == op_id
    assert stored.detail["nested"] == {"ok": True} and stored.occurred_at == T0


def test_unknown_booking_is_rejected(session_factory: sessionmaker[Session], clock: FakeClock) -> None:
    with pytest.raises(BookingNotFoundError), uow(session_factory, clock) as u:
        u.annotations.append(uuid4(), K.MANUAL_REVIEW_PARKED, now=u.now())


@pytest.mark.parametrize(
    "detail",
    [{"card_number": "4111"}, {"ok": {"password": "x"}}, {"f": 1.5}, {"bad": object()}],
)
def test_sensitive_or_non_canonical_detail_is_rejected_and_nothing_is_stored(
    session_factory: sessionmaker[Session], clock: FakeClock, detail: dict  # type: ignore[type-arg]
) -> None:
    bid = new_booking(session_factory, clock)
    with pytest.raises(InvalidPayloadError):
        annotate(session_factory, clock, bid, detail=detail)
    assert listed(session_factory, clock, bid) == []


def test_an_operation_of_another_booking_is_rejected(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    a, b = new_booking(session_factory, clock), new_booking(session_factory, clock)
    op_of_a = new_operation(session_factory, clock, a)
    with pytest.raises(ForeignKeyViolationError):
        annotate(session_factory, clock, b, operation_id=op_of_a)
    assert listed(session_factory, clock, b) == []


def test_a_reused_annotation_id_is_a_duplicate(session_factory: sessionmaker[Session], clock: FakeClock) -> None:
    bid = new_booking(session_factory, clock)
    same = uuid4()
    annotate(session_factory, clock, bid, annotation_id=same)
    with pytest.raises(DuplicateRecordError):
        annotate(session_factory, clock, bid, annotation_id=same)
    assert len(listed(session_factory, clock, bid)) == 1


def test_timestamps_are_validated_strictly_never_clamped(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    bid = new_booking(session_factory, clock)
    clock.advance(seconds=10)
    annotate(session_factory, clock, bid)
    with pytest.raises(InvalidAnnotationError, match="previous annotation"), uow(session_factory, clock) as u:
        u.annotations.append(bid, K.MANUAL_REVIEW_PARKED, now=T0 + timedelta(seconds=5))
    # and not before the booking's own last change either
    with uow(session_factory, clock) as u:
        sb = u.bookings.get_for_update(bid)
        apply_transition(
            u, sb, S.OUTCOME_UNKNOWN, now=T0 + timedelta(seconds=20), evidence=None, reason="t",
            metadata={}, provider_reference=None,
        )
    with pytest.raises(InvalidAnnotationError, match="booking's last change"), uow(session_factory, clock) as u:
        u.annotations.append(bid, K.MANUAL_REVIEW_PARKED, now=T0 + timedelta(seconds=15))
    assert len(listed(session_factory, clock, bid)) == 1


def test_reading_time_before_the_lock_is_detected_not_silently_accepted(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    """A caller that reads `now` BEFORE the lock can carry a stale timestamp. The repository
    refuses it instead of recording a history that goes backwards."""
    bid = new_booking(session_factory, clock)
    stale_now = clock.now()
    clock.advance(seconds=30)
    annotate(session_factory, clock, bid)  # someone else, later
    with pytest.raises(InvalidAnnotationError), uow(session_factory, clock) as u:
        u.annotations.append(bid, K.MANUAL_REVIEW_PARKED, now=stale_now)


def test_the_repository_exposes_no_update_or_delete() -> None:
    from atlas.infrastructure.db.repositories import AnnotationRepository

    public = {n for n in dir(AnnotationRepository) if not n.startswith("_")}
    assert public == {"append", "list_for_transaction"}


# ====================================================================================================
# append-only enforcement (database)
# ====================================================================================================


def seeded(f, clock):  # type: ignore[no-untyped-def]
    bid = new_booking(f, clock)
    annotate(f, clock, bid, detail={"reason": "original"})
    return bid


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE transaction_annotations SET kind = 'CONTRADICTION_DETECTED'",
        "UPDATE transaction_annotations SET detail = '{}'::jsonb",
        "UPDATE transaction_annotations SET occurred_at = occurred_at + interval '1 day'",
        "UPDATE transaction_annotations SET sequence = sequence + 100",
        "DELETE FROM transaction_annotations",
        "TRUNCATE transaction_annotations",
    ],
)
def test_the_database_forbids_changing_or_removing_an_annotation(
    session_factory: sessionmaker[Session], clock: FakeClock, sql: str
) -> None:
    bid = seeded(session_factory, clock)
    with pytest.raises(DBAPIError, match="append-only"):
        raw(session_factory, sql)
    (kept,) = listed(session_factory, clock, bid)
    assert kept.detail == {"reason": "original"} and kept.sequence == 1 and kept.occurred_at == T0


def test_a_booking_with_annotations_cannot_be_deleted(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    seeded(session_factory, clock)
    with pytest.raises(DBAPIError) as info:
        raw(session_factory, "DELETE FROM booking_transactions")
    assert getattr(info.value.orig, "sqlstate", None) == "23503"  # RESTRICT: no history cascades away


def test_the_append_only_guard_is_independent_of_the_events_guard(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    seeded(session_factory, clock)
    with pytest.raises(DBAPIError, match="transaction_events is append-only"):
        raw(session_factory, "DELETE FROM transaction_events")


# ====================================================================================================
# schema constraints
# ====================================================================================================

INSERT = (
    "INSERT INTO transaction_annotations (annotation_id, transaction_id, sequence, kind, "
    "booking_status, booking_version, operation_id, detail, occurred_at) VALUES "
    "(:id, :txn, :seq, :kind, :status, :ver, :op, CAST(:detail AS jsonb), :at)"
)


def insert(f, bid, **over):  # type: ignore[no-untyped-def]
    params = dict(
        id=uuid4(), txn=bid, seq=1, kind="MANUAL_REVIEW_PARKED", status="CREATED", ver=0, op=None,
        detail="{}", at=T0,
    )
    params.update(over)
    return raw(f, INSERT, params)


@pytest.mark.parametrize(
    ("over", "sqlstate"),
    [
        ({"kind": "NOT_A_KIND"}, "23514"),
        ({"status": "NOT_A_STATUS"}, "23514"),
        ({"seq": 0}, "23514"),
        ({"ver": -1}, "23514"),
        ({"detail": "[1, 2]"}, "23514"),
        ({"detail": '"text"'}, "23514"),
        ({"txn": uuid4()}, "23503"),  # no such booking
    ],
)
def test_annotation_constraints(
    session_factory: sessionmaker[Session], clock: FakeClock, over: dict, sqlstate: str  # type: ignore[type-arg]
) -> None:
    bid = new_booking(session_factory, clock)
    with pytest.raises(DBAPIError) as info:
        insert(session_factory, over.pop("txn", bid), **over)
    assert getattr(info.value.orig, "sqlstate", None) == sqlstate


def test_sequence_is_unique_per_booking(session_factory: sessionmaker[Session], clock: FakeClock) -> None:
    bid = new_booking(session_factory, clock)
    insert(session_factory, bid, seq=1)
    with pytest.raises(DBAPIError) as info:
        insert(session_factory, bid, seq=1)
    assert getattr(info.value.orig, "sqlstate", None) == "23505"
    insert(session_factory, bid, seq=2)  # a different sequence is fine


def test_the_operation_foreign_key_is_composite_and_same_booking(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    a, b = new_booking(session_factory, clock), new_booking(session_factory, clock)
    op_a = new_operation(session_factory, clock, a)
    insert(session_factory, a, op=op_a)  # ok: its own booking's operation
    with pytest.raises(DBAPIError) as info:
        insert(session_factory, b, op=op_a)
    assert getattr(info.value.orig, "sqlstate", None) == "23503"


# ====================================================================================================
# locking
# ====================================================================================================


def test_append_blocks_while_another_transaction_holds_the_booking_lock(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    bid = new_booking(session_factory, clock)
    holding, release, done = threading.Event(), threading.Event(), threading.Event()
    result: dict[str, object] = {}

    def holder() -> None:
        with uow(session_factory, clock) as u:
            u.bookings.get_for_update(bid)
            holding.set()
            assert release.wait(30)

    def writer() -> None:
        try:
            with uow(session_factory, clock) as u:
                result["a"] = u.annotations.append(bid, K.MANUAL_REVIEW_PARKED, now=u.now())
        finally:
            done.set()

    t1 = threading.Thread(target=holder)
    t1.start()
    assert holding.wait(30)
    t2 = threading.Thread(target=writer)
    t2.start()
    assert not done.wait(1.0), "append must wait for the booking row lock"
    release.set()
    t1.join(30)
    t2.join(30)
    assert done.is_set() and result["a"].sequence == 1  # type: ignore[union-attr]


def test_annotation_and_transition_writers_serialise_on_the_same_lock(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    """An annotation written while a transition holds the lock lands AFTER it and records the new version."""
    bid = new_booking(session_factory, clock)
    holding, release = threading.Event(), threading.Event()
    seen: dict[str, object] = {}

    def transitioner() -> None:
        with uow(session_factory, clock) as u:
            sb = u.bookings.get_for_update(bid)
            apply_transition(
                u, sb, S.OUTCOME_UNKNOWN, now=u.now(), evidence=None, reason="t", metadata={}, provider_reference=None
            )
            holding.set()
            assert release.wait(30)

    def annotator() -> None:
        seen["a"] = annotate(session_factory, clock, bid)

    t1 = threading.Thread(target=transitioner)
    t1.start()
    assert holding.wait(30)
    t2 = threading.Thread(target=annotator)
    t2.start()
    time.sleep(0.5)
    assert "a" not in seen  # still waiting on the uncommitted transition
    release.set()
    t1.join(30)
    t2.join(30)
    a = seen["a"]
    assert (a.booking_status, a.booking_version) == (S.OUTCOME_UNKNOWN, 1)  # type: ignore[attr-defined]


# ====================================================================================================
# concurrent sequence allocation
# ====================================================================================================


@pytest.mark.parametrize("round_", range(3))
def test_concurrent_appends_to_one_booking_get_unique_gapless_sequences(
    session_factory: sessionmaker[Session], round_: int
) -> None:
    clock = TickingClock(T0)
    bid = new_booking(session_factory, clock)
    threads, per_thread = 16, 5

    def worker() -> list[int]:
        out = []
        for _ in range(per_thread):
            out.append(annotate(session_factory, clock, bid).sequence)
        return out

    results = run_concurrently([worker for _ in range(threads)])  # type: ignore[misc]
    errors = [r for r in results if isinstance(r, BaseException)]
    assert errors == [], errors
    allocated = sorted(s for r in results for s in r)  # type: ignore[union-attr]
    assert allocated == list(range(1, threads * per_thread + 1))  # no duplicate, no gap
    stored = listed(session_factory, clock, bid)
    assert [a.sequence for a in stored] == list(range(1, 81))
    times = [a.occurred_at for a in stored]
    assert times == sorted(times)  # time never goes backwards along the sequence


def test_concurrent_appends_to_many_bookings_do_not_interfere(session_factory: sessionmaker[Session]) -> None:
    clock = TickingClock(T0)
    bids = [new_booking(session_factory, clock) for _ in range(5)]
    fns = [(lambda b=b: [annotate(session_factory, clock, b) for _ in range(4)]) for b in bids for _ in range(4)]
    results = run_concurrently(fns)  # type: ignore[arg-type]
    assert [r for r in results if isinstance(r, BaseException)] == []
    for b in bids:
        assert [a.sequence for a in listed(session_factory, clock, b)] == list(range(1, 17))


def test_annotations_racing_with_lifecycle_transitions_stay_causally_ordered(
    session_factory: sessionmaker[Session],
) -> None:
    clock = TickingClock(T0)
    provider = ScriptedMockProvider(caps(), confirm_after_polls=0)
    h = Harness.build(session_factory, provider=provider, clock=clock)
    bid = h.new_booking()
    fns = [lambda: h.orchestrator.advance(bid) for _ in range(4)] + [
        (lambda: [annotate(session_factory, clock, bid, K.CONTRADICTION_DETECTED) for _ in range(10)])
        for _ in range(4)
    ]
    results = run_concurrently(fns)  # type: ignore[arg-type]
    assert [r for r in results if isinstance(r, BaseException)] == []
    view = h.orchestrator.advance(bid)
    notes = view.annotations
    assert [a.sequence for a in notes] == list(range(1, 41))
    versions = [a.booking_version for a in notes]
    assert versions == sorted(versions)  # a later annotation never records an earlier version
    max_version = view.booking.booking.version
    assert all(0 <= v <= max_version for v in versions)

    history = view.history
    position = {e.id: i for i, e in enumerate(history)}
    for a in notes:  # each sits after its own version's event and before the next event
        after = next(e for e in view.events if e.event.sequence == a.booking_version).event
        assert position[str(after.id)] < position[str(a.id)]
        nxt = next((e.event for e in view.events if e.event.sequence == a.booking_version + 1), None)
        if nxt is not None:
            assert position[str(a.id)] < position[str(nxt.id)]
    assert_invariants(view)


# ====================================================================================================
# rollback atomicity
# ====================================================================================================


def test_an_annotation_in_a_rolled_back_transaction_is_not_persisted(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    bid = new_booking(session_factory, clock)
    with pytest.raises(RuntimeError), uow(session_factory, clock) as u:
        u.bookings.get_for_update(bid)
        u.annotations.append(bid, K.MANUAL_REVIEW_PARKED, now=u.now())
        raise RuntimeError("boom")
    assert listed(session_factory, clock, bid) == []
    assert annotate(session_factory, clock, bid).sequence == 1  # and no sequence was burned


def test_a_simulated_crash_rolls_the_annotation_back_too(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    bid = new_booking(session_factory, clock)
    with pytest.raises(SimulatedCrash), uow(session_factory, clock) as u:
        u.annotations.append(bid, K.MANUAL_REVIEW_PARKED, now=u.now())
        raise SimulatedCrash("kill -9")
    assert listed(session_factory, clock, bid) == []


def test_a_transition_and_its_annotation_commit_or_roll_back_together(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    bid = new_booking(session_factory, clock)
    with pytest.raises(RuntimeError), uow(session_factory, clock) as u:
        sb = u.bookings.get_for_update(bid)
        apply_transition(
            u, sb, S.OUTCOME_UNKNOWN, now=u.now(), evidence=None, reason="t", metadata={}, provider_reference=None
        )
        u.annotations.append(bid, K.CONTRADICTION_DETECTED, now=u.now())
        raise RuntimeError("late failure")
    with uow(session_factory, clock) as u:
        assert u.bookings.get(bid).booking.status is S.CREATED  # type: ignore[union-attr]
        assert len(u.events.list_for_transaction(bid)) == 1  # only BOOKING_CREATED
        assert u.annotations.list_for_transaction(bid) == []


def test_a_rejected_annotation_rolls_back_the_transition_in_the_same_transaction(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    bid = new_booking(session_factory, clock)
    with pytest.raises(InvalidPayloadError), uow(session_factory, clock) as u:
        sb = u.bookings.get_for_update(bid)
        apply_transition(
            u, sb, S.OUTCOME_UNKNOWN, now=u.now(), evidence=None, reason="t", metadata={}, provider_reference=None
        )
        u.annotations.append(bid, K.CONTRADICTION_DETECTED, now=u.now(), detail={"password": "x"})
    with uow(session_factory, clock) as u:
        assert u.bookings.get(bid).booking.status is S.CREATED  # type: ignore[union-attr]


def parked(f, **kw):  # type: ignore[no-untyped-def]
    """A trip whose provably-NOT_EXECUTED retries are exhausted: parked for manual review."""
    provider = ScriptedMockProvider(caps())
    provider.script_writes(Op.CREATE_TRIP, *[Write.TRANSIENT] * 2)
    h = Harness.build(f, provider=provider, max_write_attempts=2, **kw)
    bid = h.new_booking()
    for _ in range(3):
        h.orchestrator.advance(bid)
        h.clock.advance(seconds=30)
    return h, bid


def test_a_crash_before_the_result_commits_leaves_neither_the_park_nor_its_annotation(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps())
    provider.script_writes(Op.CREATE_TRIP, *[Write.TRANSIENT] * 2)
    h = Harness.build(
        session_factory, provider=provider, max_write_attempts=2, crash=CrashAt("before_commit_record", nth=2)
    )
    bid = h.new_booking()
    with pytest.raises(SimulatedCrash):
        for _ in range(3):
            h.orchestrator.advance(bid)
            h.clock.advance(seconds=30)
    view = h.orchestrator.get_status(bid)
    assert view.booking.manual_review_reason is None  # the park rolled back...
    assert view.annotations == []  # ...together with its annotation
    assert not any(o.manual_review_reason for o in view.operations)


# ====================================================================================================
# wiring: manual-review park and release write annotations
# ====================================================================================================


def test_parking_for_exhausted_retries_writes_exactly_one_annotation(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid = parked(session_factory)
    view = h.orchestrator.get_status(bid)
    (a,) = view.annotations
    assert a.kind is K.MANUAL_REVIEW_PARKED and a.sequence == 1
    assert a.detail["reason"] == view.booking.manual_review_reason and a.detail["source"] == "dispatcher"
    trip = next(o for o in view.operations if o.operation.type is Op.CREATE_TRIP)
    assert a.operation_id == trip.operation.id and trip.manual_review_reason == a.detail["reason"]
    assert a.booking_status is S.CREATED and a.booking_version == view.booking.booking.version
    assert a.occurred_at == trip.updated_at  # database time, same instant as the park
    assert_invariants(view)


def test_parking_after_inconclusive_lookups_is_annotated_with_the_lookup(
    session_factory: sessionmaker[Session],
) -> None:
    provider = ScriptedMockProvider(caps())
    provider.script_writes(Op.INITIATE_CHECKOUT, Write.SUCCESS_LOST_RESPONSE)
    provider.script_lookups(*[Lookup.TIMEOUT] * 3)
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    for _ in range(6):
        h.clock.advance(minutes=5)
        h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    assert view.booking.manual_review_reason
    (a,) = [x for x in view.annotations if x.kind is K.MANUAL_REVIEW_PARKED]
    lookup_ids = {o.operation.id for o in view.operations if o.operation.type is Op.QUERY_STATUS}
    assert a.operation_id in lookup_ids and a.detail["reason"] == view.booking.manual_review_reason
    assert a.booking_status is S.RECONCILIATION_REQUIRED


def test_parking_when_no_lookup_is_possible_is_annotated(session_factory: sessionmaker[Session]) -> None:
    provider = ScriptedMockProvider(caps(lookup=False))
    provider.script_writes(Op.CREATE_TRIP, Write.SUCCESS_LOST_RESPONSE)
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    for _ in range(3):
        h.reconciliation.run_once()
        h.clock.advance(minutes=5)
    view = h.orchestrator.get_status(bid)
    (a,) = view.annotations
    assert a.kind is K.MANUAL_REVIEW_PARKED and a.detail["source"] == "lookup"
    assert a.detail["reason"] == view.booking.manual_review_reason
    trip = next(o for o in view.operations if o.operation.type is Op.CREATE_TRIP)
    assert a.operation_id == trip.operation.id


def test_releasing_writes_one_annotation_with_the_previous_reason_and_operations(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid = parked(session_factory)
    previous = h.orchestrator.get_status(bid).booking.manual_review_reason
    factory = lambda: SqlAlchemyUnitOfWork(session_factory, h.clock)  # noqa: E731
    h.clock.advance(seconds=60)
    assert release_from_manual_review(factory, None, bid) == 1
    view = h.orchestrator.get_status(bid)
    park, release = view.annotations
    assert (park.kind, release.kind) == (K.MANUAL_REVIEW_PARKED, K.MANUAL_REVIEW_RELEASED)
    assert (park.sequence, release.sequence) == (1, 2)
    trip = next(o for o in view.operations if o.operation.type is Op.CREATE_TRIP)
    assert release.detail == {"previous_reason": previous, "released_operations": [str(trip.operation.id)]}
    assert release.occurred_at == h.clock.now() and release.occurred_at > park.occurred_at
    # releasing again changes nothing and writes nothing
    assert release_from_manual_review(factory, None, bid) == 0
    assert len(h.orchestrator.get_status(bid).annotations) == 2


def test_releasing_a_booking_that_was_never_parked_writes_nothing(
    session_factory: sessionmaker[Session],
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid = h.new_booking()
    assert release_from_manual_review(lambda: SqlAlchemyUnitOfWork(session_factory, h.clock), None, bid) == 0
    assert h.orchestrator.get_status(bid).annotations == []


def test_a_healthy_workflow_writes_no_annotations_and_does_not_change_events(
    session_factory: sessionmaker[Session],
) -> None:
    h = Harness.build(session_factory, provider=ScriptedMockProvider(caps()))
    bid = h.new_booking()
    view = h.orchestrator.advance(bid)
    assert view.booking.booking.status is S.CONFIRMED and view.annotations == []
    assert [e.event.sequence for e in view.events] == list(range(0, view.booking.booking.version + 1))
    assert [e.id for e in view.history] == [str(e.event.id) for e in view.events]


# ====================================================================================================
# the merged history on real data
# ====================================================================================================


def test_the_merged_history_places_the_park_after_the_lifecycle_state_it_happened_in(
    session_factory: sessionmaker[Session],
) -> None:
    h, bid = parked(session_factory)
    view = h.orchestrator.get_status(bid)
    kinds = [(e.kind, e.booking_version) for e in view.history]
    assert kinds == [(HistoryKind.EVENT, 0), (HistoryKind.ANNOTATION, 0)]  # parked while CREATED
    assert view.history[1].annotation == view.annotations[0]


def test_the_merge_is_stable_when_every_timestamp_is_identical(
    session_factory: sessionmaker[Session], clock: FakeClock
) -> None:
    bid = new_booking(session_factory, clock)  # the shared FakeClock never moves: all timestamps tie
    with uow(session_factory, clock) as u:
        sb = u.bookings.get_for_update(bid)
        u.annotations.append(bid, K.CONTRADICTION_DETECTED, now=u.now())
        apply_transition(
            u, sb, S.OUTCOME_UNKNOWN, now=u.now(), evidence=None, reason="t", metadata={}, provider_reference=None
        )
        u.annotations.append(bid, K.MANUAL_REVIEW_PARKED, now=u.now())
    from atlas.application.history import merge_history

    with uow(session_factory, clock) as u:
        events = u.events.list_for_transaction(bid)
        notes = u.annotations.list_for_transaction(bid)
    merged = merge_history(events, notes)
    assert len({e.occurred_at for e in merged}) == 1  # a total timestamp tie
    assert [(e.kind.value, e.booking_version, e.sequence) for e in merged] == [
        ("EVENT", 0, 0), ("ANNOTATION", 0, 1), ("EVENT", 1, 1), ("ANNOTATION", 1, 2),
    ]
    assert merge_history(reversed(events), reversed(notes)) == merged  # input order is irrelevant


def test_append_allocates_sequences_safely_on_its_own_without_any_outer_lock(
    session_factory: sessionmaker[Session],
) -> None:
    """`append` takes the booking row lock itself: callers that forget to lock cannot collide.
    (A constant database clock keeps the timestamp rule out of this check.)"""
    clock = FakeClock(T0)
    bid = new_booking(session_factory, clock)

    def bare_append() -> list[int]:
        out = []
        for _ in range(5):
            with uow(session_factory, clock) as u:
                out.append(u.annotations.append(bid, K.MANUAL_REVIEW_PARKED, now=u.now()).sequence)
        return out

    results = run_concurrently([bare_append for _ in range(16)])  # type: ignore[misc]
    assert [r for r in results if isinstance(r, BaseException)] == []
    assert sorted(s for r in results for s in r) == list(range(1, 81))  # type: ignore[union-attr]
    assert [a.sequence for a in listed(session_factory, clock, bid)] == list(range(1, 81))


def test_parking_a_reconciling_booking_with_nothing_to_reconcile_is_annotated(
    session_factory: sessionmaker[Session],
) -> None:
    """Defensive path: RECONCILIATION_REQUIRED but no uncertain write exists (here forced by
    settling the trip behind Atlas's back). The booking is parked, never guessed at."""
    provider = ScriptedMockProvider(caps())
    provider.script_writes(Op.CREATE_TRIP, Write.TIMEOUT_BEFORE_EXECUTION)
    provider.script_lookups(Lookup.TIMEOUT)
    h = Harness.build(session_factory, provider=provider)
    bid = h.new_booking()
    h.orchestrator.advance(bid)
    h.reconciliation.run_once()  # OUTCOME_UNKNOWN -> RECONCILIATION_REQUIRED, first lookup inconclusive
    assert h.orchestrator.get_status(bid).booking.booking.status is S.RECONCILIATION_REQUIRED
    raw(
        session_factory,
        "UPDATE provider_operations SET status = 'SUCCEEDED', side_effect_certainty = 'EXECUTED', "
        "provider_reference = 'TRIP-X' WHERE operation_type = 'CREATE_TRIP'",
    )
    h.clock.advance(minutes=10)
    h.reconciliation.run_once()
    view = h.orchestrator.get_status(bid)
    reason = "reconciliation required but no uncertain operation found"
    assert view.booking.manual_review_reason == reason
    (a,) = [x for x in view.annotations if x.kind is K.MANUAL_REVIEW_PARKED]
    assert a.detail == {"reason": reason, "source": "lookup"} and a.operation_id is None
    assert a.booking_status is S.RECONCILIATION_REQUIRED
