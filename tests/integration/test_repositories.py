from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session, sessionmaker

from atlas.domain.models import (
    BookingEventType,
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
)
from atlas.domain.states import BookingStatus as S
from atlas.domain.transitions import create_booking, transition
from atlas.infrastructure.db.engine import session_scope
from atlas.infrastructure.db.errors import (
    BookingNotFoundError,
    ConcurrentModificationError,
    DuplicateRecordError,
    ForeignKeyViolationError,
    InvalidPayloadError,
    OperationNotFoundError,
)
from atlas.infrastructure.db.repositories import (
    BookingRepository,
    EventRepository,
    OperationRepository,
)
from tests.integration.helpers import PAYLOAD, T0, T1, counts, operation, transition_event

Factory = sessionmaker[Session]


def new_booking(factory: Factory, *, with_event: bool = True):  # type: ignore[no-untyped-def]
    result = create_booking(now=T0)
    with session_scope(factory) as s:
        BookingRepository(s).add(result.booking, provider="mock", request_payload=PAYLOAD)
        if with_event:
            EventRepository(s).append(result.event)
    return result


def sqlstate(exc: DBAPIError) -> str | None:
    return getattr(exc.orig, "sqlstate", None)


# ---- bookings -------------------------------------------------------------


def test_booking_roundtrip(session_factory: Factory) -> None:
    result = new_booking(session_factory)
    with session_scope(session_factory) as s:
        stored = BookingRepository(s).get(result.booking.id)
    assert stored is not None
    assert stored.booking == result.booking
    assert stored.provider == "mock" and stored.provider_reference is None
    assert stored.request_payload == PAYLOAD
    assert stored.booking.created_at.utcoffset() == timedelta(0)


def test_get_missing_booking_returns_none(session_factory: Factory) -> None:
    with session_scope(session_factory) as s:
        assert BookingRepository(s).get(uuid4()) is None


def test_duplicate_booking_id_rejected(session_factory: Factory) -> None:
    result = new_booking(session_factory, with_event=False)
    with pytest.raises(DuplicateRecordError), session_scope(session_factory) as s:
        BookingRepository(s).add(result.booking, provider="mock", request_payload=PAYLOAD)


def test_booking_payload_must_be_canonicalisable(session_factory: Factory) -> None:
    result = create_booking(now=T0)
    with pytest.raises(InvalidPayloadError), session_scope(session_factory) as s:
        BookingRepository(s).add(result.booking, provider="mock", request_payload={"a": 1.5})
    assert counts(session_factory)["bookings"] == 0


def test_booking_update_compare_and_set(session_factory: Factory) -> None:
    created = new_booking(session_factory)
    moved = transition(created.booking, S.TRIP_CREATED, now=T1)
    with session_scope(session_factory) as s:
        BookingRepository(s).update(moved.booking, expected_version=0, provider_reference="PNR-1")
    with session_scope(session_factory) as s:
        stored = BookingRepository(s).get(created.booking.id)
    assert stored is not None
    assert stored.booking == moved.booking and stored.provider_reference == "PNR-1"

    # stale expected version
    with pytest.raises(ConcurrentModificationError), session_scope(session_factory) as s:
        BookingRepository(s).update(moved.booking, expected_version=0)
    # provider_reference=None leaves it unchanged
    nxt = transition(moved.booking, S.CHECKOUT_INITIATED, now=T1)
    with session_scope(session_factory) as s:
        BookingRepository(s).update(nxt.booking, expected_version=1)
        stored = BookingRepository(s).get(created.booking.id)
    assert stored is not None and stored.provider_reference == "PNR-1"


def test_booking_update_missing_and_version_jump(session_factory: Factory) -> None:
    created = create_booking(now=T0)
    moved = transition(created.booking, S.TRIP_CREATED, now=T1)
    with pytest.raises(BookingNotFoundError), session_scope(session_factory) as s:
        BookingRepository(s).update(moved.booking, expected_version=0)
    with pytest.raises(ValueError), session_scope(session_factory) as s:
        BookingRepository(s).update(moved.booking, expected_version=5)


# ---- events ---------------------------------------------------------------


def test_events_returned_in_sequence_order(session_factory: Factory) -> None:
    created = new_booking(session_factory)
    bid = created.booking.id
    with session_scope(session_factory) as s:  # inserted out of order on purpose
        repo = EventRepository(s)
        repo.append(transition_event(bid, 3))
        repo.append(transition_event(bid, 1))
        repo.append(transition_event(bid, 2))
    with session_scope(session_factory) as s:
        events = EventRepository(s).list_for_transaction(bid)
    assert [e.event.sequence for e in events] == [0, 1, 2, 3]
    assert events[0].event.type is BookingEventType.BOOKING_CREATED
    assert events[0].event.from_status is None
    assert events[1].event.from_status is S.CREATED


def test_event_roundtrip_with_metadata_and_reason(session_factory: Factory) -> None:
    created = new_booking(session_factory, with_event=False)
    moved = transition(created.booking, S.TRIP_CREATED, now=T1, reason="trip ok")
    with session_scope(session_factory) as s:
        EventRepository(s).append(moved.event, {"attempt": 2, "ctx": {"a": [1, True]}})
    with session_scope(session_factory) as s:
        [stored] = EventRepository(s).list_for_transaction(created.booking.id)
    assert stored.event == moved.event
    assert stored.event.reason == "trip ok"
    assert stored.metadata == {"attempt": 2, "ctx": {"a": [1, True]}, "reason": "trip ok"}


def test_event_metadata_reason_conflict_rejected(session_factory: Factory) -> None:
    created = new_booking(session_factory, with_event=False)
    moved = transition(created.booking, S.TRIP_CREATED, now=T1, reason="a")
    with pytest.raises(ValueError), session_scope(session_factory) as s:
        EventRepository(s).append(moved.event, {"reason": "b"})


@pytest.mark.parametrize("bad", [{"password": "x"}, {"ctx": {"card_number": "4111"}}, {"x": 1.5}])
def test_event_metadata_rejects_sensitive_or_invalid(session_factory: Factory, bad: dict) -> None:  # type: ignore[type-arg]
    created = new_booking(session_factory, with_event=False)
    with pytest.raises(InvalidPayloadError), session_scope(session_factory) as s:
        EventRepository(s).append(create_booking(now=T0, booking_id=created.booking.id).event, bad)
    assert counts(session_factory)["events"] == 0


def test_event_sequence_unique_per_transaction(session_factory: Factory) -> None:
    created = new_booking(session_factory)
    with pytest.raises(DuplicateRecordError), session_scope(session_factory) as s:
        EventRepository(s).append(create_booking(now=T0, booking_id=created.booking.id).event)
    other = new_booking(session_factory)  # same sequence 0 under another transaction is fine
    assert other.booking.id != created.booking.id
    assert counts(session_factory)["events"] == 2


def test_event_requires_existing_transaction(session_factory: Factory) -> None:
    with pytest.raises(ForeignKeyViolationError), session_scope(session_factory) as s:
        EventRepository(s).append(create_booking(now=T0).event)


def test_event_operation_must_belong_to_same_transaction(session_factory: Factory) -> None:
    a = new_booking(session_factory)
    b = new_booking(session_factory)
    op_b = operation(b.booking.id)
    with session_scope(session_factory) as s:
        OperationRepository(s).add(op_b)
    with pytest.raises(ForeignKeyViolationError), session_scope(session_factory) as s:
        EventRepository(s).append(transition_event(a.booking.id, 1, op_b.id))
    with session_scope(session_factory) as s:  # the owning transaction may reference it
        EventRepository(s).append(transition_event(b.booking.id, 1, op_b.id))
        [_, ev] = EventRepository(s).list_for_transaction(b.booking.id)
    assert ev.event.provider_operation_id == op_b.id


def test_event_unknown_operation_rejected(session_factory: Factory) -> None:
    a = new_booking(session_factory)
    with pytest.raises(ForeignKeyViolationError), session_scope(session_factory) as s:
        EventRepository(s).append(transition_event(a.booking.id, 1, uuid4()))


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE transaction_events SET new_state = 'FAILED'",
        "DELETE FROM transaction_events",
        "TRUNCATE transaction_events",
    ],
)
def test_events_are_append_only(session_factory: Factory, sql: str) -> None:
    new_booking(session_factory)
    with pytest.raises(DBAPIError) as info, session_scope(session_factory) as s:
        s.execute(text(sql))
    assert sqlstate(info.value) == "23001"
    assert counts(session_factory)["events"] == 1


# ---- provider operations ----------------------------------------------------


def test_operation_roundtrip_and_listing(session_factory: Factory) -> None:
    b = new_booking(session_factory)
    # one unresolved *write* per booking (migration 0002), so the second operation is a lookup
    first = operation(b.booking.id, "k1")
    second = operation(b.booking.id, "k2", OpType.QUERY_STATUS)
    with session_scope(session_factory) as s:
        repo = OperationRepository(s)
        repo.add(first)
        repo.add(second)
        got = repo.get(first.id)
        listed = repo.list_for_transaction(b.booking.id)
        assert repo.list_for_transaction(uuid4()) == []
    assert got is not None and got.operation == first
    assert (got.attempt_count, got.last_error, got.updated_at) == (0, None, T0)
    assert {o.operation.id for o in listed} == {first.id, second.id}


def test_operation_unique_request_id_per_transaction(session_factory: Factory) -> None:
    a, b = new_booking(session_factory), new_booking(session_factory)
    with session_scope(session_factory) as s:
        OperationRepository(s).add(operation(a.booking.id, "same"))
        OperationRepository(s).add(operation(b.booking.id, "same"))  # other transaction: fine
    with pytest.raises(DuplicateRecordError), session_scope(session_factory) as s:
        OperationRepository(s).add(operation(a.booking.id, "same", ))


def test_operation_requires_existing_transaction(session_factory: Factory) -> None:
    with pytest.raises(ForeignKeyViolationError), session_scope(session_factory) as s:
        OperationRepository(s).add(operation(uuid4()))


def test_operation_update_and_attempts(session_factory: Factory) -> None:
    b = new_booking(session_factory)
    op = operation(b.booking.id)
    with session_scope(session_factory) as s:
        OperationRepository(s).add(op)
    with session_scope(session_factory) as s:
        repo = OperationRepository(s)
        repo.record_attempt(op.id, now=T1, error="timeout")
        repo.record_attempt(op.id, now=T1 + timedelta(seconds=1))
    done = op.model_copy(
        update={"status": OpStatus.SUCCEEDED, "provider_reference": "R1", "completed_at": T1}
    )
    with session_scope(session_factory) as s:
        OperationRepository(s).update(done, now=T1 + timedelta(seconds=2))
    with session_scope(session_factory) as s:
        got = OperationRepository(s).get(op.id)
    assert got is not None
    assert got.operation == done
    assert got.attempt_count == 2 and got.last_error is None
    assert got.updated_at == T1 + timedelta(seconds=2)


def test_operation_missing_raises(session_factory: Factory) -> None:
    ghost = operation(uuid4())
    with pytest.raises(OperationNotFoundError), session_scope(session_factory) as s:
        OperationRepository(s).update(ghost, now=T1)
    with pytest.raises(OperationNotFoundError), session_scope(session_factory) as s:
        OperationRepository(s).record_attempt(ghost.id, now=T1)


# ---- database-level checks (bypass the domain) ------------------------------

OP_INSERT = (
    "INSERT INTO provider_operations (operation_id, transaction_id, operation_type, "
    "provider_request_id, status, {cols}, created_at, updated_at, completed_at) "
    "VALUES (gen_random_uuid(), :tid, 'CREATE_TRIP', 'raw', '{status}', {vals}, "
    "'2026-01-01T12:00:00Z', '{updated}', {completed})"
)


@pytest.mark.parametrize(
    ("status", "cols", "vals", "updated", "completed"),
    [
        ("PENDING", "attempt_count", "-1", "2026-01-01T12:00:00Z", "NULL"),
        ("PENDING", "attempt_count", "0", "2025-12-31T00:00:00Z", "NULL"),
        ("SUCCEEDED", "attempt_count", "0", "2026-01-01T12:00:00Z", "'2025-12-31T00:00:00Z'"),
        ("SUCCEEDED", "not_found_is_authoritative", "true", "2026-01-01T12:00:00Z", "NULL"),
        ("BOGUS", "attempt_count", "0", "2026-01-01T12:00:00Z", "NULL"),
    ],
)
def test_operation_database_checks(
    session_factory: Factory, status: str, cols: str, vals: str, updated: str, completed: str
) -> None:
    b = new_booking(session_factory)
    sql = OP_INSERT.format(status=status, cols=cols, vals=vals, updated=updated, completed=completed)
    with pytest.raises(DBAPIError) as info, session_scope(session_factory) as s:
        s.execute(text(sql), {"tid": b.booking.id})
    assert sqlstate(info.value) == "23514"  # check_violation
    assert counts(session_factory)["operations"] == 0


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE booking_transactions SET status = 'BOGUS'",
        "UPDATE booking_transactions SET version = -1",
        "UPDATE booking_transactions SET updated_at = created_at - interval '1 second'",
        "UPDATE booking_transactions SET request_payload = '[]'::jsonb",
    ],
)
def test_booking_database_checks(session_factory: Factory, sql: str) -> None:
    new_booking(session_factory)
    with pytest.raises(DBAPIError) as info, session_scope(session_factory) as s:
        s.execute(text(sql))
    assert sqlstate(info.value) == "23514"


def test_event_shape_check(session_factory: Factory) -> None:
    b = new_booking(session_factory, with_event=False)
    bad = (
        "INSERT INTO transaction_events (event_id, transaction_id, event_type, sequence, "
        "previous_state, new_state, occurred_at) VALUES (gen_random_uuid(), :tid, "
        "'BOOKING_CREATED', 1, NULL, 'CREATED', now())"
    )
    with pytest.raises(DBAPIError) as info, session_scope(session_factory) as s:
        s.execute(text(bad), {"tid": b.booking.id})
    assert sqlstate(info.value) == "23514"


def test_bookings_with_history_cannot_be_deleted(session_factory: Factory) -> None:
    b = new_booking(session_factory)
    with pytest.raises(DBAPIError) as info, session_scope(session_factory) as s:
        s.execute(text("DELETE FROM booking_transactions WHERE transaction_id = :t"), {"t": b.booking.id})
    assert sqlstate(info.value) == "23503"
    assert counts(session_factory)["bookings"] == 1
