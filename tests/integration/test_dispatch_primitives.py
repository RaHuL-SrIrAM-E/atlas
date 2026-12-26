"""Persistence primitives behind dispatch: compare-and-set, leases, constraints."""

from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session, sessionmaker

from atlas.application.provider import SideEffectCertainty as C
from atlas.domain.models import (
    ProviderOperation,
    ProviderOperationStatus as St,
    ProviderOperationType as Op,
)
from atlas.domain.states import BookingStatus as S
from atlas.domain.transitions import MissingEvidenceError, create_booking, transition
from atlas.infrastructure.db.errors import DuplicateRecordError, ForeignKeyViolationError
from atlas.infrastructure.db.unit_of_work import SqlAlchemyUnitOfWork
from tests.harness import T0
from tests.integration.helpers import run_concurrently

LEASE = timedelta(seconds=60)


def uow(f: sessionmaker[Session]) -> SqlAlchemyUnitOfWork:
    return SqlAlchemyUnitOfWork(f)


def new_booking(f: sessionmaker[Session]):  # type: ignore[no-untyped-def]
    with uow(f) as u:
        out = u.create_booking_idempotent(
            provider="mock", idempotency_key=str(uuid4()), payload={"a": 1}, now=T0
        )
    return out.stored.booking.id


def add_op(f, bid, type_=Op.CREATE_TRIP, key="op-1"):  # type: ignore[no-untyped-def]
    o = ProviderOperation(
        booking_id=bid, type=type_, status=St.PENDING, idempotency_key=key, created_at=T0
    )
    with uow(f) as u:
        u.operations.add(o)
    return o.id


def claim(f, op_id, now=T0):  # type: ignore[no-untyped-def]
    with uow(f) as u:
        return u.operations.claim(op_id, now=now, lease_expires_at=now + LEASE)


def record(f, op_id, *, attempt=1, now=T0 + timedelta(seconds=1), **kw):  # type: ignore[no-untyped-def]
    args = dict(status=St.SUCCEEDED, certainty=C.EXECUTED, provider_reference="R1")
    args.update(kw)
    with uow(f) as u:
        return u.operations.record_result(op_id, expected_attempt=attempt, now=now, **args)


def get(f, op_id):  # type: ignore[no-untyped-def]
    with uow(f) as u:
        return u.operations.get(op_id)


# ---- claim ---------------------------------------------------------------------------------


def test_claim_moves_intent_to_in_flight_exactly_once(session_factory: sessionmaker[Session]) -> None:
    op_id = add_op(session_factory, new_booking(session_factory))
    assert get(session_factory, op_id).is_intent  # type: ignore[union-attr]
    got = claim(session_factory, op_id)
    assert got is not None and got.is_in_flight and got.attempt_count == 1
    assert got.dispatched_at == T0 and got.lease_expires_at == T0 + LEASE
    assert claim(session_factory, op_id) is None  # already claimed


def test_concurrent_claims_have_one_winner(session_factory: sessionmaker[Session]) -> None:
    op_id = add_op(session_factory, new_booking(session_factory))
    results = run_concurrently([lambda: claim(session_factory, op_id) for _ in range(12)])  # type: ignore[misc]
    assert not [r for r in results if isinstance(r, BaseException)], results
    assert len([r for r in results if r is not None]) == 1
    assert get(session_factory, op_id).attempt_count == 1  # type: ignore[union-attr]


def test_claim_respects_backoff_and_manual_review(session_factory: sessionmaker[Session]) -> None:
    op_id = add_op(session_factory, new_booking(session_factory))
    claim(session_factory, op_id)
    assert record(
        session_factory, op_id, status=St.TRANSIENT_FAILURE, certainty=C.NOT_EXECUTED,
        provider_reference=None, rearm_at=T0 + timedelta(seconds=10),
    )
    assert claim(session_factory, op_id, T0 + timedelta(seconds=5)) is None  # backoff not elapsed
    assert claim(session_factory, op_id, T0 + timedelta(seconds=10)) is not None


def test_nonexistent_operation_cannot_be_claimed(session_factory: sessionmaker[Session]) -> None:
    assert claim(session_factory, uuid4()) is None


# ---- record_result ---------------------------------------------------------------------------


def test_record_result_is_compare_and_set_on_attempt_and_lease(
    session_factory: sessionmaker[Session],
) -> None:
    op_id = add_op(session_factory, new_booking(session_factory))
    assert not record(session_factory, op_id)  # not claimed yet: nothing in flight
    claim(session_factory, op_id)
    assert not record(session_factory, op_id, attempt=2)  # wrong attempt
    assert not record(session_factory, op_id, now=T0 + LEASE)  # lease expired (boundary)
    assert not record(session_factory, op_id, lease_must_be_expired=True, now=T0 + timedelta(seconds=1))
    assert get(session_factory, op_id).is_in_flight  # type: ignore[union-attr]
    assert record(session_factory, op_id)
    assert not record(session_factory, op_id)  # second result for the same attempt is refused
    done = get(session_factory, op_id)
    assert done.operation.status is St.SUCCEEDED and done.lease_expires_at is None  # type: ignore[union-attr]
    assert done.side_effect_certainty is C.EXECUTED  # type: ignore[union-attr]


def test_orphan_recording_requires_an_expired_lease(session_factory: sessionmaker[Session]) -> None:
    op_id = add_op(session_factory, new_booking(session_factory))
    claim(session_factory, op_id)
    kw = dict(status=St.UNKNOWN, certainty=C.MAYBE_EXECUTED, provider_reference=None, lease_must_be_expired=True)
    assert not record(session_factory, op_id, now=T0 + timedelta(seconds=30), **kw)
    assert record(session_factory, op_id, now=T0 + LEASE, **kw)
    assert get(session_factory, op_id).operation.status is St.UNKNOWN  # type: ignore[union-attr]


def test_summary_is_merged_never_replaced(session_factory: sessionmaker[Session]) -> None:
    op_id = add_op(session_factory, new_booking(session_factory))
    claim(session_factory, op_id)
    with uow(session_factory) as u:
        u.operations.append_late_response(op_id, {"status": "SUCCEEDED"})
    assert record(session_factory, op_id, summary={"outcome": "SUCCEEDED"})
    summary = get(session_factory, op_id).response_summary  # type: ignore[union-attr]
    assert summary["outcome"] == "SUCCEEDED" and summary["late_responses"][0]["status"] == "SUCCEEDED"


def test_summary_rejects_sensitive_keys(session_factory: sessionmaker[Session]) -> None:
    from atlas.infrastructure.db.errors import InvalidPayloadError

    op_id = add_op(session_factory, new_booking(session_factory))
    claim(session_factory, op_id)
    with pytest.raises(InvalidPayloadError):
        record(session_factory, op_id, summary={"card_number": "4111"})


# ---- re-arm / adoption only for genuinely uncertain operations ------------------------------------


def make_uncertain(f, bid, type_=Op.CREATE_TRIP):  # type: ignore[no-untyped-def]
    op_id = add_op(f, bid, type_)
    claim(f, op_id)
    record(f, op_id, status=St.TIMEOUT, certainty=C.MAYBE_EXECUTED, provider_reference=None)
    return op_id


def test_rearm_and_adoption_apply_only_to_uncertain_operations(
    session_factory: sessionmaker[Session],
) -> None:
    f = session_factory
    bid = new_booking(f)
    done = add_op(f, bid, Op.CREATE_TRIP, "done")
    claim(f, done)
    record(f, done)  # SUCCEEDED
    with uow(f) as u:
        assert not u.operations.rearm(done, now=T0, next_attempt_at=T0, certainty=C.NOT_EXECUTED, note={})
        assert not u.operations.resolve_uncertain_as_succeeded(done, now=T0, provider_reference="X", resolved_by=uuid4())

    bid2 = new_booking(f)
    unc = make_uncertain(f, bid2)
    with uow(f) as u:
        assert [o.operation.id for o in u.operations.uncertain_writes(bid2)] == [unc]
        assert u.operations.rearm(unc, now=T0, next_attempt_at=T0, certainty=C.NOT_EXECUTED, note={"kind": "X"})
    again = get(f, unc)
    assert again.is_intent and again.side_effect_certainty is C.NOT_EXECUTED  # type: ignore[union-attr]
    assert again.response_summary["rearms"][0]["kind"] == "X"  # type: ignore[union-attr]
    assert again.attempt_count == 1  # history kept  # type: ignore[union-attr]

    bid3 = new_booking(f)
    unc3 = make_uncertain(f, bid3)
    lookup = uuid4()
    with uow(f) as u:
        assert u.operations.resolve_uncertain_as_succeeded(unc3, now=T0 + timedelta(seconds=5), provider_reference="TRIP-9", resolved_by=lookup)
    r = get(f, unc3)
    assert r.operation.status is St.SUCCEEDED and r.operation.provider_reference == "TRIP-9"  # type: ignore[union-attr]
    assert r.response_summary["resolved_by_operation_id"] == str(lookup)  # type: ignore[union-attr]


def test_release_from_manual_review_only_for_parked_not_executed(
    session_factory: sessionmaker[Session],
) -> None:
    f = session_factory
    bid = new_booking(f)
    op_id = add_op(f, bid)
    claim(f, op_id)
    record(
        f, op_id, status=St.TRANSIENT_FAILURE, certainty=C.NOT_EXECUTED, provider_reference=None,
        manual_review_reason="retries exhausted",
    )
    assert claim(f, op_id, T0 + timedelta(hours=1)) is None  # parked
    with uow(f) as u:
        assert u.operations.release_manual_review(op_id, now=T0 + timedelta(hours=1))
        assert not u.operations.release_manual_review(op_id, now=T0)  # no longer parked
    got = get(f, op_id)
    assert got.is_intent and got.retry_round_start == 1 and got.attempts_in_round == 0  # type: ignore[union-attr]
    # an *uncertain* operation can never be released this way
    unc = make_uncertain(f, new_booking(f))
    with uow(f) as u:
        assert not u.operations.release_manual_review(unc, now=T0)


# ---- queries --------------------------------------------------------------------------------------


def test_orphan_and_dispatchable_listings(session_factory: sessionmaker[Session]) -> None:
    f = session_factory
    a, b = new_booking(f), new_booking(f)
    intent, flying = add_op(f, a), add_op(f, b)
    claim(f, flying)
    with uow(f) as u:
        assert [o.operation.id for o in u.operations.list_dispatchable(T0, 10)] == [intent]
        assert u.operations.list_orphaned(T0 + timedelta(seconds=59), 10) == []
        assert [o.operation.id for o in u.operations.list_orphaned(T0 + LEASE, 10)] == [flying]


def test_has_dispatched_survives_rearm(session_factory: sessionmaker[Session]) -> None:
    f = session_factory
    bid = new_booking(f)
    with uow(f) as u:
        assert not u.operations.has_dispatched(bid)
    op_id = add_op(f, bid)
    with uow(f) as u:
        assert not u.operations.has_dispatched(bid)  # intent only: nothing dispatched yet
    claim(f, op_id)
    record(f, op_id, status=St.TRANSIENT_FAILURE, certainty=C.NOT_EXECUTED, provider_reference=None, rearm_at=T0)
    with uow(f) as u:
        assert u.operations.has_dispatched(bid)  # back to INTENT, but it was dispatched once


def test_local_fail_and_cancel_are_blocked_once_an_operation_was_dispatched(
    session_factory: sessionmaker[Session],
) -> None:
    f = session_factory
    bid = new_booking(f)
    with uow(f) as u:
        sb = u.bookings.get(bid)
        flag = u.operations.has_dispatched(bid)
        assert not flag
        assert transition(sb.booking, S.FAILED, now=T0, external_operation_dispatched=flag)  # allowed
    op_id = add_op(f, bid)
    claim(f, op_id)
    with uow(f) as u:
        sb = u.bookings.get(bid)
        flag = u.operations.has_dispatched(bid)
        assert flag and sb.booking.status is S.CREATED
        for target in (S.FAILED, S.CANCELLED):
            with pytest.raises(MissingEvidenceError):
                transition(sb.booking, target, now=T0, external_operation_dispatched=flag)


# ---- booking scheduling primitives -----------------------------------------------------------------


def test_claim_for_action_is_a_lease_with_one_winner(session_factory: sessionmaker[Session]) -> None:
    f = session_factory
    bid = new_booking(f)

    def attempt() -> bool:
        with uow(f) as u:
            return u.bookings.claim_for_action(bid, now=T0, until=T0 + LEASE)

    results = run_concurrently([attempt for _ in range(10)])
    assert results.count(True) == 1 and results.count(False) == 9
    with uow(f) as u:
        assert not u.bookings.claim_for_action(bid, now=T0 + timedelta(seconds=30), until=T0 + LEASE)
        assert u.bookings.claim_for_action(bid, now=T0 + LEASE, until=T0 + 2 * LEASE)  # lease expired


def test_manual_review_removes_booking_from_due_listing(session_factory: sessionmaker[Session]) -> None:
    f = session_factory
    bid = new_booking(f)
    with uow(f) as u:
        assert bid in u.bookings.list_due(T0, [S.CREATED.value], 10)
        u.bookings.set_schedule(bid, next_action_at=None, manual_review_reason="check me")
    with uow(f) as u:
        assert bid not in u.bookings.list_due(T0, [S.CREATED.value], 10)
        assert not u.bookings.claim_for_action(bid, now=T0, until=T0 + LEASE)
        sb = u.bookings.get(bid)
        assert sb.manual_review_reason == "check me" and sb.booking.version == 0  # no lifecycle change


# ---- database constraints ---------------------------------------------------------------------------


def test_one_unresolved_write_per_booking_but_many_lookups(session_factory: sessionmaker[Session]) -> None:
    f = session_factory
    bid = new_booking(f)
    add_op(f, bid, Op.CREATE_TRIP, "w1")
    with pytest.raises(DuplicateRecordError):
        add_op(f, bid, Op.INITIATE_CHECKOUT, "w2")  # second unresolved write: refused by the index
    add_op(f, bid, Op.QUERY_STATUS, "q1")
    add_op(f, bid, Op.QUERY_STATUS, "q2")  # lookups are not limited
    add_op(f, new_booking(f), Op.CREATE_TRIP, "w1")  # other bookings are independent


def sqlstate(e: DBAPIError) -> str | None:
    return getattr(e.orig, "sqlstate", None)


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE provider_operations SET reported_state = 'CONFIRMED' WHERE operation_type = 'CREATE_TRIP'",
        "UPDATE provider_operations SET reported_state = 'BOGUS', status = 'SUCCEEDED', operation_type = 'QUERY_STATUS'",
        "UPDATE provider_operations SET lease_expires_at = now() WHERE dispatched_at IS NULL",
        "UPDATE provider_operations SET side_effect_certainty = 'BOGUS'",
        "UPDATE provider_operations SET retry_round_start = attempt_count + 1",
        "UPDATE provider_operations SET dispatched_at = created_at - interval '1 second'",
        "UPDATE provider_operations SET manual_review_reason = ''",
    ],
)
def test_operation_check_constraints(session_factory: sessionmaker[Session], sql: str) -> None:
    add_op(session_factory, new_booking(session_factory))
    with pytest.raises(DBAPIError) as info, uow(session_factory) as u:
        u.operations._session.execute(text(sql))  # type: ignore[attr-defined]
    assert sqlstate(info.value) == "23514"


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE booking_transactions SET reconcile_attempts = -1",
        "UPDATE booking_transactions SET manual_review_reason = ''",
    ],
)
def test_booking_check_constraints(session_factory: sessionmaker[Session], sql: str) -> None:
    new_booking(session_factory)
    with pytest.raises(DBAPIError) as info, uow(session_factory) as u:
        u.bookings._session.execute(text(sql))  # type: ignore[attr-defined]
    assert sqlstate(info.value) == "23514"


def test_subject_operation_must_belong_to_the_same_booking(session_factory: sessionmaker[Session]) -> None:
    f = session_factory
    a, b = new_booking(f), new_booking(f)
    subject_in_a = add_op(f, a, Op.CREATE_TRIP, "w")
    lookup = ProviderOperation(
        booking_id=b, type=Op.QUERY_STATUS, status=St.PENDING, idempotency_key="q", created_at=T0
    )
    with pytest.raises(ForeignKeyViolationError), uow(f) as u:
        u.operations.add(lookup, subject_operation_id=subject_in_a)
    ok = ProviderOperation(
        booking_id=a, type=Op.QUERY_STATUS, status=St.PENDING, idempotency_key="q", created_at=T0
    )
    with uow(f) as u:
        u.operations.add(ok, subject_operation_id=subject_in_a)


def test_row_lock_blocks_a_concurrent_writer_until_commit(session_factory: sessionmaker[Session]) -> None:
    import threading

    f = session_factory
    bid = new_booking(f)
    holding, release, done = threading.Event(), threading.Event(), threading.Event()

    def holder() -> None:
        with uow(f) as u:
            u.bookings.get_for_update(bid)
            holding.set()
            assert release.wait(30)

    def waiter() -> None:
        with uow(f) as u:
            u.bookings.get_for_update(bid)
        done.set()

    t1 = threading.Thread(target=holder)
    t1.start()
    assert holding.wait(30)
    t2 = threading.Thread(target=waiter)
    t2.start()
    assert not done.wait(1.0), "get_for_update must block while another transaction holds the row"
    release.set()
    t1.join(30)
    t2.join(30)
    assert done.is_set()
