import threading
from uuid import UUID

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from atlas.domain.states import BookingStatus as S
from atlas.infrastructure.db.engine import create_db_engine, create_session_factory, session_scope
from atlas.infrastructure.db.errors import IdempotencyConflictError, InvalidPayloadError
from atlas.infrastructure.db.idempotency import IdempotentBookingCreator, creation_scope
from atlas.infrastructure.db.orm import IdempotencyRecordRow
from atlas.infrastructure.db.repositories import BookingRepository, EventRepository
from tests.integration.helpers import PAYLOAD, T0, counts, run_concurrently

Factory = sessionmaker[Session]


def create(factory: Factory, key: str = "k1", payload: dict | None = None, provider: str = "mock"):  # type: ignore[no-untyped-def,type-arg]
    return IdempotentBookingCreator(factory).create(
        provider=provider, idempotency_key=key, payload=payload or PAYLOAD, now=T0
    )


# ---- sequential semantics ---------------------------------------------------


def test_first_request_creates_booking_and_creation_event(session_factory: Factory) -> None:
    out = create(session_factory)
    assert out.created
    assert out.stored.booking.status is S.CREATED and out.stored.booking.version == 0
    assert out.stored.request_payload == PAYLOAD and out.stored.provider == "mock"
    with session_scope(session_factory) as s:
        [ev] = EventRepository(s).list_for_transaction(out.stored.booking.id)
    assert (ev.event.sequence, ev.event.to_status) == (0, S.CREATED)
    assert counts(session_factory) == {"bookings": 1, "events": 1, "operations": 0, "idempotency": 1}


def test_same_key_same_payload_returns_existing(session_factory: Factory) -> None:
    first = create(session_factory)
    second = create(session_factory)
    assert not second.created
    assert second.stored == first.stored
    assert counts(session_factory)["bookings"] == 1


def test_payload_key_order_is_irrelevant(session_factory: Factory) -> None:
    first = create(session_factory, payload={"a": 1, "b": {"x": 1, "y": 2}})
    second = create(session_factory, payload={"b": {"y": 2, "x": 1}, "a": 1})
    assert not second.created and second.stored.booking.id == first.stored.booking.id


def test_same_key_different_payload_conflicts(session_factory: Factory) -> None:
    first = create(session_factory)
    with pytest.raises(IdempotencyConflictError):
        create(session_factory, payload={**PAYLOAD, "pax": 3})
    assert counts(session_factory)["bookings"] == 1
    assert create(session_factory).stored.booking.id == first.stored.booking.id


def test_bool_and_int_payloads_are_different_requests(session_factory: Factory) -> None:
    create(session_factory, payload={"flex": True})
    with pytest.raises(IdempotencyConflictError):
        create(session_factory, payload={"flex": 1})


def test_different_keys_are_separate_requests(session_factory: Factory) -> None:
    a, b = create(session_factory, "k1"), create(session_factory, "k2")
    assert a.created and b.created and a.stored.booking.id != b.stored.booking.id
    assert counts(session_factory)["bookings"] == 2


def test_scope_is_per_provider(session_factory: Factory) -> None:
    a = create(session_factory, "k", provider="alpha")
    b = create(session_factory, "k", provider="beta", payload={"other": 1})
    assert a.created and b.created
    with session_scope(session_factory) as s:
        scopes = set(s.scalars(select(IdempotencyRecordRow.scope)))
    assert scopes == {creation_scope("alpha"), creation_scope("beta")}


def test_replay_returns_current_state_not_original_snapshot(session_factory: Factory) -> None:
    from atlas.domain.transitions import transition
    from atlas.infrastructure.db.lifecycle import persist_transition

    first = create(session_factory)
    moved = transition(first.stored.booking, S.TRIP_CREATED, now=T0)
    with session_scope(session_factory) as s:
        persist_transition(s, expected_version=0, result=moved)
    replay = create(session_factory)
    assert not replay.created and replay.stored.booking.status is S.TRIP_CREATED


@pytest.mark.parametrize("key", ["", "x" * 256, "a\x00b"])
def test_invalid_keys_rejected_before_touching_db(session_factory: Factory, key: str) -> None:
    with pytest.raises(InvalidPayloadError):
        create(session_factory, key)
    assert counts(session_factory)["idempotency"] == 0


@pytest.mark.parametrize("payload", [{"amount": 1.5}, {"x": float("nan")}, {"d": (1,)}])
def test_invalid_payloads_rejected(session_factory: Factory, payload: dict) -> None:  # type: ignore[type-arg]
    with pytest.raises(InvalidPayloadError):
        create(session_factory, payload=payload)
    assert counts(session_factory)["bookings"] == 0


def test_explicit_ids_make_creation_deterministic(session_factory: Factory) -> None:
    bid, eid = UUID(int=1), UUID(int=2)
    out = IdempotentBookingCreator(session_factory).create(
        provider="mock", idempotency_key="k", payload=PAYLOAD, now=T0, booking_id=bid, event_id=eid
    )
    assert out.stored.booking.id == bid
    with session_scope(session_factory) as s:
        [ev] = EventRepository(s).list_for_transaction(bid)
    assert ev.event.id == eid


# ---- restart survival -------------------------------------------------------


def test_idempotency_survives_restart(session_factory: Factory, db_url: str) -> None:
    first = create(session_factory)
    restarted_engine = create_db_engine(db_url, pool_size=2)  # a "new process"
    try:
        again = create(create_session_factory(restarted_engine))
        with pytest.raises(IdempotencyConflictError):
            create(create_session_factory(restarted_engine), payload={"different": True})
    finally:
        restarted_engine.dispose()
    assert not again.created and again.stored.booking.id == first.stored.booking.id


# ---- atomicity / rollback ---------------------------------------------------


@pytest.mark.parametrize("failing", ["event", "booking"])
def test_failure_during_creation_leaves_nothing_behind(
    session_factory: Factory, monkeypatch: pytest.MonkeyPatch, failing: str
) -> None:
    target = EventRepository if failing == "event" else BookingRepository
    method = "append" if failing == "event" else "add"

    def boom(*_a: object, **_k: object) -> None:
        raise RuntimeError("injected failure")

    monkeypatch.setattr(target, method, boom)
    with pytest.raises(RuntimeError):
        create(session_factory)
    assert counts(session_factory) == {"bookings": 0, "events": 0, "operations": 0, "idempotency": 0}
    monkeypatch.undo()
    assert create(session_factory).created  # the key was not burned by the failure


def test_event_insert_failure_after_booking_insert_rolls_back_booking(
    session_factory: Factory, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_add = BookingRepository.add
    added: list[bool] = []

    def add_then_record(self: BookingRepository, *a: object, **k: object) -> None:
        real_add(self, *a, **k)  # type: ignore[arg-type]
        added.append(True)  # booking row really was inserted in the transaction

    def boom(*_a: object, **_k: object) -> None:
        raise RuntimeError("event failed")

    monkeypatch.setattr(BookingRepository, "add", add_then_record)
    monkeypatch.setattr(EventRepository, "append", boom)
    with pytest.raises(RuntimeError):
        create(session_factory)
    assert added == [True]
    assert counts(session_factory)["bookings"] == 0


# ---- concurrency -----------------------------------------------------------


@pytest.mark.parametrize("round_", range(5))
def test_concurrent_same_key_same_payload_creates_one_transaction(
    session_factory: Factory, round_: int
) -> None:
    n = 16
    results = run_concurrently([lambda: create(session_factory, f"k{round_}") for _ in range(n)])
    assert not [r for r in results if isinstance(r, BaseException)], results
    outcomes = [r for r in results if not isinstance(r, BaseException)]
    assert len({o.stored.booking.id for o in outcomes}) == 1
    assert sum(o.created for o in outcomes) == 1
    assert counts(session_factory) == {"bookings": 1, "events": 1, "operations": 0, "idempotency": 1}


def test_concurrent_same_key_different_payloads(session_factory: Factory) -> None:
    payloads = [{"v": "A"}] * 8 + [{"v": "B"}] * 8
    results = run_concurrently([lambda p=p: create(session_factory, "shared", p) for p in payloads])  # type: ignore[misc]
    wins = [r for r in results if not isinstance(r, BaseException)]
    conflicts = [r for r in results if isinstance(r, IdempotencyConflictError)]
    assert len(wins) + len(conflicts) == 16, results
    assert len({w.stored.booking.id for w in wins}) == 1
    assert sum(w.created for w in wins) == 1
    winner_payload = wins[0].stored.request_payload
    assert len(wins) == 8 and len(conflicts) == 8
    assert all(w.stored.request_payload == winner_payload for w in wins)
    assert counts(session_factory)["bookings"] == 1


def test_concurrent_different_keys_create_separate_transactions(session_factory: Factory) -> None:
    n = 16
    results = run_concurrently([lambda i=i: create(session_factory, f"key-{i}") for i in range(n)])  # type: ignore[misc]
    assert not [r for r in results if isinstance(r, BaseException)], results
    assert len({r.stored.booking.id for r in results}) == n  # type: ignore[union-attr]
    assert counts(session_factory) == {"bookings": n, "events": n, "operations": 0, "idempotency": n}


def _hold_first_creation(
    monkeypatch: pytest.MonkeyPatch, *, fail: bool
) -> tuple[threading.Event, threading.Event]:
    """Make the first create() pause (claim held, uncommitted) inside the event insert."""
    holding, release = threading.Event(), threading.Event()
    real = EventRepository.append
    first = threading.Lock()
    used = {"done": False}

    def append(self: EventRepository, *a: object, **k: object) -> None:
        with first:
            mine = not used["done"]
            used["done"] = True
        if mine:
            holding.set()
            assert release.wait(30)
            if fail:
                raise RuntimeError("first creator fails after claiming the key")
        real(self, *a, **k)  # type: ignore[arg-type]

    monkeypatch.setattr(EventRepository, "append", append)
    return holding, release


@pytest.mark.parametrize("first_fails", [False, True])
def test_second_creator_blocks_on_uncommitted_claim(
    session_factory: Factory, monkeypatch: pytest.MonkeyPatch, first_fails: bool
) -> None:
    holding, release = _hold_first_creation(monkeypatch, fail=first_fails)
    out: dict[str, object] = {}

    def first() -> None:
        try:
            out["first"] = create(session_factory)
        except RuntimeError as exc:
            out["first"] = exc

    def second() -> None:
        out["second"] = create(session_factory)

    t1 = threading.Thread(target=first)
    t1.start()
    assert holding.wait(30)
    t2 = threading.Thread(target=second)
    t2.start()
    t2.join(timeout=1.0)
    assert t2.is_alive(), "second request must block on the uncommitted idempotency claim"
    release.set()
    t1.join(30)
    t2.join(30)

    second_out = out["second"]
    if first_fails:
        assert isinstance(out["first"], RuntimeError)
        assert second_out.created  # type: ignore[attr-defined]  # winner after the rollback
    else:
        assert not second_out.created  # type: ignore[attr-defined]
        assert second_out.stored.booking.id == out["first"].stored.booking.id  # type: ignore[attr-defined]
    assert counts(session_factory)["bookings"] == 1
