"""Explicit recovery from manual review (decision D4).

There is deliberately no API, CLI or scheduler calling this: it is the hook that future
administrative tooling will use after a human has decided it is safe to resume.
"""

from uuid import UUID

from atlas.application.ports import Clock, UnitOfWorkFactory


def release_from_manual_review(
    uow_factory: UnitOfWorkFactory, clock: Clock | None, booking_id: UUID
) -> int:
    """Un-park the booking's exhausted operations and clear its review flag.

    History is preserved (attempt counts, last errors, events); the retry budget restarts.
    Returns the number of operations released.

    Every persisted timestamp comes from the database (`UnitOfWork.now()`), read after the
    booking row lock is held. `clock` is accepted only so existing callers keep working; it is
    ignored and can never influence what is stored.
    """
    del clock
    released = 0
    with uow_factory() as u:
        if u.bookings.get_for_update(booking_id) is None:
            raise LookupError(str(booking_id))
        now = u.now()  # after the lock: never earlier than the booking's last change
        for stored in u.operations.list_for_transaction(booking_id):
            if stored.manual_review_reason and u.operations.release_manual_review(
                stored.operation.id, now=now
            ):
                released += 1
        u.bookings.set_schedule(
            booking_id, next_action_at=None, reconcile_attempts=0, manual_review_reason=None
        )
    return released
