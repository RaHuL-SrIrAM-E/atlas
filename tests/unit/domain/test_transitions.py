from datetime import datetime, timedelta, timezone, tzinfo
from uuid import UUID

import pytest
from pydantic import ValidationError

from atlas.domain.models import (
    BookingEvent,
    BookingEventType,
    BookingTransaction,
    ProviderOperation,
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
    ReportedState,
)
from atlas.domain.states import ALLOWED_TRANSITIONS, TERMINAL_STATES, BookingStatus as S
from atlas.domain.transitions import (
    InvalidTimestampError,
    InvalidTransitionError,
    MissingEvidenceError,
    create_booking,
    transition,
)

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
T1 = T0 + timedelta(minutes=1)
BOOKING_ID = UUID("00000000-0000-0000-0000-000000000001")


def booking(status: S = S.CREATED, version: int = 0) -> BookingTransaction:
    return BookingTransaction(
        id=BOOKING_ID, status=status, version=version, created_at=T0, updated_at=T0
    )


def op(
    type_: OpType = OpType.CONFIRM_BOOKING,
    status: OpStatus = OpStatus.SUCCEEDED,
    reference: str | None = "REF-1",
    booking_id: UUID = BOOKING_ID,
    reported: ReportedState | None = None,
) -> ProviderOperation:
    return ProviderOperation(
        booking_id=booking_id,
        type=type_,
        status=status,
        idempotency_key="key-1",
        provider_reference=reference,
        reported_state=reported,
        created_at=T0,
    )


def confirm_op(**overrides: object) -> ProviderOperation:
    """Valid confirmation evidence: a successful lookup in which the provider reports CONFIRMED."""
    fields: dict[str, object] = {
        "type_": OpType.QUERY_STATUS,
        "status": OpStatus.SUCCEEDED,
        "reference": "REF-1",
        "reported": ReportedState.CONFIRMED,
    }
    fields.update(overrides)
    return op(**fields)  # type: ignore[arg-type]


def evidence_for(source: S, target: S) -> ProviderOperation | None:
    if target is S.CONFIRMED:
        return confirm_op()
    if target is S.TRIP_CREATED and source is S.RECONCILIATION_REQUIRED:
        return op(OpType.CREATE_TRIP)
    if target is S.CANCELLED and source is not S.CREATED:
        return op(OpType.CANCEL_BOOKING)
    if target is S.FAILED and source is not S.CREATED:
        return op(OpType.QUERY_STATUS, OpStatus.REJECTED, None)
    return None


VALID = [(s, t) for s, ts in ALLOWED_TRANSITIONS.items() for t in sorted(ts)]
INVALID = [(s, t) for s in S for t in S if t not in ALLOWED_TRANSITIONS[s]]


@pytest.mark.parametrize(("source", "target"), VALID)
def test_every_valid_transition_is_accepted(source: S, target: S) -> None:
    result = transition(
        booking(source, 3), target, now=T1, evidence=evidence_for(source, target)
    )
    assert result.booking.status is target
    assert result.booking.version == 4
    assert result.booking.updated_at == T1
    assert result.booking.created_at == T0


@pytest.mark.parametrize(("source", "target"), INVALID)
def test_every_invalid_transition_is_rejected(source: S, target: S) -> None:
    with pytest.raises(InvalidTransitionError):
        transition(booking(source), target, now=T1, evidence=op())


def test_terminal_states_have_no_exits() -> None:
    assert TERMINAL_STATES == {S.FAILED, S.CANCELLED}


def test_transition_does_not_mutate_input() -> None:
    original = booking()
    transition(original, S.TRIP_CREATED, now=T1)
    assert original.status is S.CREATED and original.version == 0


# --- confirmation evidence -------------------------------------------------


@pytest.mark.parametrize("source", [S.AWAITING_CONFIRMATION, S.RECONCILIATION_REQUIRED])
def test_confirmation_without_evidence_rejected(source: S) -> None:
    with pytest.raises(MissingEvidenceError):
        transition(booking(source), S.CONFIRMED, now=T1)


@pytest.mark.parametrize(
    "bad",
    [
        confirm_op(status=OpStatus.PENDING, reported=None),
        confirm_op(status=OpStatus.UNKNOWN, reported=None),
        confirm_op(status=OpStatus.REJECTED, reported=None),
        confirm_op(reference=None),
        confirm_op(type_=OpType.CREATE_TRIP, reported=None),
        confirm_op(type_=OpType.CANCEL_BOOKING, reported=None),
        confirm_op(booking_id=UUID(int=99)),
        confirm_op(reported=ReportedState.PENDING),
        confirm_op(reported=ReportedState.FAILED),
        confirm_op(reported=None),
        op(OpType.CONFIRM_BOOKING),  # legacy op type no longer establishes confirmation
    ],
)
def test_confirmation_with_insufficient_evidence_rejected(bad: ProviderOperation) -> None:
    with pytest.raises(MissingEvidenceError):
        transition(booking(S.AWAITING_CONFIRMATION), S.CONFIRMED, now=T1, evidence=bad)


def test_confirmation_with_query_status_evidence_accepted() -> None:
    result = transition(
        booking(S.RECONCILIATION_REQUIRED),
        S.CONFIRMED,
        now=T1,
        evidence=confirm_op(),
    )
    assert result.booking.status is S.CONFIRMED


# --- unknown outcome -------------------------------------------------------


@pytest.mark.parametrize("target", [S.FAILED, S.CONFIRMED, S.CANCELLED])
def test_outcome_unknown_cannot_jump_to_resolution(target: S) -> None:
    with pytest.raises(InvalidTransitionError):
        transition(booking(S.OUTCOME_UNKNOWN), target, now=T1, evidence=op())


def test_outcome_unknown_only_goes_to_reconciliation() -> None:
    assert ALLOWED_TRANSITIONS[S.OUTCOME_UNKNOWN] == {S.RECONCILIATION_REQUIRED}
    assert S.OUTCOME_UNKNOWN is not S.FAILED


@pytest.mark.parametrize("source", [S.CHECKOUT_INITIATED, S.AWAITING_CONFIRMATION])
def test_uncertain_outcome_reachable_from_checkout_states(source: S) -> None:
    assert transition(booking(source), S.OUTCOME_UNKNOWN, now=T1).booking.status is (
        S.OUTCOME_UNKNOWN
    )


NON_DEFINITIVE = [
    OpStatus.PENDING,
    OpStatus.SUCCEEDED,
    OpStatus.TRANSIENT_FAILURE,
    OpStatus.TIMEOUT,
    OpStatus.UNKNOWN,
    OpStatus.LOOKUP_FAILED,
    OpStatus.NOT_FOUND,  # not authoritative by default
]


@pytest.mark.parametrize("status", NON_DEFINITIVE)
def test_failure_after_reconciliation_needs_definitive_failure(status: OpStatus) -> None:
    with pytest.raises(MissingEvidenceError):
        transition(
            booking(S.RECONCILIATION_REQUIRED),
            S.FAILED,
            now=T1,
            evidence=op(OpType.QUERY_STATUS, status, None),
        )
    with pytest.raises(MissingEvidenceError):
        transition(booking(S.RECONCILIATION_REQUIRED), S.FAILED, now=T1)


# --- cancellation ----------------------------------------------------------


@pytest.mark.parametrize(
    "source", [S.TRIP_CREATED, S.CONFIRMED, S.RECONCILIATION_REQUIRED]
)
def test_cancellation_requires_verified_cancel_operation(source: S) -> None:
    with pytest.raises(MissingEvidenceError):
        transition(booking(source), S.CANCELLED, now=T1)
    for bad in (
        op(OpType.CONFIRM_BOOKING),
        op(OpType.CANCEL_BOOKING, OpStatus.PENDING),
        op(OpType.CANCEL_BOOKING, OpStatus.UNKNOWN),
        op(OpType.CANCEL_BOOKING, reference=None),
        op(OpType.CANCEL_BOOKING, booking_id=UUID(int=99)),
    ):
        with pytest.raises(MissingEvidenceError):
            transition(booking(source), S.CANCELLED, now=T1, evidence=bad)
    ok = transition(booking(source), S.CANCELLED, now=T1, evidence=op(OpType.CANCEL_BOOKING))
    assert ok.booking.status is S.CANCELLED


def test_cancellation_before_provider_involvement_needs_no_evidence() -> None:
    assert transition(booking(S.CREATED), S.CANCELLED, now=T1).booking.status is S.CANCELLED


# --- events ----------------------------------------------------------------


def test_event_generated_for_accepted_transition() -> None:
    evidence = confirm_op()
    result = transition(
        booking(S.AWAITING_CONFIRMATION, 3),
        S.CONFIRMED,
        now=T1,
        evidence=evidence,
        reason="provider confirmed",
    )
    event = result.event
    assert event.booking_id == BOOKING_ID
    assert event.sequence == 4 == result.booking.version
    assert (event.from_status, event.to_status) == (S.AWAITING_CONFIRMATION, S.CONFIRMED)
    assert event.occurred_at == T1
    assert event.reason == "provider confirmed"
    assert event.provider_operation_id == evidence.id


def test_event_without_evidence_has_no_operation_id() -> None:
    assert transition(booking(), S.TRIP_CREATED, now=T1).event.provider_operation_id is None


def test_event_sequence_is_contiguous_across_a_lifecycle() -> None:
    path = [S.TRIP_CREATED, S.CHECKOUT_INITIATED, S.AWAITING_CONFIRMATION, S.CONFIRMED]
    current, sequences, now = booking(), [], T0
    for target in path:
        now += timedelta(seconds=1)
        current, event = transition(
            current, target, now=now, evidence=evidence_for(current.status, target)
        )
        sequences.append(event.sequence)
    assert sequences == [1, 2, 3, 4]


@pytest.mark.parametrize(("source", "target"), INVALID[:5])
def test_rejected_transition_yields_no_new_state(source: S, target: S) -> None:
    original = booking(source)
    with pytest.raises(InvalidTransitionError):
        transition(original, target, now=T1)
    assert original.version == 0


# --- timestamps ------------------------------------------------------------


def test_naive_now_rejected() -> None:
    with pytest.raises(InvalidTimestampError):
        transition(booking(), S.TRIP_CREATED, now=datetime(2026, 1, 1, 12, 1))


def test_now_before_last_update_rejected() -> None:
    with pytest.raises(InvalidTimestampError):
        transition(booking(), S.TRIP_CREATED, now=T0 - timedelta(seconds=1))


def test_equal_timestamp_accepted() -> None:
    assert transition(booking(), S.TRIP_CREATED, now=T0).booking.updated_at == T0


def test_non_utc_now_normalised_to_utc() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    result = transition(booking(), S.TRIP_CREATED, now=T1.astimezone(ist))
    assert result.booking.updated_at == T1
    assert result.booking.updated_at.utcoffset() == timedelta(0)
    assert result.event.occurred_at.utcoffset() == timedelta(0)


def test_models_reject_naive_timestamps() -> None:
    naive = datetime(2026, 1, 1)
    with pytest.raises(ValidationError):
        BookingTransaction(created_at=naive, updated_at=T0)
    with pytest.raises(ValidationError):
        ProviderOperation(
            booking_id=BOOKING_ID,
            type=OpType.CREATE_TRIP,
            status=OpStatus.PENDING,
            idempotency_key="k",
            created_at=naive,
        )


def test_new_booking_defaults() -> None:
    b = BookingTransaction(created_at=T0, updated_at=T0)
    assert b.status is S.CREATED and b.version == 0 and isinstance(b.id, UUID)


# --- FAILED semantics ------------------------------------------------------

FAILABLE = [s for s in S if S.FAILED in ALLOWED_TRANSITIONS[s]]


def not_found(authoritative: bool, type_: OpType = OpType.QUERY_STATUS) -> ProviderOperation:
    return ProviderOperation(
        booking_id=BOOKING_ID,
        type=type_,
        status=OpStatus.NOT_FOUND,
        idempotency_key="key-1",
        not_found_is_authoritative=authoritative,
        created_at=T0,
    )


@pytest.mark.parametrize("source", [s for s in FAILABLE if s is not S.CREATED])
@pytest.mark.parametrize("status", NON_DEFINITIVE)
def test_failed_rejected_for_non_definitive_outcomes(source: S, status: OpStatus) -> None:
    with pytest.raises(MissingEvidenceError):
        transition(
            booking(source), S.FAILED, now=T1, evidence=op(OpType.QUERY_STATUS, status, None)
        )


@pytest.mark.parametrize("source", [s for s in FAILABLE if s is not S.CREATED])
def test_failed_without_evidence_rejected_after_provider_involvement(source: S) -> None:
    with pytest.raises(MissingEvidenceError):
        transition(booking(source), S.FAILED, now=T1)


def test_failed_from_created_needs_no_evidence() -> None:
    assert transition(booking(S.CREATED), S.FAILED, now=T1).booking.status is S.FAILED


@pytest.mark.parametrize("source", [s for s in FAILABLE if s is not S.CREATED])
@pytest.mark.parametrize(
    "type_",
    [OpType.CREATE_TRIP, OpType.INITIATE_CHECKOUT, OpType.CONFIRM_BOOKING, OpType.QUERY_STATUS],
)
def test_explicit_rejection_is_definitive(source: S, type_: OpType) -> None:
    result = transition(
        booking(source), S.FAILED, now=T1, evidence=op(type_, OpStatus.REJECTED, None)
    )
    assert result.booking.status is S.FAILED


def test_rejected_cancellation_is_not_evidence_of_failure() -> None:
    with pytest.raises(MissingEvidenceError):
        transition(
            booking(S.RECONCILIATION_REQUIRED),
            S.FAILED,
            now=T1,
            evidence=op(OpType.CANCEL_BOOKING, OpStatus.REJECTED, None),
        )


def test_failed_rejects_evidence_for_another_booking() -> None:
    with pytest.raises(MissingEvidenceError):
        transition(
            booking(S.RECONCILIATION_REQUIRED),
            S.FAILED,
            now=T1,
            evidence=op(OpType.QUERY_STATUS, OpStatus.REJECTED, None, UUID(int=99)),
        )


def test_plain_not_found_is_not_definitive() -> None:
    with pytest.raises(MissingEvidenceError):
        transition(
            booking(S.RECONCILIATION_REQUIRED), S.FAILED, now=T1, evidence=not_found(False)
        )


def test_authoritative_not_found_is_definitive() -> None:
    result = transition(
        booking(S.RECONCILIATION_REQUIRED), S.FAILED, now=T1, evidence=not_found(True)
    )
    assert result.booking.status is S.FAILED


def test_authoritative_not_found_only_from_status_lookup() -> None:
    with pytest.raises(MissingEvidenceError):
        transition(
            booking(S.RECONCILIATION_REQUIRED),
            S.FAILED,
            now=T1,
            evidence=not_found(True, OpType.CONFIRM_BOOKING),
        )


def test_authoritative_flag_requires_not_found_status() -> None:
    with pytest.raises(ValidationError):
        ProviderOperation(
            booking_id=BOOKING_ID,
            type=OpType.QUERY_STATUS,
            status=OpStatus.SUCCEEDED,
            idempotency_key="k",
            not_found_is_authoritative=True,
            created_at=T0,
        )


def test_not_found_never_confirms_or_cancels() -> None:
    with pytest.raises(MissingEvidenceError):
        transition(booking(S.RECONCILIATION_REQUIRED), S.CONFIRMED, now=T1, evidence=not_found(True))
    with pytest.raises(MissingEvidenceError):
        transition(
            booking(S.RECONCILIATION_REQUIRED),
            S.CANCELLED,
            now=T1,
            evidence=not_found(True, OpType.CANCEL_BOOKING),
        )


# --- OUTCOME_UNKNOWN: no retry, no confirmation ----------------------------


@pytest.mark.parametrize("target", [t for t in S if t is not S.RECONCILIATION_REQUIRED])
def test_outcome_unknown_rejects_every_other_target(target: S) -> None:
    for ev in (None, op(), op(OpType.CANCEL_BOOKING), op(OpType.QUERY_STATUS, OpStatus.REJECTED)):
        with pytest.raises(InvalidTransitionError):
            transition(booking(S.OUTCOME_UNKNOWN), target, now=T1, evidence=ev)


# --- creation event --------------------------------------------------------

EVENT_ID = UUID("00000000-0000-0000-0000-0000000000e1")


def test_create_booking_yields_version_zero_and_creation_event() -> None:
    b, e = create_booking(now=T0, booking_id=BOOKING_ID, event_id=EVENT_ID)
    assert (b.id, b.status, b.version, b.created_at, b.updated_at) == (
        BOOKING_ID,
        S.CREATED,
        0,
        T0,
        T0,
    )
    assert e.id == EVENT_ID
    assert e.type is BookingEventType.BOOKING_CREATED
    assert (e.booking_id, e.sequence, e.from_status, e.to_status, e.occurred_at) == (
        BOOKING_ID,
        0,
        None,
        S.CREATED,
        T0,
    )
    assert e.reason is None and e.provider_operation_id is None


def test_create_booking_is_deterministic() -> None:
    first = create_booking(now=T0, booking_id=BOOKING_ID, event_id=EVENT_ID)
    second = create_booking(now=T0, booking_id=BOOKING_ID, event_id=EVENT_ID)
    assert first == second


def test_create_booking_generates_ids_when_omitted() -> None:
    a, b = create_booking(now=T0), create_booking(now=T0)
    assert a.booking.id != b.booking.id and a.event.id != b.event.id
    assert a.event.booking_id == a.booking.id


def test_create_booking_rejects_naive_and_normalises_to_utc() -> None:
    with pytest.raises(InvalidTimestampError):
        create_booking(now=datetime(2026, 1, 1))
    ist = timezone(timedelta(hours=5, minutes=30))
    b, e = create_booking(now=T0.astimezone(ist))
    assert b.created_at == T0 and b.created_at.utcoffset() == timedelta(0)
    assert e.occurred_at.utcoffset() == timedelta(0)


def test_creation_then_transitions_have_consistent_version_and_sequence() -> None:
    current, event = create_booking(now=T0, booking_id=BOOKING_ID)
    assert (current.version, event.sequence) == (0, 0)
    now = T0
    for expected, target in enumerate(
        [S.TRIP_CREATED, S.CHECKOUT_INITIATED, S.AWAITING_CONFIRMATION, S.CONFIRMED], start=1
    ):
        now += timedelta(seconds=1)
        current, event = transition(
            current, target, now=now, evidence=evidence_for(current.status, target)
        )
        assert event.type is BookingEventType.STATE_TRANSITION
        assert current.version == event.sequence == expected


def test_transition_event_id_can_be_supplied() -> None:
    assert transition(booking(), S.TRIP_CREATED, now=T1, event_id=EVENT_ID).event.id == EVENT_ID


def test_event_shape_invariants_enforced() -> None:
    base = dict(booking_id=BOOKING_ID, occurred_at=T0)
    with pytest.raises(ValidationError):
        BookingEvent(type=BookingEventType.BOOKING_CREATED, sequence=1, to_status=S.CREATED, **base)
    with pytest.raises(ValidationError):
        BookingEvent(
            type=BookingEventType.BOOKING_CREATED,
            sequence=0,
            from_status=S.CREATED,
            to_status=S.CREATED,
            **base,
        )
    with pytest.raises(ValidationError):
        BookingEvent(type=BookingEventType.STATE_TRANSITION, sequence=0, to_status=S.CREATED, **base)
    with pytest.raises(ValidationError):
        BookingEvent(type=BookingEventType.STATE_TRANSITION, sequence=1, to_status=S.CREATED, **base)


# --- timestamps (additional) -----------------------------------------------


class _NoOffset(tzinfo):
    def utcoffset(self, dt: datetime | None) -> timedelta | None:
        return None

    def dst(self, dt: datetime | None) -> timedelta | None:
        return None


def test_tzinfo_without_offset_is_treated_as_naive() -> None:
    bad = datetime(2026, 1, 1, tzinfo=_NoOffset())
    with pytest.raises(InvalidTimestampError):
        transition(booking(), S.TRIP_CREATED, now=bad)
    with pytest.raises(ValidationError):
        BookingTransaction(created_at=bad, updated_at=T0)


def test_booking_rejects_updated_before_created() -> None:
    with pytest.raises(ValidationError):
        BookingTransaction(created_at=T1, updated_at=T0)


def test_operation_rejects_completed_before_created() -> None:
    with pytest.raises(ValidationError):
        ProviderOperation(
            booking_id=BOOKING_ID,
            type=OpType.CREATE_TRIP,
            status=OpStatus.SUCCEEDED,
            idempotency_key="k",
            created_at=T1,
            completed_at=T0,
        )


def test_model_timestamps_normalised_to_utc() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    b = BookingTransaction(created_at=T0.astimezone(ist), updated_at=T1.astimezone(ist))
    assert (b.created_at, b.updated_at) == (T0, T1)
    assert b.created_at.utcoffset() == timedelta(0)


def test_monotonic_check_compares_across_timezones() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    earlier_local = (T0 - timedelta(seconds=1)).astimezone(ist)
    with pytest.raises(InvalidTimestampError):
        transition(booking(), S.TRIP_CREATED, now=earlier_local)
