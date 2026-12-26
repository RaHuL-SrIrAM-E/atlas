"""Milestone 2 domain amendments: D1 (trip-creation uncertainty) and D2 (reported state)."""

from datetime import datetime, timedelta, timezone
from uuid import UUID

import pytest
from pydantic import ValidationError

from atlas.domain.models import (
    BookingTransaction,
    ProviderOperation,
    ProviderOperationStatus as OpStatus,
    ProviderOperationType as OpType,
    ReportedState,
)
from atlas.domain.states import ALLOWED_TRANSITIONS, BookingStatus as S
from atlas.domain.transitions import (
    InvalidTransitionError,
    MissingEvidenceError,
    is_definitive_failure,
    transition,
)

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
T1 = T0 + timedelta(minutes=1)
BID = UUID(int=1)


def booking(status: S) -> BookingTransaction:
    return BookingTransaction(id=BID, status=status, version=2, created_at=T0, updated_at=T0)


def op(
    type_: OpType,
    status: OpStatus = OpStatus.SUCCEEDED,
    ref: str | None = "R1",
    reported: ReportedState | None = None,
    booking_id: UUID = BID,
    authoritative: bool = False,
) -> ProviderOperation:
    return ProviderOperation(
        booking_id=booking_id,
        type=type_,
        status=status,
        idempotency_key="k",
        provider_reference=ref,
        reported_state=reported,
        not_found_is_authoritative=authoritative,
        created_at=T0,
    )


# ---- D1: new edges ---------------------------------------------------------


def test_new_edges_exist_and_nothing_else_changed() -> None:
    assert S.OUTCOME_UNKNOWN in ALLOWED_TRANSITIONS[S.CREATED]
    assert S.TRIP_CREATED in ALLOWED_TRANSITIONS[S.RECONCILIATION_REQUIRED]
    # OUTCOME_UNKNOWN still only leads to reconciliation
    assert ALLOWED_TRANSITIONS[S.OUTCOME_UNKNOWN] == {S.RECONCILIATION_REQUIRED}
    assert ALLOWED_TRANSITIONS[S.TRIP_CREATED] == {S.CHECKOUT_INITIATED, S.FAILED, S.CANCELLED}


def test_uncertain_trip_creation_is_representable_without_evidence() -> None:
    result = transition(booking(S.CREATED), S.OUTCOME_UNKNOWN, now=T1)
    assert result.booking.status is S.OUTCOME_UNKNOWN
    assert result.event.from_status is S.CREATED


def test_reconciliation_can_resume_to_trip_created_with_create_trip_evidence() -> None:
    result = transition(
        booking(S.RECONCILIATION_REQUIRED),
        S.TRIP_CREATED,
        now=T1,
        evidence=op(OpType.CREATE_TRIP),
    )
    assert result.booking.status is S.TRIP_CREATED
    assert result.event.provider_operation_id is not None


@pytest.mark.parametrize(
    "bad",
    [
        None,
        op(OpType.QUERY_STATUS, reported=ReportedState.PENDING),  # a lookup is not CREATE_TRIP evidence
        op(OpType.INITIATE_CHECKOUT),
        op(OpType.CREATE_TRIP, OpStatus.PENDING),
        op(OpType.CREATE_TRIP, OpStatus.UNKNOWN),
        op(OpType.CREATE_TRIP, OpStatus.TIMEOUT),
        op(OpType.CREATE_TRIP, OpStatus.REJECTED),
        op(OpType.CREATE_TRIP, ref=None),
        op(OpType.CREATE_TRIP, booking_id=UUID(int=9)),
    ],
)
def test_resuming_to_trip_created_requires_successful_create_trip_evidence(
    bad: ProviderOperation | None,
) -> None:
    with pytest.raises(MissingEvidenceError):
        transition(booking(S.RECONCILIATION_REQUIRED), S.TRIP_CREATED, now=T1, evidence=bad)


def test_other_sources_still_cannot_reach_trip_created() -> None:
    for source in (S.OUTCOME_UNKNOWN, S.CHECKOUT_INITIATED, S.CONFIRMED, S.FAILED):
        with pytest.raises(InvalidTransitionError):
            transition(booking(source), S.TRIP_CREATED, now=T1, evidence=op(OpType.CREATE_TRIP))


# ---- D1: local actions blocked once dispatched --------------------------------


@pytest.mark.parametrize("target", [S.FAILED, S.CANCELLED])
def test_local_fail_and_cancel_allowed_only_before_any_dispatch(target: S) -> None:
    assert transition(booking(S.CREATED), target, now=T1).booking.status is target
    with pytest.raises(MissingEvidenceError):
        transition(booking(S.CREATED), target, now=T1, external_operation_dispatched=True)


@pytest.mark.parametrize("source", [s for s in S if S.FAILED in ALLOWED_TRANSITIONS[s]])
def test_failed_without_evidence_blocked_after_dispatch_in_every_status(source: S) -> None:
    with pytest.raises(MissingEvidenceError):
        transition(booking(source), S.FAILED, now=T1, external_operation_dispatched=True)


@pytest.mark.parametrize("source", [s for s in S if S.CANCELLED in ALLOWED_TRANSITIONS[s]])
def test_cancel_without_evidence_blocked_after_dispatch_in_every_status(source: S) -> None:
    with pytest.raises(MissingEvidenceError):
        transition(booking(source), S.CANCELLED, now=T1, external_operation_dispatched=True)


def test_evidence_still_allows_fail_after_dispatch_from_created() -> None:
    result = transition(
        booking(S.CREATED),
        S.FAILED,
        now=T1,
        evidence=op(OpType.CREATE_TRIP, OpStatus.REJECTED, None),
        external_operation_dispatched=True,
    )
    assert result.booking.status is S.FAILED
    with pytest.raises(MissingEvidenceError):  # a timeout is not evidence
        transition(
            booking(S.CREATED),
            S.FAILED,
            now=T1,
            evidence=op(OpType.CREATE_TRIP, OpStatus.TIMEOUT, None),
            external_operation_dispatched=True,
        )


# ---- D2: reported state ---------------------------------------------------------


@pytest.mark.parametrize("source", [S.AWAITING_CONFIRMATION, S.RECONCILIATION_REQUIRED])
def test_successful_pending_lookup_cannot_confirm(source: S) -> None:
    pending = op(OpType.QUERY_STATUS, OpStatus.SUCCEEDED, "R1", ReportedState.PENDING)
    assert pending.status is OpStatus.SUCCEEDED  # the lookup itself worked
    with pytest.raises(MissingEvidenceError, match="reports"):
        transition(booking(source), S.CONFIRMED, now=T1, evidence=pending)


@pytest.mark.parametrize("reported", [None, ReportedState.FAILED])
def test_successful_lookup_without_confirmed_report_cannot_confirm(
    reported: ReportedState | None,
) -> None:
    with pytest.raises(MissingEvidenceError):
        transition(
            booking(S.AWAITING_CONFIRMATION),
            S.CONFIRMED,
            now=T1,
            evidence=op(OpType.QUERY_STATUS, reported=reported),
        )


def test_confirmed_report_confirms_only_with_all_conditions() -> None:
    good = op(OpType.QUERY_STATUS, reported=ReportedState.CONFIRMED)
    assert transition(booking(S.AWAITING_CONFIRMATION), S.CONFIRMED, now=T1, evidence=good)
    for bad in (
        op(OpType.QUERY_STATUS, ref=None, reported=ReportedState.CONFIRMED),
        op(OpType.QUERY_STATUS, booking_id=UUID(int=9), reported=ReportedState.CONFIRMED),
        op(OpType.CONFIRM_BOOKING),
        op(OpType.INITIATE_CHECKOUT),
    ):
        with pytest.raises(MissingEvidenceError):
            transition(booking(S.AWAITING_CONFIRMATION), S.CONFIRMED, now=T1, evidence=bad)


@pytest.mark.parametrize(
    ("type_", "status"),
    [
        (OpType.CREATE_TRIP, OpStatus.SUCCEEDED),
        (OpType.QUERY_STATUS, OpStatus.NOT_FOUND),
        (OpType.QUERY_STATUS, OpStatus.TIMEOUT),
        (OpType.QUERY_STATUS, OpStatus.LOOKUP_FAILED),
    ],
)
def test_reported_state_only_valid_on_successful_lookup(type_: OpType, status: OpStatus) -> None:
    with pytest.raises(ValidationError):
        op(type_, status, reported=ReportedState.CONFIRMED)


def test_lookup_reporting_failed_is_definitive_failure_evidence() -> None:
    failed = op(OpType.QUERY_STATUS, OpStatus.SUCCEEDED, None, ReportedState.FAILED)
    assert is_definitive_failure(failed)
    assert transition(
        booking(S.AWAITING_CONFIRMATION), S.FAILED, now=T1, evidence=failed
    ).booking.status is S.FAILED


@pytest.mark.parametrize("reported", [ReportedState.PENDING, ReportedState.CONFIRMED])
def test_lookup_reporting_pending_or_confirmed_is_not_failure_evidence(
    reported: ReportedState,
) -> None:
    assert not is_definitive_failure(op(OpType.QUERY_STATUS, reported=reported))
    with pytest.raises(MissingEvidenceError):
        transition(
            booking(S.AWAITING_CONFIRMATION),
            S.FAILED,
            now=T1,
            evidence=op(OpType.QUERY_STATUS, reported=reported),
        )
