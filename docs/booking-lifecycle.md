# Booking Lifecycle

## States
`CREATED`, `TRIP_CREATED`, `CHECKOUT_INITIATED`, `AWAITING_CONFIRMATION`, `CONFIRMED`, `OUTCOME_UNKNOWN`, `RECONCILIATION_REQUIRED`, `FAILED`, `CANCELLED`.

Booking status and **provider operation status are separate things**. The booking status is the business lifecycle; each provider call is a `ProviderOperation` with its own lifecycle ([failure-handling.md](failure-handling.md)). A booking only changes state when an operation outcome, recorded in the same database transaction, justifies it.

## Creation and events
`create_booking(now=...)` returns a booking in `CREATED` with `version = 0` and a `BOOKING_CREATED` event with `sequence = 0`. Each accepted transition increments the version by one and emits a `STATE_TRANSITION` event whose `sequence` equals the new version, so a booking's events are always `0, 1, 2, ...` and `booking.version` equals the last event's sequence.

## Transitions (`domain/states.py`, `domain/transitions.py`)

| From | To | Evidence required |
|------|----|-------------------|
| CREATED | TRIP_CREATED | none (the orchestrator only does this after a `SUCCEEDED` `CREATE_TRIP`) |
| CREATED | **OUTCOME_UNKNOWN** *(M2)* | none: an uncertain `CREATE_TRIP` |
| CREATED | FAILED | none **only if no provider operation was ever dispatched**; otherwise definitive provider failure |
| CREATED | CANCELLED | none **only if no provider operation was ever dispatched**; otherwise verified cancellation |
| TRIP_CREATED | CHECKOUT_INITIATED | none |
| TRIP_CREATED | FAILED | definitive provider failure |
| TRIP_CREATED | CANCELLED | verified cancellation |
| CHECKOUT_INITIATED | AWAITING_CONFIRMATION | none |
| CHECKOUT_INITIATED | OUTCOME_UNKNOWN | none |
| CHECKOUT_INITIATED | FAILED | definitive provider failure |
| AWAITING_CONFIRMATION | CONFIRMED | confirmation evidence |
| AWAITING_CONFIRMATION | OUTCOME_UNKNOWN | none |
| AWAITING_CONFIRMATION | FAILED | definitive provider failure |
| OUTCOME_UNKNOWN | RECONCILIATION_REQUIRED | none |
| RECONCILIATION_REQUIRED | **TRIP_CREATED** *(M2)* | a `SUCCEEDED` `CREATE_TRIP` operation with a provider reference |
| RECONCILIATION_REQUIRED | CONFIRMED | confirmation evidence |
| RECONCILIATION_REQUIRED | FAILED | definitive provider failure |
| RECONCILIATION_REQUIRED | CANCELLED | verified cancellation |
| CONFIRMED | CANCELLED | verified cancellation |

`FAILED` and `CANCELLED` are terminal. All other pairs are rejected. Cancellation is modelled in the domain but **not orchestrated** yet.

Happy path: `CREATED → TRIP_CREATED → CHECKOUT_INITIATED → AWAITING_CONFIRMATION → CONFIRMED`.

Uncertainty path: `CREATED | CHECKOUT_INITIATED | AWAITING_CONFIRMATION → OUTCOME_UNKNOWN → RECONCILIATION_REQUIRED`, which resolves to `TRIP_CREATED` (with `CREATE_TRIP` evidence), `CONFIRMED`, `FAILED` or `CANCELLED`.

## The meaning of `CREATED` (revised in Milestone 2)
`CREATED` means **no provider operation has been dispatched for this booking.**
- While that holds, a local cancel or fail needs no provider evidence (nothing external exists).
- The moment any provider operation is dispatched (claimed for sending), the booking can no longer be failed or cancelled locally, **whatever its status**: `transition(..., external_operation_dispatched=True)` rejects an evidence-free `FAILED`/`CANCELLED`. The orchestrator always passes the flag, derived from `provider_operations.attempt_count > 0`, which survives re-arming.
- An uncertain `CREATE_TRIP` therefore moves the booking `CREATED -> OUTCOME_UNKNOWN`; it is never left looking untouched.
- `RECONCILIATION_REQUIRED -> TRIP_CREATED` lets reconciliation resume the workflow after proving the trip exists, or after a re-armed `CREATE_TRIP` succeeds.

## `OUTCOME_UNKNOWN`
Exits only to `RECONCILIATION_REQUIRED`. No retry, confirmation, failure or cancellation directly from it. `ReconciliationService.run_once()` performs that transition, which doubles as the claim by a reconciler.

## Evidence

**Confirmation** (`CONFIRMED`) requires a `QUERY_STATUS` operation that is:
1. for the same booking,
2. `SUCCEEDED` (the lookup itself worked),
3. with **`reported_state = CONFIRMED`** (the provider says the booking is confirmed),
4. with a provider reference.

A successful lookup that reports `PENDING` (or `FAILED`, or nothing) can never confirm. `CONFIRM_BOOKING` operations no longer establish confirmation.

**Definitive failure** (`FAILED` after any provider involvement): an operation of type `CREATE_TRIP`, `INITIATE_CHECKOUT`, `CONFIRM_BOOKING` or `QUERY_STATUS` that is
- `REJECTED`; or
- a successful `QUERY_STATUS` with `reported_state = FAILED`; or
- a `QUERY_STATUS` `NOT_FOUND` whose `not_found_is_authoritative` is true.

`TRANSIENT_FAILURE`, `TIMEOUT`, `UNKNOWN`, `LOOKUP_FAILED`, `PENDING` and a plain `NOT_FOUND` are never definitive. A `REJECTED` cancellation says nothing about the booking failing.

**Trip creation after reconciliation:** `SUCCEEDED` `CREATE_TRIP` with a provider reference.

**Cancellation** (not orchestrated yet): `SUCCEEDED` `CANCEL_BOOKING` with a provider reference.

## `reported_state`
A provider-operation field (only on a `SUCCEEDED` `QUERY_STATUS`): the booking state *as the provider reports it*: `PENDING` (known, not confirmed), `CONFIRMED`, `FAILED`. It is deliberately separate from the operation's execution `status`. For a `CREATE_TRIP` subject, `PENDING` + a reference means "the trip exists".

## Timestamps
All timestamps must be timezone-aware; naive values are rejected and valid ones are normalised to UTC. `transition()` rejects a `now` earlier than the booking's `updated_at`. Models reject `updated_at < created_at` and `completed_at < created_at`.

## Orchestrated flow (Milestone 2)
```
create_booking (idempotent)                      CREATED
advance: CREATE_TRIP   -- success -->            TRIP_CREATED
advance: INITIATE_CHECKOUT (state change and intent in one txn)
                                                 CHECKOUT_INITIATED -- success --> AWAITING_CONFIRMATION
advance: QUERY_STATUS (poll) -- reports CONFIRMED --> CONFIRMED
                             -- reports PENDING   --> stay; poll again later
                             -- reports FAILED     --> FAILED
any write: REJECTED -> FAILED;  timeout / lost response -> OUTCOME_UNKNOWN -> reconciliation
```
See [architecture.md](architecture.md) for the sequence diagrams and [failure-handling.md](failure-handling.md) for every failure path.
