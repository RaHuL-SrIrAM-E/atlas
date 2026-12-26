# Booking Lifecycle

## States
`CREATED`, `TRIP_CREATED`, `CHECKOUT_INITIATED`, `AWAITING_CONFIRMATION`, `CONFIRMED`, `OUTCOME_UNKNOWN`, `RECONCILIATION_REQUIRED`, `FAILED`, `CANCELLED`.

## Creation and events
`create_booking(now=...)` returns a booking in `CREATED` with `version = 0` and a `BOOKING_CREATED` event with `sequence = 0` (`from_status = None`, `to_status = CREATED`). Each accepted transition increments the version by one and emits a `STATE_TRANSITION` event whose `sequence` equals the new version. So the event stream of a booking is always `0, 1, 2, ...` with no gaps, and `booking.version` equals the last event's sequence.

`create_booking` and `transition` are deterministic for fixed inputs. Callers may supply `booking_id` and `event_id`; otherwise UUIDs are generated.

## Transitions (`domain/states.py`, `domain/transitions.py`)

| From | To | Evidence required |
|------|----|-------------------|
| CREATED | TRIP_CREATED | none |
| CREATED | FAILED | none (local failure; see invariant below) |
| CREATED | CANCELLED | none (see invariant below) |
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
| RECONCILIATION_REQUIRED | CONFIRMED | confirmation evidence |
| RECONCILIATION_REQUIRED | FAILED | definitive provider failure |
| RECONCILIATION_REQUIRED | CANCELLED | verified cancellation |
| CONFIRMED | CANCELLED | verified cancellation |

`FAILED` and `CANCELLED` are terminal. All other pairs are rejected.

```
CREATED -> TRIP_CREATED -> CHECKOUT_INITIATED -> AWAITING_CONFIRMATION -> CONFIRMED -> CANCELLED
                                   |                     |
                                   +--> OUTCOME_UNKNOWN <+
                                             |
                                   RECONCILIATION_REQUIRED -> CONFIRMED | FAILED | CANCELLED
```

## Invariant: `CREATED` has no provider side effects
In `CREATED`, no call to an external provider has been made. Therefore:
- `CREATED -> CANCELLED` needs no provider evidence: there is nothing external to cancel or verify.
- `CREATED -> FAILED` needs no provider evidence: it represents a local failure (for example validation) before any provider call.

This is an invariant the orchestration layer must uphold: **it must not issue any provider call while the booking is still `CREATED`**. The first provider call (trip creation) must be attempted only as part of leaving `CREATED`; once that call has been made or might have been made, the booking is no longer eligible for the evidence-free shortcuts. (How the orchestrator sequences this is a future milestone; the domain cannot enforce it on its own.)

## `OUTCOME_UNKNOWN`
`OUTCOME_UNKNOWN` can only move to `RECONCILIATION_REQUIRED`. There is no direct retry, confirmation, failure or cancellation from it, whatever evidence is supplied. Any new provider information is gathered during reconciliation, from `RECONCILIATION_REQUIRED`.

## Provider outcome classification and `FAILED`

Each `ProviderOperation` carries a classified `status`:

| Status | Meaning | Definitive? | Allows `FAILED`? |
|--------|---------|-------------|------------------|
| `SUCCEEDED` | Provider accepted the operation | Yes (success) | No |
| `REJECTED` | Provider explicitly refused the operation (definitive provider rejection) | Yes (failure) | **Yes** |
| `TRANSIENT_FAILURE` | Temporary error (e.g. 503, throttling); the operation may or may not have been applied | No | No |
| `TIMEOUT` | No response; the operation may have been applied | No | No |
| `UNKNOWN` | Ambiguous or malformed response | No | No |
| `LOOKUP_FAILED` | A status query that returned no usable answer (unsuccessful status lookup) | No | No |
| `NOT_FOUND`, `not_found_is_authoritative = False` (default) | Provider says it cannot find the booking | No | No |
| `NOT_FOUND`, `not_found_is_authoritative = True`, type `QUERY_STATUS` | Provider guarantees that no such booking exists and none can still appear | Yes (failure) | **Yes** |
| `PENDING` | Call not finished | No | No |

Rules:
- A temporary `NOT_FOUND` is **never** definitive on its own. A provider may return it before a just-created booking becomes visible. `not_found_is_authoritative` may be set to true only by a provider adapter that documents such a guarantee for that provider (for example strong read-after-write consistency). The domain never assumes it.
- Authoritative `NOT_FOUND` counts only for `QUERY_STATUS` operations.
- A `REJECTED` `CANCEL_BOOKING` is **not** evidence of booking failure: it suggests the booking may still exist. Operation types that can justify `FAILED` are `CREATE_TRIP`, `INITIATE_CHECKOUT`, `CONFIRM_BOOKING` and `QUERY_STATUS`.
- Evidence must belong to the same booking.
- `FAILED` from any state other than `CREATED` therefore requires definitive evidence that the operation failed and that no successful external booking remains. Uncertainty always routes through `OUTCOME_UNKNOWN` -> `RECONCILIATION_REQUIRED` instead.

Known gap: the domain checks the single piece of evidence passed to it. It does not prove that no *other* earlier operation succeeded. Preventing that (for example with operation history and idempotency keys) belongs to the application/persistence layers.

## Confirmation and cancellation evidence
- Confirmation: a `SUCCEEDED` `CONFIRM_BOOKING` or `QUERY_STATUS` operation for the same booking with a `provider_reference`.
- Cancellation (from any state except `CREATED`): a `SUCCEEDED` `CANCEL_BOOKING` operation for the same booking with a `provider_reference`.

## Timestamps
All timestamps must be timezone-aware; naive values (and `tzinfo` objects that return no offset) are rejected. Valid values are normalised to UTC. `transition()` additionally rejects a `now` earlier than the booking's `updated_at`; equal values are allowed. Models also reject `updated_at < created_at` and, for operations, `completed_at < created_at`.

## Open design points
- A trip created at the provider and then abandoned leaves a provider-side artefact; handling it is a future orchestration concern.
