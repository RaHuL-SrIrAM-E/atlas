# Failure Handling

Implemented in Milestone 2: `application/interpreter.py` (pure rules), `dispatcher.py`, `orchestrator.py`, `reconciliation.py`, `lookups.py`. Provider capabilities are declared per adapter ([architecture.md](architecture.md)).

## Principles
1. **Persist intent before any external side effect.** Every provider call has a committed `provider_operations` row first.
2. **Never hold a database transaction across a provider call.**
3. **An uncertain write is never retried blindly, and an uncertain outcome is never `FAILED`.**
4. **Uncertainty is resolved by evidence**: read-only status lookups, or a provider-declared idempotent replay.
5. **Nothing is assumed about a provider.** Idempotency, lookup-by-reference and authoritative `NOT_FOUND` must each be declared in `ProviderCapabilities`.
6. **Result and booking transition commit atomically**; stale or late results never overwrite newer state.

## Provider operation lifecycle (separate from booking status)
```
INTENT  (status PENDING, dispatched_at NULL)         persisted with / before the call
  | claim  (compare-and-set; attempt_count + 1; lease_expires_at)
IN_FLIGHT (status PENDING, dispatched_at set)        no transaction open during the call
  | record (compare-and-set on attempt AND valid lease)
  v
SUCCEEDED | REJECTED | TIMEOUT | UNKNOWN | TRANSIENT_FAILURE | NOT_FOUND | LOOKUP_FAILED
```
Special edges:
- `TRANSIENT_FAILURE` + `NOT_EXECUTED` + attempts left: back to `INTENT` with `next_attempt_at` (same row, same `provider_request_id`).
- Expired lease with no result: recovery records `UNKNOWN` / `MAYBE_EXECUTED` (an **orphan**).
- Reconciliation may re-arm an *uncertain* write to `INTENT` (authoritative `NOT_FOUND` **after provable finality**, or declared idempotent replay) or resolve it to `SUCCEEDED` (adoption), with the reason stored in `response_summary`.

`provider_request_id` is deterministic: `{booking}:CREATE_TRIP:1`, `{booking}:INITIATE_CHECKOUT:1`, `{booking}:QUERY_STATUS:{n}`. A `side_effect_certainty` is stored for writes: `NOT_EXECUTED` (provably never processed, e.g. connection refused), `MAYBE_EXECUTED` (timeout or ambiguous), `EXECUTED` (definitive answer). `NOT_EXECUTED` is honoured **only** with `TRANSIENT_FAILURE`; any other claim is downgraded to `MAYBE_EXECUTED`.

## Classification of provider results
| Provider result | Operation status / certainty | Booking effect |
|---|---|---|
| Accepted with a reference | `SUCCEEDED` / EXECUTED | `CREATE_TRIP` → `TRIP_CREATED`; `INITIATE_CHECKOUT` → `AWAITING_CONFIRMATION` |
| "Success" without a provider reference | `UNKNOWN` / MAYBE | treated as uncertain |
| Definitive rejection | `REJECTED` / EXECUTED | `FAILED` (evidence: this operation) |
| Transient, provably not executed (503 before processing, connection refused) | `TRANSIENT_FAILURE` / NOT_EXECUTED | retry same operation with backoff while attempts remain; then **park** (below) |
| Timeout, lost response, ambiguous answer, adapter exception | `TIMEOUT` / `UNKNOWN` / MAYBE | `OUTCOME_UNKNOWN`, then reconciliation. **No retry, no `FAILED`.** |
| Lookup: reports CONFIRMED (with reference) | `SUCCEEDED`, reported CONFIRMED | `CONFIRMED` |
| Lookup: reports PENDING | `SUCCEEDED`, reported PENDING | no change; poll again after `poll_interval` |
| Lookup: reports FAILED | `SUCCEEDED`, reported FAILED | `FAILED` |
| Lookup: NOT_FOUND, authoritative **and** the subject attempt has provably expired (finality) | `NOT_FOUND`, flag true | uncertain checkout → `FAILED`; uncertain trip creation → safe re-arm |
| Lookup: NOT_FOUND, authoritative but **no finality** (provider declares no request expiry, or the lookup was issued before `finality_at`) | `NOT_FOUND`, flag true | inconclusive: stays uncertain; bounded lookups, then declared-idempotent replay, else manual review |
| Lookup: NOT_FOUND, otherwise | `NOT_FOUND`, flag false | inconclusive: back off and retry the *lookup* |
| Lookup: timeout / transient / unknown / failed | as received (`LOOKUP_FAILED` if unusable) | inconclusive |

## Exhausted retries (manual review, decision D4)
When a provably-`NOT_EXECUTED` operation exhausts `max_attempts`:
- the operation stays `TRANSIENT_FAILURE` / `NOT_EXECUTED` (it is **not** relabelled uncertain) and gets `manual_review_reason`;
- the booking gets the same `manual_review_reason`; its status is unchanged (**not** `FAILED`);
- automatic dispatch stops: claims require `manual_review_reason IS NULL`, and parked bookings are excluded from due listings;
- all history is kept (`attempt_count`, `last_error`, events).

`application/manual_review.release_from_manual_review()` is the hook for explicit future recovery (clears the flags, restarts the retry budget from the current attempt, re-arms the operation). **No API, CLI or scheduler calls it yet.**

Lookups that stay inconclusive for `max_attempts` consecutive tries also set the booking's `manual_review_reason` (the booking stays in `RECONCILIATION_REQUIRED` / `AWAITING_CONFIRMATION`).

## Crash recovery and uncertain outcomes
`ReconciliationService.run_once()` (no background loop, scheduler, CLI or API; the caller decides when) does, in order:
1. **Expire orphans**: in-flight attempts whose lease expired are recorded `UNKNOWN` / `MAYBE_EXECUTED` and the booking moves to `OUTCOME_UNKNOWN` (or, for a lookup, `LOOKUP_FAILED`).
2. **Dispatch due intents**: committed intents never sent (crash after the intent), or retries whose backoff elapsed.
3. **Reconcile due bookings**: `OUTCOME_UNKNOWN → RECONCILIATION_REQUIRED`, then one read-only `QUERY_STATUS` per due booking (claimed by a lease so concurrent runs do not duplicate it).

### The key scenario: the provider executed the operation, Atlas crashed before persisting the response
After restart the operation is `PENDING` with `dispatched_at` set and an expired lease. Atlas cannot know whether the provider executed it, so:

| Crash point | State left behind | Recovery |
|---|---|---|
| Before the intent commits | nothing | caller retries with the same idempotency key |
| After intent, before claim | `INTENT`, never sent | dispatched normally (provably unsent) |
| After claim, before/while the call | `IN_FLIGHT` | lease expiry → uncertain (**never resent**); lookups find nothing → inconclusive → manual review |
| After the provider executed, before the result is recorded | `IN_FLIGHT` | lease expiry → uncertain → status lookup finds it → adopted (`SUCCEEDED`, evidence), booking resumes; **executed exactly once** |
| Inside the result transaction | rolled back (no partial transition) | same as the previous row |

The reconciliation ladder for an uncertain write:
1. **Look up** (if the provider declares `lookup_by_client_reference`, or we hold a provider reference): found → adopt / confirm; reports failed → `FAILED`; authoritative `NOT_FOUND` **with finality** → checkout `FAILED`, trip creation re-armed (without finality it is inconclusive); anything else → back off, bounded retries.
2. **Replay** the same write with the same `provider_request_id` **only if** the provider declared idempotency for that operation type, the operation is genuinely uncertain, and it has not been replayed before.
3. Otherwise **manual review**. Nothing is guessed.

Within the lease, a live process that returns late is accepted; after expiry its result is treated as **late**.

## Finality: when an uncertain write is provably dead (hardening increment I1)
An authoritative `NOT_FOUND` says "not found **now**". It does not say the original request can no longer execute: a request can still be in flight at the provider after the client timed out or the lease expired. Review probe E8 reproduced exactly that: a slow `CREATE_TRIP` was re-armed after an authoritative `NOT_FOUND`, then the original landed, giving two executions.

Atlas therefore treats an uncertain write as *dead* only on a **provider guarantee**, never on a client-side timeout:

1. The provider declares `not_found_is_authoritative`, **and**
2. the provider declares `enforces_request_expiry`: Atlas sends `ProviderRequest.expires_at` and the provider guarantees it will not execute the request after `expires_at + request_expiry_tolerance`. At claim Atlas durably records `request_expires_at` and `finality_at = request_expires_at + tolerance` on the attempt (NULL if the provider declares no expiry), **and**
3. the status lookup was **dispatched at or after** the subject attempt's `finality_at` (its answer was produced after the request could last have executed), **and**
4. that lookup answered authoritative `NOT_FOUND` for a genuinely uncertain subject.

Only then may an uncertain `CREATE_TRIP` be re-armed (`PROVEN_NOT_EXECUTED`) or an uncertain checkout be failed. Otherwise the result is inconclusive: the write stays uncertain, lookups continue within their budget (a later lookup may find the request that landed late, which is adopted rather than duplicated), a provider-declared idempotent replay remains available, and finally the booking goes to manual review. Fail-closed; recovery is not made to look more automatic.

`max_request_duration` is **advisory**: it sizes the client deadline and validates the lease (`lease_duration >= client_deadline + lease_margin`, enforced at construction). It is never proof of anything.

### Client deadline
The deadline is **cooperative**: it is passed to the adapter (`ProviderRequest.deadline`, `expires_at`) and adapters should enforce it where their transport supports it. Atlas does not interrupt a call with a worker thread (a thread cannot be safely cancelled). An adapter that gives up must classify a call whose execution it cannot rule out as `MAYBE_EXECUTED`; a deadline is never evidence of non-execution.

### Time authority
Persisted time (lease starts and expiries, schedules, lifecycle timestamps) comes from the database (`UnitOfWork.now()`, PostgreSQL `clock_timestamp()`), never from an application host's clock. A timestamp used for a lifecycle transition is read **after** the booking row lock is held, so it is never earlier than the booking's `updated_at`; strict domain timestamp validation is unchanged (no clamping). This includes `release_from_manual_review`, whose `clock` argument is accepted for compatibility but ignored.

## Late responses and stale state
- The result transaction takes the booking row lock, then does a compare-and-set on the operation (`attempt_count` and a *valid* lease). If the attempt was already resolved (for example by recovery) or its lease expired, the response is **discarded**: the operation is untouched and only a forensic note is appended to `response_summary.late_responses`.
- If the operation is still valid but the booking has moved (another actor already declared uncertainty, say), the result is recorded on the operation and the booking is **not** moved: the transition rules only apply to the status the operation expects.

## Concurrency
Booking row lock (`SELECT … FOR UPDATE`) for intent creation and result recording; compare-and-set `claim`; a partial unique index allowing one unresolved write per booking; `claim_for_action` lease for polling and reconciliation; `UNIQUE(transaction_id, provider_request_id)`. See [idempotency.md](idempotency.md) for creation.

## Audit trail of manual review
Parking and releasing are recorded in the append-only `transaction_annotations` stream ([ADR-008](decisions/ADR-008-annotation-audit-trail.md)): `MANUAL_REVIEW_PARKED` (reason, source, operation) and `MANUAL_REVIEW_RELEASED` (previous reason, released operations), written in the same transaction as the decision. `BookingView.history` merges them with the lifecycle events in a deterministic causal order.

## Recovery isolation (`run_once`)
See [ADR-009](decisions/ADR-009-recovery-isolation.md). One item's failure never stops the pass; `BaseException` always propagates. Outcomes are `PROCESSED` / `SKIPPED` / `FAILED` / `INFRASTRUCTURE_FAILURE` in `ReconciliationReport.items`.
- Database trouble (`InfrastructureUnavailableError`) is **never** charged to a booking: no counter, no backoff, no park. Three consecutive ones stop the pass (`aborted`).
- A poisoned item backs off exponentially (`recovery_retry_at`) and is not offered again until due, so it cannot hold the head of a bounded batch; after the policy maximum the booking is parked for manual review with annotations.
- If the failure cannot be recorded, the report says `failure_recorded=False`; nothing is claimed as parked.
- Causal history order is not wall-clock chronology: see ADR-008.

## Known limitations
- **Persistent infrastructure-class errors tied to one item** (for example a statement that always hits `statement_timeout` because of one row) are never counted against that booking, by design, so recovery cannot tell it from a flaky database. The circuit breaker limits each pass to a few attempts, but that item is retried every pass until an operator looks. Watch `report.infrastructure_failures` and `report.aborted`.
- **`run_once` is not a scheduler:** nothing calls it periodically yet (I4 covers driving CREATED/TRIP_CREATED bookings).
- A clean pass that cannot reset the streak (database trouble right after the work) leaves the item `PROCESSED` with a note; the streak then self-heals on the next clean pass.
- **Hardening in progress** (see the approved plan): `run_once()` does not yet drive bookings stuck in `CREATED` / `TRIP_CREATED` (I4); one failing item can still abort a pass (I3); contradictory provider answers, operator resolutions of a parked uncertain write, separate trip/checkout references, single in-flight lookup, claim-time booking-state validation and a polling deadline are not implemented yet (I2, I5-I8).
- A provider that declares no request expiry and no idempotency ends every uncertain write in manual review. That is intended.
- Polling an `AWAITING_CONFIRMATION` booking has no overall deadline: a provider that reports `PENDING` forever is polled forever (no manual-review timeout yet).
- Lease and poll durations are constructor parameters, not configuration.
- A provider that answers a lookup with something contradictory (e.g. authoritative `NOT_FOUND` after accepting checkout) is treated as inconclusive, not as a failure.
- Cancellation is not orchestrated.
