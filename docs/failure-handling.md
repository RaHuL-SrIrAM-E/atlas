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
- A lookup answer is applied only if it is not stale (below).
- Reconciliation may re-arm an *uncertain* write to `INTENT` (authoritative `NOT_FOUND` **after provable finality**, or declared idempotent replay) or resolve it to `SUCCEEDED` (adoption), with the reason stored in `response_summary`.

`provider_request_id` is deterministic: `{booking}:CREATE_TRIP:1`, `{booking}:INITIATE_CHECKOUT:1`, `{booking}:QUERY_STATUS:{n}`. A `side_effect_certainty` is stored for writes: `NOT_EXECUTED` (provably never processed, e.g. connection refused), `MAYBE_EXECUTED` (timeout or ambiguous), `EXECUTED` (definitive answer). `NOT_EXECUTED` is honoured **only** with `TRANSIENT_FAILURE`; any other claim is downgraded to `MAYBE_EXECUTED`.

## Classification of provider results
| Provider result | Operation status / certainty | Booking effect |
|---|---|---|
| Accepted with a reference | `SUCCEEDED` / EXECUTED | `CREATE_TRIP` → `TRIP_CREATED`; `INITIATE_CHECKOUT` → `AWAITING_CONFIRMATION` |
| "Success" without a provider reference | `UNKNOWN` / MAYBE | treated as uncertain |
| Definitive rejection | `REJECTED` / EXECUTED | `FAILED` (evidence: this operation) |
| Transient, provably not executed (503 before processing, connection refused) | `TRANSIENT_FAILURE` / NOT_EXECUTED | retry same operation with backoff while attempts remain; then **park** (below) |
| The same, answering a **replayed** write | `TRANSIENT_FAILURE` / **MAYBE** | stays uncertain: an earlier attempt is unresolved. No retry |
| Rejection answering a **replayed** write | `UNKNOWN` / **MAYBE** | stays uncertain; the booking is not failed |
| Timeout, lost response, ambiguous answer, adapter exception | `TIMEOUT` / `UNKNOWN` / MAYBE | `OUTCOME_UNKNOWN`, then reconciliation. **No retry, no `FAILED`.** |
| Lookup: reports CONFIRMED (with reference) | `SUCCEEDED`, reported CONFIRMED | `CONFIRMED`; uncertain trip → **parked**, not adopted |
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
- automatic dispatch stops: a claim requires `manual_review_reason IS NULL` on **both** the operation and its booking, and parked bookings are excluded from due listings;
- all history is kept (`attempt_count`, `last_error`, events).

`application/manual_review.release_from_manual_review()` is the hook for explicit future recovery (clears the flags, restarts the retry budget from the current attempt, re-arms the operation). **No API, CLI or scheduler calls it yet.**

Lookups that stay inconclusive for `max_attempts` consecutive tries also set the booking's `manual_review_reason` (the booking stays in `RECONCILIATION_REQUIRED` / `AWAITING_CONFIRMATION`).

### A parked booking sends nothing
Whatever parked it, no write or status lookup of a parked booking can be claimed, including intents queued before the park, whether the caller is `advance()`, `run_once()` or the dispatcher directly. `claim` enforces this under the booking row lock:
- **park commits first:** the claim is refused and the intent stays queued, untouched;
- **claim commits first:** that attempt was already authorised and its call may still go out after the park commits. Its result is recorded as usual, and nothing further is claimed.

`advance()` also queues nothing for a parked booking: the intent openers re-check under the same lock as the intent and any state change (status lookups are covered by `claim_for_action`). It returns the unchanged booking with `needs_manual_review` true.

After `release_from_manual_review` a queued intent is claimable again.

## Crash recovery and uncertain outcomes
`ReconciliationService.run_once()` (no background loop, scheduler, CLI or API; the caller decides when) does, in order:
1. **Expire orphans**: in-flight attempts whose lease expired are recorded `UNKNOWN` / `MAYBE_EXECUTED` and the booking moves to `OUTCOME_UNKNOWN` (or, for a lookup, `LOOKUP_FAILED`).
2. **Dispatch due intents**: committed intents never sent (crash after the intent), or retries whose backoff elapsed.
3. **Reconcile due bookings**: `OUTCOME_UNKNOWN → RECONCILIATION_REQUIRED`, then one read-only `QUERY_STATUS` per due booking (claimed by a lease so concurrent runs do not duplicate it).
4. **Drive unfinished workflows**: a `CREATED` booking with no `CREATE_TRIP`, or a `TRIP_CREATED` booking with no `INITIATE_CHECKOUT`, gets that intent persisted and dispatched, so no `advance()` call is needed. See below.

Each step is bounded by `run_once(limit=...)` (default 50 items per step, at least 1).

### Driving `CREATED` / `TRIP_CREATED` (hardening increment I4)
- **Idle only:** `updated_at <= now - min_idle`, with `now` from PostgreSQL. `min_idle` is a `ReconciliationService` constructor argument (default 60 s, not negative) and is checked both in the listing and under the lock. It gives a caller in the middle of `advance()` time to finish; it is not what prevents duplicate sends (the lock and claim do). `updated_at` is the last lifecycle change, so each step waits `min_idle` after the previous one.
- **Recovery-latency trade-off:** a larger `min_idle` leaves live callers more room, but an interrupted workflow waits longer: at least `min_idle` before each write that step 4 sends, on top of the interval between `run_once` calls. A smaller value recovers sooner and makes overlapping with a slow caller (safe, but wasted work) more likely.
- **Excluded:** parked bookings, bookings backing off (`recovery_retry_at`) or leased (`next_action_at` in the future), and any with an intent, an attempt in flight or an unresolved write. Terminal and uncertain statuses are never candidates.
- **Re-checked under the booking row lock** (`application/intents.py`): the listing is only a hint. The intent is created under the same lock and checks as in `advance()`, and dispatch still needs the compare-and-set claim, so concurrent passes (or `advance()`) send each write once.
- **One write per booking per step 2/4:** candidates are chosen before step 2 runs, so a trip created in step 2 gets its checkout on the next pass. A full happy path from `CREATED` takes at least three passes (trip; at least `min_idle` later, checkout; confirmation poll).
- **Order:** least recently updated first. A failing item is isolated and backs off like any other (ADR-009).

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

## Preflight: before the first `run_once` on an existing database
`run_once` sends real provider writes for old unfinished bookings, which may be requests their callers abandoned. `min_idle` does not protect against this. Before enabling it, apply migrations and inspect:

```sql
SELECT b.transaction_id, b.provider, b.status, b.created_at, b.updated_at,
       EXISTS (SELECT 1 FROM provider_operations o
               WHERE o.transaction_id = b.transaction_id
                 AND o.status = 'PENDING' AND o.dispatched_at IS NULL) AS has_unsent_intent
FROM booking_transactions b
WHERE b.status IN ('CREATED', 'TRIP_CREATED', 'CHECKOUT_INITIATED')
  AND b.manual_review_reason IS NULL
ORDER BY b.updated_at;
```

For each row, confirm that the booking is still wanted. Park any that is not **before** enabling `run_once`, by setting `booking_transactions.manual_review_reason`; this also stops an intent already queued (`has_unsent_intent`). There is no supported command for parking or cancelling, and a hand-made park writes no audit annotation. `release_from_manual_review` undoes it, after which the booking is driven again.

## Finality: when an uncertain write is provably dead (hardening increment I1)
An authoritative `NOT_FOUND` says "not found **now**". It does not say the original request can no longer execute: a request can still be in flight at the provider after the client timed out or the lease expired. Review probe E8 reproduced exactly that: a slow `CREATE_TRIP` was re-armed after an authoritative `NOT_FOUND`, then the original landed, giving two executions.

Atlas therefore treats an uncertain write as *dead* only on a **provider guarantee**, never on a client-side timeout:

1. The provider declares `not_found_is_authoritative`, **and**
2. the provider declares `enforces_request_expiry`: Atlas sends `ProviderRequest.expires_at` and the provider guarantees it will not execute the request after `expires_at + request_expiry_tolerance`. At claim Atlas durably records `request_expires_at` and `finality_at = request_expires_at + tolerance` on the attempt (NULL if the provider declares no expiry), **and**
3. the provider declares `consistent_lookups`: a status lookup reflects every write execution committed before the provider received that lookup, whether or not Atlas got the write's response, **and**
4. the status lookup was **dispatched at or after** the subject attempt's `finality_at` (its answer was produced after the request could last have executed), **and**
5. that lookup answered authoritative `NOT_FOUND` for a genuinely uncertain subject, **and**
6. the answer provably describes that write: `operation_scoped_status` declared for its type, the query named it by client reference (`lookup_by_client_reference`), and the response echoes exactly its `provider_request_id` as `subject_request_id`. A missing or different id proves nothing, **and**
7. the write was never replayed. Only the latest attempt's `finality_at` is stored, so an earlier attempt of a replayed write may still execute.

Condition 3 is a safety correction to I1. Request expiry proves that nothing *new* can execute; it does not prove that an earlier execution is visible to an eventually consistent lookup, and `not_found_is_authoritative` is a statement about the moment of the answer, not about replica or index lag. An adapter declares `consistent_lookups` only if the provider documents it; the default is off.

Only then may an uncertain `CREATE_TRIP` be re-armed (`PROVEN_NOT_EXECUTED`) or an uncertain checkout be failed. Otherwise the result is inconclusive: the write stays uncertain, lookups continue within their budget (a later lookup may find the request that landed late, which is adopted rather than duplicated), a provider-declared idempotent replay remains available, and finally the booking goes to manual review. Fail-closed; recovery is not made to look more automatic.

`max_request_duration` is **advisory**: it sizes the client deadline and validates the lease (`lease_duration >= client_deadline + lease_margin`, enforced at construction). It is never proof of anything.

### Client deadline
The deadline is **cooperative**: it is passed to the adapter (`ProviderRequest.deadline`, `expires_at`) and adapters should enforce it where their transport supports it. Atlas does not interrupt a call with a worker thread (a thread cannot be safely cancelled). An adapter that gives up must classify a call whose execution it cannot rule out as `MAYBE_EXECUTED`; a deadline is never evidence of non-execution.

### Time authority
Persisted time (lease starts and expiries, schedules, lifecycle timestamps) comes from the database (`UnitOfWork.now()`, PostgreSQL `clock_timestamp()`), never from an application host's clock. A timestamp used for a lifecycle transition is read **after** the booking row lock is held, so it is never earlier than the booking's `updated_at`; strict domain timestamp validation is unchanged (no clamping). This includes `release_from_manual_review`, whose `clock` argument is accepted for compatibility but ignored.

## Attributing a status answer
A lookup by trip reference proves something about the trip, not that checkout was accepted. A reported `PENDING`, `CONFIRMED` or `FAILED` about a trip or a checkout write is acted on only when **all** of these hold:
1. the provider declares `operation_scoped_status` for that write type (default: not declared);
2. the query named the write by its client reference, or by a reference that write itself returned (the trip reference is never used; with neither, no lookup is sent);
3. the response carries the write's `provider_request_id` as `subject_request_id`;
4. `PENDING` / `CONFIRMED` carry a non-empty provider reference;
5. the reference, if any, equals the one already accepted for that write.

Otherwise the answer stays on the lookup operation (`response_summary.not_applied` says why), nothing is adopted and the booking does not move; the bounded lookup, declared replay and manual-review path continues. This also applies to ordinary polling of a checkout in `AWAITING_CONFIRMATION`. An attributed `PENDING` or `CONFIRMED` about an uncertain checkout adopts that write as `SUCCEEDED`. `NOT_FOUND` has its own attribution condition (condition 6 under Finality).

An attributed `CONFIRMED` about an uncertain **trip** is never adopted: Atlas has not checked out, so the answer contradicts what it knows. The booking is parked for manual review at once, with no further lookup or replay. Releasing it lets lookups run again.

Trips reconciled before this rule may have relied on an unattributable answer. To review them:

```sql
SELECT o.transaction_id, o.provider_reference FROM provider_operations o
WHERE o.operation_type = 'CREATE_TRIP' AND o.status = 'SUCCEEDED'
  AND o.response_summary ? 'resolved_by_operation_id';
```

Bookings failed by a trip lookup before this rule are those whose `FAILED` event cites a `QUERY_STATUS` operation about a `CREATE_TRIP`.

Bookings confirmed before this rule may have relied on an unattributable answer. For a provider without client-reference lookup, review:

```sql
SELECT b.transaction_id FROM booking_transactions b
WHERE b.status = 'CONFIRMED'
  AND NOT EXISTS (SELECT 1 FROM provider_operations o
                  WHERE o.transaction_id = b.transaction_id
                    AND o.operation_type = 'INITIATE_CHECKOUT' AND o.status = 'SUCCEEDED');
```

## Stale lookup answers
The `provider_request_id` is the same for every attempt, so it cannot show which state a question was asked about. When a lookup is claimed, the subject's status, attempt count and re-arm count are stored on it (`response_summary.subject_at_claim`). Under the booking lock, the answer is applied only if:
- the subject is not queued, and still matches that snapshot (a lookup with no snapshot fails this), and
- the booking is still `AWAITING_CONFIRMATION` or `RECONCILIATION_REQUIRED`.

Otherwise it is recorded on the lookup (`not_applied`) with no transition, lookup budget, schedule change or park.

## Sending a write
| Write | Sent only while the booking is |
|---|---|
| `CREATE_TRIP` | `CREATED` or `RECONCILIATION_REQUIRED` |
| `INITIATE_CHECKOUT` | `CHECKOUT_INITIATED` or `RECONCILIATION_REQUIRED` |

`CONFIRM_BOOKING` and `CANCEL_BOOKING` are not supported (below). `claim` and `list_dispatchable` use the same SQL predicate, so an ineligible intent neither goes out nor takes a place in a batch. It stays `PENDING`. A queued replay whose type is no longer declared idempotent is not sent: the booking is parked.

## Unsupported write types
A queued `CONFIRM_BOOKING` or `CANCEL_BOOKING` is never claimed or sent, and never reaches the status lookup call. `advance()` or `run_once()` parks the booking with an "unsupported operation" reason: carrying on could act against the request. The operation stays `PENDING`; releasing the booking parks it again, and there is no supported command to remove it.

## Terminal states and unresolved writes
A booking cannot become `FAILED` or `CANCELLED` while a write is claimed and unrecorded, possibly executed, or replayed and not `SUCCEEDED`. `BookingRepository.update`, the only writer of booking status, enforces this under the booking lock. The one exception: a status lookup's evidence settles the write it asked about, provided that write is not in flight and was never replayed. A scoped `FAILED` for a replayed write is inconclusive.

**Not closed by this:**
- A worker can pause after claiming and send later, even after its lease expired and even into a parked booking. No database lock can prevent that. Only the provider can refuse a late request (`enforces_request_expiry`).
- For a write never replayed, Atlas trusts that a scoped `FAILED` is final for it.
- A park does not stop a write already claimed.
- `CONFIRMED` is reached on positive evidence and is not covered by this rule.

## Late responses and stale state
- The result transaction takes the booking row lock, then does a compare-and-set on the operation (`attempt_count` and a *valid* lease). If the attempt was already resolved (for example by recovery) or its lease expired, the response is **discarded**: the operation is untouched and only a forensic note is appended to `response_summary.late_responses`.
- If the operation is still valid but the booking has moved (another actor already declared uncertainty, say), the result is recorded on the operation and the booking is **not** moved: the transition rules only apply to the status the operation expects.

## Concurrency
Booking row lock (`SELECT … FOR UPDATE`) for intent creation and result recording; compare-and-set `claim` under that same lock (lock order: booking, then operation); a partial unique index allowing one unresolved write per booking; `claim_for_action` lease for polling and reconciliation; `UNIQUE(transaction_id, provider_request_id)`. See [idempotency.md](idempotency.md) for creation.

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
- **`run_once` is not a scheduler:** nothing calls it periodically yet.
- Step 4 cannot tell an abandoned booking from one a caller still intends to advance: anything idle for `min_idle` is sent, including a backlog of old `CREATED` bookings. Run the preflight below first.
- Driving does not filter by `provider`; every process is assumed to be wired to the same single provider.
- Concurrent passes list the same head of the queue (no `SKIP LOCKED`): safe, but the losers spend batch slots on skipped items.
- A clean pass that cannot reset the streak (database trouble right after the work) leaves the item `PROCESSED` with a note; the streak then self-heals on the next clean pass.
- **Hardening in progress** (see the approved plan): contradictory provider answers, operator resolutions of a parked uncertain write, separate trip/checkout references, single in-flight lookup, claim-time booking-state validation and a polling deadline are not implemented yet (I2, I5-I8).
- A provider that declares no idempotency, and lacks either request expiry or consistent lookups, cannot have an uncertain write proven dead: unless a lookup finds it, it ends in manual review. That is intended.
- Polling an `AWAITING_CONFIRMATION` booking has no overall deadline: a provider that reports `PENDING` forever is polled forever (no manual-review timeout yet).
- Lease and poll durations are constructor parameters, not configuration.
- A provider that answers a lookup with something contradictory (e.g. authoritative `NOT_FOUND` after accepting checkout) is treated as inconclusive, not as a failure.
- Cancellation is not orchestrated.
