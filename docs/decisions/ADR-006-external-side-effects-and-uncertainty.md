# ADR-006: External side effects, uncertainty and provider capabilities

**Status:** Accepted (Milestone 2)

**Context:** Providers differ: some honour idempotency keys, some can look an operation up by our reference, some give authoritative "not found" answers, many do none of these. A timeout does not say whether the provider acted.

**Decision:**
- Each operation records its **side-effect certainty**: `NOT_EXECUTED` (provable), `MAYBE_EXECUTED`, `EXECUTED`. Only `NOT_EXECUTED` transient failures are retried automatically, with bounded backoff on the same operation row.
- **An uncertain write is never retried blindly and never becomes `FAILED`.** It moves the booking to `OUTCOME_UNKNOWN` and then `RECONCILIATION_REQUIRED`.
- An expired lease after dispatch is an uncertain outcome. After a crash, an in-flight operation is assumed possibly executed.
- Uncertainty is resolved by **read-only status lookups**; a lookup is a persisted `QUERY_STATUS` operation whose result (`reported_state`) is the evidence.
- A **replay** (re-sending the same `provider_request_id`) is allowed only when the adapter declares idempotency for that operation type, once, and only for an uncertain operation.
- **Authoritative `NOT_FOUND`** counts only when the response claims it *and* the adapter declared it, and it is **never sufficient on its own**: it is a statement about the present. It permits re-arming an uncertain `CREATE_TRIP`, or failing an uncertain checkout, only together with **finality**: the provider enforces request expiry (declared capability), the attempt's recorded `finality_at` has passed, and the lookup was dispatched after it. See the amendment below.
- **Exhausted retries** of a provably-not-executed operation are **parked for manual review** (`manual_review_reason`); they are not relabelled uncertain, not failed, and not retried. `release_from_manual_review()` is the future recovery hook.
- A successful execution status never establishes booking state: confirmation requires the provider to *report* `CONFIRMED`.

**Consequences:** some bookings end in manual review instead of being guessed. The mock provider can declare or withhold each capability, and keeps a ledger of real executions so tests can prove nothing ran twice.

## Amendment (hardening increment I1): finality, not timeouts
**Trigger:** independent review, probe E8. A provider call outlived its lease; recovery saw an authoritative `NOT_FOUND`, re-armed the write, and the original request then executed too (two executions, same request id).

**Decision:** a client-side timeout, a lease expiry or an authoritative `NOT_FOUND` is never proof that a remote request stopped. Uncertain writes may be re-sent only (a) when the provider declares the operation idempotent and the replay rules hold, or (b) under a **provider guarantee of finality**: `enforces_request_expiry` with `request_expiry_tolerance`, Atlas-supplied `expires_at`, a durably recorded per-attempt `finality_at`, and a lookup issued at/after it. `max_request_duration` is advisory only. Deadlines are cooperative (passed to the adapter); Atlas does not cancel threads.

**Consequences:** providers without expiry or idempotency guarantees end in manual review. Crash-after-claim becomes automatically recoverable for providers that enforce expiry. Four existing tests (and three interpreter unit tests) had their *setup* extended (provider declares expiry; clock passes finality); their assertions are unchanged, and inverse tests prove the old behaviour is now refused.

## Amendment (I1 safety correction): lookup consistency
**Trigger:** design review for I5. Request expiry stops a request executing after `finality_at`, but says nothing about whether an execution committed *before* it is visible to a later lookup. A lagging lookup could answer an authoritative `NOT_FOUND` for an executed write, and Atlas would resend it or fail the booking.

**Decision:** finality additionally requires the declared capability `consistent_lookups` (default off): a status lookup reflects every write execution the provider committed before receiving it, whether or not Atlas received the write's response. It narrows condition (b) above; nothing else in I1 changes, and declared-idempotent replay is unaffected.

**Consequences:** a provider that does not declare it gets no automatic `PROVEN_NOT_EXECUTED` re-arm and no `FAILED` from absence, including for operations already uncertain at upgrade time; those follow lookups, replay if declared, then manual review. Attempts already re-armed before the upgrade are not revisited.

## Amendment: operation-scoped status for checkout
**Trigger:** design review for I5. Without client-reference lookup, an uncertain checkout was queried by the trip reference, and a `CONFIRMED` answer confirmed the booking although no checkout had executed.

**Decision:** a status answer about a checkout changes something only with the declared per-type capability `operation_scoped_status`, a query that named that checkout, a matching `subject_request_id`, a reference where acceptance is claimed, and no conflict with an accepted reference. See [failure-handling.md](../failure-handling.md).

**Consequences:** adapters must declare the capability and echo the request id from the provider's answer, otherwise even normally accepted checkouts end in manual review instead of being confirmed by polling.

## Amendment: operation-scoped status for trips
**Trigger:** design review for I5. Trip reconciliation was exempt from the rule above, so an answer naming another request, from a provider declaring no scoping, could adopt or fail a trip.

**Decision:** the same attribution rule applies to `CREATE_TRIP`. An attributed `CONFIRMED` for an uncertain trip is not adopted; the booking is parked for manual review. A trip `NOT_FOUND` naming a different request is inconclusive.

**Consequences:** adapters must declare `operation_scoped_status` for `CREATE_TRIP` and echo the request id, otherwise uncertain trips are not adopted or failed by lookup.

## Amendment: execution finality and stale answers
**Trigger:** design review for I5. A `NOT_FOUND` naming no request could re-send an executed write; a replay answering "not executed", or a later attempt's finality, erased an earlier attempt's uncertainty; and an old lookup answer could finalise a booking whose resend was queued and then sent.

**Decision:**
- Absence proves non-execution only for a scoped answer that echoes the write's request id, to a query by client reference, about a write never replayed.
- "Not executed" or a rejection answering a replayed write stays uncertain, and such an operation cannot be released for a self-retry.
- A lookup answer applies only if its subject is as it was when the lookup was claimed.
- A write is listed and claimed only in the booking statuses that call for it, and a queued replay only while idempotency is declared.

**Consequences:** less automatic recovery. Replayed writes end in manual review unless a lookup finds them, as do providers whose `NOT_FOUND` cannot state what was searched. No schema change.

## Amendment: terminal states and unresolved writes
**Trigger:** a worker stalled past its lease; its write was replayed, a lookup reported `FAILED`, the booking was failed, and the stalled send then executed.

**Decision:**
- A lookup's `FAILED` never fails a replayed write. No provider capability currently declares failure final for a request id.
- No terminal booking state over an unresolved write, except one settled by lookup evidence (never replayed, not in flight).
- Unsupported write types are never sent; their booking is parked.

**Consequences:** a genuinely failed replayed write ends in manual review. The pause between claim and network call remains; database locking cannot remove it. No schema change.
