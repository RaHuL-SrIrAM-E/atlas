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
