# ADR-002: Explicit state machine with evidence-gated transitions

**Status:** Accepted

**Context:** Provider calls can have unknown outcomes. Implicit status flags make it easy to mistake unknown for failure.

**Decision:**
- A static transition graph (`states.py`) plus evidence checks (`transitions.py`).
- `transition()` is a pure function returning a new immutable booking and an event, or raising `InvalidTransitionError`, `MissingEvidenceError` or `InvalidTimestampError`.
- `OUTCOME_UNKNOWN` leads only to `RECONCILIATION_REQUIRED`.
- `CONFIRMED` and (after provider involvement) `CANCELLED` require a succeeded `ProviderOperation` with a provider reference. `FAILED` after provider involvement requires a definitive failure: an explicit `REJECTED` operation or an authoritative `NOT_FOUND` status lookup. Timeouts, transient failures, failed lookups and plain `NOT_FOUND` are not definitive.
- `CREATED` is assumed to have no provider side effects; only there are `CANCELLED` and `FAILED` evidence-free.
- Creation is an explicit `BOOKING_CREATED` event (version 0, sequence 0); event sequence always equals the booking version after the event.

Details: [booking-lifecycle.md](../booking-lifecycle.md).

**Consequences:** Illegal flows are unrepresentable at the domain boundary. Persistence must store the event and the new state atomically, with optimistic locking on `version` (planned).
