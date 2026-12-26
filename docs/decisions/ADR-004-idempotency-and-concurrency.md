# ADR-004: Idempotent creation and optimistic concurrency

**Status:** Accepted

**Context:** Concurrent duplicate requests must never create two bookings, and concurrent lifecycle updates must never both win.

**Decision:** Claim the idempotency key with `INSERT … ON CONFLICT DO NOTHING` as the first statement of the creating transaction, relying on the unique index to serialise claimants; fingerprint canonical JSON (floats rejected) to detect payload conflicts; update bookings with compare-and-set on `version`; no application-level retries.

**Alternatives rejected:** application-level check-then-insert (racy); advisory locks (second mechanism, no benefit here); SERIALIZABLE isolation (retry machinery and no extra safety given the constraints); Redis locks (out of scope, see architecture.md).

**Consequences:** callers receive `ConcurrentModificationError` and must reload and re-decide. Full detail in [idempotency.md](../idempotency.md).
