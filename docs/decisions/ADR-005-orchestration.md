# ADR-005: Three-phase orchestration with persisted intent

**Status:** Accepted (Milestone 2)

**Context:** A provider call is not part of any database transaction. A process can crash at any point around it, and two processes can try to advance the same booking.

**Decision:**
- Every provider call follows **intent → claim → call → record**, in separate short transactions; no transaction is open during the call.
  1. *Intent* (with any state change such as `CHECKOUT_INITIATED`) commits first.
  2. *Claim* is a compare-and-set that moves the operation to in-flight with a **lease** and increments `attempt_count`.
  3. The *call* happens with no transaction open.
  4. *Record* locks the booking row, compare-and-sets the operation on `(attempt, valid lease)`, and writes the result, the booking transition and its event atomically.
- All decision logic lives in a pure `interpreter` (no I/O) and is tested exhaustively, including a property test that `FAILED` is only ever decided on definitive evidence.
- Any process may call `advance()`; correctness comes from row locks and compare-and-set, not from ownership. A partial unique index allows one unresolved write per booking.
- The application depends on ports (`UnitOfWork`, `BookingProvider`, `Clock`, `RetryPolicy`), never on SQLAlchemy or a concrete provider.
- Recovery is an explicit `ReconciliationService.run_once()`, which also drives `CREATED` / `TRIP_CREATED` bookings nobody advanced (hardening I4); there is no background loop, scheduler, CLI or API yet.

**Alternatives rejected:** one transaction around the call (holds locks and connections across the network, and still cannot make the call atomic); an outbox/message broker (out of scope, and the database already provides the queue); in-process locks (do not survive restarts or multiple processes).

**Consequences:** two small commits before each call; an unavoidable window between claim and call is treated as "maybe executed". See [failure-handling.md](../failure-handling.md).
