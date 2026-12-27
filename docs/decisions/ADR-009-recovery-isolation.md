# ADR-009: Per-item isolation of recovery (`run_once`)

**Status:** Accepted (hardening increment I3)

**Context:** one exception in `ReconciliationService.run_once()` aborted the whole pass, and a booking that always failed stayed due and sat at the head of every bounded batch, starving the rest. Database trouble must not be blamed on bookings.

**Decision**
- Each item (orphaned attempt, due intent, due booking, unfinished workflow) runs isolated. `Exception` is classified; `BaseException` (`SimulatedCrash`, Ctrl-C, `SystemExit`) always propagates.
- Outcomes: `PROCESSED`, `SKIPPED` (nothing to do, or a lost race: `LostRaceError`, e.g. `ConcurrentModificationError`), `FAILED` (poisoned item) and `INFRASTRUCTURE_FAILURE`. `ReconciliationReport.items` lists every item; the old counters are kept.
- **Infrastructure failures** are `InfrastructureUnavailableError`, raised by the Unit of Work for connection/pool/server-side operational errors (SQLAlchemy `OperationalError`, `InterfaceError`, pool `TimeoutError`, invalidated connections; this includes deadlock and statement timeout). They are reported but write NOTHING: no counter, no backoff, no park. After `max_consecutive_infrastructure_failures` (default 3) in a row the pass stops (`report.aborted`); a database that is down while listing aborts with a reason instead of raising. Integrity, data and programming errors are not infrastructure: they are poison.
- **Poisoned items** are recorded on their booking in one transaction under the booking row lock: atomic `recovery_failures + 1`, a dedicated `recovery_retry_at` (exponential, capped, from `failure_policy`; default 30 s base, 1 h cap, 5 attempts), `last_recovery_error` (exception class name only, never a message) and a `RECOVERY_ITEM_FAILED` annotation. At the policy maximum the booking is parked (`manual_review_reason`, set only if empty) with a `MANUAL_REVIEW_PARKED` annotation (`source: recovery`). Any clean pass on the booking resets the streak; `release_from_manual_review` resets it too.
- **No head-of-line starvation:** `list_due`, `list_orphaned` and `list_dispatchable` skip bookings that are backing off or were parked by recovery. Backoff uses its own column, so `next_action_at` (also the polling lease) and `reconcile_attempts` are never overwritten.
- **Failure to record is surfaced:** if recording raises, the item is `FAILED` with `failure_recorded=False` and `recording_error`; `parked` is True only when the parking committed. Because count, backoff, park and annotations share one transaction, a failing annotation leaves no partial state.
- **Concurrent workers:** increments are single `SET x = x + 1` statements under the row lock, so none is lost; a worker that finds the booking already parked adds nothing, so parking and its annotation happen once.

**Consequences / limitations:** see docs/failure-handling.md (a persistent infrastructure-class error caused by one specific item is, by design, never counted against it; the circuit breaker bounds the damage per pass but cannot isolate it). Migration 0005 downgrade drops the counters (documented in docs/database-schema.md).
