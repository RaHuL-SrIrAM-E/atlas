# ADR-007: Database-authoritative time

**Status:** Accepted (hardening increment I1)

**Context:** Leases, schedules and lifecycle timestamps were taken from a per-process clock. Review probe E4 showed that a host whose clock lagged another's could not record results (`InvalidTimestampError`), and that a fast host could declare a live attempt expired. `_record` also read its timestamp *before* waiting for the booking row lock, so a blocked writer could carry a timestamp older than a change committed meanwhile.

**Decision:**
- `UnitOfWork.now()` returns the database server's clock (`clock_timestamp()`, timezone-aware UTC). The dispatcher, orchestrator, reconciliation and lookups no longer take a `Clock`; the application layer must not read a process clock (a unit test scans for it). `release_from_manual_review` follows the same rule.
- A timestamp used for a lifecycle transition is read **after** the booking row lock is held.
- Strict domain validation is unchanged: `transition()` still rejects `now < updated_at`. There is no clamping; a genuinely backwards database clock (e.g. a failover) surfaces as an error instead of silently corrupting history.
- Repository methods keep explicit `now` parameters, so they stay testable. Tests use one shared fake *database* clock (`FakeClock`), modelling the single clock all processes share.

**Consequences:** one source of truth for leases and schedules; behaviour does not depend on application host clocks. The database clock is a single point of assumption: it must be monotonic enough (NTP step-backs on the primary would be rejected loudly). `release_from_manual_review` also uses database time (read after the booking lock); its legacy `clock` argument is ignored.
