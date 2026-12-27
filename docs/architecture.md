# Architecture

Legend: **Current** = exists in the repository now. **Proposed** = design intent, not implemented.

## Style
Modular monolith, four layers with inward-pointing dependencies:

```
api  ->  application  ->  domain  <-  infrastructure
```

## Components
| Component | Path | Status |
|-----------|------|--------|
| Domain (models, states, events, transitions) | `src/atlas/domain` | **Current** |
| Provider port (`BookingProvider`, `ProviderCapabilities`) | `application/provider.py` | **Current** (defined by the application, implemented by adapters) |
| App entry point (empty FastAPI app) | `src/atlas/main.py` | **Current** (no routes) |
| Application layer: orchestrator, dispatcher, interpreter, reconciliation, ports | `application/` | **Current** (Milestone 2) |
| Mock provider (`ScriptedMockProvider`) | `infrastructure/providers/mock.py` | **Current** |
| HTTP API | `api/` | Empty package (no endpoints) |
| Config, clock | `core/` | **Current** |
| PostgreSQL persistence: ORM, repositories, Alembic migration `0001`, idempotent creation, atomic transition primitive | `infrastructure/db/`, `alembic/` | **Current** (Milestone 1) |
| Idempotency (booking creation) | `infrastructure/db/idempotency.py` | **Current**; idempotency of provider calls and HTTP **Proposed** |
| Reconciliation (`run_once()`, explicit trigger only) | `application/reconciliation.py` | **Current**; background loop / scheduler **Proposed** |
| Real provider adapters (Jinko etc.) | `infrastructure/providers/` | **Proposed** |

## Domain boundaries
- Domain imports only the standard library and Pydantic. A unit test (`test_isolation.py`) rejects imports of FastAPI, SQLAlchemy, `atlas.api` and `atlas.infrastructure`.
- Domain logic is pure: it takes the current time as a parameter and performs no I/O.
- Infrastructure implements ports defined by inner layers; it never defines business rules.

## Persistence layer (Milestone 1)
```
infrastructure/db/  engine.py (engine, session_scope)  orm.py  records.py
                    repositories/{bookings,events,operations}.py
                    idempotency.py (IdempotentBookingCreator)  lifecycle.py (persist_transition)
                    canonical.py   errors.py
```
Dependencies point inward: `infrastructure.db` imports the domain; the domain imports nothing from it. Details: [database-schema.md](database-schema.md), [idempotency.md](idempotency.md). Orchestration and reconciliation were added in Milestone 2 (below). Not yet built: HTTP API, real providers, background workers, cancellation.

## Application layer (Milestone 2)
```
application/
  ports.py          Clock, RetryPolicy, UnitOfWork (+ store protocols), checkpoint test seam
  provider.py       BookingProvider, ProviderCapabilities, ProviderRequest/Response, SideEffectCertainty
  records.py        StoredBooking / StoredOperation / StoredEvent / CreateOutcome
  interpreter.py    PURE decision logic (response + context -> record + effects)
  dispatcher.py     OperationDispatcher: claim -> call -> record. The only code that calls a provider.
  orchestrator.py   BookingOrchestrator: create_booking, advance, get_status
  lookups.py        opening status-lookup intents (polling and reconciliation)
  reconciliation.py ReconciliationService.run_once()
  manual_review.py  release_from_manual_review(): hook for future explicit recovery
  retry.py          ExponentialBackoff (a RetryPolicy)
  audit.py          helpers that record manual-review park / release as annotations
  errors.py         InfrastructureUnavailableError, LostRaceError (infrastructure-free failure classes)
  history.py        merge_history(): deterministic causal merge of events and annotations
```
The application depends on **ports**, never on SQLAlchemy or a concrete provider. `infrastructure/db/unit_of_work.py` implements `UnitOfWork`; `infrastructure/providers/mock.py` implements `BookingProvider`. `application/records.py` moved here from `infrastructure/db/` so the ports can name their data types.

### Provider capabilities (never assumed)
`ProviderCapabilities` declares: `idempotent_writes` (per operation type), `lookup_by_client_reference`, `not_found_is_authoritative`, `consistent_lookups`, `operation_scoped_status` (per operation type), `max_request_duration` (advisory), and `enforces_request_expiry` + `request_expiry_tolerance` (the only capability that can prove an uncertain write can no longer execute). The interpreter believes an authoritative `NOT_FOUND` only if the response claims it **and** the capability is declared, and it licenses a resend or a `FAILED` verdict only together with **finality**, which also requires `consistent_lookups` ([failure-handling.md](failure-handling.md)). Replay is considered only for declared operation types. All persisted time is the database clock (`UnitOfWork.now()`), read after the booking row lock for lifecycle transitions ([ADR-007](decisions/ADR-007-database-authoritative-time.md)).

### Sequence: checkout (transaction boundaries)
```
Orchestrator                Database                       Provider
    | T1 lock booking; TRIP_CREATED->CHECKOUT_INITIATED + event + INSERT op (intent)
    |------------------------>| COMMIT
    | T2 claim op (CAS: still intent) -> in flight, lease
    |------------------------>| COMMIT
    |                         |      (no transaction open)
    |----------------------------------- initiate_checkout --->|
    |<---------------------------------- response / timeout ---|
    | T3 lock booking; CAS op (attempt + lease valid); decide();
    |    op result + booking transition + event
    |------------------------>| COMMIT   (or: late result -> discarded with a note)
```

### Sequence: crash after the provider executed
```
T1 intent ok | T2 claim ok | provider EXECUTES | ***crash*** (result never recorded)
restart ...
run_once: lease expired -> op UNKNOWN/MAYBE_EXECUTED, booking -> OUTCOME_UNKNOWN (one txn)
run_once: booking -> RECONCILIATION_REQUIRED; intent QUERY_STATUS; call get_status (read-only)
          lookup finds the trip -> subject op SUCCEEDED (evidence), booking -> TRIP_CREATED
advance : continues with checkout. CREATE_TRIP was executed once and never re-sent.
```

### Sequence: delayed confirmation
```
advance: checkout accepted -> AWAITING_CONFIRMATION
         poll: QUERY_STATUS SUCCEEDED, reported PENDING   -> stay, next poll in poll_interval
         poll: QUERY_STATUS SUCCEEDED, reported CONFIRMED -> CONFIRMED (the lookup is the evidence)
```

## State machine
See [booking-lifecycle.md](booking-lifecycle.md) and [ADR-002](decisions/ADR-002-state-machine.md).

## Technology choices
| Choice | Reason | Status |
|--------|--------|--------|
| Python 3.12+ | typing, `StrEnum` | **Current** |
| Pydantic 2 | validation of domain models | **Current** |
| pytest | testing | **Current** |
| FastAPI | HTTP layer | Declared dependency; no routes yet |
| PostgreSQL 16 + SQLAlchemy 2.x + psycopg 3 + Alembic | durable records, transactions, migrations | **Current** ([ADR-003](decisions/ADR-003-persistence.md), [ADR-004](decisions/ADR-004-idempotency-and-concurrency.md)) |

## Redis (future, not implemented)
Redis could serve as (a) a cache of provider read-only lookups, (b) a distributed lock or lease for reconciliation workers, or (c) a short-lived idempotency fast path.

Benefits: lower latency, offloads PostgreSQL, cheap TTL support.

Trade-offs:
- It adds a second system to operate and a second source of truth that can disagree with PostgreSQL.
- Caches can serve stale provider state, which is dangerous for confirmation decisions. Confirmation must never rely on cached data.
- Locks in Redis are advisory; correctness must still be guaranteed by PostgreSQL constraints (unique idempotency keys, optimistic versioning).
- Loss of Redis must degrade performance only, not correctness.

Decision: not introduced. PostgreSQL alone is sufficient for the initial scale; revisit when measurements justify it.
