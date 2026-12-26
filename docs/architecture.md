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
| Provider port | `src/atlas/infrastructure/providers/base.py` | Placeholder file only |
| App entry point (empty FastAPI app) | `src/atlas/main.py` | **Current** (no routes) |
| API, application services, core config | `api/`, `application/`, `core/` | Empty packages |
| PostgreSQL persistence: ORM, repositories, Alembic migration `0001`, idempotent creation, atomic transition primitive | `infrastructure/db/`, `alembic/` | **Current** (Milestone 1) |
| Mock provider | `infrastructure/providers/` | **Proposed** |
| Idempotency (booking creation) | `infrastructure/db/idempotency.py` | **Current**; idempotency of provider calls and HTTP **Proposed** |
| Reconciliation worker | application | **Proposed** |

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
Dependencies point inward: `infrastructure.db` imports the domain; the domain imports nothing from it. Details: [database-schema.md](database-schema.md), [idempotency.md](idempotency.md). Not yet built: orchestration, reconciliation, API, provider calls.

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
