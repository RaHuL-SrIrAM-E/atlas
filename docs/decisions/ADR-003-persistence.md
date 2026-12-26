# ADR-003: PostgreSQL persistence via SQLAlchemy 2.x

**Status:** Accepted; implemented in Milestone 1

**Decision:**
- PostgreSQL 16 with SQLAlchemy 2.x (sync) and psycopg 3; Alembic for migrations (`alembic/`), URL from `ATLAS_DATABASE_URL`.
- ORM classes live in `infrastructure/db/orm.py` and are separate from domain models. Repositories map rows to the frozen domain objects and return infrastructure wrappers (`StoredBooking`, `StoredEvent`, `StoredOperation`) for persistence-only fields (provider, provider_reference, request_payload, attempt_count, last_error, event metadata). The domain was not modified.
- One DB transaction per business change; repositories never commit; `session_scope` owns the boundary.
- READ COMMITTED + constraints + optimistic `version` (details: [idempotency.md](../idempotency.md)).
- Events are append-only, enforced by repository API **and** a database trigger ([database-schema.md](../database-schema.md)).
- Idempotency records live in their own table with `RESTRICT` foreign keys.
- Sync engine chosen because there is no async code yet; revisit with the API milestone.

**Consequences:** history can never be deleted by application code; a retention/purge procedure needs a future decision. The migration file, not the ORM, is authoritative; a test enforces agreement.
