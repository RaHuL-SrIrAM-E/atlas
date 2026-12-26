# ADR-003: PostgreSQL persistence via SQLAlchemy 2.x

**Status:** Accepted (direction); **not implemented in Milestone 0**

**Decision:** Persist bookings, append-only events and provider operations in PostgreSQL using SQLAlchemy 2.x. Persistence code lives in `infrastructure/` and maps to, but is separate from, domain models.

**Planned properties:** one transaction per state change (booking row + event row); optimistic concurrency on `booking.version`; unique constraint on idempotency keys; event table without UPDATE/DELETE paths.

**Open:** driver choice (psycopg 3 assumed), migration tool (Alembic assumed), sync vs async engine. To be decided in the persistence milestone.
