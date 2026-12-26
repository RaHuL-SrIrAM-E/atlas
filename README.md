# Atlas — Reliable Booking Orchestration Engine

Atlas orchestrates multi-step bookings against external providers whose calls can time out or return ambiguous results. It never guesses: an uncertain outcome is recorded as uncertain and reconciled.

**Status: Milestone 2.** Done: domain foundation, PostgreSQL persistence with idempotent creation, and the booking orchestration engine (provider port, mock provider, three-phase dispatch, uncertain-outcome handling, reconciliation via `run_once()`). Not yet: HTTP API, real providers, background workers, cancellation.

## Local development

Requirements: Python 3.12+, Docker (for the test database).

```bash
python3.12 -m venv .venv
.venv/bin/pip install -e '.[dev]'
```
> macOS: if `import atlas` fails after install, the `.pth` file got the "hidden" flag: `chflags nohidden .venv/lib/python3.12/site-packages/__editable__.atlas-*.pth`.

### Disposable PostgreSQL (Docker)
```bash
# start
docker run -d --name atlas-test-db -e POSTGRES_USER=atlas -e POSTGRES_PASSWORD=atlas \
  -e POSTGRES_DB=atlas_test -p 55432:5432 postgres:16

# connection configuration (database name must contain "test": tests truncate tables)
export ATLAS_DATABASE_URL=postgresql+psycopg://atlas:atlas@localhost:55432/atlas_test
export ATLAS_TEST_DATABASE_URL=$ATLAS_DATABASE_URL

# apply migrations (the test run also migrates by itself: downgrade base, upgrade head)
.venv/bin/alembic upgrade head

# run all tests: domain + unit + PostgreSQL integration
.venv/bin/pytest
.venv/bin/pytest -m integration        # integration tests only

# clean up
docker rm -f atlas-test-db
```
Without `ATLAS_TEST_DATABASE_URL`, integration tests are **skipped**, and pytest prints a red "INTEGRATION TESTS NOT RUN" banner: such a run is not complete verification.

## Docs
- [Problem statement](docs/problem-statement.md), [Requirements](docs/requirements.md)
- [Architecture](docs/architecture.md), [Booking lifecycle](docs/booking-lifecycle.md)
- [Database schema](docs/database-schema.md), [Idempotency & concurrency](docs/idempotency.md), [Failure handling](docs/failure-handling.md)
- ADRs: [001 modular monolith](docs/decisions/ADR-001-modular-monolith.md), [002 state machine](docs/decisions/ADR-002-state-machine.md), [003 persistence](docs/decisions/ADR-003-persistence.md), [004 idempotency & concurrency](docs/decisions/ADR-004-idempotency-and-concurrency.md), [005 orchestration](docs/decisions/ADR-005-orchestration.md), [006 external side effects](docs/decisions/ADR-006-external-side-effects-and-uncertainty.md)
