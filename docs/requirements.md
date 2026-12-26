# Requirements

Legend: **[M0]**/**[M1]** implemented in Milestone 0/1; **[Planned]** not yet implemented.

## Functional
| ID | Requirement | Status |
|----|-------------|--------|
| F1 | Explicit booking states and validated transitions | [M0] |
| F2 | Reject invalid transitions | [M0] |
| F3 | `CONFIRMED` only with provider confirmation evidence | [M0] |
| F4 | Cancellation requires verified provider evidence (except before any provider call) | [M0] |
| F5 | Every accepted transition emits an event | [M0] |
| F6 | `OUTCOME_UNKNOWN` is distinct from `FAILED` and exits only to `RECONCILIATION_REQUIRED` | [M0] |
| F6a | `FAILED` (after provider involvement) requires definitive provider failure; timeouts, transient errors, failed lookups and non-authoritative NOT_FOUND are not definitive | [M0] |
| F6b | Explicit `BOOKING_CREATED` event (version 0, sequence 0) | [M0] |
| F7 | Durable booking, event and provider-operation persistence (PostgreSQL) | [M1] |
| F8 | Idempotent booking creation (durable, concurrency-safe) | [M1]; other idempotent paths [Planned] |
| F9 | Provider port and mock provider | [M2] |
| F10 | Reconciliation of incomplete transactions (`run_once()`) | [M2]; scheduling [Planned] |
| F10a | Booking orchestration: create, trip, checkout, confirmation, rejection, transient, timeout / uncertain outcome | [M2] |
| F10b | Intent persisted before every external side effect; lease + compare-and-set dispatch | [M2] |
| F11 | HTTP API | [Planned] |

## Non-functional
| ID | Requirement | Status |
|----|-------------|--------|
| N1 | Domain independent of FastAPI, SQLAlchemy and providers (enforced by test) | [M0] |
| N2 | Timezone-aware (UTC) timestamps; deterministic, clock-injected logic | [M0] |
| N3 | Type hints and Pydantic validation | [M0] |
| N4 | No blind retries of non-idempotent operations | [M2] |
| N5 | Append-only event history | [M1] (repository API + DB trigger) |
| N6 | Recovery after application restart | [M2] (explicit `run_once()`) |
