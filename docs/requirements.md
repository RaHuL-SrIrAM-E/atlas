# Requirements

Legend: **[M0]** implemented in Milestone 0; **[Planned]** not yet implemented.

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
| F7 | Durable booking and event persistence (PostgreSQL) | [Planned] |
| F8 | Idempotent request handling | [Planned] |
| F9 | Provider port and mock provider | [Planned] |
| F10 | Reconciliation of incomplete transactions | [Planned] |
| F11 | HTTP API | [Planned] |

## Non-functional
| ID | Requirement | Status |
|----|-------------|--------|
| N1 | Domain independent of FastAPI, SQLAlchemy and providers (enforced by test) | [M0] |
| N2 | Timezone-aware (UTC) timestamps; deterministic, clock-injected logic | [M0] |
| N3 | Type hints and Pydantic validation | [M0] |
| N4 | No blind retries of non-idempotent operations | [Planned] |
| N5 | Append-only event history | Model [M0]; storage [Planned] |
| N6 | Recovery after application restart | [Planned] |
