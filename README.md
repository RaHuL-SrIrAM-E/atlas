# Atlas — Reliable Booking Orchestration Engine

Atlas orchestrates multi-step bookings against external providers whose calls can time out or return ambiguous results. It never guesses: an uncertain outcome is recorded as uncertain and reconciled.

**Status: Milestone 0.** Only the domain foundation (states, transition validation, events) exists. There is no API, persistence, provider integration or orchestration yet.

## Develop

```
python3.12 -m venv .venv
.venv/bin/pip install -e '.[dev]'
.venv/bin/pytest
```

## Docs
- [Problem statement](docs/problem-statement.md)
- [Requirements](docs/requirements.md)
- [Architecture](docs/architecture.md)
- [Booking lifecycle](docs/booking-lifecycle.md)
- [ADR-001 Modular monolith](docs/decisions/ADR-001-modular-monolith.md)
- [ADR-002 State machine](docs/decisions/ADR-002-state-machine.md)
- [ADR-003 Persistence](docs/decisions/ADR-003-persistence.md)
