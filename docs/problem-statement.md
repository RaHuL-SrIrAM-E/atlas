# Problem Statement

Booking through an external provider is a multi-step, non-atomic process: create a trip, initiate checkout, await confirmation. Each call can fail in three ways: definitively succeed, definitively fail, or **leave the outcome unknown** (timeout, connection reset, malformed response, process crash mid-call).

Naive clients treat unknown as failure and retry, which risks double bookings and double charges. Others treat it as success, which risks phantom bookings. Both are unacceptable.

Atlas must:
- Record every booking attempt durably, with an append-only history.
- Make requests idempotent.
- Treat unknown outcomes as a first-class state, never as failure.
- Confirm a booking only on provider evidence.
- Reconcile incomplete transactions, including after an application restart.
- Treat cancellation as a separate operation that must itself be verified.

Out of scope: UI, autonomous AI agents, deployment infrastructure.
