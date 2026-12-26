# Idempotency Design

## Scope
A key is unique within a **scope**: `booking.create:{provider}`. The same key may be used with different providers. There are no tenants yet; adding one means extending the scope string (no schema change). Keys are 1..255 characters, no NUL.

## Canonical payload
The fingerprint covers the booking request payload only (not the key, not the provider, which is in the scope).

- Allowed: object (string keys), array, string, integer, boolean, null.
- **Rejected:** floats and NaN/Infinity (use strings or integer minor units), tuples, sets, Decimal, datetime, bytes, any other type, NUL characters, invalid Unicode, integers outside ±(2^53−1), nesting deeper than 32.
- `bool` is checked before `int`: `true` never equals `1` and `false` never equals `0`; `{"a": true}` and `{"a": 1}` are different requests.
- Serialisation: UTF-8, keys sorted, no whitespace, non-ASCII unescaped, array order significant. Strings are not Unicode-normalised.
- Fingerprint: SHA-256 hex of the canonical bytes, stored in `idempotency_records.request_fingerprint`.

## Behaviour
| Case | Result |
|---|---|
| New key | booking + `BOOKING_CREATED` event + idempotency record, one DB transaction; `created=True` |
| Same key, same canonical payload | existing booking returned (its **current** state, which may have advanced); `created=False` |
| Same key, different payload | `IdempotencyConflictError`; nothing written |
| Different key | independent request |
| Concurrent identical requests | exactly one booking |
| Application restart | records are in PostgreSQL; behaviour unchanged |
| Any failure before commit | key, booking and event all roll back; the key is not consumed, so a retry can succeed |

## Mechanism
In one transaction at READ COMMITTED:
1. `INSERT INTO idempotency_records … ON CONFLICT (scope, key) DO NOTHING RETURNING` claims the key.
   - A concurrent claimant **blocks** on the unique index until the first transaction commits (the insert then returns no row) or rolls back (the insert then succeeds). This is PostgreSQL's guarantee, not application locking.
2. If claimed: insert the booking, then the `BOOKING_CREATED` event (sequence 0). The record's foreign key is `DEFERRABLE INITIALLY DEFERRED`, so the claim can precede the booking row; it is verified at commit.
3. If not claimed: read the committed record (new statement, new snapshot), compare fingerprints, return the booking or raise the conflict. Nothing has been written.

Idempotency records are never deleted by lifecycle code, and their FK is `RESTRICT`, so cleanup of bookings cannot silently release a key.

## Transaction isolation and concurrency decisions
- **READ COMMITTED** (set explicitly on the engine). Correctness comes from constraints, not from serialisable snapshots, so there are no serialization-failure retries to implement.
- **Idempotent create:** unique index on `(scope, key)`.
- **State updates:** compare-and-set `UPDATE … WHERE transaction_id = ? AND version = ?`. A concurrent writer blocks on the row lock, then re-evaluates the WHERE against the committed row, matches nothing and gets `ConcurrentModificationError`. The caller must reload and re-decide; the persistence layer never retries.
- **Event ordering:** `UNIQUE (transaction_id, sequence)` is a second guard against lost updates.
- **Attempt counters:** `SET attempt_count = attempt_count + 1` in SQL, so concurrent increments are not lost.
- **Boundaries:** repositories never commit. `session_scope` (or `IdempotentBookingCreator`, which owns its own scope) commits on success and rolls back on any exception. `persist_transition` writes the booking update and its event in the caller's transaction.
