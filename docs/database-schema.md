# Database Schema (PostgreSQL 16, migration `0001`)

Source of truth: `alembic/versions/0001_initial_schema.py`. `infrastructure/db/orm.py` mirrors it; `test_migrations.py` fails if they drift (columns, indexes, unique and foreign keys).

Enum-like columns are `text` with CHECK constraints (values frozen in the migration), so adding a state is a normal migration.

## `booking_transactions`
| Column | Type | Notes |
|---|---|---|
| transaction_id | uuid PK | domain `BookingTransaction.id` |
| status | varchar(32) | CHECK in the nine booking states |
| version | int | CHECK >= 0; number of accepted transitions; optimistic-lock token |
| provider | text | non-empty |
| provider_reference | text null | persistence-only |
| request_payload | jsonb | must be a JSON object; stored as received (see limitations) |
| created_at, updated_at | timestamptz | CHECK updated_at >= created_at |

Indexes: `(status)`, `(provider, provider_reference)`.

## `idempotency_records`
PK `(scope, idempotency_key)`; `request_fingerprint` char-64 hex (CHECK); `transaction_id` UNIQUE FK → bookings, **DEFERRABLE INITIALLY DEFERRED**, `ON DELETE RESTRICT`; `created_at`. Key length 1..255. See [idempotency.md](idempotency.md).

## `provider_operations`
| Column | Notes |
|---|---|
| operation_id uuid PK | |
| transaction_id | FK → bookings, RESTRICT |
| operation_type, status | CHECK against domain enum values |
| provider_request_id | domain `ProviderOperation.idempotency_key`; **UNIQUE (transaction_id, provider_request_id)** |
| attempt_count | int NOT NULL default 0, CHECK >= 0 |
| last_error | text null |
| provider_reference, not_found_is_authoritative | CHECK: authoritative flag only with `NOT_FOUND` |
| created_at, updated_at, completed_at | CHECK updated_at >= created_at; completed_at NULL or >= created_at |

Also `UNIQUE (transaction_id, operation_id)`, the target of the composite foreign key below.

## `transaction_events` (append-only)
| Column | Notes |
|---|---|
| event_id uuid PK | |
| transaction_id | FK → bookings, RESTRICT |
| event_type | `BOOKING_CREATED` or `STATE_TRANSITION` |
| sequence | int; **UNIQUE (transaction_id, sequence)** (also the index for ordered history) |
| previous_state, new_state | CHECK against states |
| provider_operation_id | nullable |
| metadata | jsonb object, default `{}`; holds `reason` and structured context |
| occurred_at | timestamptz |

- **Composite FK** `(transaction_id, provider_operation_id) → provider_operations(transaction_id, operation_id)`: an event can only reference an operation of its own transaction. With `MATCH SIMPLE` it is not enforced while `provider_operation_id` is NULL.
- **Shape CHECK:** `BOOKING_CREATED` ⇔ sequence 0, no previous state, new state `CREATED`; `STATE_TRANSITION` ⇔ sequence ≥ 1 with a previous state.

## Append-only trigger and its administrative implications
Triggers `trg_transaction_events_append_only` (row-level UPDATE/DELETE) and `trg_transaction_events_no_truncate` (TRUNCATE) call `atlas_forbid_event_mutation()`, which raises SQLSTATE `23001`.

Implications:
- **Migrations** that must rewrite events (backfills, redaction) must explicitly `ALTER TABLE transaction_events DISABLE TRIGGER USER`, do the change, then `ENABLE TRIGGER USER`, in the same migration, and be reviewed as a history-altering change. Table owner (or superuser) only. Adding columns/indexes needs nothing special.
- **Deleting a booking** is impossible while it has events or an idempotency record (`RESTRICT`, and the trigger blocks cascades anyway). There is no purge path in Milestone 1; a retention design needs its own approval.
- **Test cleanup** disables user triggers for a `TRUNCATE` (tests only; `tests/integration/conftest.py`).
- `alembic downgrade` drops the table and therefore the history: disposable databases only.
- A superuser or table owner can still disable the trigger: it is a guard rail against application bugs, not against a privileged operator. Production should run the app as a non-owner role with INSERT/SELECT (and UPDATE where needed) on events.

## Sensitive data
Event metadata is validated: JSON only (no floats) and keys that look like secrets or payment data (`password`, `token`, `authorization`, `card_number`, `cvv`, `pan`, `iban`, ...) are rejected. This is best-effort key matching, not a data-loss-prevention system. `request_payload` is stored verbatim: **callers must not put card data or credentials in it.**
