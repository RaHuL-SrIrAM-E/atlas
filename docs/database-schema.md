# Database Schema (PostgreSQL 16, migrations `0001`, `0002`)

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


## Migration `0005`: recovery failure tracking
Source: `alembic/versions/0005_recovery_failures.py`. Design: [ADR-009](decisions/ADR-009-recovery-isolation.md). Adds to `booking_transactions`: `recovery_failures` (int NOT NULL default 0, CHECK `>= 0`), `recovery_retry_at` (timestamptz, backoff: not due before), `last_recovery_error` (text, CHECK length `<= 200`; an exception class name, never a message). `recovery_retry_at` is separate from `next_action_at` (which is also the polling lease) so recording a failure can never overwrite scheduling metadata. Existing rows get 0 / NULL / NULL: no backfill is needed.

**Downgrade limitation / data loss:** `alembic downgrade 0004` drops the three columns. Counters and backoff times are lost: a booking that was backing off is immediately due again and its streak toward automatic parking restarts. A booking already parked keeps its `manual_review_reason` (an older column) and its append-only annotations still say why. Verified on the disposable database (bookings kept, columns gone, `alembic check` clean after re-upgrade; the re-upgraded row has `recovery_failures = 0`).

## Migration `0004`: `transaction_annotations` (append-only audit of operational decisions)
Source: `alembic/versions/0004_transaction_annotations.py`. Design: [ADR-008](decisions/ADR-008-annotation-audit-trail.md).

| Column | Notes |
|---|---|
| `annotation_id` | PK |
| `transaction_id` | FK to `booking_transactions`, `RESTRICT` |
| `sequence` | per booking, gapless, `UNIQUE(transaction_id, sequence)`, CHECK `>= 1`; allocated under the booking row lock |
| `kind` | CHECK in the `AnnotationKind` values |
| `booking_status`, `booking_version` | status and version current when written (CHECK status valid, version `>= 0`); `booking_version` orders the annotation against lifecycle events |
| `operation_id` | optional; **composite FK** `(transaction_id, operation_id)` to `provider_operations`, so the operation must belong to the same booking |
| `detail` | JSONB, CHECK `jsonb_typeof = 'object'`; no sensitive keys, no floats (checked in the repository) |
| `occurred_at` | database time |

Append-only: `BEFORE UPDATE OR DELETE` row trigger and `BEFORE TRUNCATE` statement trigger (function `atlas_forbid_annotation_mutation`). A booking with annotations cannot be deleted (`RESTRICT`).

**Downgrade limitation / data loss:** `alembic downgrade 0003` executes `DROP TABLE transaction_annotations`, which **permanently destroys every annotation** (who parked or released which booking and why); append-only triggers do not protect against DROP. Bookings, events and operations are untouched, and a parked booking stays parked, but the record of the decision is gone. Verified on the disposable test database (1 annotation before, table absent after, booking kept). A reversible test migration does not make a production downgrade safe: export the table before ever downgrading a database with live bookings.

## Migration `0003`: request expiry and finality
Source: `alembic/versions/0003_request_expiry.py`.

| Column (`provider_operations`) | Purpose |
|---|---|
| `request_expires_at` | the cooperative-deadline instant sent with the attempt (`dispatched_at + client_deadline`); overwritten at each claim, cleared when the operation returns to INTENT |
| `finality_at` | `request_expires_at + request_expiry_tolerance`, set **only** when the provider declares `enforces_request_expiry` and the operation is a write; NULL otherwise. The durable basis for "this attempt can no longer execute" |

CHECKs: `ck_provider_operations_request_expiry` (`request_expires_at` requires `dispatched_at`, and is not earlier than it); `ck_provider_operations_finality` (`finality_at` requires `request_expires_at`, and is not earlier than it).

**Downgrade limitation / data loss:** `alembic downgrade 0002` drops both columns and discards every attempt's recorded finality. Afterwards Atlas could no longer prove that an uncertain write cannot execute, so operations that were uncertain while 0003 was applied may need manual review. A reversible migration in the test suite does not make a production downgrade safe: do not downgrade a database holding live bookings without first resolving or parking all uncertain operations.

## Migration `0002`: orchestration support
Source: `alembic/versions/0002_orchestration.py`. Reversible (`alembic downgrade 0001`).

### `provider_operations`: new columns
| Column | Purpose |
|---|---|
| `reported_state` | provider-reported booking state of a successful lookup (`PENDING`/`CONFIRMED`/`FAILED`); CHECK: only on a `SUCCEEDED` `QUERY_STATUS` |
| `dispatched_at` | set when claimed for sending; `NULL` = intent not yet sent |
| `lease_expires_at` | end of the in-flight lease; CHECK: requires `dispatched_at` |
| `side_effect_certainty` | `NOT_EXECUTED` / `MAYBE_EXECUTED` / `EXECUTED` (CHECK) |
| `next_attempt_at` | backoff for a retry of a provably-not-executed operation |
| `manual_review_reason` | parks the operation (claims require `NULL`) |
| `retry_round_start` | attempts before the current retry budget; CHECK `0 <= retry_round_start <= attempt_count` |
| `subject_operation_id` | for a lookup: the write it is about; **composite FK** `(transaction_id, subject_operation_id)` keeps it within the same booking |
| `response_summary` | sanitised JSON: outcome, orphan flag, re-arm / release / late-response history. **Merged, never replaced** |

Other CHECKs: `dispatched_at >= created_at`.

State encoding (no extra status column): *intent* = `PENDING` and `dispatched_at IS NULL`; *in flight* = `PENDING` and `dispatched_at IS NOT NULL`.

Indexes (partial): `uq_provider_operations_one_unresolved_write` (**UNIQUE per booking where `status = 'PENDING'` and type is not `QUERY_STATUS`**: the database-level guard against two unresolved writes), `ix_provider_operations_dispatchable`, `ix_provider_operations_in_flight`.

### `booking_transactions`: new columns
`next_action_at` (next poll/reconciliation step; doubles as a lease via compare-and-set), `reconcile_attempts` (consecutive inconclusive lookups, CHECK `>= 0`), `manual_review_reason`. These are scheduling metadata: changing them does **not** bump `version` and emits no event. Partial index `ix_booking_transactions_due (status, next_action_at) WHERE manual_review_reason IS NULL`.

### Other
- Event `BOOKING_CREATED`/`STATE_TRANSITION` shape CHECK and the append-only trigger are unchanged. `transaction_events.provider_operation_id` keeps its composite FK, so an event can only cite an operation of its own booking.
- `has_dispatched` (any operation with `attempt_count > 0`) feeds the domain's "no local fail/cancel once dispatched" rule.
- The M1 constraint that all FKs are `RESTRICT` still holds; no history is ever cascaded away.
