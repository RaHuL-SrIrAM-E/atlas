# ADR-008: A separate append-only annotation stream

**Status:** Accepted (hardening increment I2)

**Context:** Operational decisions (parking a booking for manual review, releasing it, contradictions, operator resolutions) are not lifecycle transitions: they change no booking status and no `version`. `transaction_events` cannot hold them: its CHECK allows only `BOOKING_CREATED` (sequence 0) and `STATE_TRANSITION` (sequence = version), and many guarantees and tests rely on `sequence == version`. Before this change the manual-review flag was set and cleared with no history.

**Decision:** a second append-only table, `transaction_annotations` (migration 0004), beside the unchanged event stream.
- Columns: `annotation_id`, `transaction_id`, per-booking gapless `sequence` (UNIQUE with the booking), `kind` (CHECK, see `AnnotationKind`), `booking_status` and `booking_version` as they were when written, optional `operation_id` (composite FK: the operation must belong to the same booking), `detail` (JSONB object, no sensitive keys, no floats), DB-time `occurred_at`. All foreign keys are `RESTRICT`.
- Append-only: a trigger rejects UPDATE and DELETE, and another rejects TRUNCATE (its own function, so its message names this table).
- `AnnotationRepository.append` takes the booking row lock **itself**, then allocates `max(sequence) + 1`, and reads the booking's status and version from the locked row (never from the caller). Callers that already hold the lock (every current one) pay nothing extra; a caller that forgot it cannot collide.
- Strict time: `now` must be database time read after the lock; an annotation older than the booking's last change or the previous annotation is rejected (`InvalidAnnotationError`), never clamped.
- Atomic with the decision it records: the annotation is written in the same transaction as the park or release, so a rollback or crash removes both.

**Deterministic merge with lifecycle events** (`application/history.py`): causal, not temporal. An event's `sequence` is the version it produced; an annotation stores the version current when it was written. Sort key: `(booking_version, event-before-annotation, sequence, id)`. An annotation therefore sits right after the event that created its version and before the next event; same-version annotations keep their own sequence order; the id is only a last stable tie-break. Timestamps are display data: ties, reversals and clock skew cannot change the order, and the result does not depend on input order.

**Causal presentation order is not wall-clock chronology.** `BookingView.history` answers "what had happened to the booking's lifecycle when this decision was made", not "what happened first by the clock". Two annotations or an annotation and an event can appear in an order that differs from their `occurred_at` values (for example when a transaction read database time before another one that committed first, or after clock adjustments on the database host). That is intended: `occurred_at` is shown beside every entry for chronology; the list order is the deterministic causal one. Do not sort the merged history by timestamp to "fix" it, and do not read an entry's position as a time comparison.

**Not backfilled:** bookings parked before migration 0004 have no `MANUAL_REVIEW_PARKED` annotation; there is no safe source for who or when, so none is invented. Their current `manual_review_reason` remains the only record.

**Wired in I2:** every booking-level park (`dispatcher._apply`, and the two paths in `lookups.py`) writes `MANUAL_REVIEW_PARKED` (reason, source, operation); `release_from_manual_review` writes `MANUAL_REVIEW_RELEASED` (previous reason, released operations) only if something was parked. The other kinds exist in the schema and are used by later increments.

**Alternatives rejected:** extending `transaction_events` (breaks `sequence == version` and the shape CHECK); a free-form log column on the booking (not append-only, loses history); timestamp-ordered merge (ties and skew make it non-deterministic).

**Consequences:** two streams to read; `BookingView.history` merges them. **Downgrade destroys the audit trail** (see docs/database-schema.md).
