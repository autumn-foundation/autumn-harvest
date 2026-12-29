## Local retry backoff kept across a pause (issue #3195, part)

- `LocalActivityFailed` has an optional `retry_delay_ms`: the resolved
  backoff before the next attempt. A `retry_after` hint wins over the
  retry policy. Postgres and SQLite both write it.
- Postgres: a cycle that a pause or a crash ends in a local backoff now
  waits the rest of the stored delay on resume. A `retry_after` hint then
  holds after a resume too. A history written before the field has none,
  so the resume uses the policy delay, as before.

The field is optional and skipped when empty. Old histories replay with
no change. No migration.
