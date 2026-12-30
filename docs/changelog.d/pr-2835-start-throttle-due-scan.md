## Start throttle: a tick no longer scans the deferred backlog (issue #2835)

The scanner of the start throttle read every deferred start on each tick, even
when no bucket had a token. At 100,000 deferred starts, a tick that fired
nothing took 7,049 buffers. It now takes 10.

- **Postgres.** The due read starts at the ready buckets and takes the oldest
  rows of each one from an index. The per-key cap, the batch size, the fair
  order and the row locks do not change.
- **Migration `20261230000715_harvest_start_throttle_expires_at_index`.** One
  partial index on `(expires_at)`, for the starts past their
  `schedule_to_start` deadline. Guarded, so an operator can build it
  `CONCURRENTLY` first.
- **SQLite.** The same fix for the due read, and a partial index for the
  expiry delete. A file gets the index at its next open.
- **One change of behaviour.** A deferred start whose bucket row does not
  exist no longer takes a place in each batch. It could never fire. It still
  times out at its deadline, and it fires once a later start of its key
  creates the bucket.

No new `WorkflowEvent` variant and no replay impact.

Tests: `throttle_due_scan_perf` (both reads pick the same rows, a waiting tick
stays under 100 buffers, and a row with no bucket), and the SQLite twins in
`runtime::admission::throttle::tests`. Evidence:
[`docs/performance-start-throttle-due-scan.md`](../performance-start-throttle-due-scan.md).
