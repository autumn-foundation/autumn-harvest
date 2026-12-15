## Phase 5 — erasure destroys the write ledger digest key (issue #3075)

Part of epic #2972, phase 5 (write ledger export). Each ledger digest is an
HMAC under a random key of its execution. A live key lets its holder test a
guess against a digest. So erasure now destroys that key and leaves each
ledger row as it is, on both backends.

- Postgres erasure calls `write_ledger::pg::destroy_key` in
  `scrub_execution_node` and in `erase_summary_only_node`. So the top-level
  run, a summary-only run, each same-shard child, each cross-shard child on
  its own shard and each prior residence lose their keys. A marker row with
  no key material stays, so a later attempt records no digest. A
  summary-only run cannot run again, so its erasure deletes the key and
  adds no marker.
- A summary-only node whose only data is a live key still counts as erased
  data. An id with nothing stored still answers `NotFound`.
- SQLite has no erase yet (#2945). The new
  `SqliteRuntime::destroy_write_ledger_key` is the same key step, and the
  later erase calls it. The delete runs with `secure_delete` on, so the
  freed page holds zeros.
- Retention deletes the key with the run on both backends: the new
  `write_ledger::pg::delete_keys_of_run` in `delete_candidate_execution`
  (purge and demotion to a summary), and `harvest_write_ledger_keys` in the
  SQLite `RUN_TABLES`. A fleet delete removes the tenant file, and the key
  with it.
- No ledger row changes, stamped or not. The keyed chain still verifies
  after an erasure. The live store and the root can no longer recompute an
  old digest. A backup, a replica, a WAL archive or a point-in-time copy
  from before the erasure still holds the sealed key until it expires.
- `EraseOutcome` and the erase route response do not change.
- No new `WorkflowEvent` variant, no writer of `harvest_events`, no
  migration and no patch id. A run that does not opt in records the same
  bytes as before. Erasure of such a run adds one key marker row, which
  retention deletes with the run.
- Tests: `erasure_destroys_the_digest_key`,
  `the_keyed_chain_verifies_after_erasure` and
  `old_digests_match_no_recomputation_after_erasure` on both backends, plus
  the summary-only, same-shard child and cross-shard child cases on
  Postgres, and a retention case on each backend.
