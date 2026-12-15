## Phase 5 — the write ledger end-to-end case and gate walk (issue #3076)

Part of epic #2972, phase 5 (write ledger export). This change adds tests
and docs only. No library code changes.

- The new case `an_opted_in_tool_call_exports_and_survives_erasure_end_to_end`
  runs on both backends. An opted-in agent calls a write tool twice. The
  rows are exported under the keyed chain, the digest key of the run is
  destroyed, and the export is verified.
- On Postgres the export resident of a real worker streams the rows, and
  `erase_workflow_payloads` destroys the key. On SQLite the runtime exports
  the rows, and `SqliteRuntime::destroy_write_ledger_key` stands in for
  erasure until #2945.
- The case checks that no exported record holds an argument, a result or a
  plain SHA-256 of either. It checks that the stored chain verifies after
  erasure, that a receiver recomputes each link from the records alone, and
  that no guessed key matches an old digest. It also checks that no ledger
  row changes.
- The shared checks live once in the agent test fixtures, so both backends
  meet one bar.
- The phase 5 record gets a gate walk. It maps each case of section 9 to a
  test on each backend. `reversibility_docs.rs` checks that each named test
  exists, and that the hub marks phase 5 landed only when no row is open.
- The gate stays open. The codes-only row of a terminal timeout or cancel
  is not built on either backend. No conformance scenario compares the two
  backends, and no SQLite test checks the audit log rows with the ledger
  on. The hub phase index now reads "built, gate open".
