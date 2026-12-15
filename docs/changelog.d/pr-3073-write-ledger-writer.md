## Phase 5 — the opt-in write ledger writer on both backends (issue #3073)

Part of epic #2972, phase 5 (write ledger export). A write-path activity of
the agent now records one ledger row per resolved step, when the deployment
opts in. The switch is off by default. A run that does not opt in writes no
row and no key, and records the same bytes as before.

- `HarvestBuilder::write_ledger(WriteLedgerConfig)` turns the ledger on for
  Postgres workers. `HarvestPlugin::write_ledger` sets it on the builder of
  the plugin, on either backend. The SQLite plugin passes the same config to
  each runtime, a tenant runtime of `sqlite_per_tenant` included, and an
  embedded app calls `SqliteRuntime::set_write_ledger`.
- `WriteLedgerConfig` holds the active root that seals each digest key, the
  accepted earlier roots and the write-path activity names. A key under a
  root that is in neither list stays sealed, so its run records rows with
  no digest. Its `Debug` output names the root ids only.
- `ActivityContext::write_ledger_enabled`, `write_ledger_entry` and
  `record_write` stage an entry. The engine stores the staged entries in
  the transaction that completes the attempt, beside the LLM cost ledger
  rows: the worker completion, a local activity and a transactional commit
  on Postgres, and the completion and a local activity on SQLite. A failed
  attempt drops them. A terminal timeout or a cancel records no row yet, on
  either backend. After a transactional commit, `record_write` returns
  `WriteLedgerError::AfterCommit`, and the worker logs a warning for each
  entry that it cannot store.
- At that commit the engine loads the key of the run, or creates a random
  one from the OS RNG and stores it sealed. Each digest is an HMAC under
  that key. A step with no value to digest, such as a compensation, creates
  no key.
- `agent_tool_call`, `agent_tool_effect` and `agent_tool_reconcile` stage a
  `call` entry from the request and the outcome. The entry names the tool
  only when the name resolves to a tool of the mandate that the harness
  knows. The model chooses the name, so an unknown name stays out of the
  ledger. `agent_tool_compensate`
  stages a `compensation` entry with refs and codes only.
  `autumn_harvest_agent::reversibility::ledger::write_ledger_config` names
  the four write-path activities.
- No new event, no writer of `harvest_events`, no migration and no patch id.
  Replay never runs an activity, so it never writes a row.
