## Feature: load shedding on SQLite (issue #3195)

`HarvestPlugin::load_shed` now works on the SQLite backend. Before, the
option stored its config and shed no start.

- `SqliteReader::oldest_pending_ages` reads the age of the oldest claimable
  task of each queue in one file. It applies the claim gates of the file, as
  `queue::oldest_pending_ages` applies them on Postgres.
- The plugin runs one sampler in each process that drives a file. Each
  sample reads every Harvest file, through the slot owner for a slot of
  another host, and applies the maximum age of each queue with the shared
  rule `load_shed::apply_sample`. A failed read changes no state. Each trip
  and clear writes the Postgres `load_shed.trip` or `load_shed.clear` row
  and sets the `harvest.load_shed.active` gauge.
- Each runtime checks the process shedder in the start transaction of a
  fresh create, after the manual gates. The start route (plain, keyed and
  throttled), signal-with-start, update-with-start, `batch_start`, re-run
  and fork shed. A start from inside the engine never sheds.
  `StartOptions::shed_on_load` and the new `load_shed` field of
  `SignalWithStart` and `UpdateWithStart` ask for the check.
- A shed start answers the Postgres `429` body with `Retry-After` on each
  route, also when another host refused it. An atomic batch of shed items
  answers `429` with `Retry-After`. `BatchStartReport::Rejected` has a new
  `retry_after_secs` field for it.

Core: `load_shed::apply_sample`, `record_active`, `log_transition`,
`audit_operation`, `audit_summary`, `AUDIT_ACTOR` and `AUDIT_ROUTE` are now
public, so both backends apply a sample by one rule.
`HarvestBuilder::load_shed_config` reads the config back.

Breaking for code that builds the SQLite structs by name:
`SignalWithStart`, `UpdateWithStart`, `StartOptions` and the plugin
`SignalWithStartParams` and `UpdateWithStartParams` have a new `load_shed`
field. Set it to `false` to keep the old behavior.

Tests: `tests/integration/admission/load_shed.rs` in `autumn-harvest-sqlite`
covers the reader and each create path and exemption. The plugin suite
`sqlite_plugin/load_shed_parity.rs` mirrors `load_shed_localpg.rs` over
HTTP: the trip, each shed route, the attaches that pass, the audit rows and
the clear after a drain.
