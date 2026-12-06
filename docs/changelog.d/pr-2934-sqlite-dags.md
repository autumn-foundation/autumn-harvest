## Phase — DAGs run on the SQLite backend (issue #2934)

Epic #2019 listed DAGs as a "single-writer non-goal" of `autumn-harvest-sqlite`. That was a category error. Since issue #256 a unified DAG lowers onto a shadow workflow, so the walker (`autumn_harvest::dag::run_unified_dag`) and the replay are the same code on both backends. This change ships the parts around the walker.

- **Engine.** `SqliteRuntime::register_dag` registers a `#[dag]` with the checks of the Postgres builder: a graph that does not build and a node or compensator that names a local activity both panic at setup. `SqliteRuntime::trigger_dag` follows `trigger_unified_dag`: the run's `workflow_id` is `<dag>-<uuid>`, a paused DAG schedule or one at its `max_active_runs` refuses the trigger (`SqliteError::DagTriggerRejected`), and an unknown DAG is `SqliteError::UnknownDag`. `upsert_schedule` accepts a `dag_name` equal to the `workflow_name` of a registered DAG. The crate now turns on `autumn-harvest/unified-dag-execution`.
- **Plugin.** `HarvestPlugin::dags` no longer fails the SQLite build. The driver registers each DAG. `GET /dags`, `GET /dags/{dag_name}/runs`, `GET /dags/{dag_name}/runs/{run_exec_id}` (the run graph) and `POST /dags/{dag_name}/trigger` serve with the Postgres shapes, and the trigger writes its audit row. The MCP `start_{dag}` tool uses the same trigger. `PATCH /dags/{dag_name}` answers `501` naming #2940, and a run retry answers `501` naming #2939.
- **Core.** `DagInfo` derives `Clone`.
- **Docs.** `docs/sqlite-backend.md` gains §9b. Its §12, the crate README and the crate docs drop the "non-goals" list for a gap list with one issue per gap (#2935-#2949).

No new `WorkflowEvent` variant and no migration.

Tests: `crates/autumn-harvest-sqlite/tests/integration/dag_workflows.rs` (16 tests: bindings, mapped CollectAll fan-out, trigger rules, condition skip marker, compensation, signal gate, gate timeout, cron schedule, paused and `max_active_runs` refusals, conf, unknown DAG, local-activity refusal in both registration orders, every history replayed on the core `WorkflowReplayer`). `crates/autumn-harvest-plugin/tests/sqlite_plugin/dag_parity.rs` (6 tests: list, trigger and run graph, 404s, a `409` on a paused schedule, the two `501`s, and the MCP start tool).
