## Stored DAG definitions — run a new DAG without a compile (issue #3202)

A DAG can now be a JSON document. A worker runs it without a new build: the
activities stay compiled, and the document wires them. One static workflow,
`harvest_stored_dag`, runs every stored DAG through `run_unified_dag`, so a
stored DAG has every `#[dag]` feature. The start input carries the whole
document and its SHA-256 hash, so `WorkflowStarted` pins the definition. A
run keeps its version after a new activation, and replay reads no store.

Turn it on with the `stored-dags` feature (and `stored-dags` in
`autumn-harvest-sqlite` for its store). The feature links Rhai, which adds
`Add` impls for `String`: write `s + other.as_str()`, not `s + &other`.

- `dag_expr`: the condition language of `when`. It is one Rhai expression
  in a locked engine, with Rhai pinned to one release. `DagTaskRef::when(text)` adds a
  condition on the builder too, and `build` refuses a bad one with
  `DagBuildError::InvalidCondition`.
- `stored_dag`: `StoredDagDocument` (format, canonical JSON, hash, compile,
  export from a `#[dag]`), `check_document` (build checks, activity catalog,
  linter) and `workflow_info()`.
- A definition store on both backends: `stored_dag::store` on Postgres and
  `SqliteDagStore` on `SQLite`. Versions are immutable and keyed by hash.
  One active pointer for each name moves by compare-and-swap, and each move
  adds one log row.

Migration `20261227230833_harvest_dag_definitions` adds
`harvest_dag_definitions`, `harvest_dag_definition_heads` and
`harvest_dag_definition_activations`. Triggers refuse each `UPDATE` of a
version and of a log row. No new `WorkflowEvent` variant.

Proof: `formal/verus/src/stored_dag.rs` (`decide_activate`). Tests:
`dag_expr::tests`, `stored_dag::tests`, `stored_dag_store_db_tests`
(Postgres) and the `SQLite` suite `stored_dags`. Guide:
`docs/stored-dags.md`. Design: `docs/design/DESIGN-3202.md`.
