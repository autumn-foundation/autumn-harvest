# Design — stored DAG definitions: run a new DAG without a compile (issue #3202)

The ask: a new DAG must not need a new worker build. A team writes the
wiring of a pipeline as data, stores it, and runs it on workers that already
serve its activities. WASM workflow definitions are the later step.

**One migration (`20261227230833_harvest_dag_definitions`). No new
`WorkflowEvent` variant. No worker change.** A stored DAG run is an
ordinary workflow, `harvest_stored_dag`, with the document in its start
input.

The user guide is [`docs/stored-dags.md`](../stored-dags.md).

---

## 0. Facts found before the plan

- A `#[dag]` lowers to data: a `DagDefinition` with levels and `DagTask`s.
  `run_unified_dag(ctx, input, levels, tasks)` walks it. Only
  `DagCondition`, a Rust closure, cannot be data.
- The identity of a node is its activity name, or the signal name of a
  gate. The history classification, retry-from-node and the compensator
  collision check key on it.
- `WorkflowStarted` records the start input. Replay reads it from history.
- The overlay log (issue #2371) has the store shape that this needs:
  immutable versions, a head pointer, a compare-and-swap and an activation
  log, on Postgres and `SQLite`, with a Verus proof of its kernel.
- `hot_swap.rs` (feature `hot-code-swap`) is a WASM workflow spike. Its
  report, `docs/rnd/hot-code-swap.md`, says WASM workflows cannot host DAG
  levels or gates yet. So data first, WASM later.

## 1. Decisions

| Question | Decision | Why |
|---|---|---|
| How a run finds its definition | The start input carries the document and its SHA-256 hash. | The history pins the definition. Replay needs no lookup and no cache. An activation changes only new starts. |
| One workflow type or one per DAG | One static workflow, `harvest_stored_dag`. | A worker registers it once. No dynamic registration. |
| Node ids | The node name is the activity name, or the signal name. Names are unique in a document. | The engine already keys on it. A separate id would need an engine change. |
| Condition language | Rhai, pinned with `=` to one release (`dag_expr::ENGINE_VERSION`), in a locked engine. A CEL subset was the other option. The maintainer picked Rhai. | Rhai is native Rust and fits later transforms. The lock keeps replay safe: expressions only, strict names, no clock, no math library, no `eval`, no I/O, no float `**`, an operation cap and size caps. A change of the pin needs a new schema version, and a test checks the pin. |
| Document format | JSON, with a canonical form (sorted keys, defaults left out, durations in their largest exact unit). | The hash must be stable. A YAML front end can convert to JSON in a client. |
| Store shape | Immutable versions keyed by `(name, hash)`, one head row, and an activation log. | It is the overlay log shape, which already has a proof and a parity suite. |
| Activation lock | Postgres: `pg_advisory_xact_lock` on the name. `SQLite`: an `IMMEDIATE` transaction. | The first activation of a name has no head row to lock. |

## 2. Parts

- `crates/autumn-harvest/src/dag_expr/`: the locked Rhai engine and `Condition`.
- `crates/autumn-harvest/src/dag.rs`: `DagCondition` holds an optional
  expression. `DagTaskRef::when(text)` adds one on the builder. `build`
  compiles each `when` against the upstream names, and refuses a bad one
  with `DagBuildError::InvalidCondition`.
- `crates/autumn-harvest/src/stored_dag/`: the document, the compile and
  export, the upload check, the trampoline workflow and the Postgres store.
- `crates/autumn-harvest-sqlite/src/stored_dag.rs`: `SqliteDagStore`.
- `formal/verus/src/stored_dag.rs`: the proof of `decide_activate`.

## 3. Acceptance criteria

1. A JSON document runs on a worker with no new build, with every DAG
   feature: input bindings, mapping with both failure policies, trigger
   rules, conditions, compensation and signal gates. Test:
   `stored_dags::a_stored_dag_branches_maps_and_waits_for_a_signal`,
   `stored_dags::a_failed_stored_dag_runs_its_compensations`.
2. A stored twin of a `#[dag]` records the same history shape. Test:
   `stored_dags::a_stored_twin_of_a_compiled_dag_records_the_same_history_shape`.
3. Each stored run replays on the core `WorkflowReplayer`. Each run test of
   `stored_dags` replays its history.
4. A run keeps its version after a new activation. Test:
   `stored_dags::a_run_keeps_its_version_after_a_new_activation`.
5. A tampered start input fails the run before any task. Test:
   `stored_dags::a_tampered_start_input_fails_the_run`.
6. The upload check refuses an unknown activity, a cycle, a bad condition
   and each malformed field. Tests: `stored_dag::tests`.
7. A version never changes. Publish is idempotent by hash. Of two
   activations that expect the same pointer, one moves it. Each move is
   logged. Tests: `stored_dag_store_db_tests` (Postgres) and `stored_dags`
   (`SQLite`). Proof: `formal/verus/src/stored_dag.rs`.
8. A condition evaluates the same way each time, never panics, and the
   engine refuses statements, unknown names and locked symbols. The pin
   matches `ENGINE_VERSION`. Tests: `dag_expr::tests`, with proptests.

## 4. Follow-ups

- Templates (`with:` parameters) in a document.
- Schedules for a stored DAG name.
- REST routes and a CLI for publish, activate and list. A UI.
- Signed documents. Retirement of old versions.
- A fleet-wide activity catalog for the upload check.
- WASM workflow definitions, after the hot-swap spike can host DAG levels.
