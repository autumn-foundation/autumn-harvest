## Phase X.Y — SQLite parity: cross-type continue-as-new and batch shapes (issue #2019)

Part of epic #2019. The plan is `docs/design/DESIGN-2019.md`.

**Cross-type continue-as-new (issue #2943).** `continue_as_new_as_type` now
runs on SQLite. The checks follow the Postgres order: a blank target, a DAG
target, an unregistered target, the successor slot, the input cap of the
target, then its quota key. A failed check ends the run `FAILED` with the
Postgres error text. The successor takes the defaults, the concurrency key
and the quota key of its type. `WorkflowContinuedAsNew` records the target
type. The plugin run chain follows a successor of another type.

**Batch shapes (issue #2944).** SQLite now accepts each batch shape that
Postgres accepts:

- Two local activities in one batch. The first one runs. The next one runs
  on the next cycle.
- A cancellable timer await beside a mutex acquire or an external activity.
  A run that waits for a key fires no timer, so `MutexGranted` replays.
- A side effect, a marker or a timer event beside an external activity.
- A command that the last cycle does not await. A completing run records no
  event for it. A failing run records a fresh activity dispatch as
  abandoned, with a non-retryable `ActivityFailed`.

**Engine fixes.** The conformance suite found three Postgres defects:

- The external matcher stopped at a side effect, a marker or a timer event,
  so replay wedged. It now reads past them.
- A batch with two local activities ran the last one, so the first call
  read the result of the second. The worker now runs the first one.
- An external activity park dropped the deadline of an awaited timer, so
  the timer never woke the run. The park now keeps it.

No new `WorkflowEvent` variant and no migration. The conformance rule N7
masks the `lock_seq` of a `MutexGranted`, because Postgres takes it from one
sequence for the whole database.

Tests: `crates/autumn-harvest-sqlite/tests/integration/continue_as_new.rs`,
`terminal_drain.rs`, `local_activities.rs`, `workflow_mutex.rs` and
`external_activities.rs`. The core replay and worker unit tests cover the
engine fixes. The conformance scenarios `cross_type_continue_as_new`,
`two_local_activities`, `acquire_beside_cancellable_timer`,
`external_beside_cancellable_timer`, `side_effect_after_external` and the
`unawaited_*` scenarios compare each shape with Postgres. The plugin test
`the_run_chain_follows_a_cross_type_successor` covers the chain read.
