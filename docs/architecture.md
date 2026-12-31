# autumn-harvest engineering reference

Postgres-backed durable workflow engine, companion to the Autumn web framework. Provides event-sourced workflow execution with activities, signals, timers, child workflows, and DAG scheduling.

This is the architecture and API reference for working on the engine itself:
workspace layout, crate relationships, design decisions, the module guide, and
the macro-usage patterns.

It is restored here from `CLAUDE.md` as of 89442c4, which `562c781` reduced to
workflow instructions: `CLAUDE.md` is agent instructions, not project
documentation. That reduction also took the phase list, which
[`docs/shipped-work.md`](shipped-work.md) restored — this file is the other
half, and the cross-references throughout `docs/` and the source comments point
back at the sections below.

## Workspace Structure

```
autumn-harvest/                 <- workspace root (each member crate sits under crates/)
  crates/autumn-harvest/        <- core library crate
    src/
      lib.rs
      types.rs           <- Phase 1
      error.rs           <- Phase 1
      erase.rs           <- Phase 3.30: targeted PII erasure (issue #495)
      policy.rs          <- Phase 1
      event.rs           <- Phase 1
      context/           <- Phase 1 stubs, Phase 2 full impl (a directory since issue #2850)
      info.rs            <- Phase 1
      builder/           <- Phase 1
      prelude.rs         <- Phase 1
      schema.rs          <- Phase 1, db feature only
      models.rs          <- Phase 1, db feature only
      store.rs           <- Phase 2: event store (append/load history)
      replay/            <- Phase 2: deterministic replay engine (a directory since issue #2875)
      activity_scan_index.rs  <- issues #2330, #2338: terminal scan index
      executor.rs        <- Phase 2: workflow executor (replay + suspension)
      queue/             <- Phase 2: Postgres task queue (SKIP LOCKED)
      notify.rs          <- Phase 2: LISTEN/NOTIFY wrapper
      worker/            <- Phase 2: worker runtime (poll loop, semaphore dispatch)
      heartbeat.rs       <- Phase 2: batched heartbeat flusher
      timeout/           <- Phase 2: timeout enforcement scanner
      cache.rs           <- Phase 2: LRU workflow state cache
      owner_disk_cache.rs <- issue #2258: owner-local disk cache (feature)
      entity_sql.rs      <- issue #2260: read-only SQL over entity state (feature)
      resident.rs        <- issue #1798: resident workflow state
      dlq.rs             <- Phase 2: dead letter queue
      pool.rs            <- Phase 2: separate pool config with shared ceiling
      testing.rs         <- Phase 3.5 (testing feature): WorkflowReplayer harness
      build_routing.rs   <- Phase 3.7: worker build-id routing (issue #171)
      handle_typed.rs    <- Phase 3.14: type-safe client stubs and handles (issue #341)
    migrations/
      20260409000000_harvest_initial/
      20260509000000_harvest_build_routing/
      20260518000001_harvest_workflow_execution_timeout/
      20260613000000_harvest_workflow_sla/
    tests/integration/   <- the `integration` test target (mod.rs)
      integration_e2e.rs <- testcontainers integration tests
      replay_tests.rs    <- replay engine integration tests
      build_routing_tests.rs <- build-id routing unit + integration tests
      sticky_routing_tests.rs <- sticky routing unit + integration tests (issue #235)
      scheduler_ha_tests.rs <- HA scheduler claim exclusivity tests (issues #350, #1820)
      macros_*.rs        <- proc-macro integration tests
    tests/{property,dst,stateright}/ <- the other [[test]] targets in Cargo.toml
    tests/*.rs           <- one test target per file (Cargo autotests)
  crates/autumn-harvest-macros/ <- proc-macro crate
    src/
      lib.rs
      workflow.rs
      activity.rs
      collect.rs
  crates/autumn-harvest-plugin/ <- Autumn integration: HarvestPlugin, management API, runtime lifecycle
  crates/autumn-harvest-cli/    <- `harvest` operator CLI over the management API
  crates/autumn-harvest-redis/  <- optional Redis Streams dispatch channel (issue #1312)
  crates/autumn-harvest-sqlite/ <- optional SQLite storage backend
  crates/autumn-harvest-conformance/ <- test-only: one corpus on Postgres and SQLite (issue #2030)
  crates/autumn-harvest-agent/  <- durable agent loop: model and tool calls as activities (issue #1973)
  crates/autumn-harvest-verify/ <- semantic (MIR-level) determinism analyzer (issue #962)
  crates/autumn-harvest-sandbox-guest/ <- guest agent: process 1 of each sandbox microVM
  crates/autumn-harvest-wasm/   <- wasmtime sandbox of WASM activities, no database (issue #3087)
```

`autumn-harvest` is the public library and `autumn-harvest-macros` is a separate proc-macro crate consumed by `autumn-harvest` via `prelude.rs`. `autumn-harvest-plugin` is the Autumn integration. The other crates in the list are optional. The list above omits `examples/`, whose members are illustrations rather than published crates.

## Architecture

### Crate Relationship

`autumn-harvest` is the core engine crate. It re-exports everything from `autumn-harvest-macros` through `prelude.rs`. Autumn-specific integration lives in the separate `autumn-harvest-plugin` crate, which provides `HarvestPlugin`, the management API router, and app lifecycle wiring.

`autumn-harvest-redis` is an **optional** dependency of `autumn-harvest-plugin`, behind that crate's `redis` cargo feature (issue #1312). It implements the core `dispatch::TaskDispatch` seam over Redis Streams. The default build never compiles it, and the plugin rejects `[harvest.redis] url` on a build without the feature. `autumn-harvest-redis` depends on `autumn-harvest` with `default-features = false`, so the channel never pulls the `db` feature into a caller that does not want it. See [`docs/operations/redis-dispatch.md`](operations/redis-dispatch.md).

`autumn-harvest-agent` is the durable agent loop (issue #1973). The agent loop is a workflow, and each model call and tool call is an activity. It owns its agent primitives (`AgentModel`, `Tool`, `ToolPolicy`, `Approval`), modelled on `autumn-plugin-agent` but with no dependency on it. It depends on `autumn-harvest` with `default-features = false` only, so it has no Postgres, no `autumn-web` and no Autumn plugin dependency. `cargo xtask check agent-adapter-deps` gates that in CI. Its `eval` feature (issue #2001) also turns on the engine's `testing` feature for replay-as-evaluation. Its `mesh` and `flow` modules add delegation to peer agents, mandates and flow rules. Its `agent` module (issue #2263) runs the loop as a durable `Agent`: a keyed entity with a typed inbox, one op at a time. Its `agent::overlay` and `agent::overlay_store` modules (epic #2369) add profile overlays under ceilings and a versioned store. Its `refine` module proposes an overlay, and its `score` module (issue #2441) records a verdict for a run. The `agent_refine` workflow (issue #2380) runs the refine loop of a kind as one durable run, and `eval::evidence` and `eval::anon` (issues #2377 and #2376) write its evidence bundle and anonymise its candidates. Its `sampling` module (epic #2438) holds the operator sampling policy, `agent_sample`, the `agent_sweep` dataset sweep (issue #2448) and the answer check. Its `consolidate` module (issues #2454 and #2540) turns the episode log of an agent into memory facts, and its `recall` module (issue #2455) measures what an agent forgets. Its `postgres` module mirrors the `sqlite` module for an app whose workers run on Postgres. Its `swarm` module (issue #2814) runs many durable agents as flat peers on one board, with fenced claims and a merge gate that takes a change only when it beats main on a hidden eval. Its `reserved` module (issue #2972) holds the reserved answer signal prefixes, the reserved workflow types and `AnswerKind`. The plugin refuses each reserved name on every generic signal ingress, and only its agent answer routes deliver one. Its `reversibility` module (issue #2984) holds the second axis beside `ToolEffect`: whether the harness can take a write back. Phase 0 of epic #2972 ships its types, the call and outcome wire fields (issue #2988), the task, profile, state and report wire fields (issue #2989), its pure kernel of the gate and the unit rules (issues #2986 and #2987), the class of each native built-in tool (issue #2990), the static class table of the workflow-run tools (issue #2991) and a startup lint (issue #2992). `AgentHarness::tool` logs each undeclared, clamped or unsafe retriable app tool. Phase 1 adds the `Shadow` counters, phase 2 the unknown outcome and `Enforce` gate, and phase 3 the capture, guarded write and compensation of a write. Its `mcp_import` module (phase 4, issues #3054 to #3067) calls the tools of another MCP server under an operator manifest that pins each definition and sets its class. Its `reversibility::ledger` module (phase 5, issues #3070 to #3077) maps the agent types to the codes of the opt-in write ledger and names the write-path activities. Its `store_scope` module (issue #2947) puts the store keys of a tenant run under the namespace of its tenant, so the agent runs with a SQLite Harvest per tenant. See [`docs/agent-adapter.md`](agent-adapter.md), [`docs/agent-mesh.md`](agent-mesh.md), [`docs/agent-swarm.md`](agent-swarm.md) and [ADR 0006](adr/0006-agent-adapter-framework.md).

`autumn-harvest-wasm` is the wasmtime sandbox (issue #3087, ADR 0024). It has no database and no engine type. The `wasm-activities` feature of `autumn-harvest` depends on it and maps its `WasmFailure` onto `ActivityFailure`. Other hosts, such as San Mateo, embed it directly.

`autumn-harvest-sandbox-guest` builds `harvest-guest-agent`, a static binary that runs as process 1 in each microVM of the sandboxed code activities. Only the guest image uses it. It depends on `autumn-harvest` with `default-features = false` and the `sandbox-activities` feature, and it shares the wire protocol and the process executor with the host. See [`docs/sandbox-activities.md`](sandbox-activities.md).

Macro-generated code must use `::autumn_harvest::` paths for everything. The proc-macro crate has no dependency on `serde_json` or `autumn-web` itself; it emits token streams that resolve via the `::autumn_harvest::` path. `lib.rs` re-exports `serde_json` at `::autumn_harvest::serde_json` and exposes its own local `task_duration()` parser at `::autumn_harvest::task_duration` for exactly this reason.

Do not change macros to emit `::serde_json::` or `::autumn_web::` paths — downstream crates will not have those as direct dependencies and the code will fail to compile.

### Companion Function Pattern

`#[workflow]` generates a hidden companion function alongside the user's function:

```
pub fn __autumn_workflow_info_{name}() -> ::autumn_harvest::WorkflowInfo
```

`#[activity]` generates:

```
pub fn __autumn_activity_info_{name}() -> ::autumn_harvest::ActivityInfo
```

`workflows![name1, name2]` expands to `vec![__autumn_workflow_info_name1(), __autumn_workflow_info_name2()]`.

`activities![name1, name2]` expands to `vec![__autumn_activity_info_name1(), __autumn_activity_info_name2()]`.

`#[query(workflow = "name")]` generates:

```
pub fn __autumn_query_handler_info_{name}() -> ::autumn_harvest::QueryHandlerInfo
```

`#[update(workflow = "name")]` generates:

```
pub fn __autumn_update_handler_info_{name}() -> ::autumn_harvest::UpdateHandlerInfo
```

`queries![name1, name2]` expands to `vec![__autumn_query_handler_info_name1(), __autumn_query_handler_info_name2()]`.

`updates![name1, name2]` expands to `vec![__autumn_update_handler_info_name1(), __autumn_update_handler_info_name2()]`.

### Key Design Decisions

**1. UUID PKs for execution IDs, not i64**

`ExecutionId`, `ActivityExecId`, and `HarvestTimer`/`HarvestSignal`/`TaskQueueItem` all use `Uuid` as their primary key. Execution IDs must be generated before DB insert (distributed, shard-safe). The i64 convention for application domain tables does NOT apply here.

The `harvest_events` table is the exception: its `id` column is `BIGSERIAL i64` because events are strictly local and append-only — the sequence is never shared across shards.

**2. `db` feature gates all Diesel code**

`schema.rs` and `models.rs` are compiled only when `features = ["db"]`. `default = ["db", "unified-dag-execution", "tls"]`, so it compiles in by default. `tls` adds rustls for LISTEN/NOTIFY connections with `sslmode=require` (issue #1717). Tests on Windows run `--no-default-features` to avoid OpenSSL dependency. CI tests the `db` feature on Linux.

**3. Adjacently-tagged event JSON**

`WorkflowEvent` uses `#[serde(tag = "type", content = "data")]`. This emits `{"type": "ActivityScheduled", "data": {...}}`. Postgres can extract the event type with `payload->>'type'` without parsing the full payload. Never change this tagging — stored events depend on it.

**4. Append-only event invariant**

Never remove or reorder `WorkflowEvent` variants. Stored JSON in `harvest_events.event_data` must always deserialize into the same variant names after deployment. Add new variants at the end.

**Sanctioned in-place mutation exceptions.** Exactly two operations write existing `harvest_events.event_data` rows. `CLAUDE.md` ("`harvest_events` is append-only") is the authority on this list, with each scope guarantee and its proof.

- **Payload erasure** (`erase.rs`, issue #495). `erase_workflow_payloads` replaces payload-bearing field values within the `data` object with a tombstone `{"_harvest_erased": true}`. The event `type`, variant structure, event IDs, timestamps, and sequence number are never touched. This exception is **terminal-only** (execution must be COMPLETED/FAILED/CANCELLED/TIMED_OUT/CONTINUED_AS_NEW/TERMINATED/MIGRATED) to protect replay determinism of any resumable run, and is **irreversible**. No new `WorkflowEvent` variant is introduced.
- **Codec key re-encryption** (`codec_rotation.rs`, issue #948). The rotation sweep decodes a payload field's ciphertext under a retired key and re-encodes it under the active key. The decoded plaintext is byte-identical before and after. The write is a compare-and-swap on the row's previous bytes, so it always loses a race against an erasure.

**Database enforcement (issue #1817).** Migration `20261004160009_harvest_events_append_only_guard` installs the `harvest_events_append_only_trg` trigger. It runs `BEFORE UPDATE` for each row and raises `restrict_violation` (SQLSTATE `23001`) on a history rewrite:

- `event_data` changes only when the transaction sets `harvest.sanctioned_event_rewrite` to `erase` or `codec_rotation`. `append_only::sanction` sets it. `append_only::revoke` clears it after the write.
- The `type` key inside `event_data` never changes.
- No other column changes, `cohort` included. The trigger compares whole rows, so a column that a later migration adds is guarded too.

The trigger checks who rewrites `event_data`, not what a writer changes under `data`. Each exception's own tests still prove its scope.

`cohort` is guarded because the sweeper's fast drop gate assumes that no row's cohort predates its execution. `disable_partitioning` resets `cohort` on the new flat table before it reinstalls the guard. Each partition layout change rebuilds `harvest_events` with `LIKE`, which copies no triggers, so each one reinstalls the guard. `operator_triggers` exempts the guard by its exact shape.

The guard is not a security boundary: any role can set a custom setting, and a superuser can turn triggers off. A test fixture that must rewrite a row calls `append_only::with_guard_off`, which needs a superuser. DELETE and TRUNCATE are not guarded. The source grep in `lifecycle.rs` stays as a second check at test time.

Heartbeat checkpoints (`queue::record_heartbeat`) are not an exception. They write the `harvest_task_queue` row, not the event log. Continue-as-new carries a stored `last_completion_result` into the successor's first event by patching the row before its INSERT, not after, so it is not an exception either.

**5. `WorkflowContext` replay modes**

`is_replaying()` returns the current mode. Normal mode: generate new events. Replay mode: return recorded results without re-executing side effects. The history cursor of `HistoryMatcher` drives the mode. `is_replaying()` is true while the cursor is still inside the recorded history. It is also true for a run that a terminal `WorkflowFailed` seals (issue #952). A speculative cycle (issue #2008) and a replayed scope cancel (issue #1984) report replay mode too.

**6. `WorkflowHandlerFn` / `ActivityHandlerFn` are fn pointers**

Both types are `fn` (not `Box<dyn Fn>`). The macro generates a closure body cast to `fn` pointer. This keeps `WorkflowInfo` and `ActivityInfo` `Sync` without needing `Arc`. Serialization errors in the dispatch shim propagate as `Err(String)` — they are never swallowed.

**7. Multi-param dispatch packs into JSON array**

Single-param workflows/activities: input is passed as a single JSON value and deserialized directly. Multi-param: input is expected to be a JSON array `[arg1, arg2, ...]`, indexed by position.

**8. Two boot paths, one set of startup steps**

`HarvestPlugin` boots Harvest inside an autumn-web app. `HarvestEmbedding` (`embedding.rs`, issue #1613) boots it on any Axum server. Both call the shared steps in `crates/autumn-harvest-plugin/src/boot.rs`: the limit mirror, the boot gate load, the admission globals, the gate refresh and the teardown. Add a new startup step there, not to one path only. [`embedding.md`](embedding.md) documents the standalone path for embedders.

The order is load-bearing. The gate cache loads before any worker spawns. The orphan gate runs before any admission global is published. The storage pool is installed before the API runtime. On stop, the admission globals are cleared only after the runner stops.

**9. Activity claim epoch (issue #1789)**

An activity attempt owns its task row only through its claim. The claim is the pair `(worker_id, attempt)`, held in `queue::TaskClaim`.

*Protocol.*

1. **Claim.** `claim_task` sets `state = 'RUNNING'` and `worker_id`, and adds 1 to `attempt`.
2. **Heartbeat.** The flusher writes `last_heartbeat_at` and `heartbeat_details` under the claim.
3. **Orphan reclaim.** The worker's liveness row goes stale. `requeue_orphan` sets the row to `PENDING` and clears `worker_id`. It does not change `attempt`.
4. **Re-claim.** A worker claims the row again. The new claim has a higher `attempt`.
5. **Complete.** The owner locks the execution row, then the task row, in one of two ways. The worker's completion and failure write the terminal row state first: that fenced write locks the row and tests the claim, and the terminal event follows only when it applies. `run_transactional` and the in-worker timeouts call `lock_claim_for_update`, append the event after `Held`, then write the row with `require_applied`.

*Invariant.* A task-row write takes effect only while its claim is current. So only the current claim writes the terminal event and the terminal row state.

*Why the pair is a fencing token.* Every claim adds 1 to `attempt`. Only these writes subtract 1: the pause releases, the capability-miss release, the rate-limit deferral, the retry-budget deferral, the open-circuit deferral (issue #1809) and the drain release of a task that never started (issue #1813). The adaptive-limit deferral (issue #1836) uses the retry-budget write. Each one undoes the increment of the claim that releases itself. So after a foreign requeue, every later claim has a higher `attempt` than the stale one. Each deferral is fenced, so a stale owner cannot lower `attempt`. A self-release lets the next claim reuse its `(worker_id, attempt)` pair. That is safe, because each release runs before the handler and the heartbeat flusher start. `worker_id` alone is not enough, because the same worker can win the row back. `crash_strikes` is not enough either, because clean reschedules reset it to 0.

The capability-miss release keys on `(worker_id, crash_strikes, attempt)` (issue #1917). On an activity row it runs only on a worker without the handler, before the activity starts.

*Enforcement.* `claim_held` in `queue/claim_lock.rs` is the one predicate: `state = 'RUNNING' AND worker_id = $w AND attempt = $a`. Every owner write and claim check uses it, in its own statement:

- Writes: `complete_claimed_task`, `fail_claimed_task`, `requeue_claimed_task_for_retry`, `defer_claimed_rate_limited_task`, `defer_claimed_retry_for_budget`, `defer_claimed_task_for_open_circuit`, `mark_claim_handler_started`, `release_unstarted_claim`, `release_abandoned_claim` and `record_heartbeat`.
- Drain release of a joined activity (issue #1813): `requeue_claimed_task_for_retry`. It keeps `attempt`, because the handler ran.
- Workflow-task writes: `requeue_claimed_workflow_task_after_deadlock` (issue #1797) and `requeue_claimed_workflow_task_after_panic` (issue #1815).
- `complete_task`. It takes a `TaskClaim` and returns `NotFound` when the claim is not current (issue #1992). The three workflow-task completions in `worker.rs` call it after the `claim_still_held_for_update` guard.
- `lock_claim_for_update`. A start with no handler, the in-worker schedule-to-close and session-acquire timeouts, and `run_transactional` take it after the execution row lock. An activity start with a handler, completion and failure take no separate lock: their fenced write, `mark_claim_handler_started`, `complete_claimed_task` or `fail_claimed_task`, runs first and is the lock.
- `claim_is_current` and `task_status_for_claim`. The cancellation observer and `ActivityContext::check_durable_cancellation` read them.
- `claim_still_held_for_update`. The workflow-task terminal guard takes `claim_held` and adds `crash_strikes = $c` (issue #1806). The stuck-running requeue keeps `crash_strikes`, so only `attempt` tells a same-worker re-claim apart. A skipped row gets one blocking retry in a savepoint. It waits at most `CLAIM_GUARD_LOCK_WAIT` (100 ms), so a stray lock of a peer claim is not a lost claim (issue #2252).
- `release_suspended_workflow_claim` and `release_terminal_workflow_claim`. The ambiguous-claim release adds `attempt = $a` to its `crash_strikes` guard (issue #1806). Without it, a stale release could free a later claim of the same worker.
- `release_task_for_capability_miss`. A workflow cycle reaches it after its handler starts. Its guard adds `attempt = $a` to `crash_strikes` for the same reason (issue #1917).
- `claim_held_for_update_skip_locked`. For an activity row, `fail_task_and_execution_with_history` takes it before its `claim_still_held_for_update` guard. A later claim of the same worker returns `Ok` without a write. Any other miss returns `TerminalWriteClaimAmbiguous`, as the guard does.

*Lease lost.* A path that gets `ClaimLock::Lost` appends no event and returns `Ok`. It must not return an error, because `fail_execution_on_error` would then fail the workflow. A path whose first fenced write is its lock treats `LeaseLost` as `Lost`. After `Held`, a `LeaseLost` write is a bug, and `require_applied` rolls the transaction back. A fenced write outside the lock returns `LeaseLost` when it matches 0 rows. The heartbeat flusher, the cancellation observer and `check_durable_cancellation` stop the activity.

*Not fenced.* `fail_task`, `requeue_for_retry` and `defer_rate_limited_task` stay unfenced. The timeout sweeper in `timeout/`, cancellation and operator actions use them on purpose: they act on a row whatever its claim. Workflow-task writes use `claim_still_held_for_update`, which also checks `attempt` (issues #804, #1184 and #1806).

*Timeout retries (issue #1809).* A start-to-close or heartbeat timeout acts only on the scanned claim. The sweeper skips the row when a later claim holds it. It requeues a retry with `requeue_claimed_task_for_retry` under the scanned claim.

*Handler start marker (issue #1809).* The start transaction writes the claim's `attempt` to `handler_started_attempt` as its claim lock: a write that matches no row is a lost claim. The write takes only `FOR NO KEY UPDATE`, so the read that reconciles a lost start takes `FOR SHARE`, which waits for it. `FOR KEY SHARE` would not. A WASM activity writes it later, once its module resolves, so a timeout during that local setup does not count; the claim fence makes that write a no-op after a timeout. The column equals `attempt` only after the current claim started its handler, so no path needs to clear it. The timeout sweeper feeds the circuit breaker only for such an attempt. The same write sets `handler_started_at`, and the sweeper measures a timed-out attempt's duration from it, as the worker does. [ADR 0005](adr/0005-activity-timeout-retry-and-open-circuit.md) records why.

*Timed-out claim marker (issue #1809).* When the sweeper times out a claimed attempt whose handler started, its transaction appends an entry for the claim to `timed_out_claims`. The entry names the claim by `attempt` and `started_at`, because two claims stamped with `NOW()` can share `started_at`. The worker that held the claim looks for it after it loses the claim, and removes it in the same write. A match means a timeout took the claim, perhaps in another process, so the worker counts it in its own circuit breaker. Any other loss counts nothing. Because each owner removes its own entry, only the entries of owners that never settle, such as a crashed process, remain. The column has no cap, because a cap could drop the entry of a live owner. Each entry used one attempt, so a row holds at most `max_attempts` entries.

*Model.* `formal/tla/ActivityClaim.tla` models this protocol (issue #1819). TLC checks the invariant over every interleaving of a bounded model (3 workers, 5 claims). With the fence off, it reproduces the #1789 bug. See [`formal-methods.md`](testing/formal-methods.md).

*Simulation.* `autumn_harvest::dst` drives the same protocol from a seed, with 3 workers, stalls and crashes (issue #1830). A differential test replays each run on Postgres through the production statements. With the fence off, a sweep reproduces the #1789 bug. The world simulation runs the real worker loop, timers and the scheduler fire claim under a seed (issue #2002). See [`simulation.md`](testing/simulation.md).

*Exhaustive oracle check.* Stateright visits every schedule of the same oracle within a bound. With the fence off, it finds the #1789 trace in 7 steps. See [`stateright.md`](testing/stateright.md).

**10. Suspension readiness (issue #1797)**

A decision cycle suspends when the workflow is blocked on Harvest futures. No clock decides a suspension. A clock bounds only waits on foreign futures. `executor::run_workflow_handler_cycle` applies this rule.

*Readiness rule.*

1. Poll the handler with the cycle's own waker. Catch a panic (issue #782). Poll inside `tokio::task::unconstrained`, so that the coop budget cannot decide when a ready tokio resource returns `Pending`.
2. `Ready`: the handler returned. The cycle completes or fails.
3. `Pending`, and a wake fired synchronously during the poll: a future is ready. Yield to the runtime and poll again. A `FuturesUnordered` that returns early after two self-woken children takes this path, so its other children still run. A wake from another thread after the poll does not count, because the poll window closes in one atomic step. A wake that tokio defers to the end of the task poll, such as `tokio::task::yield_now`, is not seen either. The cycle polls again however many times that takes, so a long but finite run of ready futures always completes. Only the deadlock timeout ends a run that never settles.
4. `Pending`, no wake, and a Harvest future is parked: the cycle suspends at once.
5. `Pending`, no wake, and no parked Harvest future: the handler waits on a foreign future, such as a raw `tokio::time::sleep`. The cycle polls again when that future wakes it.

*Parked Harvest future.* `WorkflowContext::has_parked_harvest_future` is true in two cases:

- A buffered command holds an open result channel. `WorkflowCommand::awaits_result` lists these variants. Its match is exhaustive, so a new variant must decide whether it parks.
- A `ParkToken` is held. These futures have no result channel. A forever park holds one: `continue_as_new`, the await of a cancellable timer (issue #768), and the fallback park after a dropped sender in mutex acquire and external await. A false `await_condition` also holds one.

The worker sends results only after it drains the cycle. A parked Harvest future therefore cannot resolve in the same cycle, and waiting longer cannot change the outcome.

*Deadlock timeout.* `executor::DEADLOCK_TIMEOUT` is 2 s. The clock starts at the first poll that does not suspend (step 3 or step 5). CPU time before that, such as a long replay, does not count. Step 4 never checks the clock. A cycle that has still not suspended when the clock expires returns `WorkflowOutcome::TaskFailed`. A future that wakes itself forever ends this way, even beside a parked Harvest future, so the cycle never suspends with a partial batch. The worker then does this:

- It discards the cycle's commands and appends no event. The run stays `RUNNING`.
- It re-pends the task under the claim fence (`queue::requeue_claimed_workflow_task_after_deadlock`). A dispatcher that lost its claim writes nothing.
- It waits 5 s, doubling per consecutive deadlock up to 300 s. Retries never stop, because a deadlock never fails the run. The strike count is per worker and expires after 600 s.

Keep `workflow_task_timeout` above `DEADLOCK_TIMEOUT`. A shorter body budget cancels the cycle first, and that path counts timeout strikes.

*Mixed waits.* When a Harvest future and a foreign future are both pending, step 4 applies. The cycle suspends and drops the foreign future. Do not race a foreign future against a Harvest future. A history recorded under the old 100 ms timer can hold commands that such a workflow now emits one cycle later. That run can block for non-determinism after the upgrade.

*Query replay.* `drive_query_replay` and `drive_query_replay_async` keep their own rule (issue #612). They stop at a foreign await instead of waiting for it.

*Proof.* The `executor.rs` tests `suspension_outcome_does_not_depend_on_step_duration`, `a_parked_harvest_future_decides_the_cycle_not_the_step_duration`, `foreign_await_past_the_deadlock_timeout_fails_the_task_not_the_run`, `harvest_parks_suspend_without_waiting_on_the_clock`, `a_wake_during_the_poll_is_polled_again_before_suspending`, `a_long_finite_run_of_ready_futures_is_polled_to_the_end`, `a_self_waking_future_beside_a_park_fails_the_task`, `cpu_time_before_the_first_foreign_wait_does_not_count` and `single_step_suspension_decides_in_under_100_ms`. Against Postgres: `panic_containment_tests::deadlocked_workflow_task_is_re_pended_and_the_retry_completes_the_run`.

**11. Retry budget per activity type (issue #1793)**

A retry policy limits the retries of one task. A retry budget limits the retries of one activity type in aggregate. It stops retries from multiplying the load on a dependency during a brownout. `retry_budget.rs` holds the bucket. `process_activity_task` in `worker.rs` holds the gate.

*Bucket.* Each worker process keeps one token bucket for each activity type. `RetryBudgetPolicy` sets three values:

| Field | Default | Meaning |
|---|---|---|
| `ratio` | `0.1` | Tokens that each first attempt deposits. |
| `max_tokens` | `10.0` | Capacity. The bucket starts full. |
| `min_retries_per_sec` | `1.0` | Tokens that time adds each second. |

*Rules.*

1. A claim with `attempt == 1` is a first attempt. It always runs. It deposits `ratio` tokens when it starts, that is when `ActivityStarted` is appended. Until then the deposit is pending, and no retry can spend it.
2. A claim with `attempt > 1` is a retry. An orphan re-claim is a retry too. A retry runs only if it can spend one token.
3. The bucket never holds more than `max_tokens`.
4. The gate applies only to a real call. A `CircuitOpen` short-circuit spends nothing. A half-open probe that is a retry is never deferred, because it is the breaker's recovery signal. A probe that is a first attempt still deposits.
5. An attempt that does not run settles its ticket without effect on the bound. A drop guard does this on every return before `ActivityStarted`: a rate-limit deferral, a no-op start or an error. A retry gets its token back, up to the cap. A pending deposit is dropped, because it never entered the bucket.

So the retries that run in a window of `T` seconds are at most `max_tokens + ratio × first_attempts + min_retries_per_sec × T`, where `first_attempts` counts only first attempts that started. The bound holds at every instant, not only on average.

*Deferral.* An empty bucket defers the retry. The worker calls `queue::defer_claimed_retry_for_budget`. That fenced write puts the row back to `PENDING`. It computes the new `scheduled_at` on the database clock, as the retry requeue does (issue #1389). It lowers `attempt` again and keeps `error` and `crash_strikes`. A deferral says nothing about crashes, so poison-pill quarantine still counts them. The write appends no event. A deferral of a rate-limited activity without a circuit breaker also refunds the claim-time rate-limit token.

The first delay is the time to the next refill token. Each later deferral gets the next slot, one refill interval later. A slot more than 60 s away is not reserved. That retry gets a random delay from 30 s to 60 s instead, so a large backlog does not wake at one instant. No delay is shorter than 50 ms. The worker computes the delay just before the write, so time spent on a pool connection is taken off. A write that arrives after its slot gets a new slot. A deferral that is not persisted gives its slot back. Deferred retries are not served in order. The next retry that finds a token runs.

*A deferred retry is never lost.* The row stays in the queue until a worker runs it. The deferral does not use an attempt and does not move the task to the DLQ. Only an activity timeout, or a cancel or reset of the owning run, can end a deferred retry. For example, a `schedule_to_close` deadline can pass during a deferral. The timeout scanner then records an ordinary `ActivityTimedOut` event.

*Starvation.* With `min_retries_per_sec = 0`, only first-attempt deposits refill the bucket. If no first attempts arrive, deferred retries wait until a timeout ends them or a worker restart refills the bucket. Keep the floor above 0 unless that is the intent.

*Configuration.* The budget is on by default. `WorkerConfig::with_retry_budget` takes a `RetryBudgetConfig`. `with_default` sets the policy for all types. `with_activity(name, policy)` overrides one type, and `None` turns the budget off for that type. `RetryBudgetConfig::disabled()` turns it off everywhere. An override for an unregistered name logs a warning. `GET /admin/config` reports the default policy and every override.

*Scope.* The state is in process, like the circuit breaker. N workers allow up to N budgets. The budget never touches the event log, so replay is unaffected. Local activities retry inline, outside the queue, so the budget does not gate them. The SQLite backend has its own worker and does not use this gate.

*Metrics.* The gauge `harvest.retry.budget.available{activity}` shows the tokens left. The registry publishes it under the bucket lock after every access, so a stale sample cannot overwrite a newer one. It does not follow the time refill between accesses. The counter `harvest.retry.budget.exhausted{activity}` counts deferrals. Prometheus exports the counter as `harvest_retry_budget_exhausted_total`. See [`telemetry.md`](telemetry.md#metric-catalogue-adr-0001-7).

**12. Adaptive concurrency limit per activity type (issue #1836)**

The slot tuner grows the worker slots when tasks wait. When a dependency is the bottleneck, more calls only add latency and errors. An adaptive limit caps the in-flight attempts of one activity type on one worker. The cap follows the handler latency and the retryable failures. It never reads a queue wait or a permit wait. `adaptive_limit.rs` holds the limit. `poll_once`, `consume_reference` and `process_activity_task` in `worker.rs` hold the gates.

*Policy.* `AdaptiveLimitPolicy` sets six values:

| Field | Default | Meaning |
|---|---|---|
| `min_limit` | `1` | Lowest cap. |
| `max_limit` | `200` | Highest cap. |
| `tolerance` | `1.25` | Latency inflation over the baseline at which the gradient starts to fall below 1. |
| `backoff_ratio` | `0.9` | Factor that an overloaded window applies to the cap. |
| `error_threshold` | `0.05` | Share of retryable failures above which a window is overloaded. |
| `probe_interval` | `1000` | Samples between two baseline probes. |

*Rules.* The limit collects samples in windows of about one cap. The cap moves once per window.

1. The baseline is the lowest window mean latency since the last probe.
2. The gradient is `tolerance × baseline / mean latency`, clamped to the range from 0.5 to 1. The cap moves 20 % of the way to `cap × gradient + 4`.
3. A window is overloaded when the retryable failures pass `error_threshold` of its completions. An overloaded window cuts the cap by `backoff_ratio`. A rare failure is noise and does not cut the cap.
4. A success is an answer. A timeout is a retryable failure, because a hung dependency is overload. An attempt that ends after its deadline is a timeout, even when the handler returns before the worker sees the lost claim. The check compares the attempt budget, `deadline - started_at` on the database clock, with the monotonic time since the claim, so a host clock skew cannot change it. A resume after a pause can move `schedule_to_close_at` forward while the attempt runs. So a late attempt with that deadline reads the current one from the task row. A heartbeat timeout fires earlier. So after a cancel, and for every task with a heartbeat timeout, the worker also reads the timeout error that the scanner writes to the task row. A sealed transactional success held its claim when it committed, so it is never a timeout. A non-retryable failure, a panic, a WASM module or runtime fault and any other cancelled attempt give no sample. A panic or a WASM fault gives no sample even when it ends past the deadline.
5. A window that used less than half of the cap does not move it.
6. After `probe_interval` samples, the next window that is not overloaded starts a probe. The cap drops to 4, or stays lower, and the baseline is cleared. Answers from attempts that started before the probe do not count. Their failures still count, but they cannot close the probe window. The probe window ends with its first answers and sets a fresh baseline at a low concurrency. Then the cap returns to its value from before the probe.

Against a dependency whose latency grows in proportion to the concurrency above a knee, the cap settles at `tolerance × knee + 4`. A new type starts at 4, clamped to `[min_limit, max_limit]`.

*Why not plain Gradient2.* Gradient2 compares the latency with a smoothed long-term average. Under steady load the average catches up with the latency, and the cap grows again. The cap ratchets up without bound. A probed minimum does not drift. The simulation tests fail when the baseline follows the window mean.

*Gates.*

- The claim skips a type at its cap. `Worker::claim_exclusions` adds each saturated type to `$6` of the claim query, with `queue::SATURATED_ACTIVITY_MARKER` in front. A separate gate reads the marked names. Unlike the ineligible-activity gate, it also applies to a row with `required_capabilities`. `Worker::new` rejects a registered activity name that starts with the marker. The tasks stay `PENDING` for another worker or a later poll. When no type is saturated, the check reads one atomic and takes no lock. While a type is at its cap, or after a claim skipped one, a freed slot wakes the idle poll loop as a freed dispatch permit does (issue #1787). Otherwise the backlog would wait a full poll interval after each batch. Under a dispatch channel, the by-id claim skips a saturated type too. Its reference then returns after the limit delay, one to two baselines, instead of the gate backoff. A freed slot cannot wake a released reference.
- A claim can still race past the cap, for example when two pollers claim at once. `process_activity_task` then takes a slot after the circuit breaker and before the retry budget. At the cap, it defers the row with `queue::defer_claimed_retry_for_budget`. The deferral uses no attempt and appends no event. A deferral of a rate-limited activity without a circuit breaker also refunds the claim-time token. The delay is one to two baselines, from 50 ms to 5 s. The counter `harvest.activity.concurrency_deferred` counts these deferrals.
- A circuit short-circuit and a half-open probe take no slot.
- The worker frees the slot after the handler returns and the retry policy loads. Any return before that point frees it without a sample.

*Configuration.* The limit is off by default. `WorkerConfig::with_adaptive_limit` takes an `AdaptiveLimitConfig`. `with_default` sets the policy for all types. `with_activity(name, policy)` overrides one type, and `None` turns the limit off for that type. An override for an unregistered name logs a warning. `GET /admin/config` reports `adaptive_limit_default` and `adaptive_limit_overrides` from the `WorkerConfig`. An embedder who builds the `HandlerRegistry` directly must also call `HandlerRegistry::with_adaptive_limit`, as for the retry budget. The operator guide is [`runbooks/activity-concurrency-limit.md`](runbooks/activity-concurrency-limit.md). The example `adaptive_concurrency_limit` shows the cap against a simulated dependency.

*Composition.* The limit, the retry budget and the circuit breaker are independent. The limit caps concurrency. The budget caps retry rate. The breaker stops calls to a failed dependency. The static `max_concurrent` cap is fleet-wide and still applies.

*Scope.* The state is in process and per worker. N workers allow up to N caps. The limit never touches the event log, so replay is unaffected. Local activities and the SQLite backend do not use it. The limit suits request and response calls. A long activity gives few samples, so its cap moves slowly. Each probe drains the in-flight attempts down to 4, so at a high cap a probe costs some throughput. Raise `probe_interval` to probe less often.

*Metrics.* Three gauges, each labeled by `activity`: `harvest.activity.concurrency_limit`, `harvest.activity.concurrency_in_flight` and `harvest.activity.latency_baseline_seconds`. The registry publishes them under its lock after every change. A call that changes nothing publishes nothing. The counter `harvest.activity.concurrency_deferred{activity}` counts deferrals. Prometheus exports it as `harvest_activity_concurrency_deferred_total`. See [`telemetry.md`](telemetry.md#metric-catalogue-adr-0001-7).

### Terms

A **decision partition** is a fixed hash bucket of executions inside one
shard database, with one owner at a time.
[ADR 0009](adr/0009-decision-owner.md) records it. The glossary of shard
and owner terms is in [`sharding.md`](sharding.md#glossary).

### Sharding

Harvest can spread workflow state across N independent Postgres databases. A single workflow's event log, task queue rows, timers, signals, and DLQ entries all live on the same shard, so per-workflow ACID guarantees are preserved without cross-shard transactions. An operator can move a quiescent workflow to another shard (`shard_rebalance/`, issue #964). A running workflow does not move. See [`sharding.md`](sharding.md#shard-rebalancing--migrating-quiescent-workflows-issue-964).

Key mechanics:

- **Shard identity is embedded in `ExecutionId`.** `ExecutionId::new_for_shard(ShardId)` writes the shard number into the UUID's first two bytes; `ExecutionId::shard()` reads it back. Any caller holding an `ExecutionId` can route to its origin shard in O(1) with no directory lookup. `ExecutionId::new()` emits the `ShardId::UNENCODED` sentinel (`0xFFFF`) which `ShardRouter` resolves to the configured default shard — that keeps tests and replay harnesses working and gives a safe fallback for pre-sharding rows. After a rebalance, the sealed row on the origin shard forwards to the new shard (issue #964). After a shard is removed, `ShardRouter::with_shard_forwards` does the forwarding.
- **`ShardRouter` picks the initial shard for a new workflow** using `seahash` rendezvous hashing over `readable_shards`. The hash is stable across process restarts so outbox retries are idempotent even when `writable_shards` is being widened or narrowed; picks outside `writable_shards` are re-hashed on the writable subset.
- **`ShardedDbPool` is a `BTreeMap<ShardId, DbPool>`** with `pool_for(ShardId)`, `pool_for_execution(ExecutionId)`, `iter_shards()`, and a `single(pool)` helper. Single-shard deployments use the `single` shape — it's semantically identical to the pre-sharding runtime and requires no config change.
- **Backward compatibility.** Existing deployments see zero behavior change. The plugin wires a `ShardRouter::single()` and `ShardedDbPool::single(existing_pool)` by default; the `shard_id` column on `harvest_workflow_executions` is retained for observability and is derived from `exec_id.shard()`.

Operational "add a shard" procedure (new workflows only):

1. Provision a new Postgres database and run `diesel migration run` against it.
2. Add the new shard to `readable_shards` and keep `writable_shards` pointing at the existing shards. Restart the plugin — the router can now resolve ids that encode the new shard, even though nothing writes there yet.
3. Run `harvest shard health --candidate-shard <id>` or `GET /admin/shards/health?candidate_shard=<id>` and wait for `readiness: "ready"`. `degraded` rows include machine-readable `reason_codes`; `unavailable` rows keep reachable shards visible while naming the broken shard.
4. Add the new shard to `writable_shards`. New workflows begin landing on it via rendezvous hash. In-flight workflows on the old shards continue to drain through their own worker tasks. A start checks the reuse policy on its hashed shard only. So a key that now hashes to the new shard can start a second live run while its earlier run is still live on an old shard. Signal-with-start and update-with-start scan each shard for the live run, so they do not duplicate it. The SQLite slot fleet has the same gap when its slot count is widened. Issue #3153 tracks the fix.
5. **Verify coverage rather than assuming it** (issue #961): confirm the worker's *effective* `shard_assignments` includes the new shard (`GET /api/harvest/admin/config` → `worker.shard_assignments`; an empty `shard_assignments` in config resolves to "every shard this process has a pool for"), confirm `harvest_shard_dispatched_total{shard="<id>"}` is non-zero once work lands there, and confirm `harvest_shard_stranded_pending{shard="<id>"}` stays at `0`. A writable shard with pending work and no live poller is what the `harvest_shard_undrained` starter alert fires on.

For Kubernetes probes, use `/api/harvest/health/live` and `/api/harvest/health/ready`. The readiness probe also honors `require_shard_readiness`. See [`operations/kubernetes-probes.md`](operations/kubernetes-probes.md). `/api/harvest/health` is liveness-style by default. To make it fail with `503` when writable shard readiness is not `ready`, configure `[harvest.readiness] require_shard_readiness = true` or set `AUTUMN_HARVEST_READINESS__REQUIRE_SHARD_READINESS=true`.

Current implementation scope: `ExecutionId`/`ShardId` encoding, `ShardRouter`, `ShardedDbPool`, shard-aware start/read paths in the plugin, `WorkerConfig.shard_assignments`, and shard health readiness for worker/scheduler rollout coverage. **Per-shard worker poll loops, per-shard background control loops, and per-shard scheduler ticks with DAG→shard pinning all ship** (issues #522 / #796 / #1157 / #797, reconciled and closed by #961):

- **Worker poll loops are per-shard.** `Worker::run_multi_shard` runs one claim attempt per assigned shard per tick with a rotating start index, so a deep backlog on one shard cannot starve dispatch on another (round-robin, a stronger equal-share guarantee than #515's per-queue weights, and it composes with them since queue weights decide *which row* within a claimed shard). Each shard also gets its own LISTEN/NOTIFY listener, fleet registration, heartbeat and drain.
- **A worker runs up to `max_concurrent_claims` claims at once** (default 2). The poll loop is the leader. Up to `max_concurrent_claims - 1` follower claim loops run beside it on both loop shapes. A follower claims only after a sibling claim succeeds, and it stops at the first empty claim. With batch claims, a follower also needs half a batch of free permits. When it stops for permits, it makes the leader poll once more. See `docs/design/DESIGN-claim-concurrency.md` and `docs/performance-claim-demand.md`.
- **Claim slots cap the claims that run at once on one shard, across the fleet** (`claim_slots_per_shard`, off by default). A claim first takes one of N transaction-scoped advisory locks of its `harvest_task_queue` table. Shards that share one database share the slots. A claim that gets no slot sends no claim statement, and its loop tries its next shard. See `docs/design/DESIGN-2421.md` and lock-order row 20.
- **A batch claim takes up to `claim_batch_max` rows in one statement** (on by default; `with_claim_batch_max(1)` turns it off). Its text derives from the window form: `seek_candidate` locks up to 2, 4 or 8 rows, and `candidate` keeps them in claim order up to the second row with a concurrency key or a rate-limit key. Each row passes the post-claim rechecks of a single claim. A claim loop takes every free permit of each kind first, up to the batch cap. Queue weights, fairness keys, priority ageing, owned workflow claims, adaptive limits, cost holds and dispatch channels keep one row per claim. A poll holds one permit per row across its claim. The slot gauges, the slot tuner and the fleet heartbeat leave those permits out of the slots in use (`slot_tuner::PollHeldPermits`). See `docs/performance-claim-batch.md` and `docs/operations/claim-batch.md`.
- **A claim of one row sends a lean claim statement first** (`claim_lean`, on by default). A batch claim sends none, so a claim loop sends it only for a claim of one row. The lean text derives from the window form of issue #2680 and drops the nodes of concurrency keys, rate limits, build pins and capability requirements. It is exact for a seek window of plain rows. When its window holds a row and it locks none, it claims no row and changes no row, and the claim sends the unchanged window form in the same transaction. Each claim loop then sends the window form first for its next claims. Each flag adds 4 claims to that skip, up to 64, and each lean claim takes 1 claim off it. A loop holds one skip per shard and per claim kind, and per queue with queue weights. Ageing claims, fair claims, batch claims, claims of one named row and owner takes send no lean statement. See `docs/operations/claim-lean.md`.
- **A decision starts its plain activities itself** (`eager_activity_start`, on by default). The transaction of the decision writes the row as `RUNNING` at attempt 1 and appends `ActivityStarted`. The worker runs the body after the commit, with no claim, no `NOTIFY` and no start transaction. A row that needs a gate of the claim goes to the queue. `eager_start::StartNeeds` holds that rule for Postgres and SQLite. On Postgres, a permit reserve always leaves a slot to the claim loops, and the park of the decision checks its claim. One value owns each row until its body runs, and its drop gives the row back. A SQLite cycle starts at most the one task that its next claim would take. See `docs/operations/eager-activity-start.md` and `docs/design/DESIGN-eager-activity-start.md`.
- **`shard_assignments` defaults to "auto"** (issue #961). An **empty** `shard_assignments` means "cover every shard this process has a pool for" — resolved by `builder::resolve_shard_assignments` at the two choke points where the pool is final: `HarvestRunner` (right after it installs the sharded pool, so its coverage warning sees the effective set) and `Worker::new`. Resolution is deliberately **not** applied in `From<WorkerConfig> for WorkerRuntimeConfig` — the runner assigns `sharded_pool` *after* that conversion, so resolving there would see no pool and accomplish nothing. It is idempotent, so double-application is harmless. Setting an explicit list is never widened, so one-worker-process-per-shard deployments still narrow deliberately; `HarvestRunner` emits a `tracing::warn!` naming any writable router shard the worker does not cover. With **no** sharded pool the list stays **empty** — there is no shard identity to resolve, and fabricating a `[ShardId(0)]` would assert a shard number the process never established (the write-side twin of issue #1150, whose read-side consumers all normalise an empty array as "covers whatever shard the row was read from"). A single-shard deployment is therefore byte-for-byte unchanged, and its dispatch stays visible on `harvest.queue.dispatched{queue}` (#515); the per-shard `harvest.shard.dispatched{shard}` counter is emitted only when the worker actually has a shard identity.
- **Background control loops are per-shard.** Timeout/SLA enforcement, poison-pill reclaim, pause auto-resume, session-slot reconciliation, audit export (issue #1269, its own dedicated task since it split off the timeout loop), and the external signal/cancel outboxes each run against every assigned shard. Across replicas, a lease in `harvest_scanner_leases` elects one replica per shard to run the timeout pass (issue #1795). The same lease elects one reader per shard for each database gauge sampler (issue #2679). The other loops still run on every replica.
- **Scheduler ticks are per-shard**, and #350's HA `fire_claim_token` exclusivity holds **per shard by construction** — the claim is a row-level `UPDATE` and each `harvest_schedules` row lives in exactly one shard database, so no shard-scoped claim column and **no migration** is required. A schedule's home shard is deterministic: DAGs route through `pick_for_dag` (rendezvous), non-DAG schedules through the router's default shard, and `scheduled_fire_exec_id` encodes it into the fired `ExecutionId` on both the main dispatch path and the buffered-run drain. Colocated shards (one pool for two shard ids) share one `harvest_schedules` table. A shard does not collect or fire a DAG row that another shard on its pool owns (issue #2405).
- **Coverage is observable.** `harvest.shard.dispatched{shard}` reports the live per-shard dispatch split (the shard-dimension twin of `harvest.queue.dispatched{queue}`), `harvest.shard.stranded_pending{shard}` reports claimable work on a shard with no live poller, and shard health surfaces a `no_live_worker` reason code.

---

**13. LLM budgets per run and per tenant (issue #1997)**

An agent loop can spend without limit. A budget caps the LLM tokens or the cost of one run, or of one tenant in a rolling window. `llm_budget.rs` holds the rule and the spend read. An LLM step calls `ActivityContext::check_llm_budget` before its model call, and records the call with `ActivityContext::record_llm_call` (issue #1996) after it.

*Declaration.* The caps are on `QuotaPolicy`, so a budget reuses the quota key, the `quota_key` column and the quota rule. `max_run_llm_tokens` and `max_run_llm_cost_usd_micros` cap one run. `max_tenant_llm_tokens` and `max_tenant_llm_cost_usd_micros` cap one `(workflow type, quota key)` pair in `tenant_llm_window_secs`, one day by default. Cost is in millionths of a US dollar, as in the cost ledger. The LLM caps do not change admission: `has_any_cap` stays false for a policy with only LLM caps. A policy with only run LLM caps does not use the key, so a start does not resolve or check it (`uses_key`). The macro rejects a zero window, and the builder raises it to one second.

*Ledger.* The budget sums the agent cost ledger, `harvest_llm_ledger` (issue #1996, `llm_ledger.rs`). The engine writes one row per recorded call when the attempt completes. A call in an attempt that fails or times out is not counted. The run spend reads the rows of the run by the ledger key. The tenant spend joins each row to its run for `(workflow_name, quota_key)`. A row is never newer than the end of its run, so only a run that is active or ended in the window can hold a row in the window. `idx_harvest_we_llm_tenant` (migration `20261013032315`) finds those runs. The end time of a run comes from the worker clock, and `recorded_at` from the database clock. So the run bound starts one hour before the window, and a worker clock that trails the database by up to an hour drops no spend. The covering index `harvest_llm_ledger_run_recorded` (migration `20261120174554`) then reads the rows of each run in the window, from the index only. A run in a shard move counts on one shard only, as in the usage report: the staged `MIGRATING` copy does not count, and the sealed `MIGRATED` source counts until the move is `DONE`.

*Rule.* An LLM step calls the check before its model call. With no LLM cap, the check returns at once and reads no row. Otherwise one query reads the run spend and the tenant spend. The sums are `NUMERIC`, clamped to the `BIGINT` range. The first cap whose spend is equal to or above it refuses the step, in the order run tokens, run cost, tenant tokens, tenant cost. The refusal is a non-retryable failure of type `LlmBudgetExceeded`. Its details name the resource, the cap and the spend. `LlmBudgetExceeded::is_refusal` tests the error type, and `LlmBudgetExceeded::from_error` reads the details. A failed read fails the step as the retryable `LlmBudgetCheckFailed`. The metric is `harvest.quota.rejected{workflow, resource}`.

*Limits.*

- The cap is soft. The last step that passes can pass the cap by its whole usage, and steps that run at the same time can all pass the check.
- A run is one execution. A continue-as-new, a reset, a fork or a workflow retry starts its run caps from zero. A reset fork keeps the key of its source, so its steps count for the same tenant.
- A key that does not resolve fails open for the tenant caps. The run caps still apply. The rows of a run count for its tenant once its key is set. A run that starts before its type has a policy has no key, and `quota_reconcile` sets it only while the run is `RUNNING` or `PAUSED`. A run that ends before that never counts, so the tenant caps have a gap of one reconcile pass after a policy rollout.
- The scope is shard-local, as for quota.
- Keep retention longer than the window, because the ledger rows go with their run.
- The check reads the policy in its own process. Register the workflow type on each worker that runs its LLM steps. A worker without it passes the check and logs one warning for each type.
- A check with a tenant cap reads the runs of the tenant that are active or ended in the window, and their ledger rows. A tenant with many calls a day pays for that on each step. A policy with only run caps skips that read.
- A step that does not call the check is not budgeted. A local activity has no database in its context, so the check always passes there.
- The SQLite backend reads the spend from its own ledger when it claims an activity. The check then compares that snapshot with the caps.
- A refused step is not parked: parking needs a wake when the window moves.

*Limiter.* No limit is keyed on tokens. `adaptive_limit.rs` (decision 12) is the current limiter. A token-keyed limit must build on it, after the assay #14 apparatus grades that design. See `docs/design/DESIGN-1997.md` §0.5.

## Module Guide

| Module | Phase | Purpose |
|--------|-------|---------|
| `types.rs` | 1 | Newtypes: `WorkflowId` (String), `ExecutionId` (Uuid v4), `ActivityExecId` (Uuid v4), `TimerId` (String), `WorkerId` (String) |
| `error.rs` | 1 | `HarvestError` (thiserror), `HarvestResult<T>`, `TimeoutType` enum |
| `policy.rs` | 1 | `RetryPolicy`, `TriggerRule`, `Schedule`, `TaskStatus`, `compute_retry_delay` |
| `event.rs` | 1 | `WorkflowEvent` enum (adjacently-tagged serde), `type_name()`. Variants added in issue #140: `UpdateAdmitted`, `UpdateCompleted`, `UpdateFailed`. `SideEffectRecorded` + bounded `SideEffectKind` enum added in issue #384 (deterministic primitives). `ExternalCancelRequested`, `ExternalCancelDelivered`, `ExternalCancelFailed` added in issue #492. `WorkflowStarted` gained two additive optional fields in issue #488: `last_completion_result: Option<serde_json::Value>` and `last_error: Option<String>` (both `#[serde(default, skip_serializing_if = "Option::is_none")]`, frozen at schedule-fire time). `ExternalSignalRequested` gained an **additive** optional `idempotency_key: Option<String>` field in issue #521 (no new variant). |
| `context/` | 1+2 | `WorkflowContext` (replay, suspension, version gate, timers), `ActivityContext` (heartbeat channel, cancellation) |
| `cancellation_scope.rs` | 3 | `CancellationScope` (group cancel of the activities, timers and children a body starts) and `ctx.non_cancellable` (a block that defers a workflow cancel). Issue #1984; design in `docs/design/DESIGN-1984.md` |
| `info.rs` | 1 | `WorkflowInfo`, `ActivityInfo`, `WorkflowHandlerFn`, `ActivityHandlerFn` type aliases |
| `builder/` | 1 | `HarvestBuilder` (fluent), `WorkerConfig` (queues, concurrency, timeouts) |
| `prelude.rs` | 1 | Core glob re-export surface including macros |
| `schema.rs` | 1 | Diesel `table!` macros, one for each table (includes `harvest_build_policies`, `harvest_build_compat`) |
| `tx_pipeline.rs` | 3.x | A transaction whose `BEGIN` shares a round trip with its first reads. `TxStart` opens it, and `finish` or `discard` ends it. Only reads and row locks go out with `BEGIN`, and `COMMIT` goes out alone. `formal/verus/src/tx_pipeline.rs` proves that it stays atomic. A fresh workflow start uses it too: `execution/start_pipeline.rs` sends the run, its event and its first task in one pipeline. See `docs/performance-decision-round-trips.md` and `docs/performance-workflow-start-round-trips.md`. |
| `cached_stmt.rs` | #2651 | Keeps a constant-text statement prepared. Diesel sends every `sql_query`, every DSL `UPDATE`, every batch insert and every statement with a `sql::<T>()` fragment unnamed, so Postgres parses and plans it on each call. `CachePreparedDsl::cache_prepared` marks one statement as safe to cache, keyed by its text. `ConstSql` and `const_sql!` are a constant fragment that keeps its statement cacheable. A marked statement must come from a small fixed set of texts and must name its result columns |
| `table_split.rs` | #2492 | Splits a table over 32 columns into a core and an extension `table!` (`<table>_ext`, same `#[sql_name]`). Bridges them, so one statement reads, filters, inserts and updates both: `split_table!`, `Ext`, `SetExt`, `split_queryable!`, `split_insertable!`. Used by `harvest_workflow_executions`, `harvest_task_queue` and `harvest_schedules` |
| `models.rs` | 1 | `Queryable`/`Selectable` read structs and `Insertable` `New*` write structs for the tables in `schema.rs` |
| `schedule_override.rs` | 3.x | Operator overrides for code-declared schedules: DAGs (issue #2385) and workflow schedules (issue #2386). `ScheduleOverrides` is applied to the DAG catalog and the workflow schedules once per scheduler pass. Also `ScheduleOverridePatch` (tri-state merge), `update_dag_override`, `clear_dag_override`, `load_overrides`. It re-exports the workflow merge rules from `schedule_patch.rs`. Precedence: override, then code. `ensure_dag_schedule` and `scheduler::update_code_declared_workflow_schedule` apply it, so no API path undoes it. |
| `schedule_patch.rs` | 3.x | `WorkflowSchedulePatch` and the workflow override rules: `merge_workflow_fields`, `effective_workflow_schedule`, `validate_effective_workflow`. It has no database code, so the SQLite backend applies an override with the same rules (issue #2390). |
| `run_defaults.rs` | 3.x | Operator overrides of the per-type `sla`, `execution_timeout` (issue #2387), `chain_execution_timeout` (issue #2406), concurrency `limit` (issue #2407) and quota admission caps (issue #2408). It also overrides three workflow retry fields (issue #2409). `RunDefaultsCache` is the in-process copy that every start path and the failure path read with no query. `HandlerRegistry::apply_run_defaults` applies it, `HandlerRegistry::chain_execution_timeout` resolves the chain cap, `HandlerRegistry::concurrency_policy` resolves the concurrency policy, `current_quota_policy` applies the quota caps inside `enforce_quota_admission`. `current_retry_policy` applies the retry fields inside `persist_workflow_failure`. A refresh loop reloads the cache after `RUN_DEFAULTS_TTL`. Also `update_run_default_override` (tri-state merge), `recompute_in_flight_sla` (opt-in, moves `sla_deadline_at` only) and `raise_waiting_concurrency_caps` (raises the stored cap of the live task rows, never lowers one). `raised_concurrency_limit` is the target of a raise, and the SQLite raise uses it too. Precedence: override, then code, then the start clamps. For the retry fields: a schedule's own policy, then the override, then the stored policy of the run, then the fleet ceiling. See `workflow_retry.rs`. |
| `workflow_retry.rs` | 3.x | The operator override of a workflow retry policy (issue #2409). `RetryLimits` holds `max_attempts`, `initial_interval` and `max_interval`, and `RetryLimitsPatch` is its tri-state change. `RetryPolicySource` says who chose the stored policy of a run. A schedule's own policy carries `_harvest_retry_source` in the stored JSON, and it wins over an override. Each schedule path calls `schedule_retry_policy` or `schedule_retry_value`. Each decode of the stored JSON calls `decode_stored`. `retry_override_guard` checks both. |
| `store.rs` | 2 | Event store and read helpers: `append_events`, `load_history`, `load_history_since` (delta load for cache-hit path, issue #235), `load_timestamped_history` (read-only, undecoded, `(timestamp, WorkflowEvent)` rows ordered by id — issue #739), `events_to_rows` with sequential event IDs, `load_workflow_children` for parent -> child operator queries |
| `timeline.rs` | 3.50 | Per-execution timeline read model (issue #739): pure `db`-free `derive_timeline(...) -> Timeline`; `Timeline`/`TimelineStep`/`TimelineRollup`/`SlowestStep`/`StepKind`/`StepOutcome`/`TimelineEventRow` (re-exported from `lib.rs`). Reconstructs a run's wall-clock breakdown (per-step wait/exec split where derivable, busy/wait totals, slowest step) purely from recorded `harvest_events` timestamps. No new event variant, no migration, no write path. Route `GET /workflows/{id}/timeline`. |
| `stall_diagnosis/` | 3.51 | Per-execution stall diagnosis — the pure root-cause classifier (issue #809): `ExecutionHealth`, the discriminated `BlockedOn` enum, `PendingActivityFacts`/`ExternalHandoffFacts`/`PendingChildFacts`/`AwaitedSignalFacts`/`PendingTimerFacts`/`WorkflowTaskFacts`/`ReplayWaitFacts`/`NdBlockFacts`/`DiagnosisInputs`, `classify_pending_activity`, `classify_execution`, `classify_workflow_task`, `workflow_task_hard_impediment`, `workflow_wake_was_missed`, `activity_precedence`, `summarize`, `TIMER_OVERDUE_GRACE_SECONDS` (all re-exported from `lib.rs`). No `db` feature, no DB access, no event variant, no migration. Route `GET /workflows/{id}/diagnose`. |
| `replay/` | 2 | Deterministic replay engine: `HistoryMatcher` walks event history, detects non-determinism. One file for each concern (issue #2875) |
| `activity_scan_index.rs` | 2 | The position index of the terminal scans in `replay/`. The activity scan uses it (issue #2330). The timer fire, child terminal and external stash scans use it too (issue #2338). A scan reads only the positions that can change its result, so a fan-out replay is not quadratic |
| `executor.rs` | 2 | Workflow executor: `run_workflow` drives replay + live execution, detects suspension by readiness (issue #1797) |
| `queue/` | 2 | Postgres task queue, one file for each concern (issue #2880): `enqueue`, `claim` (FOR UPDATE SKIP LOCKED), `complete`, `fail` |
| `notify.rs` | 2 | LISTEN/NOTIFY wrapper: `QueueListener` and the other `*Listener` types (async LISTEN), the `notify_*` functions and the per-pool `NotifySink` (pg_notify), channel naming. `sslmode=require` selects verified TLS (issue #1717). Wakes for appends and enqueues go after commit, from a per-pool sender on its own connection (issue #1796). |
| `dispatch.rs` | 3.x | Task dispatch channel seam (issue #1312): `TaskDispatch` trait (`publish`/`next`/`ack`/`release`/`maintain`), `DispatchHint` (task id, queue, `scheduled_at`, priority, shard), `DispatchLease`, `DispatchMaintenance`, `DispatchSettings` (`poll_interval`, `reconcile_interval`, `reconcile_batch`, `release_backoff_cap`) and the process-global `install`/`installed`/`uninstall`. The channel carries references to claimable `harvest_task_queue` rows; Postgres stays the source of truth, and a worker still claims the named row with the full claim predicate. It is a latency and throughput optimization, never a durability store: the worker's reconcile sweep republishes every due `PENDING` row the channel does not hold. No new event variant, no migration. The Redis Streams implementation lives in `autumn-harvest-redis`; see [`docs/operations/redis-dispatch.md`](operations/redis-dispatch.md). |
| `worker/` | 2 | Worker runtime, one file for each concern (issue #2833). The first line of each file says what it holds. leader poll loop plus `max_concurrent_claims - 1` follower claim loops, semaphore-bounded concurrent dispatch, graceful shutdown. In owner mode, one owner decider per database takes the workflow tasks of its partitions, in claim order (issues #2255, #2308). Where a decider runs, the claim loops claim activities only. A decider runs only where an owner wake task runs. A worker with queue weights, fairness keys or priority ageing runs no decider. |
| `workers/` | 4 | Worker fleet registry, one file for each concern (issue #2903). The first line of each file says what it holds: `register_worker`, `heartbeat_worker`, `transition_status`, `list_workers`, `get_worker`, `fleet_health`, `spawn_worker_heartbeat`. Issue #1815: `upsert_worker_task_stats`, `load_live_worker_task_stats` (all cohorts, or one), `worker_cohort`, `prune_worker_task_stats`, `run_outlier_tick` |
| `worker_outlier.rs` | 4 | Per-worker gray-failure detection (issue #1815): `TaskOutcomeWindow` (rolling task outcomes), `WorkerTaskStats`, `detect_outliers` / `detect_outliers_in_cohorts` / `outlier_dimensions` against the peer median, `OutlierConfig` |
| `heartbeat.rs` | 2 | Batched heartbeat flusher: debounced channel receiver, last-write-wins timestamp + checkpoint payload DB update. Issue #1788: each flush has a bounded pool acquire; a failed flush keeps its payload for the next tick and increments `harvest.heartbeat.flush_failed`. |
| `timeout/` | 2 | Timeout enforcement scanner: start-to-close, schedule-to-start, heartbeat timeout queries, and workflow execution timeouts (`enforce_workflow_execution_timeouts`, issue #243) |
| `scanner_lease.rs` | 5.x | Per-shard scanner election (issue #1795): `ScannerConfig`, `ScannerCoordination`, `ScannerLease` (`try_acquire`/`release` on `harvest_scanner_leases`), `ScannerRole`, `jittered_interval`, `effective_lease_ttl`. A load control, not a fence. A failed lease query fails open. |
| `gauge_election.rs` | 5.x | One elected reader per shard for each database gauge sampler (issue #2679): `GaugeSampler`, `GaugeElection`, `GaugeSlot`, `gauge_lease_key`. The leader writes its read to `harvest_gauge_samples`. The others use the row. Every worker still emits each gauge. A missing or old row fails open. |
| `decision_owner.rs` | 5.x | Fenced owner lease of each decision partition (issue #2251, ADR 0009): `DecisionPartition` (512 per database, `seahash` of `workflow_id`), `OwnerEpoch`, `OwnerHolder`, `OwnerLeaseTtl`, `OwnerTenure`; `acquire`, `renew_all`, `release_all`, `fence`, `expire_all` on `harvest_decision_owner`; the task-local pin of a decision (`scope_decision`, `pin_decision`) and the worker's `OwnedPartitions`. `next_epoch` and `fence_passes` have Verus proofs. Issue #2252 adds owner mode: `enable_owner_mode`, `disable_owner_mode`, `read_owner_mode`, the per-database `OwnerLoop`, the balance policy `plan_balance` and the `OwnedClaim` that the claim splices in. Issue #2253 adds owner wakes (`enable_owner_wakes`): a foreign write wakes the owner of its partition after it commits. Issue #2255 adds `StartFence`. It records the DR generation row that a start fence took. An append in `fenced_scope` skips its generation check only for that row. Issue #2296 adds `acquire_many`. It acquires a batch of owner rows in one transaction and returns `Acquisitions`. |
| `group_commit.rs` | 5.x | Group commit of one decision partition (issue #2256, ADR 0009 decision 14). `GroupCommit` keeps one lane per shard and partition with `width` slots. Waiting decisions of one tenure share one transaction, one fence, and a savepoint each. Results go out after the commit. Verus proves the kernels `accepts` and `acknowledges`. A property test checks `plan_batch` against the Verus spec `plan`, and `dst::group` simulates the lane. No worker path uses it yet (issue #2318). See [`DESIGN-2256.md`](design/DESIGN-2256.md). |
| `cache.rs` | 2 | LRU workflow state cache: bounded capacity, access-order eviction. `CachedWorkflowState` holds `events: Vec<WorkflowEvent>` + `next_event_id: i32` for delta-load support (issue #235). An entry can also hold a `ResidentWorkflow` (issue #1798). |
| `owner_disk_cache.rs` | 5 | Owner-local disk cache (issue #2258, ADR 0012), behind the `owner-disk-cache` feature. One sealed SQLite file per partition, with validity stamps, purges, a reconcile pass and the wipe. Issue #2260 adds the sealed entity projection table. |
| `entity_sql.rs` | 5 | Read-only SQL over the state of one keyed entity (issue #2260, ADR 0012 amendment), behind the `owner-disk-cache` feature. `run` copies one snapshot into a fresh in-memory SQLite database and runs the user query under an authorizer, a step budget and a row cap. `Worker::query_entity_sql` calls it. |
| `resident.rs` | 3.x | Resident workflow state (issue #1798): keeps a suspended handler future and its context between decisions. A warm decision sends the new results to the parked future instead of replaying history. A join of activities stays resident across partial results, and the open activities wait again (issue #2008). Accepts only suspensions and deltas that it resolves exactly as a cold replay would; anything else declines to a cold replay. The worker records the outcome of each decision in `harvest.workflow.resident` (issue #2007). |
| `dlq.rs` | 2 | Dead letter queue: `DeadLetterEntry` builder, move-to-DLQ on retry exhaustion |
| `durable_promise.rs` | 3.x | Durable promises (issue #1985): `PromiseId` (token `<execution-id>/<key>`), `PromiseSettlement`, `PromiseRejected`, `DurablePromise` (`wait`, `wait_timeout`); DB-gated `resolve`/`reject`. A promise is a signal named `harvest.promise:<key>`, with the same string as its idempotency key, so the first settlement wins. `ctx.promise`/`ctx.new_promise` record the token in a `SideEffectRecorded` event. No new event variant, no migration. See [`durable-promises.md`](durable-promises.md). |
| `pool.rs` | 2 | Separate DB pool config: web pool + worker pool with shared ceiling, minimum guarantees. Issue #1788: `engine_pool` / `with_engine_timeouts` set deadpool timeouts and per-role (`DbRole`) Postgres session timeouts; `acquire` is a bounded acquire that returns `HarvestError::PoolAcquireTimeout`. See [`docs/operations/postgres-timeouts.md`](operations/postgres-timeouts.md). |
| `entity.rs` | 3.x | Keyed entity (issue #1975, [ADR 0006](adr/0006-keyed-entity.md)): `Entity::new(ctx, checkpoint).run(handler)`, `EntityMessage`, `EntityCheckpoint`, `EntityStats`. Sugar over a workflow: the key is the `workflow_id`, an operation is a `harvest.entity.op` signal, and the queries `harvest.entity.state` / `harvest.entity.stats` read committed state. One loop runs one handler at a time. Each checkpoint decision is a recorded side effect, so replay takes it at the same op. Waiting ops ride in the continue-as-new input while it fits the workflow input cap. The crate-private `WorkflowContext::history_policy`, `continue_as_new_input_budget` and `loaded_history_bytes` feed that decision. Issue #2259 adds a snapshot event, `SideEffectKind::EntityState`, after each op and at the start of each run; replay adopts it. Issue #2266 adds `Entity::run_with_wakes(handler, wake)`: a hook gives a `Wake { at, op }`, a due wake runs before a waiting op, and otherwise the loop races the op signal against a durable timer; `run` reads no clock and starts no timer. Issue #2658 adds `Entity::run_with_wakes_and_checkpoints(handler, wake, take)`: after each op, before the snapshot, `take` can ask for a checkpoint, and the request stays until the checkpoint happens. `crates/autumn-harvest-agent/examples/agent_session_entity.rs` runs an agent session on the durable `Agent` (issue #2263). |
| `entity_state.rs` | 3.x | Keyed-entity state projection (issue #2259): `read`, `read_for_execution`, `list` and `answer_query` on `harvest_entity_state`; `ProjectedSnapshot` (`Current`, `Erased`, `Offloaded`); the trigger identity that the partition layout changes reinstall. The HTTP and in-process entity queries read it before they replay. |
| `external_outbox.rs` | 2 | The pending table of the external outbox (issue #2724): `harvest_external_outbox_pending` holds one row for each unresolved signal, cancel or await request. The trigger identity that the migration and the partition layout changes install. The three outbox claims in `timeout/` read the table, so an idle claim does not read the request history. |
| `history_shape.rs` | 3.x | Pure history fingerprints: a type histogram, a stable FNV-1a fingerprint of the ordered event type names, and the index where two histories first differ. A payload change does not move the fingerprint. No SQL and no event. |
| `frame.rs` | 3.x | `boxed` makes a large child future in its own frame and returns it on the heap (issue #2752). The caller of a debug build then holds a pointer only. |
| `shape_census.rs` | 3.x | Pure shape census over many runs: `ShapeCensus` counts histories by their ordered event type names, names the dominant shape, lists the rare shapes under a share bound, and judges a new run by its share and its first divergence from the dominant path. Keys are full paths, so a fingerprint collision does not merge two shapes. No SQL and no event. |
| `dag_slack.rs` | 3.x | Pure slack analysis of a DAG with the critical path method: `DagSlackAnalyzer` gives the earliest and latest start and finish and the slack of each task. `DagSlackReport::critical_indices` lists every zero-slack task, so it reports all tied paths, unlike `critical_path.rs`. No SQL and no event. See [`dag-and-retry-analyses.md`](dag-and-retry-analyses.md#slack-dag_slack). |
| `dag_leverage.rs` | 3.x | Pure what-if analysis of a DAG: `DagLeverage::rank` orders the tasks by the run time saved when each one takes no time, and `makespan_with` gives the run time for another duration of one task. No SQL and no event. See [`dag-and-retry-analyses.md`](dag-and-retry-analyses.md#leverage-dag_leverage). |
| `dag_crash.rs` | 3.x | Pure deadline crash planner for a DAG: `DagCrashPlanner::crashable` gives an activity a floor and a cost per second, and `plan` cuts the task that buys a second of run time at the lowest price. No SQL and no event. See [`dag-and-retry-analyses.md`](dag-and-retry-analyses.md#crash-plan-dag_crash). |
| `dag_concurrency.rs` | 3.x | Pure worker-demand profile of a DAG slack report: `profile` builds the step function of running tasks for the earliest or the latest schedule, and `peak_bounds` gives both peaks. No SQL and no event. See [`dag-and-retry-analyses.md`](dag-and-retry-analyses.md#worker-demand-dag_concurrency). |
| `dag_retry_envelope.rs` | 3.x | Pure DAG retry envelope: `DagRetryEnvelope` gives each task the worst case of `retry_envelope.rs`, then the nominal and the worst-case makespan and critical path. `path_shifts` is `true` when retries move the path. No SQL and no event. See [`dag-and-retry-analyses.md`](dag-and-retry-analyses.md#retry-envelope-of-a-dag-dag_retry_envelope). |
| `retry_envelope.rs` | 3.x | Pure retry envelope of one activity: `analyze` and `analyze_defaults` give the earliest and the latest start of each attempt under its timeouts. Also `retry_delay_bounds` and `worst_case_without_deadline`. No SQL and no event. See [`dag-and-retry-analyses.md`](dag-and-retry-analyses.md#retry-envelope-retry_envelope). |
| `retry_storm.rs` | 3.x | Pure retry storm forecast: `simulate` replays a steady stream of calls through one outage, with an optional `RetryBudgetPolicy` in a real `RetryBudgetRegistry`. `StormReport` gives `peak_ratio`, `amplification` and `exhausted`. No SQL and no event. See [`dag-and-retry-analyses.md`](dag-and-retry-analyses.md#retry-storm-retry_storm). |
| `throttle_forecast.rs` | 3.x | Pure forecast of a `ThrottlePolicy`: `forecast` replays arrival bursts through the token bucket, `forecast_schedules` walks real schedules, and `steady_state` classifies a periodic burst. The waits are lower bounds. No SQL and no event. See [`dag-and-retry-analyses.md`](dag-and-retry-analyses.md#throttle-forecast-throttle_forecast). |
| `schedule_herd.rs` | 3.x | Pure schedule herd forecast: `forecast` and `forecast_shifted` walk cron schedules over a window and report the buckets where many of them fire together. `GET /admin/schedules/herd` and `harvest schedule herd` use it. No SQL and no event. See [`dag-and-retry-analyses.md`](dag-and-retry-analyses.md#schedule-herds-schedule_herd). |
| `fork.rs` | 3.x | Non-destructive fork of a run (issue #2000): `fork_workflow_execution` copies a history prefix to a new execution with a new workflow id and never writes a source row. `ForkEffects` (`recorded` default, `live`, `live_quiet`). `serve_recorded_activities` resolves each activity of a recorded fork in its scheduling transaction: an override, the source record for the same name, occurrence and input, or a non-retryable `ForkEffectUnavailable` failure. `live_effect_refusal` fails a recorded fork before a local activity, child or external effect. `skips_completion_effects` suppresses completion callbacks and triggers for a recorded fork and a `live_quiet` fork (issue #2378). Events: `WorkflowForked`, `ForkActivityResultOverridden`. |
| `remote_task.rs` | 3.x | Durable outbound MCP/A2A task calls (issue #2006, [guide](remote-tasks.md)): `ctx.call_remote_task(&RemoteTaskCall)` starts a remote task with the `harvest_remote_task_start` activity, then journals its handle as an external task token (`harvest_remote_task_await`). `RemoteTaskPoller` reads the handle from history and settles the token; `resolve` is the push form. A tool result with `isError: true` completes the call. `RemoteTaskTransport` is the client seam; the plugin ships `HttpRemoteTasks`. No new event variant, no migration. |
| `erase.rs` | 3.30 | Targeted PII erasure (issue #495): `ERASURE_TOMBSTONE_KEY`, `erasure_tombstone()`, `tombstone_payload_fields(event_value)` (pure, no-DB), `is_terminal_state(state)`, `EraseOutcome`/`SkippedChild`/`EraseFailure`; DB-gated `erase_workflow_payloads(conn, exec_id, reason)`. **Sanctioned in-place mutation exception** to the append-only invariant (alongside codec key re-encryption): only `data` field contents are mutated, never event structure. Terminal-only, irreversible, idempotent, cascades to terminal children on the same shard. `EraseGate` holds the state and legal hold gate that the Postgres and the SQLite erasure share (issue #2945). Erasure also tombstones the task queue rows of the run and destroys its write ledger digest key (issue #3075). |
| `payload_codec.rs` | 3.40 | Payload encryption/compression boundary at the event-write path (`PayloadCodec` trait, `PayloadCodecs` registry, `IdentityCodec`; see [ADR-0003](adr/0003-payload-codec-event-boundary.md)). Key rotation (issue #948): `register_key`/`set_active_key`/`active_key_id`/`retire_key_local`, `CODEC_LEGACY_KEY_ID`. The `_harvest_codec_envelope` shape (`codec_envelope_parts`): a genuinely rotated key still writes the flat version-2 shape unchanged; only `encode_payload`'s collision-escape guard (issue #1253, `CODEC_ENVELOPE_VERSION_NESTED`) writes the new nested shape, deliberately un-gated (see that method's doc for why nesting a keyed write instead would reopen a rollout hazard). Decode reads all three shapes. `advertise_codec_capability` (issue #1244) merges this build's `CODEC_ENVELOPE_VERSION_KEYED` support into a worker's `harvest_workers.labels`, consumed by `codec_rotation::activate_codec_key`'s reader-capability handshake — unchanged by issue #1253. |
| `payload_depth.rs` | 3.40 | Depth cap for workflow-side payloads (issue #2224): `MAX_PAYLOAD_DEPTH` and the non-recursive `nests_past_cap` walk. `WorkflowContext` returns `HarvestError::PayloadTooDeep` at the call site. `within_cap` checks a value and drops a refused one without recursion. A rerun and each SQLite entry point call it. |
| `aead_codec.rs` | 3.x | Production AES-256-GCM payload codec (issue #1825). `AeadCodec`: `codec_id` `aes-256-gcm`, a random 96-bit nonce, and an authenticated header with the format version and key id. Also `DataKey` (zeroized on drop), the `KeyProvider` trait and `EnvKeyProvider`/`FileKeyProvider`/`KmsKeyProvider`. The plugin crate's `aws-kms` feature adds `aws_kms::AwsKms`, and its `vault-transit` feature adds `vault_transit::VaultTransit` (issue #1981). Both implement `KmsDecrypt`, so the core crate has no cloud dependency. Both pass one shared `kms_conformance` test suite. `AeadCodec::register_with` and `HarvestBuilder::aead_payload_codec_key` register one codec per key id, so the issue #948 sweep rotates it. See [`docs/security-posture.md`](security-posture.md#payload-encryption-at-rest-issue-1825). |
| `ledger_digest.rs` | 3.x | Pure keyed digests of the opt-in write ledger (issue #3070, epic #2972 phase 5). `LedgerKey` is random-only from the OS RNG, with no byte constructor, no `Clone` and a redacted `Debug`. `LedgerKey::digest` is an HMAC-SHA256 under the domain tag `harvest-write-ledger-digest-v1`, never a plain SHA-256 (R29). `LedgerDigest` compares in constant time. `LedgerKey::seal` and `SealedLedgerKey::unseal` apply the recorded seal under an operator-held `LedgerRoot`. Both backends share it. See [the phase 5 record](design/DESIGN-2972-5-ledger-export.md#52-storage). |
| `write_ledger/` | 3.x | Pure record of the opt-in write ledger (issue #3071, epic #2972 phase 5). `WriteLedgerEntry` holds codes, ids, times and keyed digests only (R29). `LedgerCode` and `LedgerId` check length and charset on build and decode. `WriteLedgerRecord` is its OCSF 1.10 `API Activity` form with the `ai_operation` profile and the `harvest_write_ledger` extension. Unset fields are `null`. Both backends store this one shape. The agent maps its types to codes in `reversibility/ledger.rs`. `LedgerRow` maps an entry to the columns of one stored row and back for both backends (issue #3072). `write_ledger::pg` is the Postgres store, and `autumn_harvest_sqlite::write_ledger` its twin. `WriteLedgerConfig` is the opt-in switch (issue #3073). An activity stages entries with `ActivityContext::record_write`, and each backend stores them with `insert_staged` in the completion transaction. `write_ledger/chain.rs` holds the keyed ledger chain, its checkpoint and its verifier once for both stores, and `write_ledger/export.rs` holds `WriteLedgerSink`, `WriteLedgerExport` and the signed delivery (issue #3074). `write_ledger/export_pg.rs` claims, applies and verifies on Postgres, and the audit export checker runs it after the audit pass. `autumn_harvest_sqlite::write_ledger` has the twins. Erasure destroys the digest key of each erased run and changes no ledger row, and `SqliteRuntime::destroy_write_ledger_key` is the twin until the SQLite erase (issue #3075). See [the phase 5 record](design/DESIGN-2972-5-ledger-export.md#51-write-ledger-export). |
| `mcp_hints.rs` | 3.x | The MCP export hints of a workflow (issue #3064). `McpHints` and `McpReversibility` carry the `reversibility`, `additive_only` and `idempotent` arguments of `#[workflow(mcp)]` in `WorkflowInfo::mcp_hints`. The core never reads them. The MCP Tasks route of the plugin publishes them (issue #3065). |
| `fork_plan/` | 3.x | Pure fork helpers that read only an event history. The Postgres fork and the SQLite fork and reset share them, also the depth check `refuse_deep_payloads` and the failure event of a served effect that is gone. |
| `reset_plan.rs` | 3.x | Pure planners of a workflow reset: the types and the boundary rules. The Postgres reset and the SQLite reset share them. |
| `rerun_plan.rs` | 3.x | Pure rules of an operator rerun of a terminal run (issue #777): the gates and the refusal texts of both backends. |
| `rate_pacing.rs` | 3.x | Pure pacing rules of a token bucket (issue #945). Postgres renders the accrual in SQL, and SQLite applies the same rules in Rust. |
| `triage_patch.rs` | 3.x | The triage patch and its per-field merge rule (issue #759), shared by both backends. |
| `dlq_model.rs` | 3.x | The pure dead letter model: filters, results, typed reasons, cause classifiers and aggregation helpers. It builds without the `db` feature, so the SQLite dead letters (issue #2949) use it. |
| `tenant.rs` | 3.x | Tenant keys (issue #1977). `crosses_tenant` holds the rule that refuses a keyed with-start retry, or a start, that meets a run of another tenant, on both backends. |
| `payload_orphans.rs` | 3.x | The sweep of payload blobs that no execution references (issue #2123), and the release rule of a purge, which deletes a blob only when no database of the set references it. Both backends run the same body. |
| `codec_rotation.rs` | 3.40 | Lazy re-encryption sweep for payload-codec key rotation (issue #948): `sweep_codec_reencryption`/`sweep_codec_reencryption_once` (folded into `timeout::enforce_timeouts_once`, shard-local, batched via `harvest_codec_rotation_cursor`), `load_shard_rotation_progress` (census), `retire_codec_key` (fail-closed retirement gate). **Sanctioned in-place mutation exception #3** — see CLAUDE.md's Engine Invariants. Issue #1244 adds the two structural fleet-wide preconditions #948 left to operator discipline: `activate_codec_key` (refuses while any live worker cannot read the keyed envelope; durably records the key lifecycle in `harvest_codec_key_state`) and `refresh_active_codec_key` (bounded-staleness refresh, folded into the same scanner tick beside the sweep). `retire_codec_key`'s `FleetWriteFence::NotConfirmed` path now reads that durable table instead of trusting an operator attestation alone; `ConfirmedByOperator` remains as a single-process-embedder escape hatch. See [`docs/operations/codec-key-rotation.md`](operations/codec-key-rotation.md). |
| `append_only.rs` | 3.x | Database guard on append-only `harvest_events` (issue #1817): `EventRewrite` (`Erase`, `CodecRotation`), `sanction`/`revoke` for the transaction-local `harvest.sanctioned_event_rewrite` setting, the guard trigger's names, and `with_guard_off` for test fixtures only. See Key Design Decisions. |
| `atomicity/` | 3.x | R&D spike (issue #2012), `#[doc(hidden)]`, no production caller. `backout::run_backout` runs one transaction with one savepoint per step. `rule::choose` picks backout, saga or hybrid. `harness` measures one order workflow under each arm. See [`docs/rnd/contention-adaptive-atomicity.md`](rnd/contention-adaptive-atomicity.md). |
| `payload_store.rs` | 3.37 | Large-payload claim-check offloading (issue #524): `PayloadStore` async trait (embedder-supplied backend, no cloud client in core), `PayloadOffloader` (`offload_event_value`/`inflate_event_value`/`extract_offload_ref`/`refs_in_event_value`), reference-envelope + sha256 checksum helpers. Composes after `PayloadCodec`; no new `WorkflowEvent` variant. Store seam in `store.rs` (`append_events_offloaded`/`load_history_inflated`); GC via `harvest_payload_refs` (migration `20260627000001`). `payload_orphans.rs` sweeps blobs that a rolled-back write left behind (issue #2123). The plugin crate's `object-store` feature adds adapters for this trait and `HistoryArchiver`. Its `s3` and `gcs` features add the backends (issue #1983). See [`docs/archival.md`](archival.md#first-party-s3-and-gcs-adapters-issue-1983). |
| `completion_callback.rs` | 3.46 | Durable completion callbacks (issue #605): `validate_target_url`/`SsrfPolicy`/`HostAllowlist`/`SsrfRejection` (pure SSRF guard, HTTPS-only + allowlist-required by default), HMAC-SHA256 envelope signing (`build_envelope`/`sign`/`CallbackSecret`), `EventFilter`/`CallbackTarget`/`resolve_all_targets`/`resolve_effective_targets` (pure config resolution), boxed-future `CompletionCallbackDeliverer` trait (no HTTP client in core, mirrors `PayloadStore`/`HistoryArchiver`), `classify_outcome`/`OutcomeAction` (pure retry/backoff/dead-letter decision), `enqueue_completion_deliveries` (folded into `completion_trigger::evaluate_triggers_for_execution`'s existing terminal transaction), `fire_due_completion_deliveries` (two-transaction scanner folded into `timeout::enforce_timeouts_once`), `list_deliveries_for_execution`/`redrive_delivery` (management API), `GLOBAL_CALLBACK_CONFIG` static. New table `harvest_completion_deliveries` (migration `20260705000000`) plus `completion_callbacks jsonb NULL` on `harvest_workflow_executions`. No new `WorkflowEvent` variant, no replay impact. See [`docs/completion-callbacks.md`](completion-callbacks.md) (and the related [`docs/completion-triggers.md`](completion-triggers.md), which starts a *new* workflow on completion rather than calling out to a webhook). |
| `update.rs` | 3.6 | Update primitive: `UpdateRegistry` (type-erased validators + async handlers), `BoxUpdateHandler`, `BoxUpdateValidator`. `WorkflowContext` methods: `register_update_handler`, `register_update_handler_no_validator`, `validate_update`, `execute_admitted_update`. `HistoryMatcher` methods: `match_update(update_id)`, `drain_admitted_updates()`. Error variants: `HarvestError::UpdateRejected`, `HarvestError::UpdateHandlerNotFound`. The worker runs each admitted update with no result at the end of its next cycle (issue #2035). `dispatch_pending_updates` adds a `RecordUpdateResult` to the cycle commands, under `UPDATE_HANDLER_TIMEOUT` and inside the task budget. A replay gate never turns on `with_update_dispatch`, so it never runs a handler. |
| `query.rs` | 3.10 | Query registry: `QueryRegistry`, `QueryHandler`. `WorkflowContext` methods: `register_query` (no-arg), `register_query_handler<Req,Resp>` (typed), `execute_query_with_args`, `list_query_names`. Error variants: `QueryHandlerNotFound`, `WorkflowNotRunning`, `QueryHandlerPanicked`, `QueryTimedOut`. `WorkerConfig::query_timeout` (default 5 s). `telemetry::METRIC_QUERY_DURATION` constant. No `WorkflowEvent` variants — queries leave zero footprint in `harvest_events`. |
| `signal_handler.rs` | 3.42 | Push-based signal handler registry (issue #546): `SignalHandlerRegistry` (type-erased, synchronous, fire-and-forget, first-registration-wins), `BoxSignalHandler`, `invoke_signal_handler` (panic-safe invocation). `WorkflowContext` methods: `register_signal_handler<Req>` (typed), `register_signal_handler_raw` (untyped, storage-only, no inline dispatch), `list_signal_handler_names`. Dispatch runs through `WorkflowContext::pump_signal_handlers` (triggered by `match_history`'s post-hook, plus an executor-level `flush_pending_signal_handlers` backstop at end of cycle) and `HistoryMatcher::claim_pending_signal(name)`, a cursor-bound claim against `pending_signals` (populated by the same `prepare_match`/`drain_early_signals` sweep every other `match_*` call uses) — never a full-history scan — so a handler cannot fire ahead of an unconsumed activity/timer/etc. in history. Claims across all registered names are collected before any dispatch and sorted by event index, so cross-handler-name ordering always follows history order, not registration order. Marks claimed events consumed so `match_signal`/`wait_for_signal` never double-delivers the same event. No new `WorkflowEvent` variant — `SignalReceived` is reused. |
| `webhook_trigger.rs` | 3.46 | Inbound webhook trigger descriptors (issue #344): `WebhookCtx` (verified request metadata), `WebhookHandlerError` (`Deserialize`/`Rejected`), `WebhookHandlerFn` (fn pointer, mirrors `WorkflowHandlerFn`), `WebhookTarget::{Starts, SignalsWithStart}`, `WebhookTriggerInfo`, pure `validate_webhook_triggers`. Unconditional (not `db`-gated) — consumed by the `#[webhook]` macro and `autumn-harvest-plugin::webhook_receiver` (feature `webhooks`). Autumn-web 0.5's `[security.webhooks]`/`SignedWebhook` owns verification; this module owns mapping + idempotent dispatch. |
| `sessions.rs` | 3.46 | Worker sessions -- fleet-side, engine-internal concerns for co-locating an activity pipeline on one worker (issue #606). Pure (no-DB) predicates: `AcquireEligibility`/`session_acquire_eligible`, `BrokenSessionReason`/`broken_session_reason`, `lease_expired`, `acquire_retry_backoff`. In-process slot tracking: `SessionSlotRegistry` (an `Arc<Mutex<HashSet<SessionId>>>` of held sessions, not a `Semaphore`/`OwnedSemaphorePermit` map -- avoids the `clippy::significant_drop_tightening` trap `slot_tuner.rs`'s `TunedSlotRuntime` already hit; a repeat acquire of a held session is idempotent, and each worker runs `reconcile_local_sessions` to drop held sessions that left `ACTIVE` in `harvest_sessions`), `try_acquire_session_slot`/`release_session_slot`. DB-gated (`db` feature): `record_session_acquired`/`record_session_completed`, `broken_session_candidates_query`/`enforce_broken_sessions` (folded into `timeout::enforce_timeouts_once`). Complements the author-facing `WorkflowContext::create_session`/`Session` API in `context/session.rs`. |
| `upgrade_check.rs` | 3.x | Pre-deploy upgrade verdict per in-flight run (issue #1995, `testing` feature): `UpgradeCheck` gives `migrate`, `review` or `pin` from a canary replay, candidate schemas and a diff of two `harvest-verify --emit-structure` manifests. `run_command` is the command a candidate build ships. Reads only. See `docs/upgrade-check.md` |
| `build_routing.rs` | 3.7 | Worker build-id routing: `BuildCompatibilitySet` (in-memory eligibility checker), `BuildPolicy`, `BuildCompatEntry`, `BuildReachability`. DB functions: `set_build_policy`, `get_build_policy`, `list_build_policies`, `declare_compat`, `revoke_compat`, `load_compat_set`, `build_reachability`, `all_build_reachability`, `all_build_reachability_sharded` (cross-shard fan-out), `merge_reachability`. New newtypes in `types.rs`: `BuildId`, `DeploymentName`. **Percentage build ramp (issue #604, Phase 3.45):** `BuildPolicy.target_build_id`/`.ramp_percent`, `ramp_bucket`, `validate_ramp_percent`, `BuildPolicy::resolve_assigned_build` (deterministic per-`ExecutionId` ramp decision), `set_build_ramp`, `clear_build_ramp`. See `docs/runbooks/safe-deploy.md` for the operator deploy playbook (incl. the percent-ramp scenario). |
| `telemetry/` | 4 | OpenTelemetry surface: `TraceContextCarrier`, `TraceContextPropagator`, `MetricsRecorder`, `TelemetryConfig` — no-op by default, opt-in via `HarvestBuilder::telemetry`. Implements all 8 ADR-0001 span kinds (issue #136); see `docs/adr/0001-otel-trace-contract.md` for the full attribute schema and propagation rules. Metric catalogue (ADR-0001 §7): `harvest.workflow.started` (counter, `worker.rs`), `harvest.workflow.duration` (histogram, `worker.rs`), `harvest.workflow.terminal` (counter, `worker.rs`/`timeout/`/`execution/`, issue #519, labels: `workflow.name`, `queue`, `outcome` — 6 bounded values: completed/failed/cancelled/timed_out/terminated/continued_as_new), **Activity-outcome trio** (issue #528): `harvest.activity.duration` (histogram, `worker.rs`, labels: `activity`, `queue`, `status`), `harvest.activity.failed` (counter, `worker.rs`, richer labels: `activity`, `workflow.type`, `error.type`, `non_retryable` — per-attempt terminal/non-retryable failure signal), `harvest.activity.attempts` (counter, `worker.rs`, labels: `activity`, `queue`, `outcome` — 2 values: `completed`/`failed`; fires for **both** outcomes so success-rate = `attempts{outcome=completed}/attempts` within a single family), `harvest.activity.retries` (counter, `worker.rs` `handle_activity_result`, labels: `activity`, `queue`; fires once per retry actually enqueued after the `schedule_to_close` deadline check — retry-storm signal). `harvest.timer.started` (counter, `worker.rs`), `harvest.queue.depth` (gauge, `worker.rs` sampler), `harvest.queue.schedule_to_start` (histogram, `worker.rs` `dispatch_task` — recorded after the concurrency permit is acquired so it captures worker-local backpressure, issue #501, label: `queue`; wall-clock seconds from task eligibility to execution start, discounting the immediate-enqueue skew allowance via `queue::schedule_to_start_secs` — the canonical worker-capacity SLI), `harvest.queue.oldest_pending_age` (gauge, `worker.rs` sampler, issue #501, label: `queue`; age of oldest *claimable* eligible task — excludes PAUSED executions mirroring `claim_task`, skew-discounted; resets to 0 when queue drains), `harvest.dlq.entries` (gauge, `worker.rs` sampler), `harvest.worker.slots_in_use` / `harvest.worker.slots_available` (gauges, `worker.rs` `spawn_worker_slot_sampler`, issue #531, label: `slot_type` — `workflow`/`activity`; pure in-memory read of the two dispatch `Semaphore`s' `available_permits()` against the configured max, invariant `slots_in_use + slots_available == configured_max` per slot type within one sampler interval; `execution.id` is never a label), `harvest.schedule.runs` (counter, `scheduler/`), `harvest.schedule.skipped` (counter, `scheduler/`), `harvest.retention.deleted` (counter, `retention.rs`), `harvest.workflow.cache_hit` (counter, `worker.rs`, issue #235), `harvest.workflow.cache_miss` (counter, `worker.rs`, issue #235), `harvest.workflow.timeout` (counter, `timeout/`, issue #243), `harvest.workflow.sla_breached` (counter, `timeout/`, issue #487, labels: `workflow`, `queue`; observation-only, emitted exactly once per run on soft-SLA breach), `harvest.schedule.fire_attempts` (counter, `scheduler/`, issue #350, labels: `schedule`, `outcome`), `harvest.task.quarantined` (counter, `poison_pill.rs`, issue #367, labels: `queue`, `reason`), `harvest.activity.circuit.tripped` (counter, `worker.rs`, issue #369, label: `activity.name`), `harvest.activity.circuit.closed` (counter, `circuit_breaker.rs`, issue #369, label: `activity.name`), `harvest.activity.circuit.deferred` (counter, `worker.rs`, issue #1809, label: `activity.name`; one per open-circuit deferral), `harvest.workflow.debounced` (counter, `debounce.rs` `admit_debounced_start_recorded`, issue #499, label: `workflow` — the debounce key is deliberately *not* a label, as it is derived from user/tenant input and would be unbounded), `harvest.workflow.debounce_fired` (counter, `debounce.rs` scanner, issue #499, labels: `workflow`, `queue`), `harvest.payload.offloaded` (counter+bytes-offloaded measure, `payload_store.rs`, issue #524, labels: `payload.field`, `store.id`; incremented once per offloaded field on write), `harvest.payload.offload_fetch_duration` (histogram, `payload_store.rs`, issue #524, label: `store.id`; records inflate latency on read), `harvest.webhook.received` / `harvest.webhook.rejected` (counters, `webhook_receiver.rs` plugin, issue #344, labels: `path` — bounded to registered `#[webhook]` bindings — and `outcome` via the bounded `WebhookOutcome` enum; `rejected` never fires for `accepted`/`idempotent_replay`), `harvest.workflow.start_throttled` (counter, `api/`/`scheduler/`, issue #607, label: `workflow` only — the resolved throttle key is deliberately *not* a label, unbounded cardinality; per-key backlog is exposed via `GET /admin/start-throttle` instead), `harvest.update.duration` (histogram, `worker.rs` `emit_update_result_metrics`, issue #781, labels: `workflow`, `name`, `queue`, `outcome` (`completed`/`failed`); admit→terminal update latency — the latency companion to the #684 `harvest.update.completed`/`failed` counters, emitted on the same post-commit path; rejected updates excluded). Cardinality rule: `execution.id` is span-only; `MetricsRecorder` API enforces this by construction. **Custom user metrics (issue #532):** three additive default no-op trait methods `record_user_counter`/`record_user_gauge`/`record_user_histogram`; `USER_METRIC_PREFIX = "harvest.user."` constant; `UserMetricError` enum (thiserror); `validate_user_metric(name, labels)` pure validation (reserved prefix, length, forbidden label keys, label cap); `UserMetrics<'a>` handle with suppression gate + `is_enabled()` short-circuit + validation + prefix; all re-exported from `lib.rs`. |
| `concurrency.rs` | 3.13 | Per-key concurrency limits (issue #247): `ConcurrencyPolicy { key_expr, limit }` attached to `WorkflowInfo`; `resolve_concurrency_key(expr, input)` resolves a dot-notation field path against the JSON input at workflow-start time. Limits enforced within a shard via the existing `concurrency_key`/`concurrency_cap` claim-query path. See `docs/sharding.md` for the cross-shard scope contract. |
| `debounce.rs` | 3.31 | Debounced workflow starts (issue #499): `DebouncePolicy { key_expr, window, max_wait }` (`Copy`, mirrors `ConcurrencyPolicy`); `resolve_debounce_key(expr, input)` delegates to `concurrency::resolve_concurrency_key`; `compute_fire_deadline(now, window, first_seen, max_wait)` pure deadline logic (no DB); DB-gated `admit_debounced_start` (upsert, trailing-edge, last-input-wins), `fire_due_debounced_starts` (scanner: claim, start, delete in one txn), `list_pending_debounce` (management API). Key scoping: shard-local. **Semantics**: trailing-edge, burst collapse, last-input-wins, max-wait cap (default 1h, overridable via `WorkerConfig::default_debounce_max_wait`). See `examples/debounce_webhook.rs` and [Debounced workflow starts](debounce.md). |
| `throttle.rs` | 3.47 | Workflow-start throttle — pace admissions, defer the excess (issue #607): `ThrottlePolicy { refill_per_sec, burst, key_expr: Option<&'static str>, schedule_to_start: Option<Duration> }`; pure `parse_rate("100/m")`/`ThrottlePolicy::from_rate_str` (rate-string parsing, burst defaults to the per-period count); `resolve_throttle_key` delegates to `concurrency::resolve_concurrency_key`; `bucket_key`/`compute_expiry` pure helpers (no DB). DB-gated `reserve_or_defer` (the admission primitive: FIFO backlog guard → `queue::try_consume_rate_limit_token` against the reused `harvest_rate_limit_buckets` table → `Reserved` (proceed immediately) or `Deferred` (durable row in `harvest_start_throttle`, written before `WorkflowStarted`)), `fire_due_throttled_starts` (scanner mirroring `debounce::fire_due_debounced_starts`: claim oldest-first, drop if past `schedule_to_start`, else debit-and-start-or-leave-for-next-tick), `throttle_backlog_by_key`/`list_pending_throttle` (management API). Key scoping: shard-local (per-shard buckets — cross-shard global rate coordination is an explicit, documented out-of-scope limitation). **Semantics**: token-bucket/GCRA pacing, defer-don't-drop (contrast debounce's collapse-to-one — a throttle preserves *every* start as its own pending row), id-reuse short-circuits refund their token. See `examples/throttle_fanout.rs`. |
| `metrics_rs_adapter.rs` | 4 | `metrics-rs` feature flag adapter: `MetricsRsRecorder` bridges `MetricsRecorder` → `metrics` crate global registry. See `docs/telemetry.md` for recipe. |
| `poison_pill.rs` | 3.17 | Poison-pill task quarantine (issue #367): pure `quarantine_decision`/`ReclaimAction` (no DB dep), `orphaned_running_tasks_query` (worker-liveness reclaim, independent of per-task timeouts), `reclaim_orphaned_tasks` (increment `crash_strikes`, requeue-or-quarantine), `spawn_poison_pill_reclaimer`. The loop uses `reclaim_orphaned_tasks_witnessed` (issue #1879). It holds the last strike until two sweeps in a row see the orphan (`OrphanWitness`) and the worker wrote no heartbeat for two stale windows (`quarantine_confirm_secs`). A worker that heartbeats again within that time keeps its task. Quarantine → `harvest_dead_letters` with `DeadLetterReason::PoisonPill` + terminal `WorkflowFailed` (no new event variant). `WorkerConfig::poison_pill_threshold` (default 3, 0 disables). Shard-local. Issue #1876: each pass locks a task row with `FOR UPDATE SKIP LOCKED`. A pass skips a row that another session holds. The next pass retries it. A timeout or a deadlock on one row skips that row, not the pass. |
| `workflow_task_timeout.rs` | 3.17 | The workflow task timeout rules that both backends share (issue #494): `effective_budget` raises the configured timeout to the local activity cap, `on_timeout` applies the strike threshold, and `dead_letter_reason` builds the typed `WorkflowTaskTimeout` reason. The Postgres worker and the SQLite runtime call them. |
| `circuit_breaker.rs` | 3.18 | Per-activity circuit breaker (issue #369): `CircuitBreakerRegistry` (closed/open/half-open, rolling-window failure count, single half-open probe, `on_dispatch`/`on_result`, `force_open`/`force_close`, `snapshot`/`list`), `CircuitPhase`, `DispatchDecision`, `CircuitTransition`, `CircuitSnapshot`. Pure/in-process, per-shard; consulted by the worker before dispatch and shared with the management API via `HandlerRegistry::circuit_breakers()`. No new event variant, no migration. |
| `adaptive_limit.rs` | 3.18 | Adaptive concurrency limit per activity type (issue #1836): `AdaptiveLimitConfig`, `AdaptiveLimitRegistry` (`try_acquire`/`saturated`/`snapshot`), `Acquire`, `LimitPermit`, `SampleOutcome`. In process, per worker. The claim skips a type at its cap. See design decision 12. No new event variant, no migration. |
| `cost_hold.rs` | 3.18 | Cost-aware deferral of activities (autumn#1720): `CostSignalSource`, `CostHold`. In process, per worker. While the signal is high, the claim skips each held type through the adaptive-limit marker. No new event variant, no migration, no new SQL. See [cost-deferral.md](cost-deferral.md). |
| `llm_budget.rs` | 3.18 | LLM token and cost budgets per run and per tenant (issue #1997): `LlmSpend`, `check_llm_budget`, `check_failed`, `LlmBudgetExceeded` (`is_refusal`, `from_error`), `load_llm_spend`. The caps are on `QuotaPolicy`. Steps call `ActivityContext::check_llm_budget`, and the spend is the `harvest_llm_ledger` of `llm_ledger.rs` (issue #1996). See design decision 13. Migration `20261013032315_harvest_llm_tenant_index` adds the tenant index. No new event variant. |
| `retry_budget.rs` | 3.18 | Per-activity-type retry budget (issue #1793): `RetryBudgetConfig`, `RetryBudgetRegistry` (`admit`/`commit`/`release`/`cancel_deferral`/`wake_delay`/`available`), `Admission`, `BudgetTicket`, `SlotReservation`. In process, per worker. The worker consults it before dispatch and defers a retry when the bucket is empty. See design decision 11. No new event variant, no migration. |
| `slot_tuner.rs` | 3.42 | Adaptive worker dispatch-slot tuner (issue #548): `SlotTuner` trait, `DefaultSlotTuner` (pool-pressure shrink / saturated-and-waiting grow / hold), `SlotTunerConfig { min_slots, max_slots, tuner }` (`::new`/`::with_tuner`), pure helpers `initial_target`/`apply_action`/`validate_band`/`tuned_available`/`slots_in_use`, `PollHeldPermits` (the permits that polls hold across their claims; the slot gauges, the tuner and the fleet heartbeat take them off the slots in use), `TunedSlotRuntime` (owns withheld `OwnedSemaphorePermit`s; `resize_toward`/`release_all_withheld`), `spawn_slot_tuner_loop`. Opt-in via `WorkerConfig::with_slot_tuner`; `None` (default) is byte-identical to the pre-#548 fixed-concurrency semaphore. No new event variant, no migration, no replay surface — purely an in-process semaphore control constructed inside `worker.rs::spawn_monitoring_tasks` (never stored on `Worker` itself, to avoid clippy's significant-drop propagation into every `Worker`-holding test). See [`docs/operations/adaptive-slot-tuner.md`](operations/adaptive-slot-tuner.md). |
| `migrations/` | 1 | SQL -- run with `diesel migration run` |

### Macro Modules (`autumn-harvest-macros`)

| File | Purpose |
|------|---------|
| `lib.rs` | Entry points: `#[workflow]`, `#[activity]`, `#[dag]`, `#[query]`, `#[update]`, `#[signal]`, `#[webhook]`, and the collect macros `workflows![]`, `activities![]`, `dags![]`, `queries![]`, `updates![]`, `signals![]`, `webhooks![]` |
| `workflow.rs` | `workflow_macro` — emits user fn + companion `WorkflowInfo` fn |
| `activity.rs` | `activity_macro` — parses `retry`, `start_to_close`, `heartbeat_timeout`, `schedule_to_start`, `queue` attrs; emits user fn + companion `ActivityInfo` fn |
| `dag.rs` | `dag_macro` — emits user fn + companion `DagInfo` fn. With the `unified-dag-execution` feature, it also emits a shadow `WorkflowInfo` fn (issue #256) |
| `collect.rs` | `workflows_macro` / `activities_macro` / `dags_macro` / `queries_macro` / `updates_macro` / `signals_macro` / `webhooks_macro` — expand to `vec![companion_calls...]` |
| `query.rs` | `query_macro` (issue #346) — a bare `#[query]` is a pass-through marker that validates the annotated item is a function. With `workflow = "name"`, it emits user fn + companion `QueryHandlerInfo` fn |
| `update.rs` | `update_macro` (issue #346) — emits user fn + companion `UpdateHandlerInfo` fn. An optional `validator` runs before the update is admitted to history |
| `signal.rs` | `signal_macro` — emits user fn + companion `SignalHandlerInfo` fn, and a typed `signal_{fn}` method on the workflow's `{Workflow}Stub` struct |
| `webhook.rs` | `webhook_macro` (issue #344) — emits user fn + companion `WebhookTriggerInfo` fn + public `{fn}_info()` alias; rejects `verifier =`/`idempotency_header =` at compile time (superseded by autumn-web's `[security.webhooks]`) |
| `determinism_lint.rs` | The HVG compile-time determinism rules. `#[workflow]` runs them unless `allow_nondeterministic_apis` is set. A `HardBlocker` finding fails the build. A `Warning` finding emits a deprecation warning |
| `attr_util.rs` | Helpers shared by the attribute macros, such as the compile-time duration-string check and the `ctx` parameter check |

### Plugin Modules (`autumn-harvest-plugin`)

| File | Purpose |
|------|---------|
| `process_role.rs` | Declares the Harvest capabilities `harvest.worker`, `harvest.scheduler` and `harvest.maintenance`, and resolves the placement of each runtime from the Autumn role (issues #2477, #2478 and #2480). An explicit value wins, a `web` role runs none, and no role keeps `true`. `formal/verus/src/process_role.rs` proves the table. See [`docs/operations/process-roles.md`](operations/process-roles.md). |
| `background.rs` | Registers one Autumn background task per Harvest runtime, and `harvest.queues` for the declared queues (issue #2480). Each task runs the loop that the runner prepared, until the Autumn drain. |
| `durable_route.rs` | Durable routes: the `DurableRoute` extractor runs an Autumn route as a workflow keyed by the request's `Idempotency-Key`. A retry attaches to the same run through the start-idempotency claim. No migration and no new event. See [`docs/durable-routes.md`](durable-routes.md). |
| `durable_route/stream.rs` | Durable streaming: `DurableCall::stream()` answers with a resumable SSE stream of the run's `publish_durable_progress` chunks. The SSE id is `<attempt>.<offset>`. No migration and no new event. See [`docs/durable-routes.md`](durable-routes.md#stream-the-run). |

---

## Macro Usage

```rust
use autumn_harvest::prelude::*;

#[workflow]
async fn onboarding(ctx: &WorkflowContext, user_id: i64) -> Result<(), String> {
    // ... orchestrate activities
    Ok(())
}

#[activity(start_to_close = "30s", queue = "email-workers")]
async fn send_email(ctx: &ActivityContext, addr: String) -> Result<(), String> {
    // ... I/O, external calls
    Ok(())
}

let app = autumn_web::app()
    .workflows(workflows![onboarding])
    .activities(activities![send_email])
    .worker(WorkerConfig::default())
    .harvest_api("/api/harvest");
```

The `workflows`, `activities`, `worker`, and `harvest_api` methods above are provided by `autumn-harvest-plugin::HarvestPlugin`, not the core crate.

Supported `#[activity]` attribute keys:
- `start_to_close = "30s"` — duration string parsed by `task_duration()`
- `heartbeat_timeout = "10s"`
- `schedule_to_start = "5m"`
- `retry = RetryPolicy::exponential(3, Duration::from_secs(1))` — any expression
- `queue = "email-workers"` — task queue name
- `local = true` — run inline on the workflow worker (see Local Activities below)

Duration strings: `"30s"`, `"5m"`, `"1h"`. Parsed via Harvest core's local `task_duration()` helper.

Supported `#[workflow]` attribute keys (all optional):
- `execution_timeout = "30m"` / `chain_execution_timeout = "7d"` / `sla = "2h"` — duration strings
- `concurrency(key = "input.tenant_id", limit = 10)` — per-key concurrency (issue #247)
- `debounce(key = …, window = …, max_wait = …)` / `batch(…)` / `throttle(rate = "100/m", …)` — admission policies
- `max_input_bytes = 4_194_304` — per-workflow payload cap raiser (issue #252)
- `owner = "team"` / `runbook = "url"` / `severity = "page"` / `description = "…"` — ops metadata
- `retry = RetryPolicy::exponential(3, Duration::from_secs(1))` — workflow-level retry (issue #523)
- `mcp` / `mcp = true` — expose as an MCP tool (issue #597)
- `activities = [send_email, charge_card]` / `children = [generate_report]` — opt-in declared
  dependencies, resolved against the registered activity/workflow catalogs at deploy-time
  preflight (issue #802; see `docs/getting-started/10-operations.md`)
- `allow_nondeterministic_apis` — suppress the determinism guardrails for this function

### Embedder Primitives — SignalWithStart (issue #244)

`signal_with_start_workflow_execution` is the atomic *start-or-attach + signal*
primitive built for webhook receivers and idempotent event-driven flows. It
collapses the racy fetch-then-start-then-signal trio into one shard-local
transaction. The same primitive is exposed over HTTP as
`POST /api/harvest/workflows/{workflow_name}/signal-with-start`.

**Outcome matrix** — `reuse_policy` × prior execution state:

| Prior state | `AllowDuplicate` | `RejectDuplicate` | `AllowDuplicateFailedOnly` | `TerminateIfRunning` |
|-------------|------------------|-------------------|---------------------------|----------------------|
| none | start + signal | start + signal | start + signal | start + signal |
| RUNNING / SUSPENDED | signal existing | `Err(AlreadyExists)` | signal existing | cancel + start + signal |
| COMPLETED | start fresh + signal | `Err(AlreadyExists)` | start fresh + signal | start fresh + signal |
| FAILED | start fresh + signal | `Err(AlreadyExists)` | start fresh + signal | start fresh + signal |
| CANCELLED | start fresh + signal | `Err(AlreadyExists)` | start fresh + signal | start fresh + signal |
| TERMINATED | start fresh + signal | start fresh + signal | start fresh + signal | start fresh + signal |

For terminal priors, `AllowDuplicate` and `AllowDuplicateFailedOnly` diverge
from the standalone `start_or_load_workflow_execution` semantics (which return
the existing terminal run): signal-with-start escalates internally to a
fresh start so the spec's "no signal silently dropped" invariant holds.

`TERMINATED` is the *sealed* state set by the reset path: the row is released
from the partial unique index, so `RejectDuplicate` no longer treats it as a
duplicate. The reset operator explicitly opted the prior row out of the
uniqueness scope, matching the broader `start_or_load_workflow_execution`
semantics.

**Shared start step (#1440).** Signal-with-start and update-with-start share
one start path in `execution/`. `with_start_params!` builds the
`StartWorkflowParams`. `start_or_attach` resolves the policy, starts or loads
the run, checks the input, escalates a terminal prior, and applies the debounce
gate. `StartEffects` holds the work that runs after commit. Each route passes
its differences as data: the start provenance, the live states, and the input
schema. Update-with-start accepts `SUSPENDED` as live. Signal-with-start does
not. The input check runs only when the start creates a run. An attach
writes no input (issue #918). Signal-with-start also cancels a `TerminateIfRunning` prior before the
start step. Update-with-start cancels it inside the start step.

**Idempotency dedupe is scoped to the logical workflow**, not the
`workflow_exec_id`. A webhook retry carrying the same `idempotency_key` that
arrives after the original execution has reached a terminal state will be
recognised as a duplicate and short-circuited: no fresh execution is started
and no second signal is queued, even though the fresh-start escalation would
otherwise create a new `exec_id`. The dedupe joins `harvest_signals` to
`harvest_workflow_executions` so the per-shard partial unique index
(`workflow_exec_id, idempotency_key`) is augmented with a
`(workflow_name, workflow_id)` scope.

`SignalWithStartOutcome.started_fresh` distinguishes a freshly inserted run
from one attached to an existing live execution; `signal_delivered` reports
whether the signal row was actually queued (it is `false` when the prior
execution is terminal or the `idempotency_key` matched a row that was
already enqueued).

**Event ordering.** On fresh start the call appends only `WorkflowStarted` in
this transaction; the signal is staged as a `harvest_signals` row that the
worker's existing `ingest_pending_signals` path promotes to `SignalReceived`
*before* the workflow function is first dispatched. No new `WorkflowEvent`
variant is introduced — the issue's append-only invariant is preserved by
construction.

**Idempotency key.** `idempotency_key: Option<String>` is backed by a partial
unique index on `harvest_signals (workflow_exec_id, idempotency_key) WHERE
idempotency_key IS NOT NULL`. Two webhook deliveries carrying the same key
produce exactly one `SignalReceived` event.

**Input schema validation (issue #373) — fresh start only.**
`SignalWithStartParams.workflow_info: Option<&WorkflowInfo>` lets a caller
supply the target workflow's registered info so `input` (`start_input`) is
validated against its published JSON Schema, when one is set. Validation
runs *inside* the start transaction's `FOR UPDATE` lock and *only* when the
call actually creates a fresh execution (`SignalWithStartOutcome::started_fresh
== true`) — never on an attach, since `start_input` is never written there. A
schema-invalid fresh start returns `HarvestError::InputValidationFailed { violations }`
and rolls back with no execution row persisted. `None` skips validation
entirely (a schema-less workflow, or a caller — e.g. the typed client stub,
whose `input: I` is already checked by Rust's type system — that intentionally
never validates). The HTTP route below always passes the registered
`WorkflowInfo`, so schema validation applies uniformly to every JSON caller
without ever rejecting a legitimate signal to an already-running execution
because its *signal* payload doesn't match the *start*-input schema (a real
bug fixed in issue #918's review of the webhook receiver, which reuses this
same primitive for `#[webhook(signals = ...)]` targets).

HTTP route:
- `POST /api/harvest/workflows/{workflow_name}/signal-with-start` with body
  `{ workflow_id, start_input, signal_name, signal_payload, id_reuse_policy?, idempotency_key?, queue?, memo?, search_attrs?, execution_timeout_secs? }`
  → `201 Created` (fresh start) or `200 OK` (attached) with response
  `{ execution_id, workflow_name, workflow_id, state, started_fresh, signal_delivered }`.
- `409 Conflict` when `id_reuse_policy = reject_duplicate` rejects an
  existing execution.

See `examples/signal_with_start_webhook.rs` for a worked Stripe webhook
example.

### Standalone Start — Conflict Policy (issue #685)

The plain `POST /workflows/{workflow_name}/start` route (and the CLI
`harvest workflow start`) accepts **two orthogonal axes** for handling a
`(workflow_name, workflow_id)` collision:

- **`reuse_policy`** (unchanged, 4 values) governs a **terminal** prior run
  (`COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`/`SUSPENDED`).
- **`conflict_policy`** (new) governs an **active** (`RUNNING`/`PAUSED`) prior
  run. `unspecified` (the default) defers to the reuse policy's *native* active
  behavior, so omitting the field is byte-for-byte identical to today.

The two axes are independent: `conflict_policy` has no effect on a terminal
prior, and `reuse_policy` has no effect on an active prior (except via the
`unspecified` fallback).

**Effective ACTIVE-prior behavior** — `reuse_policy` (rows) × `conflict_policy`
(columns). Cells: `Err(AlreadyExists)` (409) / *return existing* (attach, 200) /
*cancel + start fresh* (201).

| reuse_policy \ conflict_policy | `unspecified` (default) | `fail` | `use_existing` | `terminate_existing` |
|--------------------------------|-------------------------|--------|----------------|----------------------|
| `allow_duplicate`              | return existing (attach) | Err(AlreadyExists) | return existing (attach) | cancel + start fresh |
| `reject_duplicate`             | Err(AlreadyExists)      | Err(AlreadyExists) | return existing (attach) | cancel + start fresh |
| `allow_duplicate_failed_only`  | return existing (attach) | Err(AlreadyExists) | return existing (attach) | cancel + start fresh |
| `terminate_if_running`         | cancel + start fresh    | Err(AlreadyExists) | return existing (attach) | cancel + start fresh |

**Backward continuity.** The `unspecified` column *is* today's four `reuse_policy`
variants exactly — `(reuse, conflict=unspecified)` is byte-for-byte the pre-#685
behavior for every reuse policy. Terminal priors are unaffected by
`conflict_policy` entirely.

**AC-3 — the idempotent-starter shape.** `reuse=terminate_if_running` +
`conflict=use_existing` gives *fresh-for-all-terminal* + *attach-active*: a
terminal prior is replaced with a fresh run (the `terminate_if_running` *terminal*
half is unchanged — it always starts fresh), while `use_existing` overrides
`terminate_if_running`'s *active* half from **cancel** to **attach**, so a still-
running prior is returned rather than cancelled. This is the canonical
"start-or-attach a singleton entity workflow" pattern with a single HTTP call.

**HTTP mapping.**
- *attach* → `200 OK`, `created: false` (and `started_fresh: false` **when the
  request sent a `conflict_policy` field** — sending the field, even
  `unspecified`, opts into the attach-vs-fresh distinguisher; omitting it keeps
  the response byte-for-byte identical to today).
- *cancel + start fresh* → `201 Created`, `started_fresh: true`.
- *fail over an active prior* → `409 Conflict`.
- **Admin auth (capability-precise gate, #685 review).** Admin is required
  **iff the request can cancel a live run** — i.e. the resolved active-prior
  behavior (the matrix cell) is *cancel + start fresh* (`Terminate`). That is
  exactly `conflict=terminate_existing` (any reuse), or
  `reuse=terminate_if_running` with the **default/omitted** conflict
  (`unspecified` → native `Terminate`). Without admin these → **`401`**. The
  other two active resolutions never cancel live work and are **non-admin**:
  *attach* (`use_existing`, or the native-attach reuse policies) and *fail*
  (`fail`). In particular the flagship idempotent-starter
  `reuse=terminate_if_running` + `conflict=use_existing` resolves to *attach*
  and is **not** admin-gated — a non-admin webhook/cron caller can use it
  directly. The gate is computed from the parsed policies via
  `effective_active_conflict_behavior(reuse, conflict) == ActiveConflictBehavior::Terminate`,
  so an invalid policy value returns `400` before the gate is reached.
- an unknown `conflict_policy` value → `400`.

**Deferred-start restriction.** A non-default `conflict_policy` combined with a
**throttle / debounce / batch** policy returns `400`: those defer the start, so
there is no active prior to resolve at request time. `unspecified` (or omitting
the field) is always accepted. `conflict_policy` combined with `idempotency_key`
(#808) is allowed — they compose.

**Concurrency note (#685 review).** Concurrent `terminate_existing` starts of
the same `(workflow_name, workflow_id)` against one live prior are
last-writer-wins and **converge to a single surviving run via a bounded internal
retry** — no transient `NotFound` is surfaced. A loser whose post-INSERT
`load_workflow_execution_by_key_for_update` observes the winner seal the prior
row it locked (a pre-existing seal race, more reachable now that
`terminate_existing` has no pre-check) is retried internally: under READ
COMMITTED each SELECT gets a fresh snapshot, so the loser picks up the winner's
committed replacement RUNNING row and starts fresh against it (a bounded cap
guards the pathological "sealed without a replacement" case, falling back to the
pre-existing `NotFound`). It does **not** corrupt data, deadlock, or double-run —
the seal + insert is transactional, and `use_existing` never enters this branch.

### Typed Dispatch

Use the companion functions generated by `#[workflow]` and `#[activity]` instead of raw string names when dispatching from within a workflow. The companion name is `{fn_name}_info()` (the public alias for the hidden `__autumn_{workflow|activity}_info_{name}()` function).

| Raw (string-based)                                            | Typed (info-based)                                           |
|---------------------------------------------------------------|--------------------------------------------------------------|
| `ctx.execute_activity_raw("send_email", json!(...), "q")`    | `ctx.execute_activity(&send_email_info(), input).await?`     |
| `ctx.execute_activity_raw_with_opts("send_email", ..., "q")` | `ctx.execute_activity_with_opts(&send_email_info(), input, queue_override, retry, timeout).await?` |
| `ctx.execute_local_activity_raw("checksum", ...)`            | `ctx.execute_local_activity(&checksum_info(), input).await?` |
| `ctx.spawn_child_workflow_raw("child", json!(...))`           | `ctx.spawn_child_workflow(&child_info(), input).await?`      |
| `ctx.wait_for_signal("approved")`                             | `ctx.receive_signal::<Approval>("approved").await?`          |
| `ctx.wait_for_signal_timeout("approved", timeout)`            | `ctx.receive_signal_timeout::<Approval>("approved", timeout).await?` |
| `ctx.spawn_child_workflow_timeout("child", json!(...), timeout)` | `ctx.execute_child_workflow_timeout::<O>(&child_info(), input, timeout).await?` |

`execute_activity` delegates to `execute_activity_with_opts` with all overrides `None`, so `ActivityInfo` defaults (queue, retry policy, start-to-close) are consistently applied. The `queue_override` in `execute_activity_with_opts` takes priority over `info.default_queue` which takes priority over `"default"`.

```rust
#[activity(start_to_close = "30s", queue = "email-workers")]
async fn send_email(ctx: &ActivityContext, addr: String) -> Result<(), String> { /* ... */ }

#[workflow]
async fn onboarding(ctx: &WorkflowContext, user_id: i64) -> Result<(), String> {
    // Queue and retry defaults come from send_email_info() — no magic strings.
    ctx.execute_activity(&send_email_info(), format!("user-{user_id}@example.com")).await?;

    // Override the queue for priority routing; keep all other defaults.
    ctx.execute_activity_with_opts(
        &send_email_info(),
        format!("user-{user_id}@example.com"),
        Some("priority-email"),
        None,
        None,
    ).await?;

    // Child workflows — output type is inferred from the annotation.
    let report: ReportResult = ctx.spawn_child_workflow(&generate_report_info(), user_id).await?;

    // Typed signal receive — payload deserialized directly.
    let approval: Approval = ctx.receive_signal("approval").await?;
    Ok(())
}
```

Local activities also have a `_with_opts` variant for per-call retry/timeout overrides:
```rust
ctx.execute_local_activity_with_opts(&checksum_info(), data, Some(retry_policy), Some(timeout)).await?;
```

### Signal-or-Deadline Waits (issue #476)

`receive_signal_timeout` / `wait_for_signal_timeout` bound a signal wait with a durable deadline — the primitive for human-in-the-loop and callback-driven flows (approval gates, payment confirmations, webhook callbacks with an SLA):

```rust
#[workflow]
async fn document_review(ctx: &WorkflowContext, doc_id: String) -> Result<String, String> {
    // Two lines: await approval, else auto-reject after 24 hours.
    let decision: Option<Decision> = ctx
        .receive_signal_timeout("approval", Duration::from_secs(24 * 60 * 60))
        .await
        .map_err(|e| e.to_string())?;
    match decision {
        Some(d) => Ok(format!("decided by {}", d.approver)),
        None => Ok("auto_rejected".to_string()),   // deadline fired first
    }
}
```

`Ok(Some(payload))` when the signal arrives before the deadline; `Ok(None)` when the durable timer fires first. The untyped `wait_for_signal_timeout` returns `HarvestResult<Option<Value>>`, mirroring the `wait_for_signal` / `receive_signal` pairing.

**Determinism contract.** The race composes the existing `TimerStarted`/`TimerFired` and `SignalReceived` events — **no new `WorkflowEvent` variant, no migration**. The winner is decided by **recorded history order**: whichever of `SignalReceived` or `TimerFired` appears first in `harvest_events` wins on every replay, regardless of wall-clock timing on the replaying worker. A history containing both events always replays to the same branch (`HistoryMatcher::match_signal_or_timer`, returning the `SignalOrTimerMatch` enum). When the signal wins, the stray `TimerFired` from the still-armed durable timer is consumed transparently; when the timer wins, **no signal payload is consumed** — a late delivery remains observable by a subsequent `receive_signal*` call.

Mechanics: each call deterministically derives a race timer ID (`__signal_timeout:{seq}:{signal_name}` from a per-context counter) and, on first live execution, suspends with a `StartTimer` + `WaitForSignal` command batch (a suspension shape the worker already supports; the timer row is deduped by `timer_id` on re-park). The mixed park self-wakes if a signal arrived while the task was still executing, so an early approval is processed immediately rather than at the deadline. Wake-up ingest appends due timer fires and pending signals in occurrence order (DB-clock `received_at` vs DB-clock-anchored `fires_at`), so a worker claiming the woken task late cannot flip an on-time signal to the timeout branch. `timeout` is rounded up to whole seconds. Composition caveat: like `ctx.timer` and `wait_for_signal` today, the race cannot share one suspension batch with `ScheduleActivity` or `StartChildWorkflow` commands (`tokio::join!` with `execute_activity`/`spawn_child_workflow` is rejected by the worker's suspension-shape handler) and is deferred — not raced — by an inline `RunLocalActivity` sibling (`extract_run_local_activity` drops wait commands, so the deadline is only armed after the local activity completes). All three are pre-existing engine limitations shared by every wait primitive. The replay matcher already tolerates interleaved sibling events (activities, local activities, child workflows, markers, side effects, sibling timers, and stashed signals compete at their recorded history positions) so histories from a future mixed-batch implementation replay correctly. `WorkflowTestEnv` supports both branches without real sleeping: `queue_signal(...)` exercises the signal branch, omitting it auto-fires the deadline timer. See `examples/approval_with_timeout.rs`.

### Child-or-Deadline Waits (issue #779)

`execute_child_workflow_timeout` / `spawn_child_workflow_timeout` bound a **child-workflow** await with a durable deadline — the primitive for a sub-orchestration that must not run past an SLA (a per-tenant onboarding flow, a batch pipeline, a partner callback that itself spawns activities and timers). It mirrors `receive_signal_timeout` (#476), one level up: instead of racing a signal against a timer, it races a **child workflow's terminal outcome** against a timer.

```rust
#[workflow]
async fn parent(ctx: &WorkflowContext, order: Order) -> Result<String, String> {
    // Await a child sub-orchestration, else run plan B after 10 minutes.
    match ctx.execute_child_workflow_timeout::<FulfillResult>(
        &fulfill_child_info(), order.clone(), Duration::from_secs(600),
    ).await.map_err(|e| e.to_string())? {
        Some(result) => Ok(result.tracking_id),          // child finished in time
        None => Ok(fallback_dispatch(&order)),           // deadline fired first; child was request-cancelled
    }
}
```

`Ok(Some(output))` when the child reaches a terminal **success** before the deadline; `Ok(None)` when the durable timer fires first (the still-running child is **request-cancelled** on the deadline); `Err(_)` when the child **fails** before the deadline — the typed failure is preserved end-to-end (issue #767), so `err.workflow_error_type()`/`workflow_details()`/`is_workflow_non_retryable()` are all readable on the parent side. The untyped `spawn_child_workflow_timeout` returns `HarvestResult<Option<Value>>`, mirroring the `spawn_child_workflow` / `spawn_child_workflow_raw` pairing.

**Determinism contract.** The race composes the existing child-completion events (`ChildWorkflowStarted`/`ChildWorkflowCompleted`/`ChildWorkflowFailed`) and the existing `TimerStarted`/`TimerFired` events — **no new `WorkflowEvent` variant, no migration** (core-only, no engine-schema change). The winner is decided by **recorded history order**: whichever of the child terminal or `TimerFired` appears first in `harvest_events` wins on every replay, regardless of wall-clock timing on the replaying worker, so the outcome is order-stable across workers and replays (`HistoryMatcher::match_child_or_timer`, returning the `ChildOrTimerMatch` enum, exported from `lib.rs`). When the child wins, the still-armed deadline timer is **proactively torn down** via a `CancelRaceLosers { timers: [...] }` bookkeeping command (`queue::delete_pending_timer`) — pushed on every resolution cycle (strict-replay-safe, since the delete appends no event, mirroring `ctx.race()`'s `race_timer_signal_impl`) so the unfired `harvest_timers` row cannot pin the terminal parent via `retention::has_inflight_dependencies`; when the timer wins, the loser child's terminal is consumed transparently and the child is request-cancelled via a `CancelRaceLosers` bookkeeping command in the same deadline-resolving cycle (gated on `child_already_terminal` so the cancel is emitted on exactly the one live cycle the child is still running).

**Canary replay of an in-flight child-timeout is not a false non-determinism (Codex P2).** A running workflow parked on `spawn_child_workflow_timeout` replays to `ChildOrTimerMatch::InProgress` at the recorded-history frontier (the `ChildWorkflowStarted`/`TimerStarted` pair is recorded, but neither resolution is). The deploy replay canary (`run_workflow_canary`) samples exactly such executions and expects them to *suspend* → `ReplaySucceeded`, so the `InProgress` arm suppresses its strict-replay non-determinism error under `self.canary_mode && position >= len` — mirroring `check_strict_replay_no_match`'s canary-at-end exception exactly, and falling through to re-park. Genuine-divergence detection is untouched: a real code-vs-history divergence resolves as `ChildOrTimerMatch::Diverged` (always nd-errors, never canary-excepted), and strict `WorkflowReplayer` runs (non-canary) still treat an unresolved race as a fixture problem.

**Over-deadline child terminal ordering (Codex P1 + P2-D).** Because the matcher is pure recorded-order, a child that completes/fails **after** its deadline must not be allowed to win just because its terminal was appended out-of-band before the overdue `TimerFired`. **Every** out-of-band path that appends a child terminal to a live parent therefore calls `worker::materialize_due_child_timeout_deadlines` to append any currently-**due** `__child_timeout:` deadline as a `TimerFired` **before** the child terminal: the worker child-wake path (`worker::wake_parent_for_child_completion`/`wake_parent_for_child_failure`, P1), the operator cancel/terminate path (`execution::notify_awaited_parent_of_child_terminal`, P2-D), and the child's own execution-timeout path (`timeout::wake_parent_for_child_timeout`, P2-D). So a deadline that has passed is observed by every replay regardless of when the parent is claimed or how the child terminated (completion, failure, operator cancel/terminate, or the child's own execution timeout) — a deadline reached ⇒ `None` even when the parent is claimed late, matching the #476 signal-or-deadline guarantee. The due rows are selected `FOR UPDATE` (EvalPlanQual makes `fired = false` exactly-once against the parent-claim `ingest_due_timers_and_signals`), scoped strictly to the `__child_timeout:` prefix (unrelated `ctx.timer()` rows are never fired or reordered), and a child with no due deadline materializes nothing (byte-identical to the pre-fix wake path). The already-recorded loser child terminal that follows is consumed by `match_child_or_timer`'s existing timer-win branch (`consume_loser_child_terminal`, which handles both completed/failed losers), so no cancel is pushed for it.

**Lock-ordering convention for `materialize_due_child_timeout_deadlines` (Codex round-11 P2 ABBA fix).** The materializer acquires the **parent execution row `FOR UPDATE` FIRST, then the due `harvest_timers` rows `FOR UPDATE`** — the unified `harvest_workflow_executions` → `harvest_timers` order (documented in a convention comment at the materializer, mirroring the `harvest_external_tasks` task-row → execution-row convention documented in `timeout/` from the issue #609 round-9 hardening). This is load-bearing: the operator cancel/terminate path (`notify_awaited_parent_of_child_terminal`) already holds the parent execution row `FOR UPDATE` before calling the materializer, whereas the worker-wake (`wake_parent_for_child_completion`/`_failure`) and child-execution-timeout (`wake_parent_for_child_timeout`) callers reach it with **no** outer parent lock. Had the materializer taken the timer lock first, those two orderings would invert (ABBA): two concurrent wakes of the same overdue parent — one via a normal child completion/failure (timer-first) and one via an operator cancel/terminate of a *sibling* child (execution-row-first) — would deadlock, and Postgres would abort a healthy terminal notification. Locking the parent execution row first at the top of the materializer (a same-transaction no-op re-lock for the operator path) unifies every call site onto execution-row → timer, so no cycle is possible; a gone parent short-circuits to `Ok(0)` and the caller's own `append_single_event` surfaces the `NotFound` unchanged. The materializer is the **only** `harvest_timers FOR UPDATE` writer (the parent-claim `ingest_due_timers_and_signals` uses a plain `.load()` + `append_events`, taking no `FOR UPDATE` on either table), so forcing execution-first there introduces no new inversion. Deterministically pinned by `materializer_locks_execution_row_before_timers_no_abba` in `tests/integration/child_timeout_tests.rs`, which holds the parent execution row lock open and proves — via a `FOR UPDATE NOWAIT` probe while the materializer is blocked — that the timer row is not yet locked (a probe that would fail under the pre-fix timer-first order).

#### Lock-order table

This table lists the main lock-ordering rules in the engine (issue #1822). The
argument above is the model for each row. When two paths take the same two
locks in opposite order, Postgres aborts one of them with `40P01`.

A new path that takes two locks from a row takes them in the order that row
gives. A path that cannot do that adds a row under "Known cycles". It then runs
its transaction under `tx_retry::run_with_conflict_retry`, or returns the error
so the task runs again. Each retry increments `harvest.db.transaction_retry`. A
steady `reason="deadlock"` rate in production points to a missing row.

**Ordered paths.** Each row gives one order that every path on those locks
follows. Rows 14 to 18 and row 21 list the known exceptions.

| # | Lock order | Where | Why | Pinned by |
|---|---|---|---|---|
| 1 | Execution row, then due `harvest_timers` rows | `materialize_due_child_timeout_deadlines` (issue #779) | The operator cancel path already holds the execution row. See the argument above. | `materializer_locks_execution_row_before_timers_no_abba` |
| 2 | Execution row, then `harvest_task_queue` row | Workflow-task persist (`check_paused_and_park`, issue #383). `enforce_activity_timeout`, `finalize_activity_completion` and `resume_workflow_execution` (issue #619). | Pause, persist and timeout paths all start from the execution row. | `locked_deadline_reread_never_precedes_the_execution_lock` |
| 3 | `harvest_external_tasks` row, then execution row | `external_task.rs` completion paths (they lock the run row to refuse an ended run, issue #2006), the external-task timeout scanner (issue #609) and the `remote_task` settle. The worker suspension path holds the execution row and reads the task row with no lock (`read_external_task_for_park`). | The completion paths lock the task row first. The scanner must match them. Each state writer locks the execution row before it writes, so the worker read sees the committed state without a task-row lock. | `the_worker_park_read_never_waits_on_an_external_task_row`, `the_worker_park_path_takes_no_external_task_row_lock` |
| 4 | Queue advisory lock, then execution row, then task row | `schedule_to_start` enforcer and `resume_queue` (`queue_pause.rs`) | `resume_queue` takes the advisory lock, then the task rows. The claim path holds task rows and calls `try_lock_queue_for_claim`. That lock never waits. | `enforcer_takes_the_queue_lock_before_the_row_locks_no_abba` |
| 5 | Admission advisory lock, then execution row | `lock_execution_admission` on every start path (issue #1596) | A signal-with-start locks the incumbent row. An ordinary start takes the advisory lock first. One order closes the cycle. | — |
| 6 | Execution row, then cross-shard outbox row | Cross-shard child relay (`cross_shard_child.rs`) | The parent persist appends events, so it locks the parent row before it writes an outbox row. | — |
| 7 | Child execution row, then parent execution row | Child completion and failure wake the parent. The re-park path locks child rows, then the parent task row. | The parent park path skips the child-row check, so it never takes the reverse order. | — |
| 8 | Mutex advisory lock, then mutex lock and waiter rows | Every acquire, release, reclaim and sweep in `mutex.rs` (issue #691) | The terminal auto-release sweep runs inside the terminal commit. Advisory-first removes the inversion. | — |
| 9 | Quota advisory locks, sorted | Scanner batches sort by lock id (`quota_lock_order.rs`, issues #1230, #1752). Child fan-out sorts by `(workflow_name, key)` (issues #946, #1228, #1484). | Two batches that need the same keys visit them in one order. The two sort keys differ, so a scanner batch and a fan-out are not ordered against each other. | `same_order_lock_acquisition_never_deadlocks`, `opposite_claim_orders_fire_keys_in_the_same_order` |
| 10 | Execution row, then quota advisory lock | Each scanner fire and each direct start (`quota_lock_order.rs`) | A scanner that took every quota key first would wait on the uncommitted row of a direct start. | — |
| 11 | Rate-limit bucket rows in byte order (`COLLATE "C"`) | Throttle scanner batch (`pre_lock_rate_limit_buckets_for_claimed_batch`, issue #1230). Dynamic-rate bucket registration sorts by key (issue #1127). | One statement locks the batch in sorted order. A locale collation would change the order. | `dedupes_and_sorts_the_same_regardless_of_claim_order` |
| 12 | Two `ctx.mutex` keys in sorted key order | Workflow code (author rule, see "Cross-key deadlock" in the Durable Mutex section) | A durable mutex is held across transactions. Postgres does not detect this cycle, so no retry resolves it. Only the lease expiry ends it. | — |
| 13 | Task row (`SKIP LOCKED`), then the `harvest_fairness_state` row of its key | The fair claim's charge (`queue::FAIR_CHARGE_SQL`, issue #1976), the last statement of the claim transaction | Each fair claim locks its task row first. Prune takes state rows with `SKIP LOCKED`, and the weight API never locks a state row. | `concurrent_fair_claims_keep_every_charge` |
| 19 | DR generation row, then the `harvest_decision_owner` row, then the execution row | Each owner-mode decision transaction (`assert_decision_fence`, issue #2251). Acquisition, renewal, release and the DR bump take the generation row, then owner rows. | ADR 0009 decision 6. An acquisition holds the owner row `FOR UPDATE` and waits for commits. A batch acquisition (`acquire_many`, issue #2296) locks with `SKIP LOCKED`. It never waits for an owner row. Each decision transaction fences first. The late fence in an event insert waits at most 250 ms and then fails closed, so it cannot deadlock. A nested fence inside `decision_owner::fenced_scope` sends no query: the first fence of the transaction already holds both rows (issue #2252). An owned claim (issue #2252) locks its task row, then the owner row `FOR KEY SHARE SKIP LOCKED` in the claim guard. It never waits for the owner row, so that order adds no wait edge. | `a_decision_takes_the_owner_row_before_the_execution_row`, `a_multi_row_renewal_locks_rows_in_ascending_order` |
| 20 | Claim slot advisory lock, then every lock of the claim | Each claim with `claim_slots_per_shard` set (`queue::take_claim_slot`). It is the first statement of the claim transaction. | The slot lock is a try lock, so it never waits. No path waits for it. So it adds no wait edge. A miss ends the transaction before any row lock. The key is outside the `hashtext` range, so no concurrency-key lock shares it. | `the_slot_statement_takes_one_slot_until_commit` |
| 22 | Execution row, then the queue advisory lock as a shared try lock | A decision that starts its activities (`send_queue_gate` in `worker/eager.rs`). See `docs/design/DESIGN-eager-activity-start.md`. | It is the reverse of row 4. The lock is a try lock, so the decision never waits for it. A miss sends each row to the queue. `pause_queue` and `resume_queue` take the lock first, so they hold nothing while they wait for the decision. | `an_open_pause_transaction_holds_the_rows_without_a_wait` |

**Known cycles.** In each row, Postgres aborts one side as a whole. That side
is safe to run again. Only rows 14 and 15 run again automatically.

| # | Lock order | Where | Why | Pinned by |
|---|---|---|---|---|
| 14 | Own execution row, then the target execution row | Inline external signal and cancel (`persist_external_signal_inline`) | Two runs that target each other in one cycle invert. `tx_retry` runs the victim again (issue #1822). | `two_persist_transactions_deadlock_and_both_commit` |
| 15 | Execution row, then a lock that another path holds | Any workflow-task persist | A conflict now resets the task, and replay runs the cycle again (issue #1822). | `a_deadlocked_terminal_persist_runs_the_cycle_again` |
| 16 | Concurrency-key advisory lock and mutex advisory lock | `cancel_running` admission with `ctx.mutex` (issue #691). See `docs/sharding.md`. | The two features take the keys in opposite orders. The start aborts atomically. An API start returns the error. | — |
| 17 | Source execution row, then the target `workflow_id` occupant | Re-run with a `workflow_id` override (`execution/`) | Two re-runs that name each other's `workflow_id` invert. No total order exists without another lock. | — |
| 18 | Task row, then execution row (the reverse of row 2) | Poison-pill reclaim (issue #1182) | It reclaims only the task of a dead worker, so a live persist rarely meets it. The terminal guard tries `SKIP LOCKED` first. After a skip, it waits at most 100 ms in a savepoint (issue #2252). That bound is far below `deadlock_timeout`, so the guard ends a cycle and withdraws. | `a_task_row_first_peer_touching_the_execution_row_never_deadlocks_the_release` |
| 21 | Execution row, then `harvest_external_tasks` rows (the reverse of row 3) | Workflow reset (`reset_workflow_execution`, `cancel_pending_external_tasks`) | Reset locks the source execution row, then cancels the pending external tasks with a waiting `UPDATE`. A completion, a deadline extension, the timeout scanner or a `remote_task` settle on the same run can close the cycle. The caller of the aborted side gets the error. Issue #3156 tracks the fix. | — |

#### Child-timeout race mechanics and caveats

Mechanics: each call deterministically derives a race timer ID (`__child_timeout:{seq}:{workflow_name}` from a per-context `child_timeout_seq` counter, a namespace disjoint from `__signal_timeout:`) and, on first live execution, spawns the child and arms the deadline in **one** mixed `StartChildWorkflow + StartTimer` suspension batch — the child is spawned by this call itself, atomically co-persisted with the timer (a dedicated worker `extract_child_timeout_race`/`persist_child_timeout_race` path, with a child-terminal self-wake re-check so a child that finishes in the park window is not missed). `timeout` is rounded up to whole seconds.

**Composition caveats** (mirroring `receive_signal_timeout`, enforced fail-loud):
- The race **cannot share one suspension batch with a *new* `ScheduleActivity` or `StartChildWorkflow`**. The child is spawned and raced inside the primitive's own single mixed batch, so you cannot `tokio::join!` two `execute_child_workflow_timeout` calls, nor race a child-timeout against other new work in one batch — `extract_child_timeout_race` requires exactly one child + one timer (whose `timer_id` carries the reserved `context::CHILD_TIMEOUT_TIMER_PREFIX` = `"__child_timeout:"`) + bookkeeping, and any extra command **or** a timer without that prefix falls through to the worker's generic "unsupported commands" failure (fail-loud, never silent corruption). This means a hand-rolled `tokio::join!(ctx.spawn_child_workflow(..), ctx.timer("mytimer", n))` (a plain child + an ordinary timer) is **not** mistaken for the child-timeout primitive (Codex P2-C) — it stays fail-loud, so its ordinary timer is never silently left undeleted on a child-win.
- On the deadline the default is **request-cancel** of the losing child (there is no "abandon on deadline" variant — a potential follow-up).
- **Known limitation — a workflow-handler panic before the deadline-cancel is persisted drops it (shared, pre-existing, not child-timeout-specific).** The deadline branch pushes a `CancelRaceLosers { children: [...] }` bookkeeping command and returns `Ok(None)`; the child is durably request-cancelled when that cycle's commands persist (via `apply_race_loser_cancellations`, wired into `persist_terminal_outcome_commands`/`persist_bookkeeping_and_requeue_workflow`/`persist_scheduled_activities`), so the request-cancel-on-deadline promise holds for every *normal* resolution — including the common `None => Ok(fallback)` shape, which persists the cancel on the terminal transaction. It does **not** hold when the workflow function **panics** after the deadline branch: the issue #782 panic-containment contract (R5) deliberately treats a panicked cycle's command buffer as untrustworthy and **discards all of its pending commands** on both the retry (`requeue_claimed_workflow_task_after_panic`) and terminal (`pending_cmds = Vec::new()` in `process_workflow_task`, before `persist_terminal_outcome_commands` is even reached) paths. A panic that recurs deterministically until the `workflow_panic_max_attempts` budget is exhausted therefore seals the parent `FAILED` with the over-deadline child never request-cancelled — the awaited child (`parent_close_policy = NULL`) is also not covered by `apply_parent_close_cascade`, so it runs to its own natural terminal (or its own `execution_timeout`, #243) as orphaned, wasted work. This is the **same broad class** as the documented fan-out limitation (a panicking/failing cycle before persist drops its `StartChildWorkflow` commands) — the fix is a cross-cutting change to the #782 discard-panicked-commands contract, not a local `persist_terminal_outcome_commands` tweak (which already replays `CancelRaceLosers` correctly on every non-panic path), and is out of scope here.
- **Known limitation — deadline-cleanup dropped if the event hard cap trips on the same cycle (shared, pre-existing, not child-timeout-specific).** If the parent hits its event-history hard cap on the same decision cycle the deadline branch resolves, the seal routes through `fail_workflow_for_history_cap` → `move_workflow_to_dlq_for_history_cap`, which bypasses `persist_terminal_outcome_commands` and therefore drops the deadline branch's `CancelRaceLosers` cleanup — the over-deadline child is not request-cancelled and its `__child_timeout:` timer row is left `fired = false`. This is the same terminal-seal-drops-pending-commands class as the #782 panic path and the #601 fan-out limitation, only reachable on a run already being force-killed at the hard cap; the awaited child runs to its own natural terminal (or its `execution_timeout`, #243) as orphaned work, and remediation is an operator cancel/terminate of that child.
- **Detached children are not supported** by this primitive (out of scope) — it always awaits/races an awaited child.
- The deadline timer is **proactively torn down** on a child-win (a `CancelRaceLosers { timers: [...] }` bookkeeping command that durably deletes the `__child_timeout:` row, matching `ctx.race()`'s loser cleanup), so an unfired `harvest_timers` row can never pin the terminal parent through retention (`has_inflight_dependencies` blocks on any `fired = false` timer). Note: `wait_for_signal_timeout` itself still leaves its timer armed on signal-win — the same latent retention leak, tracked as a separate follow-up.

`WorkflowTestEnv` supports both branches without real sleeping: a resolving child mock exercises the child branch, omitting it auto-fires the deadline timer. See `examples/child_with_timeout.rs`.

### Query Handlers

Query handlers let operators and UIs read arbitrary workflow-internal state without writing any event to `harvest_events`. They are pure synchronous functions registered via `WorkflowContext::register_query_handler` (typed) or `register_query` (no-arg shorthand). Use `#[query]` as a documentation marker on the handler function.

```rust
#[derive(serde::Deserialize)]
struct ProgressQuery { include_summary: bool }

#[derive(serde::Serialize)]
struct ProgressResponse { processed: u64, total: u64 }

#[workflow]
async fn batch_processor(ctx: &WorkflowContext, _input: ()) -> Result<(), String> {
    let processed = Arc::new(Mutex::new(0u64));
    let state = processed.clone();
    ctx.register_query_handler("progress", move |req: &ProgressQuery| {
        Ok(ProgressResponse { processed: *state.lock().unwrap(), total: 1000 })
    });
    ctx.register_query("status", || serde_json::json!("running"));
    // ... activities ...
    Ok(())
}
```

Management API:
- `POST /api/harvest/workflows/{exec_id}/query/{name}` with body `{"args": <value>}` → `{"result": <value>}`
- `GET /api/harvest/workflows/{exec_id}/queries` → sorted list of registered query names

Errors: `QueryHandlerNotFound` (404), `QueryHandlerPanicked` (503), `QueryTimedOut` (408), `HistoryUnavailable` (410).

**Terminal (closed) workflows are queryable for post-mortem state inspection (issue #612).** Querying a `COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`/`TERMINATED`/`CONTINUED_AS_NEW` execution no longer returns `409 WorkflowNotRunning`: the recorded history is replayed and the query is served (`200`) against the workflow's reconstructed internal state. A cooperatively-returning run (a `COMPLETED` run, or a `FAILED` run whose function returned `Err`) drives all the way to `Poll::Ready`, so the query reads the **final** state — a `FAILED` run therefore answers a "how far did you get?" query with its computed internal state, not the error string. A run the engine **sealed while its function was parked mid-command** — `CONTINUED_AS_NEW` (`continue_as_new` parks forever), `TIMED_OUT` (killed on an in-flight activity), or a mid-await external/hard `CANCELLED`/`FAILED` — replays to a *suspension* rather than `Poll::Ready`; because the recorded history still carries the terminal lifecycle event (the "terminal seal"), the query is served against the partial state reconstructed **at that recorded terminal point** (still `200`, never `410`). The drive is read-only — serving a terminal query appends **zero** events and performs **zero** writes. Caveats:
- **Unregistered name** on a terminal run → `404 QueryHandlerNotFound` (identical to the running contract — never a silent empty success).
- **History unqueryable** → `410 Gone` "history unavailable: …". This covers a terminal execution whose recorded history has **no terminal seal at all** — genuinely truncated: pruned by retention or released on reset — and one whose payloads were PII-erased (issue #495), which would otherwise compute against `{"_harvest_erased": true}` tombstones (detected via an O(1) check of the execution row's own tombstoned `input` column, not a full-history scan). `410` = "row present but history unqueryable"; a fully retention-**deleted** row (the row itself no longer exists) stays `404` = "row gone". It also covers **code drift** (Codex P2, PR #986 follow-up): if the workflow code changed since the run executed such that the driven handler settles to a servable state (`ReachedTerminal`, or a `Suspended` run sealed while parked) while genuine recorded **non-lifecycle** history remains unconsumed, the reconstructed state does not correspond to what actually happened → `410` rather than a misleading partial answer. A truthfully-replayed completed / sealed-while-parked run leaves only the trailing terminal-lifecycle seal unconsumed (excluded by `HistoryMatcher::has_non_lifecycle_unconsumed`), so it still serves `200`.
- **Spinning replay** → `408 QueryTimedOut`, bounded by `WorkerConfig::query_timeout` — never a hang. The bound applies to async-yielding replays; a workflow that busy-loops synchronously without ever `.await`-ing is out of scope, exactly as for the live executor.
- **Running/suspended** executions are unchanged: the drive stops at the first suspension and the query reads current partial state, regardless of outcome.

Configure the per-query timeout via `WorkerConfig::default().with_query_timeout(Duration::from_secs(10))` (default 5 s). Queries are replay-safe: they never emit `WorkflowCommand`s and leave zero footprint in `harvest_events`. The read-only, deadline-bounded replay driver is `executor::drive_query_replay` (returns `QueryReplayOutcome::{ReachedTerminal, Suspended, TimedOut}`); the pure classifier `executor::classify_terminal_query(outcome, sealed, has_unconsumed_history)` + `executor::history_reached_terminal_seal` maps a terminal execution's drive outcome to serve (200) / 408 / 410, with the `has_unconsumed_history` argument (from `ctx.history_has_unconsumed_events()`, computed after the drive) gating every `Serve` on the code-drift check.

### Current Details — operator status breadcrumb (issue #593)

`ctx.set_current_details(...)` publishes a freeform, human-readable "what is this run doing right now" string for operators triaging a live execution — the answer `GET /workflows/{id}` and `/stack` don't give (they report *state* and *what it's blocked on*, not *intent*). One call per phase, no handler to register or call by name:

```rust
#[workflow]
async fn fulfill_order(ctx: &WorkflowContext, order_id: String) -> Result<(), String> {
    ctx.set_current_details("step 1/2: charging card");
    // ... ctx.execute_activity(&charge_payment_info(), ...).await?;
    ctx.set_current_details("step 2/2: awaiting carrier pickup confirmation");
    // ... ctx.execute_activity(&ship_order_info(), ...).await?;
    ctx.set_current_details(""); // clear -- the run is about to complete
    Ok(())
}
```

An operator reads it back with the existing describe call:

```bash
curl http://localhost:8080/api/harvest/workflows/{exec_id} | jq -r '.execution.current_details'
```

**Semantics**: last-write-wins (each call overwrites the previous value); an **empty string clears** the field to `NULL` rather than persisting `""`; the value is **durable** — persisted to a `current_details` column on `harvest_workflow_executions` (migration `20260609000001_harvest_workflow_current_details`), so it survives worker restart and LRU cache eviction, not just held in process memory; **capped** at `DEFAULT_CURRENT_DETAILS_CAP_BYTES` (1 KiB, configurable via `HarvestBuilder::with_current_details_cap`) with deterministic UTF-8-boundary truncation — oversized input is truncated, never rejected, so a status breadcrumb can never wedge a workflow.

**Replay-safe by construction**: `set_current_details` is a no-op while `ctx.is_replaying()` is true — zero `WorkflowCommand`s, zero `WorkflowEvent`s on replay. The value rides an internal, replay-suppressed `WorkflowCommand::SetCurrentDetails` that is never appended to `harvest_events`; the worker resolves the **last** command in a cycle (`worker::latest_current_details_update`, a pure last-write-wins/empty-clears decision function) to a single targeted `UPDATE` (`store::update_current_details`), mirroring the heartbeat-checkpoint and `deadline_at` mutable-column pattern. **No new `WorkflowEvent` variant, no change to the adjacently-tagged event JSON contract, single additive migration, shard-local.** A `WorkflowReplayer` fixture whose workflow calls `set_current_details` (set, overwrite, and an empty-string clear) always reports `ReplaySucceeded` — see `tests/replayer_tests.rs::replay_workflow_with_current_details_calls_succeeds` and `examples/current_details_status.rs`.

Out of scope for this slice (per issue #593): a static, immutable run summary set once at start time; a dedicated query handler or SSE push for the field; indexing/filtering executions *by* `current_details` (that's the search-attributes surface, #506/#159); Vantage UI rendering.

### Signal Handlers (issue #546)

Signal handlers are the **push** counterpart to `wait_for_signal`/`receive_signal` (**pull**), completing the query/update/signal handler-registration trio. Register a handler once — typically at the top of the workflow body, alongside `register_query_handler`/`register_update_handler` — and it fires automatically for every matching `SignalReceived` event, at any point in the run, with zero hand-coded `select!`-style interleaving.

**Pull vs push — when to reach for which:**

| | Pull (`wait_for_signal` / `receive_signal`) | Push (`register_signal_handler`) |
|---|---|---|
| Shape | One `.await` at one code point | One registration call, dispatched whenever a match exists |
| Fits | "Block here until X happens" (approval gate, checkout) | "React to X at any time while doing other things" (cancel/pause/upgrade mid-run) |
| Return value | Caller gets the payload directly at the await point | Fire-and-forget; handler mutates author-captured state (e.g. `Arc<Mutex<T>>`) |
| Validation/rejection | N/A (signals are always accepted) | N/A — that's the `update` primitive's job |

```rust
#[derive(serde::Deserialize)]
struct CancelRequest { reason: String }

#[workflow]
async fn subscription(ctx: &WorkflowContext, tier: String) -> Result<String, String> {
    // Pure state mutation only -- see the "dispatch is per-cycle" caveat
    // below before adding a log line or external call inside a handler.
    let cancelled = Arc::new(Mutex::new(false));
    let state = cancelled.clone();
    ctx.register_signal_handler("cancel", move |req: CancelRequest| {
        *state.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        let _ = req.reason;
    });

    // Untyped variant for dynamic dispatch:
    ctx.register_signal_handler_raw("pause", |_payload: serde_json::Value| {
        // ...
    });

    // ... billing loop / activities, checking `cancelled` as needed ...
    Ok(tier)
}
```

**Mechanics.** `WorkflowContext::register_signal_handler` (typed, `Req: Deserialize`) and `register_signal_handler_raw` (untyped `serde_json::Value`) store the handler in an in-memory `SignalHandlerRegistry` (`signal_handler.rs`); registration is **storage-only** and never dispatches inline. Dispatch happens via `WorkflowContext::pump_signal_handlers`, triggered by `match_history`'s post-hook, which runs after every history-consulting call (an activity/timer/child-workflow/signal-wait match, a deterministic primitive like `system_now`/`new_uuid`/`side_effect`, and once more — as a backstop — right after the workflow function returns, on both the completed and failed paths). The pump dispatches every registered handler whose target signal is currently **claimable**. "Claimable" is deliberately narrow: `HistoryMatcher::claim_pending_signal` only inspects `pending_signals`, the same stash `prepare_match`'s cursor-bound `drain_early_signals` sweep populates for every other `match_*` call (`match_activity`, `match_timer`, ...) — it can never reach ahead of wherever the workflow's own code-driven cursor progression has carried the matcher so far. Claims from every currently-registered handler name are collected and sorted by event index *before* any dispatch, so two differently-named handlers always fire in true historical order relative to each other, regardless of which order their `register_*` calls ran in and regardless of whether any command separates them. **No new `WorkflowEvent` variant** — `SignalReceived` is reused, so the append-only invariant and adjacently-tagged JSON contract are untouched. Handlers are **fire-and-forget** and **synchronous**: no validator, no completion event, no suspension shape to reason about. A panicking handler is caught at the dispatch boundary and logged rather than propagating past that call; a payload that fails to deserialize under the typed variant is logged and dropped.

**Dispatch timing — deferred, not inline (post-ship hardening).** An earlier implementation dispatched eagerly, either draining the full history at registration time (drained *every* recorded `SignalReceived` for a name regardless of cursor position — a handler registered at the top of a workflow function could fire on a signal recorded *after* an activity or timer the workflow hadn't reached yet in this replay cycle) or pumping inline per registration call (which fixed that but still broke ordering *across different handler names*: at the moment the first of two back-to-back `register_*` calls runs, the second handler doesn't exist yet, so its own eager pump can't know to wait for it and reorders by registration order instead of history order — both confirmed via code review on PR #890, the second confirmed to recur on essentially every replay cycle where 2+ differently-named signals are delivered close together, since that is the idiomatic "register all handlers at the top of the function" pattern this feature was built for). Both are fixed by making registration purely a storage operation and deferring all dispatch to the `match_history` post-hook: the first pump after every handler this cycle has registered considers all of them together. The trade-off: a handler's effect is no longer guaranteed visible on the *literal next line* with zero intervening `.await`/history-consulting calls — a workflow reading handler-mutated state should do so after at least one such call (a loop with an activity/timer between registration and the read is the idiomatic shape, and is what the executor's own end-of-cycle flush exists to backstop for a workflow with no such call at all).

**Dispatch is per-cycle, not once-ever.** There is no persisted "already delivered" marker for a signal handler (unlike `update`, whose handler is skipped on replay once an `UpdateCompleted`/`UpdateFailed` event exists). A fresh `SignalHandlerRegistry` and `HistoryMatcher` are built for every workflow replay/live cycle, so the *same* recorded `SignalReceived` event is redelivered on every subsequent cycle for the life of the execution — not just the first time it is seen. That is safe and correct for reconstructing in-memory state (the captured `Arc<Mutex<T>>` is itself rebuilt fresh at the top of the same cycle, so replaying the same signals into it always reconstructs the same final value, exactly like the rest of the workflow body's plain Rust logic). It is **not** safe for a non-idempotent side effect performed directly inside a handler (an external call, a log line meant to fire once) — that side effect repeats on every subsequent replay of the same history. Keep handlers limited to mutating captured state; route side effects through a regular activity instead.

**Mutex poisoning is not swallowed by the panic guard.** `invoke_signal_handler`'s `catch_unwind` stops a handler panic from propagating past the dispatch call, but it does not "un-poison" a `std::sync::Mutex` the handler happened to be holding when it unwound — a later `.lock().unwrap()` on that same mutex elsewhere in the workflow body will still panic. Recover with `.lock().unwrap_or_else(std::sync::PoisonError::into_inner)` (as the example above and `examples/signal_handlers_subscription.rs` do) if a handler shares a mutex with other workflow code.

**No signal silently dropped.** A signal delivered before its handler is registered (e.g. it arrived on an earlier workflow-task cycle, before this cycle's code reached the registration call) is buffered and dispatched once the handler exists, in the same workflow task — the same buffering the engine already uses for `wait_for_signal` (`pending_signals`). Handler dispatch is replay-deterministic: replaying a recorded history fires handlers at the identical drain points and produces identical commands.

**Coexistence with pull.** A signal name with no registered handler and no pending `wait_for_signal` falls back to today's buffered behavior unchanged — pull-based `receive_signal` still works exactly as before. The two consumption styles for the *same* name never double-deliver a single `SignalReceived` event: whichever style claims an event first (in code-execution order) is the one that receives it; draining marks the event consumed so the other style's later attempt sees nothing for it. This also holds against a `receive_signal_timeout`/`wait_for_signal_timeout` race (issue #476) for the same name: `HistoryMatcher` tracks, per signal name, which event indices fall inside a still-open race window (a `TimerStarted { timer_id: "__signal_timeout:{seq}:{name}" }` with no matching `TimerFired` recorded yet); those indices are reserved for the race and a push handler skips them, so mixing both styles for one signal name cannot silently flip a race outcome from `SignalWon` to `TimerWon`.

**Must be called from the main workflow body.** Calling `register_signal_handler`/`register_signal_handler_raw` from inside an `#[update]`/`register_update_handler` closure or a query handler is a silent no-op: those run against a separate, throwaway `WorkflowContext` created fresh per invocation, so the registration is discarded the instant the handler returns and never fires.

`ctx.list_signal_handler_names()` returns the sorted names of all registered handlers (parity with `list_query_names`).

Registration is **idempotent** — calling with the same `name` multiple times (e.g. on every replay cycle) is a no-op after the first call.

See `crates/autumn-harvest/examples/signal_handlers_subscription.rs` for a complete subscription workflow reacting to `cancel`/`pause`/`upgrade` signals mid-run. Out of scope for this slice: `#[signal]` macro sugar for handler-side registration (client-stub-only for now), signal validators/rejection (that's `update`'s job), and any change to signal delivery/idempotency-key dedupe (#521) or the `harvest_signals` wire format.

### Fan-out / Parallel Activities

`WorkflowContext` exposes first-class fan-out for dispatching N activities in parallel and collecting results in input order.  Two semantics are available:

| Method | Semantics |
|--------|-----------|
| `execute_activity_fan_out(info, inputs)` | Fail-fast: returns `Ok(Vec<O>)` or the **first** `Err` |
| `execute_activity_fan_out_collect(info, inputs)` | Collect-all: returns `Ok(Vec<Result<O, String>>)` — per-slot errors |
| `execute_activity_fan_out_raw(activities)` | Raw fail-fast: `Vec<(String, Value, String)>` input |
| `execute_activity_fan_out_collect_raw(activities)` | Raw collect-all |
| `execute_activity_fan_out_windowed(info, inputs, max_in_flight)` | **Bounded** fail-fast: at most `W` in flight at a time |
| `execute_activity_fan_out_collect_windowed(info, inputs, max_in_flight)` | **Bounded** collect-all: at most `W` in flight at a time |
| `execute_activity_fan_out_raw_windowed(activities, max_in_flight)` | **Bounded** raw fail-fast |
| `execute_activity_fan_out_collect_raw_windowed(activities, max_in_flight)` | **Bounded** raw collect-all |
| `execute_activity_fan_out_with(info, inputs, &options)` | Collect-all with `FanOutOptions`: window, failure tolerance, result writer (issue #1986) |
| `execute_activity_fan_out_raw_with(activities, &options)` | Raw form of the above |

```rust
// Typed, homogeneous fan-out — all slots run the same activity
// (≤ 3 lines of code measured from the example):
let results: Vec<ItemResult> = ctx
    .execute_activity_fan_out(&process_item_info(), items)
    .await
    .map_err(|e| e.to_string())?;

// Collect-all — per-slot Vec<Result<O, String>>:
let per_slot: Vec<Result<ItemResult, String>> = ctx
    .execute_activity_fan_out_collect(&process_item_info(), items)
    .await
    .map_err(|e| e.to_string())?;

// Raw heterogeneous fan-out:
let results = ctx.execute_activity_fan_out_raw(vec![
    ("send_email".to_string(), json!(addr1), "email-workers".to_string()),
    ("send_sms".to_string(),   json!(phone), "sms-workers".to_string()),
]).await.map_err(|e| e.to_string())?;

// Bounded / windowed — process a wide collection at most 50 at a time
// (the durable, replay-safe equivalent of futures::stream::buffer_unordered):
let results: Vec<ItemResult> = ctx
    .execute_activity_fan_out_windowed(&process_item_info(), items, 50)
    .await
    .map_err(|e| e.to_string())?;
```

**Determinism rule — the input collection MUST be derived from already-recorded state** (workflow input, prior activity outputs, signals).  Never derive the collection from non-deterministic sources such as the system clock, `rand`, or an in-process counter.  If the collection is derived from a prior activity output, that output is in history and is therefore deterministic.

**Replay mechanics**: a `MarkerRecorded { name: "fan_out:{n}" }` event is appended before the activity events on the first live run.  On replay the recorded count is compared to the current collection length; if they differ, `HarvestError::NonDeterministic` is returned immediately rather than silently corrupting results.

**Cancellation**: both methods check `ctx.is_cancelled()` before dispatching and return `HarvestError::Cancelled` if the workflow has been cancelled.

#### Bounded / windowed fan-out (issue #750)

The `_windowed` variants add a `max_in_flight: usize` (`W`) argument to each of the four shapes above. Instead of scheduling **all** `N` inputs at once (which schedules `N` `harvest_task_queue` rows in a single suspension and hammers workers/downstreams), a windowed fan-out schedules the inputs in successive **waves** of at most `W`, so at no point are more than `W` of that call's activities in the scheduled-but-not-completed state. This is the durable, replay-safe equivalent of `futures::stream::buffer_unordered` — one method call replacing the ~30-line manual "loop / slice / call fan-out per chunk / stitch results" idiom.

- **All `N` inputs are still processed**, and results are returned in **input order**, identical to the unbounded shapes (fail-fast returns the first `Err`; collect-all returns per-slot `Vec<Result<O, String>>`).
- **`W == 0` (or `< 1`) clamps up to 1** — a defined, documented outcome, never a panic, hang, or silent no-op.
- **`W >= N` produces behavior and recorded history identical to the unbounded path** (a single wave = one `try_join_all` over all `N`).
- **Replay is window-independent — including across a window CHANGE**: the window governs live dispatch only and is **never** recorded. The recorded events are the *same* `MarkerRecorded { name: "fan_out:{seq}", details: N }` + per-input activity events as the unbounded path (no new `WorkflowEvent` variant, no migration), so a history produced by *any* window replays — and *resumes* — to identical results regardless of the `W` the replaying code is configured with, whether that `W` is **larger or smaller** than the one that produced the recorded partial state. This holds because a windowed call runs in **two phases**: it first *resumes* the already-scheduled input-order prefix as one homogeneous batch (every prefix slot is in history, so each resolves to `Matched` or emits only a `WaitForActivity` — never a `ScheduleActivity`), and only once that prefix is fully resolved does it dispatch the fresh remainder in `W`-sized waves. This is what prevents a mid-flight window *increase* from regrouping an in-flight slot together with never-scheduled fresh slots into a mixed `[WaitForActivity + ScheduleActivity]` suspension batch (which the worker cannot persist). A mismatch between recorded `N` and current-code `N` still surfaces `HarvestError::NonDeterministic`, exactly as the unbounded path does.
- **Window DECREASE across a partial suspension — resume drains the old width**: work already scheduled under the *old* (larger) window cannot be un-dispatched, so when a fan-out is re-driven under a *smaller* window the resume phase waits on the **entire** already-scheduled prefix (up to the old width) before the smaller window governs any further dispatch. During that resume, peak in-flight can briefly exceed the newly-lowered `W`. This is inherent and correct — the window bounds *new* dispatch, never work already in flight — and introduces no new stampede.
- **Cancellation is honored at the start of every drive cycle** (before dispatching any further wave), in addition to once up front; a fan-out whose (replay-reconstructed) context is cancelled returns `HarvestError::Cancelled` rather than launching further waves.
- **Fail-fast backpressure**: on the first activity failure the fail-fast variants abort and **later waves are never dispatched** — a deliberate backpressure semantic, so a bounded fail-fast may process *fewer* items than the unbounded path would (which schedules all `N` up front regardless). Collect-all dispatches every wave (per-slot failures don't short-circuit) so all `N` inputs are always processed.
- **Trade-off — convoy effect**: this is a chunked-wave scheduler, not a true sliding window. A wave does not refill until *every* activity in it completes, so one slow activity in a wave stalls that wave's remaining slots until it finishes (throughput is bounded by the slowest activity per wave, not per slot). For most fan-outs of similar-cost activities this is a non-issue; for highly heterogeneous latencies a smaller `W` or a true streaming primitive would keep more slots busy.
- The two `try_join_all` known limitations of the unbounded fan-out (documented in the fan-out sections above) carry over **per-wave** — narrowed to a single wave's width, not widened.

See `crates/autumn-harvest/examples/fanout_batch.rs` for a complete end-to-end example covering all shapes (static N, dynamic N from a prior activity, collect-all with partial failure, and a windowed fan-out over a collection larger than the window).

#### Failure tolerance and result writer (issue #1986)

`FanOutOptions` configures `execute_activity_fan_out_with` and
`execute_activity_fan_out_raw_with`. Both return `FanOutResults`, the
manifest. It holds one `FanOutItem` per input, in input order: `Value`,
`Stored` or `Failed`. It is serializable, so a workflow can pass it to a later
step.

```rust
use autumn_harvest::fan_out::{FailureTolerance, FanOutItem, FanOutOptions, FanOutResults};

let options = FanOutOptions::new()
    .with_max_in_flight(50)
    .with_tolerance(FailureTolerance::Percent(5))
    .with_result_writer(true);
let manifest: FanOutResults<ItemResult> = ctx
    .execute_activity_fan_out_with(&process_item_info(), items, &options)
    .await
    .map_err(|e| e.to_string())?;
for item in manifest.items() {
    match item {
        FanOutItem::Value(result) => { /* an inline result */ }
        FanOutItem::Stored(reference) => { /* an activity reads it with `fetch` */ }
        FanOutItem::Failed(error) => { /* a tolerated failure */ }
    }
}
```

- **Failure tolerance.** `FailureTolerance::Count(n)` tolerates `n` failed
  items. `Percent(p)` tolerates `total * p / 100`, rounded down. A `p` over
  100 counts as 100. The default tolerates none. One more failure fails the
  fan-out with `HarvestError::FanOutFailureThresholdExceeded { tolerated,
  total }`. A windowed fan-out then dispatches no further wave. Only
  `ActivityFailed` and `Timeout` count. Other errors abort, as in the
  collect-all helpers.
- **Replay.** History does not record the tolerance. Each wave polls every
  slot before it decides, so a workflow can catch the error and go on (issue
  #1791). A fan-out that stops records `fan_out_stop:{n}` with the number of
  slots it dispatched. Replay reads it ahead, so the fan-out never takes an
  activity that the workflow scheduled after the stop. The stop also consumes
  the start events of slots that still run, and cancels those slots as
  `ctx.race()` cancels its losers. Their synthetic terminal reads "lost race
  to a sibling branch". The error carries no failure
  count, because a replay can see more results. Change a tolerance for
  in-flight runs behind `ctx.version()`.
- **Result writer.** `with_result_writer(true)` sets the row header
  `x-harvest-result-writer`. Only the engine sets it; it removes a copy that a
  caller supplies. The worker encodes the result with the payload codecs and
  writes it through the `PayloadStore` once, before it takes any lock. The
  blob holds the activity id, so two runs never share a key.
  `ActivityCompleted.output` then holds a small `StoredResult`, and the
  completion transaction adds its `harvest_payload_refs` row. Replay fetches
  no blob.
- **Reading a result.** `StoredResult::fetch` reads one back. Call it from an
  activity, never from workflow code. Pass it the store and codecs that the
  worker has. The reference is not proof of ownership: read only the
  references that your own runs recorded.
- **No store.** A fresh dispatch fails with `HarvestError::Config` when the
  workflow worker has no store. An activity worker without a store records the
  value inline, and the item is a `Value`. It fails an activity whose result
  carries the reserved key `_harvest_stored_result`. An older worker records
  such a result as is. A transactional activity (`run_transactional`) writes
  its result the same way, inside its own transaction.
- **Result cap.** With a store, the result cap (issue #252) does not apply to
  a writer row. Every result goes to the store.
- **History size.** Each item still records its activity events. With the
  writer, their size does not depend on the result. So history grows by a
  fixed amount per item, not by the result size. A map run with an item
  reader would remove the per-item events too. Harvest does not have it yet.
- **Lifetime.** Retention deletes a blob when it purges the run that wrote
  it. A manifest passed to another run (a child, or a continue-as-new
  successor) is valid only while the writing run exists. Read or copy the
  results before then.
- **Concurrent windowed fan-out.** Do not run a windowed fan-out in a
  `join!` with other activity dispatch. On resume, it treats the recorded
  schedules after it as its own, so a sibling's schedule can shift its slots.
  The `_windowed` helpers have the same limit (issue #750). An unwindowed
  fan-out records all its slots in one batch, so it is safe.
- **Writer mode.** A fresh dispatch with the writer records
  `fan_out_writer:{n}`. Replay reads the mode from history, so a deploy that
  changes the option keeps an in-flight run consistent.
- **Known gaps.** PII erasure replaces the reference but leaves the blob in
  the store until retention purges the run. The codec rotation sweep does
  not re-encrypt blobs, so keep a retired key decode-only while its blobs
  remain. Both gaps exist for offloaded payloads (issue #524) too.

### External Workflow Family — signal / cancel / await

`WorkflowContext` exposes three verbs for a running workflow to interact with an **arbitrary, independently-started sibling** execution by `ExecutionId` (no parent/child linkage required). All three are deterministic and replay-safe, resolve same-shard inline (in the caller's persist transaction) or cross-shard via a background outbox (mirroring each other, no cross-shard transaction), and lower onto append-only `WorkflowEvent` variants (no migration):

| Verb | Method | Already-terminal target | Payload | Effect on target |
|---|---|---|---|---|
| **signal** (#244) | `ctx.signal_external_workflow(target, name, payload)` | `ExternalSignalFailed { target_terminal }` (a terminal run can't receive) | Yes | Delivers a signal |
| **cancel** (#492) | `ctx.request_cancel_external_workflow(target)` | **no-op success** (goal met) | No | Cancels the run |
| **await** (#757) | `ctx.await_external_workflow::<T>(target)` / `await_external_workflow_value(target)` | resolves with the recorded **outcome** | No | **none** (observe-only) |

**`await` (issue #757)** durably blocks until `target` reaches a terminal state, then hands back its typed result or terminal cause:

```rust
// Fan-in coordinator: await three independently-started legs by id (one line each).
let a: LegResult = ctx.await_external_workflow(leg_a).await.map_err(|e| e.to_string())?;
let b: LegResult = ctx.await_external_workflow(leg_b).await.map_err(|e| e.to_string())?;
// Branch on a leg's TYPED terminal cause (an outcome, not a transport error):
let c_total = match ctx.await_external_workflow::<LegResult>(leg_c).await {
    Ok(c) => c.total,
    Err(e) if e.workflow_error_type() == Some("RegionUnavailable") => 0,
    Err(e) => return Err(format!("leg C failed fatally: {e}")),
};
```

**Semantics** (the key differences from `cancel`):
- Target `COMPLETED` → resolves with the **deserialized output** (`await_external_workflow_value` returns the raw `Value`). **Codec/offload caveat**: the reader reads the target's `execution.output` row column raw (core `append_events`/`load_history` use the identity codec; payload codecs are a plugin-layer concern), so on a codec-**encrypting** deployment the awaiter freezes the ciphertext envelope, and a large target output is copied inline into the awaiter's history **without offloading** (a documented future optimization — see the plan). This mirrors the `FAILED`-path `details` caveat below.
- Target `FAILED`/`TIMED_OUT`/`CANCELLED`/`TERMINATED` → returns a typed `Err` carrying the target's terminal cause as an **outcome** (not a transport error), and **all four are programmatically branchable** via `err.workflow_error_type()`: a `FAILED` target surfaces as `HarvestError::WorkflowFailed { name: "external-workflow:{target}", .. }` — the SAME typed error a failed child surfaces as (issue #767), so `workflow_error_type()` / `workflow_details()` / `is_workflow_non_retryable()` all read the target's decoded failure. The other three surface as `HarvestError::WorkflowFailed` whose `workflow_error_type()` is exactly `target_timed_out` / `target_cancelled` / `target_terminated` (so a coordinator can distinguish them without string-matching the human message).
- Target `RUNNING`/`PAUSED` → the caller parks durably and resolves within **one outbox poll interval** after the target reaches any terminal state.
- **Self-await** (`target == own ExecutionId`) → immediate `HarvestError::ExternalAwaitFailed { reason_code: "self_await" }` — records no history (nil-UUID sentinel).
- **Unknown target** still unknown after the configured grace window → `HarvestError::ExternalAwaitFailed { reason_code: "target_unknown" }` (transport failure, distinct from the terminal-cause outcomes above; `err.external_await_reason_code()` reads it).
- **Observe-only**: awaiting NEVER establishes parent/child linkage, cancels, triggers `ParentClosePolicy`, or has any lifecycle effect on the target.

**Determinism**: the resolved value/error is frozen into the AWAITER's own history via the three new append-only events `ExternalAwaitRequested` / `ExternalAwaitResolved { output }` / `ExternalAwaitFailed { reason_code, message?, error_type?, details?, non_retryable? }` (at the END of the enum — pre-upgrade histories deserialize/replay unchanged). `HistoryMatcher::match_external_await(target)` matches them (`Matched { output }` carries the real output value); a divergent target surfaces as `HarvestError::NonDeterministic` / `NonDeterminismKind::ExternalAwaitMismatch`. Implementation mirrors the cancel primitive: `ExternalAwaitId` newtype, `WorkflowCommand::AwaitExternalWorkflow` via `SignalBatchItem::Await`, `persist_external_signal_inline` Await arm (same-shard inline via `execution::read_external_await_outcome`, which follows a `CONTINUED_AS_NEW` chain to the true terminal), and `timeout::enforce_external_awaits_outbox` (cross-shard + still-running resolution). See `crates/autumn-harvest/examples/await_external_workflow.rs`.

### Fan-out / Parallel Child Workflows

`WorkflowContext` exposes the same fan-out shape for **child workflows** (issue #601) — the missing sibling to activity fan-out for sub-orchestrations that need their own durable history rather than a single unit of I/O work. All N children are scheduled (each gets its own `ExecutionId` on the parent's shard, per the existing child-spawn shard-pinning contract) before any is awaited — genuinely concurrent, not a sequential `spawn_child_workflow` loop.

| Method | Semantics |
|--------|-----------|
| `spawn_child_workflow_fan_out(info, inputs)` | Fail-fast: returns `Ok(Vec<O>)` or the **first** `Err` |
| `spawn_child_workflow_fan_out_collect(info, inputs)` | Collect-all: returns `Ok(Vec<Result<O, String>>)` — per-slot errors |
| `spawn_child_workflow_fan_out_raw(children)` | Raw fail-fast: `Vec<(String, Value)>` input |
| `spawn_child_workflow_fan_out_collect_raw(children)` | Raw collect-all |

```rust
// Typed, homogeneous fan-out — all slots spawn the same child workflow type
// (≤ 3 lines of code measured from the example, matching the activity fan-out bar):
let results: Vec<ItemResult> = ctx
    .spawn_child_workflow_fan_out(&process_item_child_info(), items)
    .await
    .map_err(|e| e.to_string())?;

// Collect-all — per-slot Vec<Result<O, String>>:
let per_slot: Vec<Result<ItemResult, String>> = ctx
    .spawn_child_workflow_fan_out_collect(&process_item_child_info(), items)
    .await
    .map_err(|e| e.to_string())?;

// Raw heterogeneous fan-out:
let results = ctx.spawn_child_workflow_fan_out_raw(vec![
    ("region_rollup".to_string(), json!({"region": "us-east"})),
    ("region_rollup".to_string(), json!({"region": "eu-west"})),
]).await.map_err(|e| e.to_string())?;
```

**Activity vs. child-workflow fan-out — when to reach for which:**

| | Activity fan-out | Child-workflow fan-out |
|---|---|---|
| Unit of work | A single I/O call (HTTP, DB, external service) | A sub-orchestration that itself needs activities, timers, signals, or retries |
| History | One `ActivityScheduled`/`Completed` pair per slot | The child gets its **own** independent event history |
| Failure/retry granularity | Per-activity `RetryPolicy` | Per-child workflow-level retry (issue #523) / Saga compensation inside the child |
| Cancellation propagation | Activity cancellation | **None** — fanned-out children are awaited, not detached; `ParentClosePolicy` (issue #347) only ever governs detached children, so cancelling the parent does not stop in-flight fanned-out children (see below) |

**Replay-safety and determinism are byte-identical to activity fan-out** — the feature reuses the same mechanism end-to-end rather than introducing a parallel contract:
- **Append-only invariant honored**: reuses the existing `ChildWorkflowStarted` / `ChildWorkflowCompleted` / `ChildWorkflowFailed` events and the existing `MarkerRecorded { name: "fan_out:{n}" }` marker. **No new `WorkflowEvent` variant, no migration.**
- **Shared sequence counter**: activity and child fan-out draw from the *same* `fan_out_seq` counter on `WorkflowContext`, so `fan_out:{n}` numbering stays deterministic when both are used in one workflow (an activity fan-out followed by a child fan-out gets `fan_out:1` then `fan_out:2`, never two `fan_out:1`s).
- **Determinism rule** — the input collection MUST be derived from already-recorded state (workflow input, prior activity outputs, signals). On replay the recorded child count is compared against the current collection length; a mismatch returns `HarvestError::NonDeterministic` immediately, before any child is (re)spawned.
- **All-or-nothing dispatch**: on a fresh (first-time) fan-out, every child's serialized input is checked against `payload_max_workflow_input` *before* any child is dispatched and *before* the `fan_out:{n}` marker is even recorded — `peek_fan_out_count`/`record_fan_out_marker` split the "is this fresh?" check from the marker push so a validation failure never leaves an orphaned marker with zero matching children. An oversized input in slot N cannot leave slots `0..N` mid-dispatch (command pushed, `ExecutionId` allocated) while the fan-out call fails outright due to `try_join_all`'s poll-order-dependent short-circuit. The fan-out now deterministically dispatches all N children or none, with a failed fan-out's persisted history reading exactly `[..., WorkflowFailed]` — no marker, no phantom children. This does **not** by itself make such a failure replay cleanly through `WorkflowReplayer` — that's a broader, pre-existing engine limitation (a bare trailing `WorkflowFailed` is intentionally non-transparent to in-progress `match_*` calls; see `tests/replayer_tests.rs::known_limitation_early_config_dependent_failure_does_not_replay_cleanly`, demonstrated with plain non-fan-out code) — but it does mean the *in-memory* attempt is always clean (no wasted per-child dispatch work, no poll-order-dependent partial state), the persisted audit trail never lies about child counts, and the failure surfaces immediately with an unambiguous reason.
- **Cancellation**: both methods check `ctx.is_cancelled()` before scheduling and return `HarvestError::Cancelled`. **Unlike the table's activity-fan-out row, cancellation after dispatch does *not* propagate to already-in-flight children** — fanned-out children are awaited (`parent_close_policy = NULL`), and `ParentClosePolicy`'s cascade (`apply_parent_close_cascade`) only ever acts on detached children (`parent_close_policy IS NOT NULL`); an awaited child can outlive a cancelled or terminated parent, identical to today's single-child `spawn_child_workflow_raw`. Use `spawn_child_workflow_detached` with an explicit `ParentClosePolicy` per child if children must be torn down when the parent closes — fan-out has no detached variant today.
- **Shard pinning**: children default to the parent's shard. The `_placed` variants take a `ChildPlacement` and can spread children across shards (issue #956, see [`sharding.md`](sharding.md#cross-shard-child-placement-issue-956)).
- **Known limitation — fail-fast replay failure selection**: when two or more children fail and all their terminals are already recorded (a full replay, e.g. crash recovery or `WorkflowReplayer`), `spawn_child_workflow_fan_out_raw`/`_collect_raw` select the failure at the *lowest input-slot index* rather than necessarily the one whose `ChildWorkflowFailed` event was recorded earliest in history — `try_join_all` resolves every already-terminal slot's future synchronously on first poll, so a single poll pass surfaces whichever slot is ready-with-`Err` first while iterating in slot order. **This is shared with the pre-existing `execute_activity_fan_out_raw` (issue #359)**, not introduced by child fan-out, and a proper fix needs an event-index threaded through `HistoryMatch::Failed` plus reworked selection in both primitives — out of scope here. Pinned by `tests/child_fanout_tests.rs::child_fan_out_raw_known_limitation_replay_selects_by_slot_order_not_recorded_order`.
- **Known limitation — stale re-park command leaks into the next suspension batch**: when an earlier-slot child is still `ChildInProgress` while a later-slot child has a recorded failure, `try_join_all` polls the earlier slot first during the same sweep that discovers the fail-fast error. `spawn_child_workflow_raw`'s `ChildInProgress` branch synchronously pushes a re-park `StartChildWorkflow` command *before* suspending on its own oneshot, and that push is not undone when `try_join_all` subsequently short-circuits on the later slot's `Err` and drops the still-pending future. If the workflow catches the fail-fast error and pushes a different command (e.g. schedules an activity), both land in the same suspension batch — a stale re-park alongside an unrelated new command — which the worker's dispatch logic (only single-shape batches are recognized) fails with "workflow task suspended with unsupported commands ...; this command set is not implemented yet", even though the user only handled the fan-out error and continued normally. **Shared with `execute_activity_fan_out_raw` (issue #359)** — `ActivityInProgress` has the identical push-then-suspend structure — not introduced by child fan-out. A proper fix needs either a custom combinator that never touches a sibling slot once the fail-fast winner is known, or a side-effect-free way to peek a child's recorded state against the stateful, cursor-based `HistoryMatcher` without consuming its cursor — both cross-cutting changes shared with the activity fan-out primitive, out of scope here. Proven at the `WorkflowOutcome` level (the resulting `WorkflowFailed` needs a DB-backed worker integration test, since the "unsupported commands" check lives in `worker.rs`, not the pure `executor::run_workflow`) by `tests/child_fanout_tests.rs::child_fan_out_raw_known_limitation_stale_repark_command_leaks_into_next_suspension`.

No engine changes were needed to ship this — the worker's `extract_all_started_child_workflows`/`persist_all_started_child_workflows` path already accepted a suspension batch of N `StartChildWorkflow` commands (proven end-to-end by the pre-existing `worker_completes_parent_workflow_with_parallel_child_workflows` test using a hand-rolled `tokio::join!`), and `HistoryMatcher::match_child_workflow`'s out-of-order terminal scan already tolerated child completions arriving in any order. Fan-out for child workflows is purely a `WorkflowContext` convenience layer over those existing primitives, mirroring `fan_out_raw_impl`/`fan_out_collect_raw_impl` exactly.

See `crates/autumn-harvest/examples/fanout_child_workflows.rs` for a complete end-to-end example covering all three shapes (static N, dynamic N from a prior activity, and collect-all with partial failure).

### Deterministic Primitives (issue #384)

First-class, replay-safe alternatives to the non-deterministic APIs the guardrails (HVG001 wall-clock, HVG002 randomness) warn about. One `WorkflowContext` method call per value — no local-activity definition, no magic strings. Each helper captures its value on the **first** live execution, freezes it into a single `SideEffectRecorded` event, and replays the identical value on every subsequent pass and every worker.

| Method | Returns | Captures |
|--------|---------|----------|
| `ctx.system_now()` | `jiff::Timestamp` | wall-clock instant at the call site |
| `ctx.system_time_now()` | `std::time::SystemTime` | same instant as a `SystemTime` |
| `ctx.new_uuid()` | `Uuid` | a fresh UUIDv7 (idempotency keys) |
| `ctx.random_u64()` / `ctx.random_f64()` | `u64` / `f64` | a sampling draw |
| `ctx.random_range(range)` | `T` | a uniform draw from `range` (e.g. `0..100`) |
| `ctx.side_effect(name, f)` | `HarvestResult<T>` | any one-shot value; `name` dedups within an execution |

`now()` (unchanged) returns the fixed `WorkflowStarted` timestamp — the workflow-logical *start* clock. Use `system_now()` when you need the *current* wall clock captured at the call site (e.g. "skip the notification if the event is older than 24h now").

```rust
#[workflow]
async fn notify(ctx: &WorkflowContext, event: Event) -> Result<(), String> {
    // Wall-clock decision — captured once, replayed verbatim.
    let fresh = ctx.system_now().as_second() - event.occurred_at < 24 * 60 * 60;
    // Idempotency key — UUIDv7 captured once; safe across retries.
    let key = ctx.new_uuid().to_string();
    // Sampling — deterministic across replays.
    let in_rollout = ctx.random_range(0..100) < 10;
    // One-shot environment capture.
    let region: String = ctx
        .side_effect("region", || std::env::var("REGION").unwrap_or_default())
        .map_err(|e| e.to_string())?;
    // ...
    Ok(())
}
```

All six lower onto the single append-only `WorkflowEvent::SideEffectRecorded { kind, name, value }` variant (`kind: SideEffectKind` ∈ `Now`/`Uuid`/`Random`/`Custom`). The `HistoryMatcher` matches them in command order; a divergence (reorder/insert/remove/rename across a code change) is surfaced by `WorkflowReplayer` as `NonDeterminismKind::SideEffectDrift`. `side_effect`/`random_uuid` recorded under the pre-#384 engine (as `MarkerRecorded`) still replay correctly. Randomness is **not** cryptographically secure — for security-grade entropy, use a regular activity. See `crates/autumn-harvest/examples/deterministic_primitives.rs`.

#### Absolute-deadline timer — `ctx.sleep_until` (issue #749)

`ctx.sleep_until(timer_id, deadline)` is the absolute-instant companion to the relative, whole-second `ctx.timer(timer_id, secs)` — durably wait *until* a `jiff::Timestamp`, then resolve. It is the blessed, replay-safe form of the hand-rolled `ctx.timer(id, deadline.duration_since(ctx.system_now()).as_secs() as u64)` pattern, with both foot-guns closed inside the engine: the wall clock is captured **once** via the deterministic `system_now` (frozen into history as a `SideEffectRecorded { kind: Now }` event — an **existing** variant, **no new event variant, no migration**), so every replay recomputes the identical remaining duration and resolves at the same instant on every worker; and a `deadline` at or before the captured "now" clamps the remaining duration to **zero** (fires on the next poll — never a wrapped multi-year sleep from an `as u64` underflow). Any positive sub-second remainder rounds **up** to the engine's whole-second timer granularity (nanosecond-precise, matching `wait_for_signal_timeout`), so the wait never resolves *before* `deadline`. It lowers onto the existing `TimerStarted`/`TimerFired` events and suspension path — a `sleep_until` timer is byte-identical to a `ctx.timer` timer of the same computed duration, so a non-deterministic author-supplied `deadline` surfaces as ordinary timer non-determinism (not a panic), and like `ctx.timer` exactly one timer suspends per call and it cannot share a suspension batch with activity/child-workflow/signal commands. Derive `deadline` from deterministic state (a workflow input, a prior activity output, or `ctx.system_now()`) — never `jiff::Timestamp::now()` directly; prefer `ctx.timer(id, secs)` for a purely *relative* wait (it skips the redundant `system_now()` capture); and note that in `WorkflowTestEnv` the internal `system_now()` reads the real wall clock rather than the virtual `ctx.now()`. See `crates/autumn-harvest/examples/sleep_until_renewal_reminder.rs`.

#### Business-day timer — `ctx.timer_business_days` (issue #806)

`ctx.timer_business_days(timer_id, n, calendar)` arms a durable timer that resolves after `n` **business days** per a named calendar, stepping over weekends and that calendar's holidays — the one-call answer to "escalate this ticket after 2 business days", which `ctx.timer(id, 2 * 86_400)` gets wrong the moment the window straddles a weekend or a public holiday. Returns the resolved fire instant. A non-suspending sibling `ctx.business_days_from_now(id, n, calendar)` resolves and freezes the same deadline **without** arming a timer.

**No new event variant, no migration.** The resolved deadline is frozen into the **existing** `SideEffectRecorded { kind: Custom, name: "__harvest_business_day:{seq}:{id}" }` variant (issue #384) and the wait rides the **existing** `TimerStarted` event. The freeze and the arm share **one** suspension batch, so arming costs one decision cycle, not two.

**Determinism — the calendar is read once, ever.** The resolution runs on the **first live execution** from an anchor captured inside the freeze (never a fresh `Timestamp::now()` on replay). Every later replay returns the recorded value verbatim and **never re-runs the resolution**, so an operator adding a holiday after a timer is armed can never move that timer's deadline (the snapshot lookup still happens on every call, but its result is discarded on replay because `side_effect`'s matched arm never invokes the closure) — only timers armed afterwards see the edit.

**Registration** is one builder call: `HarvestBuilder::state(BusinessCalendars::builtin())`. Holidays resolve on the worker from a `BusinessCalendars` snapshot in shared state (typically loaded once at startup via `calendar::load_exclusions_for_calendar`) — no per-call DB read, no global static.

**Semantics.** Weekends (Sat/Sun) are **always** non-business days whatever the calendar is named — the named calendar contributes *holidays* (this deliberately differs from the scheduler's `"weekends-off"` naming convention, #337: the scheduler decides whether to *skip a firing*, this decides *when a deadline lands*). Business days are counted on **UTC dates** and the deadline preserves the anchor's UTC time-of-day (matching the `DATE`-typed exclusion rows; DST-free) — *known limitation:* a deployment whose local business day is offset from UTC is off by one business day near the UTC-midnight boundary, and for `n = 0` the roll-forward can be suppressed entirely (a local Saturday morning east of UTC is still a UTC Friday). `n = 0` **rolls forward**: fires at the anchor when the anchor's UTC date is a business day, else at the next business date at the same time-of-day; it never means "one business day later". A calendar registered with a *declared* horizon (`with_calendar_covering`, and the shipped built-ins, which declare `BusinessCalendars::BUILTIN_COVERAGE_END` = 2026-12-31) **rejects** a resolution needing a later date rather than silently answering weekends-only; plain `with_calendar` declares no horizon and is never rejected on coverage grounds.

**Two error classes.** *Prologue* errors record **zero** commands: invalid `n` (over `MAX_BUSINESS_DAYS` = 3650) and a timer-id collision with a live `ctx.start_timer` handle (checked only on the timer-arming entry point; `business_days_from_now` arms no timer and uses a disjoint namespace). Both are pure functions of the arguments and this execution's own state, so they fire identically on every worker and every replay — fixing the call and redeploying is enough. *Frozen* errors are recorded and replay identically forever, recoverable only by workflow reset: **calendar unavailable on this worker** (no `BusinessCalendars` registered, or the name absent from the snapshot) → `HarvestError::NotFound`, and coverage exhausted → `Config`. Calendar availability is **worker-local deployment state**, so it must be frozen: returning early looks retryable but is not — a workflow that propagates the error is sealed **terminally** (`process_workflow_task` treats an author `Err` as terminal), and one that *catches* it and records anything afterwards **diverges** on replay once the calendar is registered, which issue #603 turns into a non-terminal block that clears only by rolling *back* the fix. Freezing makes both shapes replay-stable at the documented cost that an already-frozen run needs a reset; the strictly better answer is a capability-miss release that re-pends the task without recording (the issue #804 pattern), which needs a new executor/worker outcome channel and is a follow-up. **Register calendars before deploying workflows that name them.** **`BusinessCalendars::builtin()` carries a dated liability**: its declared horizon (2026-12-31) means that once wall-clock time nears it, every `builtin()`-backed resolution freezes a coverage rejection fleet-wide, and extending the arrays later does not recover already-frozen executions — treat the built-ins as demo/test data and register an operator-owned DB-loaded calendar in production.

**Composition.** Sequential composition works (arm, await, arm the next — each with its own timer id; the second window anchors at the wall clock of the decision cycle that dispatches it, which is at or after the first deadline — so a continuation that crosses UTC midnight can land one business day later than a naive "anchored exactly at the first deadline" reading; the test harness's virtual clock does anchor exactly there). Racing a business-day timer against `receive_signal_timeout` in a **single** suspension is not supported — the engine allows one `StartTimer` per suspension batch and rejects the mixed batch loudly. Business-day timers are fire-once, like `ctx.timer`/`ctx.sleep_until`; there is no cancellable variant today. In `WorkflowTestEnv`, `with_business_calendars(..)` + `with_frozen_anchor(..)` fire them deterministically without real sleeping. See `crates/autumn-harvest/examples/business_day_escalation.rs` and `docs/getting-started/03-durable-timers.md`.

### Run metadata — `ctx.info()` (issue #698)

`ctx.info()` is the replay-safe, zero-footprint accessor for a workflow run's own **system** metadata — the identifiers operators and traces already key on, which author code previously could not see. It returns a `WorkflowExecutionInfo` bundling nine fields: `execution_id`, `workflow_id`, `workflow_type`, `start_time`, `history_event_count`, `is_replaying`, `parent_execution_id`, `start_source` and `continued_from`. The last two come from the row columns `start_source` and `continued_from_exec_id` (issue #2082). The SQLite worker does not read them, so a SQLite run reports `Unknown` and `None`. `start_source` is `Unknown` for a run from before the engine recorded it. `continued_from` is the predecessor of a continue-as-new run.

```rust
#[workflow]
async fn checkout(ctx: &WorkflowContext, cart: Cart) -> Result<(), String> {
    let info = ctx.info();
    // One-hop correlation: this IS the management-API path key —
    // GET /api/harvest/workflows/{info.execution_id} opens this exact run.
    tracing::info!(execution_id = %info.execution_id, "starting checkout");
    // Mint a run-scoped idempotency key so a charge is never double-applied
    // across worker-level retries of this run:
    let charge_key = format!("charge-{}", info.execution_id);
    // A child workflow can identify the parent that spawned it:
    if let Some(parent) = info.parent_execution_id {
        tracing::info!(%parent, "spawned by parent");
    }
    // ...
    Ok(())
}
```

`execution_id` is the exact identifier the management API path (`/api/harvest/workflows/{exec_id}/...`), the DLQ, reset/pause/cancel, and the ADR-0001 `execution.id` span attribute all use — so a log line carrying `ctx.info().execution_id` opens that run with **zero** directory lookups. `parent_execution_id` is `None` for a top-level run and the spawning parent's id for a child (threaded by the worker from the execution row's `parent_id`). Two sibling `const fn` accessors also exist: `ctx.start_time()` (the **raw** frozen `WorkflowStarted` timestamp — deliberately **not** the advancing virtual clock that `ctx.now()` moves under the test harness) and `ctx.parent_execution_id()`.

**Guarantees:** every field derives from already-recorded state (the `WorkflowStarted` event + the execution row the executor already loads), so `info()` is **replay-deterministic** (byte-identical on every worker and every replay pass) and **leaves zero footprint** — it appends no `harvest_events` and emits no `WorkflowCommand`, the same leave-no-trace property as a query handler. Usable from any `#[workflow]` body with **no feature flag**. **No new `WorkflowEvent` variant, no migration.** One exception to the byte-identical/branch-safe claim: `is_replaying` is **observability-only** — it intentionally differs live-vs-replay (it *is* the replay indicator), so do not branch command-affecting logic on it or include it in an activity input (doing so records different commands live vs replay → non-determinism). See `crates/autumn-harvest/examples/ctx_info.rs`. The activity-side counterpart is `ActivityContext::info()` — see "Activity run metadata and deadline" below (issue #783).

### Cross-type continue-as-new — multi-phase entities (issue #803)

`ctx.continue_as_new(input)` resets history but always resurrects the run as the **same** workflow type. For a long-lived entity that does genuinely different work per lifecycle phase (`trial_subscription` → `paid_subscription` → `churned`), that forces either one ever-branching monolith or breaking the stable `workflow_id` that `signal_with_start` (#244) / `update_with_start` (#479) depend on. Two new methods continue the *same logical entity* as a *different registered type*:

| Method | Form |
|---|---|
| `ctx.continue_as_new_as::<I>(&paid_subscription_info(), input)` | Typed — resolves the name from the target's companion `WorkflowInfo`, no magic string |
| `ctx.continue_as_new_as_type("paid_subscription", json!(input))` | Untyped — for a dynamically-chosen target |

```rust
#[workflow]
async fn trial_subscription(ctx: &WorkflowContext, sub: Subscription) -> Result<Value, String> {
    let converted: bool = ctx.receive_signal("conversion_decision").await.map_err(|e| e.to_string())?;
    if converted {
        ctx.continue_as_new_as::<Subscription>(&paid_subscription_info(), sub).await.map_err(|e| e.to_string())?;
    } else {
        ctx.continue_as_new_as_type("churned", json!(sub)).await.map_err(|e| e.to_string())?;
    }
    unreachable!("continue_as_new_as* suspends the run and never resolves");
}
```

**What carries, what re-resolves.** The successor keeps the entity's `workflow_id`, shard and queue, and its history starts clean:

| Property | Behaviour |
|---|---|
| `workflow_id`, shard, queue | **Kept** |
| Event history | **Reset** (the point of continue-as-new) |
| `execution_timeout` (#243), `sla` (#487) | **Re-resolved from the new type's `WorkflowInfo`**; per-run deadlines re-anchored to the successor's start. `sla` is clamped to `execution_timeout`, mirroring the start path |
| Concurrency key/limit (#247) | **Re-resolved from the new type's policy**, against the new input |
| Quota key (#946) | **Re-resolved from the new type's policy**, against the new input — mirrors the concurrency key immediately above |
| `max_input_bytes` (#252, fixed by #1161) | **Re-resolved from the new type.** Enforced at the **worker**, not in `WorkflowContext`: the in-process context cannot see another type's declared cap, so an over-cap input is not rejected synchronously — the worker fails the predecessor terminally at persist time instead. A target declaring no override falls back to the fleet-wide floor, raising it — never lowering it — exactly like every start route |
| `owner` / `runbook_url` / `severity` (#372) | **Re-resolved from the new type** — alerts page the team owning *this* phase |
| Workflow-level retry policy (#523) | **Re-resolved from the new type**, then clamped by the fleet-wide `max_workflow_attempts_ceiling` — a type change is not an escape hatch from an operator's retry cap |
| Chain lifetime cap (#617) — `chain_execution_timeout` / `chain_deadline_at` | **Carried verbatim.** Deliberate: changing type must not be an escape hatch from a runaway-loop budget |
| Unconsumed signals, `last_completion_result` (#488), schedule lineage (#534), `context_headers`, `origin`, `memo`, search attributes, `assigned_build_id` (#171), completion callbacks (#605), run-chain back-links (#701) | **Carried** — that carryover code never consults the workflow type |
| `throttle` (#607), `debounce` (#499), `batch` (#518) | **Not consulted, by design (#1161).** These *defer or collapse* a start, and continue-as-new is in-flight continuation, not a start — a target declaring one of these gets no pacing when entered via continue-as-new. Gate at the caller instead if a phase must be paced on entry |
| `name`, `module`, `handler` | **Identify the target**, rather than governing successor behavior — `name` becomes `workflow_name`; `handler` is what actually runs the successor |
| `description`, `input_schema`, `output_schema`, `error_schema`, `mcp`, `mcp_hints`, `declared_activities`, `declared_children` | **Not applicable.** Declarative discovery/preflight metadata this path never reads, on any transition |

This partition is exhaustive over every `WorkflowInfo` field (issue #1161): a
newly added field must be placed in one of the tiers above, in both this
table and the `continue_as_new_as_type` rustdoc, so it can never silently
land in "not consulted" unnoticed.

**Single-shard only, enforced.** Rendezvous routing hashes the **pair** `(workflow_name, workflow_id)`, so changing the type re-routes the key — measured at ~75% of ids on a 4-shard router. The successor cannot follow it: the predecessor's seal and the successor's insert are one transaction, and there is no cross-shard transaction to relocate the row with. Left unguarded that would make the successor unreachable by `workflow_id`-addressed signal/cancel/await (#751) — the very addressing this feature exists to preserve — and would hide a live run of the target type on the routed shard, admitting two live runs under one key. So a transition whose target key routes to a different shard is **rejected terminally**, naming both shards. Naming the run's **own** type is exempt — it changes no key, so a run pinned off its hash-derived shard by explicit placement (#697) can still re-resolve its own declared defaults. Single-shard deployments never hit this (one shard, so the key can only resolve to it), and `HarvestPlugin` rejects multi-shard upstream, so the restriction binds only standalone-runner embedders ([`embedding.md`](embedding.md#run-more-than-one-shard)). Relocation or a routing directory is the follow-up that would lift it.

The fleet-wide `max_workflow_execution_timeout` ceiling is applied to the target's declared timeout, so a type change is not an escape hatch from that either. A declared timeout the ceiling does **not** bound and that cannot be resolved to an absolute deadline (an out-of-range duration) **rejects the transition** rather than persisting a run whose `execution_timeout` claims a hard cap the timeout scanner — which only enforces a non-NULL `deadline_at` — can never fire. An out-of-range **`sla`** instead maps to "no SLA" (both fields cleared), matching the #487 start-path rule: the SLA is observational, so degrading it is benign, whereas silently dropping a runaway cap is not.

**Presence decides.** `new_workflow_type: None` (a plain `ctx.continue_as_new`) takes the byte-identical legacy path: every lifecycle column is carried verbatim, including a per-start override the *type* never declared. Only `Some(target)` re-resolves from a `WorkflowInfo`. A target declaring no default therefore **clears** the column rather than silently inheriting the predecessor's.

**Addressing consequence — read before adopting.** Harvest's active-run identity is the **pair** `(workflow_name, workflow_id)`, not `workflow_id` alone (Temporal differs — it keys on `workflowId`). After a transition an external caller must name the **current phase type**; naming the old type does not error, it silently starts a *separate* run of that old type (the transition released its uniqueness slot) which coexists with the live successor. If external callers cannot track the current phase, keep the entity on one type and branch internally.

The **inverse of that coexistence is a hazard, not a convenience**: because the successor must *take* `(target, workflow_id)`, a **live** run someone already started under that pair blocks the transition, and the transitioning execution is failed terminally rather than displacing the bystander. Do not start the next phase out-of-band while the current phase is still running — let the entity transition itself. A *terminal* prior run of the target phase **also blocks it**: harvest's uniqueness counts a terminal run as occupying the key, and releasing it would rewrite that run's recorded outcome — breaking `await`/`/result` for anyone holding its id, and rolling a scheduled carryover cursor backward — so win-back loops (`churned → trial → churned`) need the old run reset/erased first, or a different `workflow_id`. Naming the run's **own** current type is fine — it is a supported request for that type's declared defaults, and the predecessor's own seal frees the slot.

**Schedule overlap controls now follow a type change (issue #1160).** `schedule_id`/`scheduled_for` are carried (the successor is still the same logical scheduled run); the two overlap controls were fixed to follow that `schedule_id` rather than the schedule's `workflow_name`:
- `OverlapPolicy::CancelOther`/`TerminateOther` (`cancel_in_flight_runs`/`terminate_in_flight_runs`, `scheduler/`) select on `schedule_id` alone — no `workflow_name` filter — so they can reach and clean up a cross-type successor. `schedule_id` is unique to one schedule, so dropping the redundant name filter is a no-op for every same-type schedule.
- `max_active_runs` counting (`scheduler::schedule_running_basis`/`schedule_running_basis_batch`) counts `workflow_name = <this schedule's type>` **OR** `schedule_id = <this schedule>` in one `COUNT(*)`, so a row matching both is never double-counted. This is additive, not a re-scope: the name clause alone still covers every same-type run (manual triggers included, proven by a dedicated regression test), and the `schedule_id` clause adds only the cross-type rows the name clause would otherwise miss. Re-scoping the count to `schedule_id` alone was rejected — it would stop counting manual runs of an existing single-type schedule, a behaviour change out of scope for #1160.

A schedule with `OverlapPolicy::Skip` therefore no longer fires again while the previous fire's cross-type successor is still live, and `CancelOther`/`TerminateOther` can now clean that successor up.

**Handler-removal reachability.** `GET /admin/workflow-types/reachability` (#520) reports `safe_to_remove` from *non-terminal executions of that type* only; it cannot see that a live run of a **different** type is about to `continue_as_new_as` into it. Grep for `continue_as_new_as`/`continue_as_new_as_type` targets before deleting a handler — see `docs/runbooks/safe-handler-removal.md`.

**Rollout ordering.** The target must be registered on the worker running the transition — deploy the new phase's handler **fleet-wide first**. An **unregistered target** is treated as a capability miss (issue #804), not a fault: the claiming worker **releases** the task back to `PENDING` so a peer that registers both phases can run the transition, and the predecessor is failed only once the redelivery budget is exhausted (with a `no_capable_worker:` reason). That makes a mid-deploy transition survivable rather than fatal, but it does not remove the ordering requirement — if the target never reaches any live worker, the run still escalates. The other three rejections are fleet-invariant, so no peer could help and they still fail the predecessor terminally on the first claim with an operator message naming the type, creating **no** successor (never a silent no-op, never an undispatchable row): a blank target, a target naming a registered **unified DAG** (a DAG successor would bypass the admission gates `POST /dags/{name}/trigger` enforces), and a target whose `(type, workflow_id)` slot is held by a **live** run.

**Scope.** Root-only, exactly as before (`reject_child_continue_as_new` is unchanged — a child cannot cross-type continue either). Out of scope per the issue: cross-shard relocation, DAG continue-as-new, and re-validating the successor input against the target's `input_schema` (#373).

**Invariants.** The transition rides the **existing** `WorkflowContinuedAsNew` event via one additive optional field `new_workflow_type: Option<String>` (`#[serde(default, skip_serializing_if = "Option::is_none")]`) — **no new `WorkflowEvent` variant, no migration**; pre-#803 histories deserialize to `None` and replay identically. `HistoryMatcher::match_continue_as_new` compares the recorded target type **before** the input, so a code change that redirects an already-recorded transition surfaces as `HarvestError::NonDeterministic` / `NonDeterminismKind::ContinueAsNewMismatch` rather than silently retargeting a live entity. See `crates/autumn-harvest/examples/entity_phase_transition.rs`.

### Patched / Code Evolution (issue #687)

`ctx.patched(id)` / `ctx.deprecate_patch(id)` are the recommended default for evolving in-flight workflow logic — a boolean two-state gate over the same `MarkerRecorded` event `ctx.version()` uses (`patch:{id}`, no new event variant, no migration).

| Deploy | Code | Effect |
|---|---|---|
| **1 — introduce** | `if ctx.patched("billing-v2") { new } else { old }` | New runs record a `patch:billing-v2` marker and take the new branch; pre-patch runs keep replaying the old branch deterministically. |
| **2 — deprecate** | `ctx.deprecate_patch("billing-v2");` + unconditional new code (once all *pre-patch* runs have drained — see the "Patched gates" section of `docs/runbooks/version-gate-retirement.md`; the runbook's `version-usage`/retirement-check CLI tooling only sees `version:` markers, **not** patch gates — use that section's raw SQL drain queries) | Recorded markers become transparent to replay wherever they sit; marker-bearing runs still replay cleanly; new runs record nothing. |
| **3 — remove** | delete the call (once all *marker-bearing* runs have drained) | Nothing remains of the gate. Removing it too early surfaces as `NonDeterminismKind::PatchMarkerMismatch` in `WorkflowReplayer` — except a trailing stale marker as the final unconsumed event, which no later command trips over and therefore surfaces as the generic `EarlyCompletion` instead. |

**Patched vs. version**: reach for `ctx.patched` for the common before/after change; `ctx.version(id, min, max)` remains the explicit escape hatch for gates with **more than two** concurrent versions. Interop: a history recorded by a two-version `ctx.version(id, 1, 2)` gate is observed as patched by `ctx.patched(id)`, so gates migrate in place. **Shared namespace warning**: patch ids and version change-ids share one namespace — `deprecate_patch(id)` interop-consumes `version:{id}` markers, so never call `deprecate_patch(id)` while a `ctx.version(id, ..)` gate for the same id is still in the code (the still-live gate would read `min` and take the wrong branch → ND).

**Signal-with-start caveat**: a fresh execution whose first-task history ends in un-awaited signals at the gate point — canonically **every signal-with-start run**, whose signal is staged before first dispatch (history `[WorkflowStarted, SignalReceived]`) — takes the *old* branch and records **no** marker, forever, per-execution-deterministically. Deliberate, conservative parity with `ctx.version()` (the history is ambiguous with a phase-0 run parked at a first-line `wait_for_signal`). Drain checks before deploy 2 must therefore use the "no marker" inverse query in the runbook — marker-presence queries can never find these runs.

**Per-call-site answer**: `patched()` answers per **call site**, not per run (an in-flight phase-0 run resuming under phase-1 code with two gated sites can get `false` at site 1 and `true` at site 2) — don't split one logical change across multiple gates of the same id.

**Footgun**: after `deprecate_patch(id)`, a residual `patched(id)` call stays deterministic for old histories but returns `false` for **new** executions (and records nothing) — delete the residual call when you deprecate. Exception keeping live and replay consistent: a marker recorded earlier in the **same cycle** (by `patched` or `version`) counts as present, so a `patched(id)` → `deprecate_patch(id)` → `patched(id)` sandwich yields `(true, true)` on both passes.

### Race / Select (issue #600)

`ctx.race()` is the deterministic wait-**first** counterpart to the sanctioned wait-**all** `futures::join!`/fan-out. Racing two activities and cancelling the loser is five lines:

```rust
let winner = ctx.race()
    .activity(&fetch_primary_info(), input.clone())
    .activity(&fetch_fallback_info(), input)
    .run().await?;                       // loser task row → CANCELLED, atomically with the winner marker
let out: Quote = winner.decode()?;       // winner.index tells you which branch won
```

**Supported shapes** (this slice): a homogeneous race of **N activity** branches (`.activity`/`.activity_raw`), a homogeneous race of **N child-workflow** branches (`.child_workflow`/`.child_workflow_raw`), or exactly one `.timer(duration)` paired with exactly one `.signal(name)` (a thin wrapper over `receive_signal_timeout`, issue #476, for an approval-or-deadline race). Mixing kinds across shapes (e.g. an activity racing a timer in the same call) is rejected with `HarvestError::Config` — bound an individual activity with its own timeout, or use `receive_signal_timeout` directly, instead.

**Determinism contract**: the winning branch is recorded via the *existing* `MarkerRecorded` event (mirrors `execute_activity_fan_out`'s count marker — no new `WorkflowEvent` variant). Every later replay of the same history *verifies* the previously recorded winner rather than re-deriving it, so a code change that would flip the outcome is rejected as `HarvestError::NonDeterministic`. If multiple branches are already resolved by the time the race is (re-)evaluated (e.g. two activities both finished before the workflow noticed), the **lowest-indexed** resolved branch wins — a documented, deterministic tie-break.

**Cancellation**: losing branches are durably torn down in the *same* transaction that persists the winner marker — a still-open losing activity's task row is cancelled and a synthetic `ActivityFailed { error: "lost race to a sibling branch" }` is recorded (reusing the existing event variant, so no future replay observes it stuck in-progress); a losing child workflow is cancelled via the same primitive `ctx.request_cancel_external_workflow` uses (issue #492); a losing timer's row is deleted. A cancelled loser never triggers the workflow-level cancellation path or Saga compensation — only the loser itself is cancelled. See `crates/autumn-harvest/examples/race_hedged_call.rs`.

### Cancellation Scopes (issue #1984)

`ctx.cancellation_scope()` groups the operations that a body starts, so that one call cancels them together. `ctx.non_cancellable(body)` shields a block from a workflow cancel.

```rust
let scope = ctx.cancellation_scope();
let (charged, ()) = tokio::join!(
    scope.run(ctx.execute_activity_raw("charge", input.clone(), "payments")),
    async {
        let _ = ctx.wait_for_signal("abort").await;
        scope.cancel();               // activity, timer and child members are cancelled
    },
);
if let Err(HarvestError::Cancelled(_)) = charged {
    ctx.non_cancellable(ctx.execute_activity_raw("release_hold", input, "payments")).await??;
}
```

**Scope.** `run` tags each command that the body pushes. Activities, durable timers and awaited children become members. `cancel` takes effect at the next poll of the run future: the run future drops the body and returns `HarvestError::Cancelled`. A cancel after the body completes does nothing.

**Determinism contract.** The decision is the marker `cancel_scope:{seq}`. Its details name the members and the `horizon`, the history length that the cancelling cycle saw. The same transaction runs `CancelRaceLosers { reason: ScopeCancelled, .. }`, the race teardown. The body's commands from the cancelling cycle are withdrawn, so nothing that the body started in that cycle reaches the worker. On replay the scope finds its marker before the first poll. It polls the body with the matcher cut at the horizon, holds the body's commands, and consumes the members' events when it reaches the marker. A completion that arrived during the cancelling cycle therefore cannot change the replayed outcome. A value that the body recorded in the cancelling cycle (`side_effect`, `new_uuid`, `system_now`, `random_*`, a `version` gate, the history-size answer of `should_continue_as_new`) is withdrawn with its command, so the marker keeps it under `records`. On replay the primitive reads that value and does not run again. A nested scope that cancelled in the same cycle passes its own records and its cancel decision to the outer marker, so a replay that drops the nested cancel reports drift. A captured value that the deployed code cannot read fails as a recorded one does. Replay must ask for the captured decisions in the live order, as a positional history match does. A decision out of order, or one with no capture left, is drift. A replay that leaves a captured decision unused is drift, and so is a member start that the replay no longer issues. A marker that replay re-derives, such as a race winner or a fan-out count, is compared with its captured record, so a deploy that changes the decision reports non-determinism. A `cancel_timer`, `reset_timer` or `start_timer` that is withdrawn restores the timer state that it changed. The body of a replayed cancel reports `is_replaying()`. Its logs, metrics, durable chunks and saga counters fired in the live cycle, so they do not fire again. A signal that lands between the horizon and the marker reaches its push handler at the next history read after the scope, because the cancelling cycle did not see it. An admitted update inside a scope fails at once, and the cancel keeps its `RecordUpdateResult`, as it keeps `ReleaseMutex`. A recorded fork (#2000) holds a member that the source scope cancelled, as it holds a race loser. The fork's own scope cancels the member again, or the fork fails it closed as unavailable. A fork drops a deferred cancel request that it copies from the source.

**Non-cancellable block.** The block records `non_cancellable_open:{seq}` and `non_cancellable_close:{seq}`. A cancel that finds an open block on a `RUNNING` run appends `WorkflowCancelRequested` once and keeps the run running (`CancelledWorkflowExecution::deferred`, and `deferred` in the REST response). Replay skips that event, and workflow code does not see it. The first suspended cycle with no open block runs the terminal cancel in the same transaction. A cycle that would fail, continue as new, deadlock or panic is cancelled instead, so no retry or successor drops the cancel. The panic budget does not apply to such a cycle. A cycle that completes keeps its result. A paused run is not deferred, because it cannot close its block. For the same reason, a run with a pending deferred cancel cannot be paused (`HarvestError::Config`). A block is open from the commit of the cycle that enters it: a cancel that commits first is terminal, and that cycle's work, the block's included, is discarded. A terminate, `TerminateIfRunning`, signal-with-start replace and latest-wins supersede are never deferred.

**Limits.** A block cannot nest inside a cancellable scope (`HarvestError::Config`); a scope can nest inside a block. A scope cannot acquire a durable mutex, because a dropped acquire would block the key's FIFO queue. A scope cannot signal, cancel or await an external workflow either, because their late results would stay unconsumed on replay. A scope cannot create a session, because a dropped session is never released. A scope cannot spawn a detached child, because a cancel withdraws the spawn and replay mints another child id. Each returns `HarvestError::Config`. A cancel that finds no open block is terminal at once, so durable cleanup after such a cancel is still not possible. Local activities and external activities are not cancelled by a scope; replay consumes a late external result. A block dropped before it completes still records its close marker, except when the cycle suspends.

### Local Activities

Local activities run **inline on the workflow worker task** — they are never enqueued to `harvest_task_queue` and never dispatched to a remote worker. Their results are still recorded durably in `harvest_events` (`LocalActivityScheduled`, `LocalActivityCompleted`, `LocalActivityFailed`) so deterministic replay works identically to regular activities.

```rust
#[activity(local = true, start_to_close = "5s", retry = RetryPolicy::fixed(3, Duration::from_millis(100)))]
async fn compute_checksum(ctx: &ActivityContext, data: Vec<u8>) -> Result<String, String> {
    // pure CPU work — no I/O, no heartbeats
    Ok(hex::encode(sha256(&data)))
}
```

**Decision matrix — local vs regular activity:**

| | Local activity | Regular activity |
|---|---|---|
| Execution location | Inline on the workflow worker | Dispatched to task queue / remote worker |
| Typical duration | < 1 s | Any duration |
| Hard timeout cap | `WorkerConfig::max_local_activity_start_to_close` (default 60 s) | No hard cap. `WorkerConfig::default_activity_start_to_close` (10 min) applies when the activity sets no attempt bound |
| Heartbeating | **Not supported**; `ctx.heartbeat(...)` returns a runtime `Config` error and no heartbeat checkpoint is available | Supported; retry attempts can read the last flushed payload with `ctx.heartbeat_details::<T>()` |
| `schedule_to_start` timeout | **Not supported** | Supported |
| Custom task queue | **Not supported** | Supported |
| Retry policy | Supported | Supported |
| `ctx.info().task_id` | `None` (no `harvest_task_queue` row exists) | `Some(task_id)` — the id the operator `retry-now`/`fail-now` routes address |
| `ctx.deadline()` | `now + min(start_to_close, WorkerConfig::max_local_activity_start_to_close)` — always bounded | `min(started_at + start_to_close, schedule_to_close_at)`, or `None` when both are unset |
| Durability / replay | Full (events appended to history) | Full (events appended to history) |

**Use a local activity when:**
- The work is in-process (pure computation, fast cache lookups, format conversions, orchestration glue)
- Latency matters and you want to avoid round-trips through the task queue
- The operation reliably completes within the 60 s default cap

**Use a regular activity when:**
- The work involves real I/O (HTTP, DB, filesystem)
- You need the activity to run on a different worker pool or machine
- The operation might take more than 60 s or needs heartbeating to signal liveness
- You want `schedule_to_start` timeout enforcement

### Activity run metadata and deadline — `ctx.info()` (issue #783)

`ctx.info()` is the activity-side counterpart of the workflow-side `ctx.info()` (issue #698): a read-only, zero-footprint snapshot of **who owns this attempt** and **how much of its budget is left**. Reading it performs no I/O, appends no event, and sends no heartbeat.

```rust
#[activity(start_to_close = "30s")]
async fn charge_card(ctx: &ActivityContext, amount_cents: i64) -> Result<String, String> {
    let info = ctx.info();
    // One-hop correlation: `execution_id` IS the management-API path segment —
    // GET /api/harvest/workflows/{execution_id} opens the owning run.
    tracing::info!(
        execution_id = %info.execution_id,   // owning run
        workflow = %info.workflow_type,      // e.g. "order_flow"
        workflow_id = %info.workflow_id,     // e.g. "order-42"
        activity = %info.activity_type,
        attempt = info.attempt, max = info.max_attempts,
        task_id = ?info.task_id,             // the retry-now / fail-now id
        "charging card",
    );
    // A run-scoped idempotency key, stable across every retry attempt:
    let key = format!("charge-{}-{}", info.execution_id, info.activity_id);
    // ...
    Ok(format!("charged {amount_cents} cents"))
}
```

`ActivityExecutionInfo` fields: `execution_id`, `workflow_id`, `workflow_type`, `activity_type`, `activity_id`, `attempt`, `max_attempts`, `is_local`, `queue_name`, `task_id`. Each also has a standalone accessor (`ctx.execution_id()`, `ctx.workflow_id()`, …).

**Identity is stable across retries.** `info.identity()` returns the `ActivityIdentity` subset — `execution_id` / `workflow_id` / `workflow_type` / `activity_type` / `activity_id` — that is byte-identical on every attempt of the same logical invocation. Only `attempt` and the deadline advance. Deriving an idempotency key from `identity()` therefore reuses one key across retries; assert on `identity()` (not a hand-written field list) so a test stays honest as fields are added.

#### Deadline-aware checkpointing

| Method | Returns |
|--------|---------|
| `ctx.deadline()` | `Option<jiff::Timestamp>` — the **earliest** of `started_at + start_to_close` and the cross-retry `schedule_to_close` deadline; `None` when unbounded |
| `ctx.time_remaining()` | `Option<Duration>` — time left, **saturating at zero** (never negative); `None` when unbounded |
| `ctx.is_expiring_within(reserve)` | `bool` — `true` when less than `reserve` remains; **always `false` when unbounded** |

Taking the **minimum** of the two clocks matters: `schedule_to_close` enforcement (issue #378) kills a `RUNNING` row, so reporting only the per-attempt budget would over-report the time available and let an activity work right up to a kill that discards everything.

**Prefer `is_expiring_within` over comparing `time_remaining()` yourself.** `Option` orders `None` *below* `Some(_)`, so a naive `ctx.time_remaining() < Some(reserve)` checkpoints **immediately** on an unbounded activity — exactly backwards.

The pattern this enables — yield cleanly instead of being killed mid-item, so a retry re-executes **nothing**:

```rust
#[activity(start_to_close = "30s", heartbeat_timeout = "60s")]
async fn import_rows(ctx: &ActivityContext, req: ImportRequest) -> Result<u32, String> {
    // 1. resume from the checkpoint (empty on the first attempt)
    let mut next = ctx.heartbeat_details::<ImportCheckpoint>()
        .map_err(|e| e.to_string())?.unwrap_or_default().next;
    while next < req.total_rows {
        // 2. is the budget nearly spent?
        if ctx.is_expiring_within(Duration::from_secs(3)) {
            // 3. yield with a RETRYABLE error — the checkpoint survives the requeue.
            //    Wait out one flusher interval first: the batched heartbeat flusher
            //    ticks ~1 s and does NOT drain on cancel, so a checkpoint sent
            //    immediately before returning can be lost.
            tokio::time::sleep(Duration::from_millis(1_200)).await;
            return Err(format!("deadline reserve reached at row {next}"));
        }
        // 4. ... do the work ... then checkpoint
        next += 1;
        ctx.heartbeat(serde_json::to_value(ImportCheckpoint { next }).map_err(|e| e.to_string())?)
            .await.map_err(|e| e.to_string())?;
    }
    Ok(next)
}
```

Size the reserve above the ~1 s flusher interval plus the cost of one unit of work. Local activities cannot heartbeat, so this pattern is regular-activity-only; a local activity's `deadline()` is still reported (from the worker cap) and is useful for bailing out early.

See `crates/autumn-harvest/examples/activity_ctx_info.rs`. **No new `WorkflowEvent` variant, no migration** — every field is already-resolved dispatch state.

### Worker Sessions (issue #606)

A worker session co-locates a **sequence of activities** — not a single unit of work — on one physical worker for the session's lifetime, so they can share machine-local state: a downloaded artifact, a scratch directory, a loaded ML model, warmed GPU memory. Without a session, each activity in a `download -> transcode -> upload` pipeline may land on a different worker and has to re-fetch or round-trip the artifact through external storage at every hop.

```rust
#[workflow]
async fn transcode_pipeline(ctx: &WorkflowContext, job: MediaJob) -> Result<MediaResult, String> {
    let session = ctx
        .create_session(SessionOptions::new("gpu-workers"))
        .await
        .map_err(|e| e.to_string())?;

    let local_input = session.execute_activity(&download_chunk_info(), job.source_url).await.map_err(|e| e.to_string())?;
    let local_output = session.execute_activity(&transcode_chunk_info(), local_input).await.map_err(|e| e.to_string())?;
    let result = session.execute_activity(&upload_chunk_info(), local_output).await.map_err(|e| e.to_string())?;

    session.complete().await.map_err(|e| e.to_string())?;
    Ok(result)
}
```

Adoption cost is exactly **one builder call** (`WorkerConfig::with_max_concurrent_sessions(n)`, default `0` = disabled, zero behavior change) plus wrapping the pipeline in a session scope — `download_chunk`/`transcode_chunk`/`upload_chunk` above are ordinary `#[activity]` functions with unchanged signatures; only the *dispatch calls* (`session.execute_activity` instead of `ctx.execute_activity`) differ.

**Mechanics.** `ctx.create_session(options)` records a deterministic session identity via the existing `MarkerRecorded` mechanism (`session:{seq}`, mirroring `execute_activity_fan_out`'s count marker), then dispatches a reserved internal activity (`__harvest_session_acquire`) bounded by `SessionOptions::acquisition_timeout` (default 30 s). A worker only claims that internal activity when it has a free session slot (`max_concurrent_sessions`); on claim it durably records a `harvest_sessions` `ACTIVE` row and returns its own worker id as the activity's output — that output is what every replay recovers the session's physical binding from, without ever needing live routing state. `Session::execute_activity`/`execute_activity_raw` push a normal `ScheduleActivity` command carrying `session_id`/`session_worker_id`; the worker persists these as a **hard pin** (`sticky_worker_id` + a new claim gate `session_id IS NULL OR sticky_worker_id = $1`) that — unlike ordinary sticky routing (issue #235) — never fails over to a different worker even after the bookkeeping sticky lease expires, since session-local state only exists on the acquiring host. `Session::complete()` dispatches a second reserved internal activity (`__harvest_session_release`) hard-pinned to the host, freeing its in-process slot and marking the row `COMPLETED`.

**Release on drop (issue #2193).** Dropping a `Session` without `complete()` pushes a release activity (`__harvest_session_drop_release`) that no body awaits. It is hard-pinned to the host and reuses the idempotent host release handler. Replay treats its records as transparent and skips the push when history already holds one for the session. A suspending cycle, a panic and a `complete()` that already dispatched push nothing. The handler waits while a member task of the session is still `PENDING` or `RUNNING`: it returns the release to the queue for five seconds, so the slot is not freed under a running member. Only the drop release waits. Deploy the new build to every worker before a workflow drops a session. See `docs/design/DESIGN-2193.md`.

**No new `WorkflowEvent` variant, no replay-worker-dependence.** Session *identity* replays via the existing `MarkerRecorded` mechanism; the *physical worker binding* is non-replayed runtime routing state resolved fresh from the acquire activity's recorded output on every replay cycle — exactly like ordinary activity placement today. A `WorkflowReplayer` fixture replays the identical history clean regardless of which worker id was originally recorded as the host.

**Broken sessions.** `sessions::enforce_broken_sessions` (folded into `timeout::enforce_timeouts_once`, no separate poll loop) scans `ACTIVE` sessions whose host has no live `harvest_workers` heartbeat, is `Draining`/`Stopped`, or whose lease (`expires_at`) has elapsed, and reclaims them: the session transitions to `BROKEN` and every `PENDING`/`RUNNING` member task fails **non-retryably** with `ActivityFailed { error_type: "SessionBroken" }` (reusing the existing event variant) — a hard-pinned task on a dead host can never fail over, so non-retryable is required or it would re-pend forever. The workflow observes this as a typed `HarvestError::SessionBroken`, distinct from `HarvestError::SessionAcquireTimeout` (no free worker within the acquisition window), so the author can distinguish "never got a host" from "lost the host mid-pipeline" and re-establish a fresh session.

**Decision matrix — worker session vs. local activity vs. plain activity vs. claim-check (issue #524):**

| | Worker session | Local activity | Plain activity | Claim-check (`PayloadStore`) |
|---|---|---|---|---|
| What's shared | Machine-local state across **N activities** (file, cache, GPU memory) | Nothing shared — one inline call, no task-queue round-trip | Nothing shared — each activity may land on any eligible worker | The **payload itself** (large blobs), not compute locality |
| Unit co-located | A sequence of remote activities | A single in-process call | N/A (each activity is independent) | N/A (a storage indirection, not a placement primitive) |
| Where work runs | One pinned worker for the session's life | Inline on the workflow worker task | Any worker with a free slot for that queue | Wherever the activity that reads/writes the reference happens to run |
| Typical use | Multi-step pipeline needing shared local state (media transcode, ML inference, large-artifact ETL) | Fast (< 1 s) pure computation, cache lookups, format conversions | Any independent I/O call | A single oversized payload (input/output) that would blow the in-history payload cap |
| Failure/host-loss | `HarvestError::SessionBroken` (member task fails non-retryably; scanner-detected) | N/A — runs synchronously in the workflow task | Ordinary retry policy; can fail over to any eligible worker | N/A — storage failures surface as an ordinary activity error |
| Adoption cost | One builder call + session scope | `#[activity(local = true)]` | None (the default) | Register a `PayloadStore` + threshold on the builder |

**Use a worker session when** two or more activities in sequence need to share *machine-local* state that is expensive or impossible to reconstruct on a different host (a downloaded multi-GB artifact, a warmed model, GPU-resident data) — that's the co-location problem this primitive solves, and it composes with sticky routing (#235) and per-shard execution since the session is established within the owning shard while the workflow-task coroutine itself may still run anywhere.

**Don't reach for a session when:**
- Only a *single* activity needs local state — a local activity (or just letting the activity itself manage locality, e.g. an idempotent re-download) is simpler and avoids the session-acquire round-trip.
- The problem is payload *size*, not compute locality — claim-check (`PayloadStore`, issue #524) offloads large blobs to external storage so they never round-trip through `harvest_events`, independent of which worker runs each step.
- Activities don't need to share anything — plain activities compose freely across the fleet with no pinning at all.

Out of scope (per issue #606): cross-worker session migration/failover, a built-in file-transfer or GPU-scheduling API, changes to the claim-check design, reserving heterogeneous hardware classes, or fairness/priority among competing session requests.

See `crates/autumn-harvest/examples/worker_session_pipeline.rs` for a complete download-transcode-upload example.

### Durable Mutex — ctx.mutex (issue #691)

`ctx.mutex(key)` gives a `#[workflow]` body durable, named, cross-workflow **mutual exclusion** for a critical region — the answer to "two executions must not read-modify-write the same shared resource at once." A `#[workflow]` cannot reach for a `std::sync::Mutex` (it would not survive a worker restart, and holding a std lock across a durable `.await` breaks replay); `ctx.mutex` coordinates the lock through Postgres so it survives restarts, worker failover, and replay.

```rust
#[workflow]
async fn apply_ledger_op(ctx: &WorkflowContext, op: LedgerOp) -> Result<i64, String> {
    // acquire() durably suspends THIS execution until it holds the key.
    let guard = ctx.mutex(format!("ledger:{}", op.account)).acquire().await
        .map_err(|e| e.to_string())?;
    // ── critical section ── the guard is held across the durable activity, so
    //    no other execution can enter for the same key. The rest of the
    //    workflow (outside this region) still runs concurrently with peers.
    let new_balance = ctx.execute_activity(&apply_delta_info(), op.amount).await?;
    // Released when `guard` drops at scope end, or explicitly via `guard.release()`.
    // `guard.lock_seq()` is the fencing token minted for this grant.
    Ok(new_balance)
}
```

The guard is a `#[must_use]` RAII handle. It releases the lock on **any** of: drop / scope exit, an explicit `guard.release()`, the holder reaching a terminal state (complete/fail/cancel/terminate/timeout — a terminal sweep frees the lock), or the lease TTL expiring (crash backstop). Dropping it pushes exactly one **event-less** `ReleaseMutex` bookkeeping command (zero `harvest_events` footprint). A guard held while the workflow parks on an `.await` is **not** released under the still-parked holder — the lock stays held across the suspension (the timeout-guard contract).

**Per-key concurrency (#247) vs mutex — different problems:**

| | Per-key concurrency (`#[workflow(concurrency(...))]`, #247) | `ctx.mutex(key)` (#691) |
|---|---|---|
| Gates | **Admission** at workflow *start* | A **region** *mid-workflow* |
| Caps | The running *count* of whole workflows sharing a key | Exactly one holder of a key at a time |
| Effect on the rest of the run | `limit = 1` serializes the **entire** workflow (and risks parent/child deadlock) | Only the critical region serializes; the rest of each workflow runs concurrently with peers |
| Reach for it when | You want at most N concurrent runs per tenant/entity | Two runs must not touch the same shared resource inside a region |

**Semantics & contracts:**
- **No new event variant.** A grant records the single existing `MutexGranted` anchor; release is event-less bookkeeping (mirrors `SetCurrentDetails`). Replay recovers the guard from the recorded grant, regardless of which fencing token (`lock_seq`) was minted.
- **FIFO fairness.** Contenders are granted in arrival order (a BIGSERIAL head-of-line waiter queue).
- **Lease-based liveness (crash safety).** A held lock carries a lease the holder renews each decision cycle. If the holder crashes, an expired lease is reclaimed and the next FIFO waiter is granted. **Honest lease contract:** the lease TTL (default 60 s; `WorkerConfig::with_mutex_lease_ttl`) must exceed the worst-case *single held step* — concretely, the **interval between the lease-renewing decision cycles** of the holder. Renewal happens per decision cycle (and on resume from pause), so a lock held across a **single long region that spans no such cycle** — one long-running activity, a child workflow, or an nd-block backoff longer than the TTL — can have its lease expire and be reclaimed by a waiter while the original holder still believes it holds the lock. Hold locks across **short** critical regions; if a region must span a long durable step, raise the TTL above that step's worst-case duration. `lock_seq` fences the lock table (a reclaimed-then-resumed old holder's release is a 0-row no-op, so the table never corrupts), but the engine cannot fence the author's *external* side effects — the standard lease-lock caveat.
- **Shard-local scope.** The lock is scoped to the workflow's own shard (same scope as per-key concurrency, #247): contending workflows must resolve to the **same** shard. Cross-shard global mutual exclusion is out of scope.
- **Non-reentrant.** Re-acquiring a key this execution already holds returns `HarvestError::MutexSelfDeadlock` **synchronously** (before any history match), so a self-deadlock surfaces the same typed error live and on replay rather than hanging.
- **Cross-key deadlock.** Two workflows each acquiring keys A and B in opposite orders can deadlock (holder-A-waits-B vs holder-B-waits-A) until a lease expires. Acquire multiple keys in a consistent **global order** (e.g. sorted by key) to avoid it.
- **Held-duration metric.** `harvest.mutex.held_duration` is measured on **explicit guard drop / `.release()`** (a normal region exit). A lock held all the way to a terminal state is freed by the **terminal sweep**, which does not measure held-duration — so a lock never explicitly released does not contribute to this histogram.
- **No mixed suspension batch.** `acquire()` is its own suspension shape; `tokio::join!(ctx.mutex(k).acquire(), <other await>)` (racing an acquire against another durable await in one decision cycle) is **rejected** — the worker fails the mixed suspension batch loud rather than silently corrupting. Acquire the lock in its own suspension, then do the other work.
- **`ctx.race()` interop (fixed in #1126).** Calling `ctx.mutex(k).acquire()` — or **any** follow-on durable command (a plain activity, a timer, ...) — in the **same decision cycle** immediately after `ctx.race()` resolves cleanly, even when a losing branch is still in-flight at resolution. Previously such a follow-on nd-blocked: a losing activity branch's `ActivityStarted` was left unconsumed at the `HistoryMatcher` cursor (its synthetic `ActivityFailed` is appended only at persist time, invisible to the resolving cycle), so the next positional `match_*` diverged. `settle_race` now consumes the loser branches' in-flight progress-frontier events in the resolving cycle (matcher-side only — no event mutation, no new `WorkflowEvent` variant), so no interposing state-consulting call is needed and no rewrite of "acquire in a prior cycle" is required.

Author-facing primitive only: exclusive-only, no reentrancy/upgrade/downgrade, and no operator force-release route (all out of scope per the issue). See `crates/autumn-harvest/examples/mutex_ledger.rs` for a complete two-workflow serialized-ledger example.

### Latest-Wins Concurrency — `on_conflict = "cancel_running"` (issue #811)

Per-key concurrency (#247) has one overflow behaviour: **defer**. A new run over the cap is enqueued and waits at the claim gate. For an idempotent, replace-the-work-in-flight job — reindex a document, recompute a report, re-run a per-tenant sync — deferring is exactly backwards: the in-flight run is already stale the moment a newer one is requested, and the queue fills with runs whose output will be discarded.

`on_conflict = "cancel_running"` makes the key **latest-wins**: admitting a new run cancels the oldest in-flight run(s) for the same key, so the newest request is the one that survives.

```rust
#[workflow(concurrency(key = "input.doc_id", limit = 1, on_conflict = "cancel_running"))]
async fn doc_index(ctx: &WorkflowContext, req: IndexRequest) -> Result<(), String> {
    // Only ever one indexing run per document; a newer request supersedes
    // whatever is in flight, and this run itself is superseded if a newer
    // request arrives while it runs.
    ctx.execute_activity(&reindex_info(), req).await?;
    Ok(())
}
```

| | `on_conflict = "defer"` (default) | `on_conflict = "cancel_running"` |
|---|---|---|
| Over the cap | The task waits at the claim gate for a slot | The **oldest** in-flight run(s) are cancelled |
| Which run's output survives | Every run eventually runs; all outputs land | Only the newest admitted run's |
| Fits | Work where every request must be processed (charges, emails, exports) | Idempotent recompute where only the latest result matters (indexing, dashboards, per-tenant sync) |
| Cost of a burst | Queue depth grows | Cancellations, not backlog |

**Semantics.**

- **`limit = 1`** — admitting a run cancels the single incumbent for the key.
- **`limit = N > 1`** — cancels the **oldest** runs until the post-admission population is `<= N`. "Oldest" is `started_at`, tie-broken by execution id, so the order is deterministic.
- **Deterministic tie-break** — the **later-admitted** run always wins. "Later" is admission order (the shard-local advisory lock the supersede pass takes), not wall-clock, so two concurrent starts resolve deterministically.
- **Ordinary cooperative cancellation** — a superseded run reaches `CANCELLED` via the same path an operator cancel takes: its `ctx.is_cancelled()` / `check_cancellation()` observe it, Saga compensation fires, and its `ParentClosePolicy` cascade runs normally. It is **not** a force-terminate. **No new `WorkflowEvent` variant and no migration** — a `WorkflowCancelled` event is recorded exactly as today.
- **Scoped to `(workflow_name, concurrency_key)`** — a *different* workflow type that merely resolved the same key string, and never opted in, is never cancelled.
- **Bounded** — one admission sheds at most `SUPERSEDE_SCAN_LIMIT` (32) runs. Latest-wins is a per-key fair-share control, not a bulk-cancel tool; excess beyond that is shed by the *next* admission for the same key, so the population still converges without any single start paying an unbounded cost.
- **Shard-local**, exactly like the #247 cap it extends — see `docs/sharding.md`. In a multi-shard deployment the guarantee is "at most `limit` per shard"; pin the key with an explicit `residency_key` if you need it globally.

**Where it applies.**

| Start path | Resolves the declared strategy? | Why |
|---|---|---|
| Plain HTTP start, `signal-with-start`, `update-with-start`, operator re-run, trigger-now, scheduler tick, completion-trigger (inline + cross-shard relay), typed client stub, transactional start | **Yes** | Genuine admissions — a new run enters the key's population |
| Deferred debounce / throttle / event-batch fire | **Yes** (carried on `DebounceStartOptions`, resolved at admission and replayed at fire) | Same admission, just deferred |
| Child spawn, detached child spawn, continue-as-new, reset fork | **No** (`StartWorkflowParams` is never constructed) | In-flight continuation, not an admission |
| Workflow-level retry (#523) | **No** — explicit `Defer` | Letting a retry supersede would invert latest-wins: a retry of an *older* run would cancel the newer one that replaced it |
| Schedule **backfill**, outbox relay, Vantage manual trigger, plugin bootstrap | **No** — explicit `Defer` | These pass `concurrency_key: None`, so `on_conflict` is inert. Matches #247, which never applied per-key concurrency on those paths — a backfill deliberately materialises historical slots and must not cancel live work |

This mirrors how the #618 admission gates and #607 throttles treat the same paths.

New start sites build their params with `StartWorkflowParams::new(..)` and override only what they vary, with `..` (#1448). The retry site keeps an explicit `Defer`, so a change to the default cannot alter it.

The start `input` is a `SharedJson` (#1733), an `Arc<Value>` newtype in `shared_json.rs`. The params, the execution row, the queue params and the queue row share one allocation. Constructors accept a plain `Value` through `Into`.

**Interaction notes.**

- **`ctx.mutex` (#691)** — combining `cancel_running` with the durable mutex on the same terminal path can produce a Postgres-detected lock-ordering cycle (`40P01`) on the *start*. It aborts atomically and is safe to retry; it is a liveness hazard, not a correctness one. A workflow-task persist that hits it runs again automatically (issue #1822). An API start still returns the error. See `docs/sharding.md` for the full note.
- **Activity concurrency groups never latest-wins** — an activity task can carry a `concurrency_key` too (#247), but it is gated only at claim time and always defers; the supersede sheds workflow *executions* only.
- **Nested admissions can leave a key transiently over its limit** — a superseded run's cancellation runs its terminal chokepoint, which can start a completion-trigger target inside the same transaction. That nested admission counts the still-uncommitted outer admission toward the key's population but structurally cannot cancel it (the caller is about to report that run as created). If the remaining overflow is entirely such protected in-flight admissions, the key stays over its limit until the next ordinary admission — which sees them unprotected and sheds them — and a `tracing::warn!` names the key and the gap. Same bounded-shed philosophy as `SUPERSEDE_SCAN_LIMIT`.
- **Population** — the superseded set is *non-terminal runs* (`RUNNING`/`PAUSED` execution rows), which is a superset of what the #247 claim gate counts (`RUNNING` task rows with a live worker). A paused run, or one still deferred at the claim gate, occupies no dispatch slot yet is still superseded — that is the intended "at most `limit` non-terminal runs per key" reading.

**Observability.** Each supersede increments `harvest.concurrency.superseded{workflow}` (labelled by the *superseded* run's type; the concurrency key is deliberately not a label — unbounded tenant input). A superseded run also increments the ordinary `harvest.workflow.terminal{outcome="cancelled"}`; the new counter isolates the supersede subset. `GET /admin/concurrency` reports each key's live counters plus a `workflows` array naming the type(s) on it and the effective `on_conflict` each declares. A `task_type = "activity"` row always reports `defer`, even when its owning workflow declares `cancel_running`: latest-wins is a workflow-*start* admission control and sheds workflow executions, so an activity concurrency group is gated purely at claim time and never superseded.

**Source-visible change.** Five `pub` functions in `execution.rs` — `start_or_load_workflow_execution_collect`, `start_or_load_workflow_execution_idempotent`, `signal_with_start_workflow_execution_with_metrics`, `rerun_workflow_execution`, `update_with_start_workflow_execution_with_metrics` — changed their 4th tuple element from `Vec<(String, String)>` to `Vec<StartCancelledRun>` (a struct carrying `workflow_name`/`queue_name` plus a `superseded: bool` discriminator). A downstream caller that binds or iterates that element must adapt. The wrapper functions most callers use (`start_or_load_workflow_execution`, `..._with_metrics`) are unchanged.

**Out of scope** (per the issue): a hard `Terminate`/force-fail supersede, cross-shard latest-wins, trigger-layer debounce (that is #499), "keep oldest, reject newest", and per-activity latest-wins.

### Workflow Input/Output JSON Schema (issue #373)

Operators and non-Rust callers can discover the expected JSON shape of each workflow's input and output through the management API without reading Rust source. Schema publishing is **opt-in** — workflows that don't attach a schema continue to work exactly as today.

#### Opt-in via manual schema function

```rust
fn onboard_input_schema() -> serde_json::Value {
    serde_json::json!({
        "type": "object",
        "properties": {
            "user_id": {"type": "integer"},
            "email":   {"type": "string"}
        },
        "required": ["user_id", "email"]
    })
}

// In the builder — chain after the companion function:
.workflows(vec![
    onboarding_info()
        .with_description("Handles new-user onboarding from signup to first action")
        .with_input_schema_fn(onboard_input_schema),
])
```

#### Opt-in via `schema` feature + `schemars`

Enable the `schema` Cargo feature and derive `JsonSchema` on your types:

```toml
# In your Cargo.toml:
autumn-harvest = { version = "0.12", features = ["schema"] }
schemars = "1.2"
```

```rust
#[derive(serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
pub struct OnboardInput { pub user_id: i64, pub email: String }

// In the builder:
.workflows(vec![
    onboarding_info().with_schemas::<OnboardInput, (), String>(),
])
```

#### `#[workflow(description = "…")]`

Attach a one-paragraph description directly in the macro attribute:

```rust
#[workflow(description = "Handles new-user onboarding from signup to first action")]
async fn onboarding(ctx: &WorkflowContext, input: OnboardInput) -> Result<(), String> { … }
```

#### Discovery endpoints

```
GET /api/harvest/workflows/registered
```
Returns a sorted JSON array of all registered workflow types:
```json
[
  { "name": "onboarding", "description": "Handles new-user onboarding…",
    "input_schema": { "type": "object", … }, "output_schema": null, "error_schema": null },
  { "name": "no_schema_wf", "input_schema": null, "output_schema": null, "error_schema": null }
]
```

```
GET /api/harvest/workflows/registered/{name}/schema
```
Returns the record for a single workflow type, or `404` if the name is unknown.

#### Server-side input validation

When a workflow has a published `input_schema`, `POST /api/harvest/workflows/{name}/start` validates the input **before** the workflow enters the task queue. A bad input returns:
```json
HTTP 400
{
  "error": "input validation failed",
  "violations": [
    { "message": "missing required field 'email'", "field_path": "/email" },
    { "message": "expected type 'integer', got 'string'", "field_path": "/user_id" }
  ]
}
```
`field_path` is a JSON Pointer (RFC 6901). Workflows without a schema accept any input, unchanged.

#### curl examples

```bash
# Correctly shaped input — starts the workflow:
curl -X POST /api/harvest/workflows/onboarding/start \
  -H 'Content-Type: application/json' \
  -d '{"input": {"user_id": 1, "email": "alice@example.com"}}'

# Deliberately wrong shape — rejected at the API boundary (400):
curl -X POST /api/harvest/workflows/onboarding/start \
  -H 'Content-Type: application/json' \
  -d '{"input": {"user_id": "not_an_int"}}'
```

See `crates/autumn-harvest/examples/schema_workflow.rs` for a full working demonstration.

---

## Development Commands

Every CI gate, doc guard and perf evidence generator runs as
`cargo xtask <group> <command>`. [`docs/xtask.md`](xtask.md) lists each
command, its module and the script it replaced.

```bash
# Build without DB (works on Windows, no OpenSSL required)
cargo build -p autumn-harvest --no-default-features

# Build with DB (Linux/macOS with OpenSSL)
cargo build -p autumn-harvest

# Tests (no DB, works everywhere)
cargo test -p autumn-harvest --no-default-features
cargo test -p autumn-harvest-macros

# Tests with DB feature (requires running Postgres + OpenSSL)
cargo test -p autumn-harvest --features db

# Lint
cargo clippy -p autumn-harvest -- -D warnings
cargo clippy -p autumn-harvest-macros -- -D warnings

# Format check
cargo fmt --check

# Format
cargo fmt

# Migrations (requires diesel-cli and a running Postgres instance)
cd autumn-harvest && diesel migration run
```

The `testing` feature in `crates/autumn-harvest/Cargo.toml` gates `WorkflowContext::new_test()` and `ActivityContext::new_test()` for use outside `#[cfg(test)]` blocks (e.g., in integration test binaries).

### Panic policy (issue #1821)

Every replica runs the same scanners and serves the same requests. One bad row can therefore stop the same scanner loop on every replica, and the loop stays stopped. A panic in `Drop` during unwinding aborts the process.

- `autumn-harvest` and `autumn-harvest-plugin` set `clippy::expect_used` and `clippy::unwrap_used` to `warn` in `lib.rs`. CI denies warnings.
- `clippy.toml` exempts test code. Clippy does not see `#[cfg(all(test, ...))]` as test code. Use two `cfg` attributes instead. A `#[test]` function is test code either way.
- Return a typed error for a value that comes from a row or a request.
- Recover a poisoned `Mutex` with `PoisonError::into_inner` only when no critical section can leave the value half-written.
- Never panic in `Drop`. A panic during unwinding aborts the process.
- Mark a true invariant, or a documented startup or test-only panic, with `#[expect(clippy::expect_used, reason = "...")]` on the smallest item.
- `context` and `testing` are whole-module exceptions. `lib.rs` gives the reason on each `mod` item.

---

## Adding New Workflow Types or Activities

1. Annotate the async function with `#[workflow]` or `#[activity(..)]`.
2. The function must take `ctx: &WorkflowContext` or `ctx: &ActivityContext` as its first argument.
3. Return type must be `Result<T, E>` where both `T` and `E` implement `serde::Serialize` / `serde::Deserialize` and `E: ToString`.
4. Add the function name to `workflows![...]` or `activities![...]` in the builder call.
5. If the activity uses shared state (DB pool, HTTP client), register it on the builder with `.state(value)` (Phase 2) and access via `ctx.state::<T>()`.

---

## DB Schema Quick Reference

| Table | PK type | Purpose |
|-------|---------|---------|
| `harvest_workflow_executions` | `Uuid` | One row per workflow run |
| `harvest_events` | `i64` (BIGSERIAL) | Append-only event log per execution. A `BEFORE UPDATE` trigger enforces append-only (issue #1817). See Key Design Decisions. |
| `harvest_task_queue` | `Uuid` | Pending/active work items for workers. `decision_partition` holds the decision partition of a workflow task (issue #2252). An owned claim reads it. |
| `harvest_schedules` | `Uuid` | DAG cron/interval schedule config |
| `harvest_schedule_overrides` | `(Text, Text)` | Operator overrides for code-declared schedules, keyed by `(kind, name)`: `dag` (issue #2385) or `workflow` (issue #2386). A NULL column inherits the code value. `workflow_fields` holds the workflow-only fields as JSON. `workflow_input` holds the input override of a workflow row, in the payload codec form (issue #2412). `id` is the key of the codec rotation sweep. The scheduler applies them before registration. Scoping: shard-local, on the shard of the schedule row. |
| `harvest_schedule_override_receipts` | `(Text, Text)` | The floor of each DAG override on this shard (issues #2413, #2602), keyed by `(kind, name)`: the newest version that the shard cleared or replaced. A reshard carry skips a version at or below it, and it moves the floor to the owner. So an operator clear stays. A set and a clear take a version above it. One row per DAG. Scoping: shard-local. |
| `harvest_run_default_overrides` | `Text` | Operator overrides of `sla_secs`, `execution_timeout_secs` (issue #2387), `chain_execution_timeout_secs` (issue #2406), `concurrency_limit` (issue #2407) and the three `quota_max_*` caps (issue #2408), keyed by workflow type name. It also holds the three `retry_*` fields (issue #2409). A NULL column inherits the code value. A NULL `retry_*` column inherits the stored policy of the run. Each process caches the table with a 5-second TTL. Scoping: fleet-wide, on the default shard. |
| `harvest_signals` | `Uuid` | Pending signals queued for delivery |
| `harvest_timers` | `Uuid` | Durable timers registered by workflows |
| `harvest_dead_letters` | `Uuid` | Tasks that exhausted all retry attempts |
| `harvest_dead_letter_counts` | `Uuid` | The DLQ depth counter (issue #2677). The sum of `entries` is the row count of `harvest_dead_letters`. Each insert and delete statement on that table inserts one delta row through a `SECURITY DEFINER` trigger, so a writer never waits or conflicts. `harvest_dead_letter_fold()` folds the rows; the timeout pass calls it once per tick. `harvest_dead_letter_depth()` reads the sum. `harvest_dead_letter_recount()` repairs a drift. Scoping: shard-local. |
| `harvest_workflow_log_counts` | `Uuid` | The real line count of each run in `harvest_workflow_logs` (issue #2872). Statement triggers on that table keep it exact. A run with no row gets one on its next log insert. The durable log append reads it through `harvest_workflow_log_lines(uuid)`, so its read does not grow with the stored lines. `ON DELETE CASCADE` from `harvest_workflow_executions`. Scoping: shard-local. |
| `harvest_workers` | `Text` | Live worker process registrations and heartbeat state (`build_id`, `deployment_name` added in issue #171). `labels jsonb` (issue #382) carries operator capability labels for hardware-aware routing, plus one engine-written key: `codec_envelope_version` (issue #1244), merged in by `register_worker`/`heartbeat_worker` on every call via `payload_codec::advertise_codec_capability`. |
| `harvest_build_policies` | `Uuid` | Per-queue active build policy: new starts get `assigned_build_id = policy.build_id` |
| `harvest_build_compat` | `Uuid` | Compatibility declarations: workers running build B may process executions assigned build A |
| `harvest_payload_refs` | (`blob_key`,`exec_id`) | Per-execution references to offloaded payload blobs (issue #524). `ON DELETE CASCADE` ties the refcount to execution lifetime so retention GCs a blob exactly when its last referencing execution is collected. Shard-local. |
| `harvest_debounce` | `Uuid` | Pending debounce records — one row per `(workflow_name, debounce_key)`. Upserted on each qualifying start (trailing-edge deadline update, `pending_count` increment, `last_input` overwrite). Deleted by the scanner after the corresponding execution is started. `UNIQUE (workflow_name, debounce_key)` is the collapse constraint; `effective_fire_at` index drives the scanner probe. Scoping: shard-local. |
| `harvest_completion_deliveries` | `Uuid` (= `delivery_id`, stable across redeliveries) | Durable completion-callback delivery tasks (issue #605), one row per matched `(execution, callback_index)`. `payload jsonb` is a frozen envelope snapshot immune to later row mutation/retention; `retry_policy jsonb` is frozen at enqueue time. `state` ∈ `PENDING`/`INFLIGHT`/`DELIVERED`/`FAILED`. `UNIQUE (workflow_exec_id, callback_index)` is the anti-double-enqueue key; partial index on `(shard_id, next_attempt_at) WHERE state IN ('PENDING','INFLIGHT')` drives the scanner probe. Scoping: shard-local. |
| `harvest_sessions` | `Uuid` | Worker sessions (issue #606): one row per `ctx.create_session(...)` call, recording `host_worker_id`, `queue_name`, `expires_at` (lease), and `state` ∈ `ACTIVE`/`BROKEN`/`COMPLETED`. `harvest_task_queue.session_id` hard-pins member activity rows to `host_worker_id` via the claim gate `session_id IS NULL OR sticky_worker_id = $1`, which — unlike ordinary sticky routing — never fails over even after the row's bookkeeping sticky lease elapses. `harvest_workers.max_concurrent_sessions`/`in_use_sessions` advertise/track fleet-wide session capacity. Scoping: shard-local (a session's host is resolved on the workflow's own shard). |
| `harvest_start_throttle` | `Uuid` | Pending throttled-start records (issue #607) — **one row per DEFERRED start** (contrast `harvest_debounce`'s one-row-per-key collapse: no unique constraint here, since preserving every start is the point). Inserted when the per-key token bucket (in `harvest_rate_limit_buckets`, keyed `"start-throttle:{workflow}:{key}"`) is empty, before any `WorkflowStarted` event exists. Deleted by the scanner once a token is reserved and the execution is started (or dropped if past its `expires_at`/`schedule_to_start` deadline, or if an id-reuse policy resolves to a no-op — token refunded in that case). The scanner starts at the ready buckets and reads the head rows of each one through the `(bucket_key, deferred_at)` index, so a tick with no token reads no pending row (issue #2835). That index also backs the admission-time FIFO-backlog-existence probe. The partial `expires_at` index finds the rows to time out. Scoping: shard-local. |
| `harvest_codec_rotation_cursor` | `Int4` (`shard_id`) | Durable per-shard resume cursor for the lazy payload-codec re-encryption sweep (issue #948). One row per shard: `active_key_id` the pass targets, `last_event_id`/`rows_reencrypted`/`unresolved_rows`, `completed_at` (set only once a full census confirms zero remaining, not merely "reached the end of the batch"). `updated_at` is plain write liveness. `next_revalidation_at` (issue #1258) is a separate throttle deadline for re-censusing an already-completed cursor: null until a pass converges, armed by `write_cursor` on that transition, then rearmed only by `claim_completed_cursor_revalidation` once due — so an ordinary advancing write on a busy shard no longer resets it the way it used to reset `updated_at`. Scoping: shard-local. |
| `harvest_codec_key_state` | `Text` (`key_id`) | Durable fleet-wide codec key lifecycle (issue #1244): `state` ∈ `active`/`retiring`/`retired`, `activated_at`/`retiring_since`/`retired_at`. Partial unique index enforces at most one `active` row. Written by `codec_rotation::activate_codec_key`/`retire_codec_key`; read by every process's scanner tick (`codec_rotation::refresh_active_codec_key`) and by `retire_codec_key`'s structural write-fence gate. Lives on every shard, like `harvest_workers`. |
| `harvest_worker_task_stats` | `Text` (`worker_id`) | Per-worker task stats for gray-failure detection (issue #1815): `window_tasks`, `window_failures`, `p99_latency_ms`, `snapshot_seq`, `cohort`, `updated_at`. `cohort` is the worker's queues, queue weights, build id, labels, slots per task kind or slot-tuner band and tuner policy, session capacity, priority aging, activity eligibility, shards, registered handlers, circuit-breaker policies, retry-budget policies, adaptive-limit policies, dispatch route per shard, outcome window, peer freshness limit and execution policy (`workers::ExecutionPolicy`: workflow cache, task budgets, panic limit, poison-pill threshold) and payload policy (`workers::PayloadPolicy`: payload caps, history policy, offloader, interceptor chain, per-activity execution policy, local-activity defaults, module-host policy, per-workflow input cap, DAG classification and quota, declarative query and update handlers, workflow log policy), plus the registered payload codec ids, the default codec id and the registered and active codec key ids on every tick (`OutlierProbe::cohort_key`) (`workers::CohortPolicy`, `workers::worker_cohort`); a heartbeat reads only its own cohort (`cohort` hash index, since the key has no length bound). `updated_at` uses the shard clock and drives freshness and the prune. `snapshot_seq` comes from the worker and picks a worker's newest row across shards whose clocks differ. Written by each worker's liveness heartbeat (`workers::run_outlier_tick`), read by peers and by `GET /admin/status`. FK to `harvest_workers` with `ON DELETE CASCADE`; the outlier tick prunes rows older than one hour, or older than the row's own cohort freshness window when that is longer (`updated_at` index). Lives on every shard, like `harvest_workers`. |
| `harvest_llm_ledger` | (`workflow_exec_id`, `event_id`, `call_index`) | Agent cost ledger (issue #1996). One row per LLM call that an activity records: `model`, `input_tokens`, `output_tokens`, `cost_usd_micros`, `latency_ms`, `recorded_at`. The completion transaction writes it, after the completion event that `event_id` names. In clear, outside `harvest_events`, so replay does not change. `ON DELETE CASCADE` from the execution. Moves with the run on a shard move. Scoping: shard-local. |
| `harvest_agent_overlays` | (`kind`, `version`) | Immutable agent profile overlay versions (issue #2371). `body` is the overlay JSON as `BYTEA`, so a read returns the written bytes. `author_kind` and `author` name the operator or the refine run that wrote it. The trigger `harvest_agent_overlays_immutable_trg` refuses each `UPDATE`. Scoping: fleet-wide, on the default shard. |
| `harvest_agent_overlay_heads` | `Text` | The last version and the active pointer of each agent kind (issue #2371). A put upserts the row, so puts of one kind serialize on it. An activation locks it and compares the pointer. A foreign key keeps the pointer on a stored version. The trigger `harvest_agent_overlay_heads_keep_trg` refuses a delete, so no version number comes back. Scoping: fleet-wide, on the default shard. |
| `harvest_agent_policies` | (`kind`, `policy`) | The operator policy of each agent kind (issue #2439). `policy` is `sampling` for the `SamplingPolicy`. `body` is the policy JSON, and `NULL` after a reset. `revision` counts each set and reset from 1. Scoping: fleet-wide, on the default shard. |
| `harvest_agent_policy_audit` | `BigSerial` | Each set and reset of an agent policy, with the old and new body (issue #2439). The store writes it in the transaction of the change. Scoping: fleet-wide, on the default shard. |
| `harvest_agent_overlay_activations` | (`kind`, `seq`) | Each move of the active overlay pointer of an agent kind (issue #2374): the version before, the version after, and the actor. An activation writes it under the head lock. A rollback reads the last row. The trigger `harvest_agent_overlay_activations_immutable_trg` refuses each `UPDATE`. Scoping: fleet-wide, on the default shard. |
| `harvest_agent_refine_policies` | (`kind`, `seq`) | Each change of the refine policy of an agent kind (issue #2394): the old body, the new body (`NULL` is every default) and the operator. The last row is the current policy. A set compares the last `seq`. The trigger `harvest_agent_refine_policies_immutable_trg` refuses each `UPDATE`. Scoping: fleet-wide, on the default shard. |
| `harvest_swarm_items` | (`swarm`, `item`) | The work items of each agent swarm (issue #2814): the lane, the status, the holder, the epoch, the lease end and the base snapshot of the claim. Each write compares the `rev` that it read. Scoping: fleet-wide, on the default shard. |
| `harvest_swarm_posts` | (`swarm`, `seq`) | The posts of each swarm board. A unique `post_key` makes a retried post land once. The trigger `harvest_swarm_posts_immutable_trg` refuses each `UPDATE`. Scoping: fleet-wide, on the default shard. |
| `harvest_swarm_mains` | `swarm` | The head of the shared files of each swarm: the version, the workspace reference and its score. A merge compares the version under the row lock. Scoping: fleet-wide, on the default shard. |
| `harvest_swarm_merges` | (`swarm`, `seq`) | Every verdict of the merge gate of each swarm, with a unique `submit_key`. The trigger `harvest_swarm_merges_immutable_trg` refuses each `UPDATE`. Scoping: fleet-wide, on the default shard. |
| `harvest_swarm_counters` | `swarm` | The `seq` counters of the posts and verdicts of each swarm. A writer holds the row lock until it commits, so the rows commit in `seq` order. Scoping: fleet-wide, on the default shard. |
| `harvest_agent_store_docs` | (`store`, `scope`) | The durable episode and memory stores of the agent crate. One document per store (`episodes` or `memory`) and scope: the whole episode log or the memory blocks, with the applied edit keys, as `BYTEA` JSON. `version` counts each write from 1, and a write names the version that it read. A clear keeps the row as a tombstone, so the version never resets. An episode tombstone holds the generation, the clear key, the episode count and the fact hashes, and no episode text. A memory tombstone is empty. Text in clear, outside the payload codecs. Scoping: fleet-wide, on the pool that the app gives the store. |
| `harvest_agent_transcripts` | (`digest`, `session`) | The model-turn windows of the durable transcript store. `session` is the session of the turn, the agent id for a durable agent, and empty for a run with no session. A put of a held window moves it to its new run and time. A put keeps the newest windows of its run and deletes a batch of expired windows. A read misses an expired window. An erase deletes the rows of one session. Text in clear, outside the payload codecs. Scoping: fleet-wide, on the pool that the app gives the store. |
| `harvest_scanner_leases` | (`shard_id`, `scanner`) | One row per shard and scanner kind (issue #1795). `holder` names the replica that runs the scanner, and `lease_until` is its expiry on the database clock. `epoch` counts changes of holder. Not a fence: scanners stay correct with two holders. |
| `harvest_gauge_samples` | (`shard_id`, `sampler`) | The elected gauge sampler read of each shard (issue #2679). `sampler` is the lease key. `sample` is the read as JSON, and `sampled_at` the database clock at the write. A cache: a lost row only makes a worker read the shard. Each write deletes the rows of its shard that no leader wrote for one day. |
| `harvest_decision_owner_mode` | `singleton` | One row: the owner-mode switch of this database (issue #2252). `enabled` turns owner mode on. `partitions` is the partition count, 512. Each owned claim reads it. The enable step writes it, with the claim guard trigger. |
| `harvest_decision_owner` | `partition` | One row per decision partition, 0 to 511, seeded by the migration (issue #2251). `holder` is the per-process token of the owner, `epoch` counts acquisitions, and `lease_until` is the lease end on the database clock. A fence: each owner-mode decision commit takes the row `FOR KEY SHARE` and matches holder and epoch. A trigger refuses an epoch that falls or grows by more than 1. Scoping: per physical database. |
| `harvest_entity_state` | `Uuid` | Keyed-entity state projection (issue #2259, ADR 0006). One row per `(workflow_name, workflow_id)`: the run that wrote it, the event position, `deleted`, and `snapshot`, the event value byte for byte. The trigger `harvest_entity_state_projection_trg` writes it on each insert of an entity snapshot event, in the same transaction. `ON DELETE CASCADE` from the execution. A codec column. Scoping: shard-local. |
| `harvest_external_outbox_pending` | `event_row_id` | One row for each unresolved external signal, cancel or await request (issue #2724). `event_row_id` is the `harvest_events.id` of the request. `request_type`, `correlation_id` and `requested_at` copy its type, key and timestamp. The trigger `harvest_external_outbox_projection_trg` inserts the row with the request and deletes it with the resolution, in the same transaction. The three outbox claims read it in `(requested_at, event_row_id)` order. `ON DELETE CASCADE` from the execution. Scoping: shard-local. |

`harvest_workflow_executions` is the hub. Most per-run tables join back to it through `workflow_exec_id`. `harvest_build_policies` and `harvest_build_compat` are keyed by `queue_name` and `(build_id, compatible_with)` respectively. `execution_timeout` and `deadline_at` (issue #243) are nullable columns on `harvest_workflow_executions`: `deadline_at = started_at + execution_timeout` is set at start time so the timeout scanner uses an indexed O(log n) scan rather than per-row arithmetic.

---

## Phase 2 Modules

| Module | Purpose |
|--------|---------|
| `store.rs` | Event store (append/load history) |
| `replay/` | Deterministic replay engine (`HistoryMatcher`) |
| `executor.rs` | Workflow executor (`run_workflow` with replay + suspension) |
| `queue/` | Postgres task queue (SKIP LOCKED) |
| `notify.rs` | LISTEN/NOTIFY wrapper |
| `worker/` | Worker runtime (leader poll loop and follower claim loops, semaphore-bounded dispatch) |
| `heartbeat.rs` | Batched heartbeat flusher |
| `timeout/` | Timeout enforcement scanner |
| `cache.rs` | LRU workflow state cache |
| `owner_disk_cache.rs` | Owner-local disk cache (feature `owner-disk-cache`) |
| `entity_sql.rs` | Read-only SQL over entity state (feature `owner-disk-cache`) |
| `dlq.rs` | Dead letter queue |
| `pool.rs` | Separate pool configuration with shared ceiling |

---

## Testing

```bash
# Unit tests (no DB required for most)
cargo test -p autumn-harvest

# Integration tests (requires Docker for testcontainers)
cargo test -p autumn-harvest --test integration integration_e2e::

# The same tests on a Postgres server that you supply, with no Docker.
# Each test makes its own database on that server and drops it at the end.
HARVEST_TEST_DATABASE_URL=postgres://postgres@localhost/postgres \
  cargo test -p autumn-harvest --test integration integration_e2e::

# Replay tests
cargo test -p autumn-harvest --test integration replay_tests::

# Replayer harness tests (WorkflowReplayer — no DB required)
cargo test -p autumn-harvest --no-default-features --features testing --test integration replayer_tests::

# Replay throughput benchmark (issue #135 budget: 10k events < 200ms)
cargo bench -p autumn-harvest --features testing --no-default-features --bench replay_bench

# Macro tests
cargo test -p autumn-harvest-macros

# Docs corpus audits (link check, orphan scan; wired into CI's lint job)
cargo xtask audit corpus-link-check
```

See [`docs/audits/README.md`](audits/README.md) for what each docs audit script checks.

### Testing workflow code changes with WorkflowReplayer

`autumn_harvest::testing::WorkflowReplayer` (gated by the `testing` feature) lets
you assert that a `#[workflow]` function is replay-safe against recorded histories
before deploying a code change.  This catches non-determinism regressions in CI
rather than via the DLQ in production.

```rust
// In your test binary (Cargo.toml: autumn-harvest = { features = ["testing"] })
let report = WorkflowReplayer::new()
    .register_fn("onboarding", onboarding_handler)
    .replay_from_json(&std::fs::read_to_string("fixtures/onboarding_history.json").unwrap())
    .await
    .expect("fixture must parse");

assert!(
    matches!(report.status, ReplayStatus::ReplaySucceeded),
    "replay regression:\n{report}"
);
```

The replayer never executes activities or writes to the database — it runs the
workflow function in pure replay mode and compares commands against the recorded
history.  A `ReplayReport` with `ReplaySucceeded` means the workflow code can
safely resume all in-flight executions that produced that history.

Key types: `WorkflowReplayer`, `ReplayReport`, `ReplayStatus`, `NonDeterminismKind`,
`HistorySnapshot` (the JSON round-trip format).  See `src/testing.rs` and
`tests/integration/replayer_tests.rs` for examples.

### Deeper test methodology

Beyond `cargo test`/`cargo bench` and `WorkflowReplayer`, these notes cover the
randomized- and model-checking-based testing layers, and CI run coverage:

* [`docs/testing/property-and-fuzz.md`](testing/property-and-fuzz.md) —
  `proptest` property tests and fuzzing, the two complementary randomized-testing
  layers.
* [`docs/testing/coverage.md`](testing/coverage.md) — the nightly
  line and branch coverage report, and the ratchet on the critical modules
  (issue #1818).
* [`docs/testing/chaos.md`](testing/chaos.md) — the deterministic,
  seedable fault-injection harness (issue #940) that kills workers, injects
  Diesel/connection errors, and drops `LISTEN`/`NOTIFY` wakes at named points
  in the production code path.
* [`docs/testing/loom.md`](testing/loom.md) — permutation-testing
  concurrent Rust with [Loom](https://github.com/tokio-rs/loom).
* [`docs/testing/shuttle.md`](testing/shuttle.md) — async model checking
  with [Shuttle](https://github.com/awslabs/shuttle) for `slot_tuner.rs`,
  `heartbeat.rs` and `adaptive_limit.rs` (issue #1800).
* [`docs/testing/concurrency-model-checking.md`](testing/concurrency-model-checking.md)
  — the evaluation of loom / Shuttle / Turmoil behind the adoptions above.
* [`docs/testing/formal-methods.md`](testing/formal-methods.md) — TLA+
  models of the core protocols, Kani proofs of the pure kernels
  (issue #1819), and Verus proofs of the integer kernels in
  `formal/verus/`.
* [`docs/testing/simulation.md`](testing/simulation.md) — seeded,
  deterministic simulation of the activity claim protocol, with a Postgres
  differential test (issue #1830). The world simulation runs the real
  worker loop under a seed (issue #2002).
* [`docs/testing/stateright.md`](testing/stateright.md) — Stateright model
  checks that visit every schedule of the DST oracles within a bound.
* [`docs/testing/ci-db-suite-allowlist.md`](testing/ci-db-suite-allowlist.md)
  — the DB suites that CI does not run from the manifest, each with a
  reason, and an owner for debt (issue #1799).
* [`docs/safety-report.md`](safety-report.md) — the four safety guarantees,
  with the tests, the results, a command for each result and the known
  limits (issue #2004).

---

## Design Decisions (Phase 2)

**DD-1: Oneshot suspension model**
Coroutine stays in memory; durability comes from the event history. When an activity is scheduled during live execution, the workflow function suspends via a oneshot channel. The executor re-invokes the workflow from the top on each replay cycle, replaying recorded events until it reaches the suspension point.

**DD-2: Separate DB pools with shared ceiling**
Worker pool and web pool are independently sized but share a total connection ceiling (`PoolConfig`). This prevents a burst of worker activity from starving HTTP request handling. `pool.rs` enforces minimum guarantees (at least 1 connection per pool) and distributes remainder to the web pool.

**DD-3: Workflow versioning via ctx.version()**
`WorkflowContext::version()` emits a `VersionMarker` event on first live call and replays the recorded version on subsequent runs. This allows workflow code to branch on version (`if ctx.version() >= 2 { ... }`) to handle non-determinism across deploys without breaking replay of in-flight executions.

**DD-4: Basic in-process LRU cache**
`WorkflowCache` is a bounded LRU cache for workflow state, keyed by `ExecutionId`. It is wired into the worker hot path (Phase 3.11 / issue #235): on a cache hit the worker loads only delta events since the last suspension (`store::load_history_since`) rather than the full history. Sticky cross-worker routing (ensuring follow-up tasks prefer the owning worker) is enabled via `WorkerConfig::with_sticky_routing`. See [`docs/sticky-routing.md`](sticky-routing.md).

---

## Phase 4 Scope (shipped)

- **Worker fleet observability** (implemented, issue #100): `harvest_workers` table, per-worker heartbeat upsert, `Active → Draining → Stopped` lifecycle, `GET /workers`, `GET /workers/{id}`, `GET /workers/health` management routes, cross-shard aggregation via `iter_shards()`.
- **Cancellation semantics** (implemented): explicit workflow/activity cancellation and propagation via `cancel_workflow_execution`, `WorkflowContext::is_cancelled`, `check_cancellation`, cooperative heartbeat cancellation, and grace-period hard-abort. Interaction with `Saga` documented in `docs/saga.md` (issue #238). Parent-close cascade boundary owned by issue #347: when a parent reaches a terminal state, `apply_parent_close_cascade` propagates the configured `ParentClosePolicy` to all running detached children — `RequestCancel` delivers a cancellation (CANCELLED state) and `Terminate` force-fails with a `"ParentClosed"` error (FAILED state); `Abandon` is a no-op. Cascade runs after the parent's terminal transaction commits and is wired into `cancel_workflow_execution`, `persist_workflow_completion`, and `persist_workflow_failure`.
- **Saga primitives** (implemented): `Saga::new`, `Saga::step`, `Saga::compensate_all`, LIFO unwind, `HarvestError::SagaCompensationFailed`. Cancellation + idempotency semantics documented and test-locked in `tests/integration/saga_tests.rs` (issue #238).
- **Cross-worker routing** (implemented, issue #235): sticky execution affinity via `StickyRoutingConfig` + warm-cache delta loading. Shard-aware placement follow-up TBD.
- **Schedule jitter** (implemented, issue #240): `WorkflowSchedule::with_jitter(Duration)` spreads co-scheduled cron/interval fires over a configurable window using a deterministic seahash offset (`compute_jitter_offset`). `DagInfo.jitter` threads through `as_workflow_schedule`. `GET /admin/schedules` surfaces `jitter_secs` and `effective_fire_time`. A cron schedule with no seconds field defaults to `DEFAULT_CRON_JITTER` (10 s, issue #1792). Other schedules default to zero. `with_jitter(Duration::ZERO)` opts out. Migration: `jitter_secs BIGINT NOT NULL DEFAULT 0` on `harvest_schedules`.
- **Schedule overlap policy** (implemented, issue #241): `OverlapPolicy` enum (`Skip`, `BufferOne`, `BufferAll`, `CancelOther`, `TerminateOther`, `AllowAll`) controls what happens when a new firing collides with a still-running execution. `AllowAll` (issue #1985) starts the new run and ignores `max_active_runs`, as Temporal does. `WorkflowSchedule::with_overlap_policy(OverlapPolicy)` and `with_buffer_all_max(u32)` builder methods configured to match schedulers capability. Effective start-times and execution details surfaced in `GET /admin/schedules`. Migration: `overlap_policy TEXT NOT NULL DEFAULT 'skip'`, `buffer_all_max INT NOT NULL DEFAULT 100` on `harvest_schedules`.
- **Calendar-aware schedules and backfills** (implemented, issue #337): `Calendar` definition (durable exclusions, dynamic weekends, default configs); calendar association with schedules; skip/overlap policy interactions; preview generator (`GET /admin/schedules/preview` returning list of effective, original, and skipped fire times); sharded backfill runner (`POST /admin/schedules/{id}/backfill` creating independent executions pinned to shard-local boundaries). Migration: `calendar_name VARCHAR(255) NULL` on `harvest_schedules`.
- **Pre-retention history archival hook** (implemented, issue #345): `HistoryArchiver` trait with custom async `archive` handler, `RetentionConfig.archiver` registered on `HarvestBuilder`, diesel `RetentionMonitor` with `METRIC_RETENTION_DELETED`, row skip on failure with `SkipFreeze` cursor safety, and connection leases in multi-worker environments using background drop lease-releasing guards.
