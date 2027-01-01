# The SQLite backend (edge / local-first)

`autumn-harvest-sqlite` is an **embedded, single-writer** persistence backend
for the `autumn-harvest` durable-workflow engine. It gives you the full
deterministic replay engine — activities, durable timers, signals, crash
recovery — inside your own binary, backed by one SQLite file, with **no server
to run and no Docker**.

This guide is task-oriented: it walks through building a small order-processing
runtime from an empty project to a crash-recoverable, signal-driven workflow. The
canonical API/contract reference is the crate-level rustdoc
(`cargo doc --open -p autumn-harvest-sqlite`); this guide shows how to use it.

For *why* this is a separate crate rather than a `StorageBackend` trait in core
— and which capabilities the single-writer model deliberately gives up — see the
R&D decision record [`docs/rnd/sqlite-feasibility.md`](rnd/sqlite-feasibility.md).

## Contents

1. [What it is, and when to reach for it](#1-what-it-is-and-when-to-reach-for-it)
2. [Adding the dependency](#2-adding-the-dependency)
3. [Defining a workflow and an activity](#3-defining-a-workflow-and-an-activity)
4. [Opening a runtime — file vs in-memory](#4-opening-a-runtime--file-vs-in-memory)
5. [Registering workflows and activities](#5-registering-workflows-and-activities)
6. [Starting a workflow](#6-starting-a-workflow)
7. [The drive model](#7-the-drive-model)
8. [Signals, queries and updates](#8-signals-queries-and-updates)
9. [Child workflows and commands between runs](#9-child-workflows-and-commands-between-runs)
   - [9a. External activities](#9a-external-activities)
   - [9b. DAGs](#9b-dags)
   - [9c. Worker sessions](#9c-worker-sessions)
10. [Durability and crash recovery](#10-durability-and-crash-recovery)
11. [The single-writer / single-server contract](#11-the-single-writer--single-server-contract)
12. [Gaps and follow-ups](#12-gaps-and-follow-ups)
13. [Runnable examples](#13-runnable-examples)

---

## 1. What it is, and when to reach for it

The hard, valuable part of `autumn-harvest` — the deterministic replay engine
(`run_workflow`, `WorkflowEvent`, the history matcher, `WorkflowContext`) — is
backend-neutral. The SQLite backend reuses that core **wholesale** and
reimplements only *persistence*: the event store, the task queue + durable
timers, and the worker pass, on embedded SQLite via `rusqlite` (`bundled`). It
depends on `autumn-harvest` with `default-features = false`, so no
Diesel/Postgres is pulled in.

A history written here is byte-identical, per event, to one the Postgres backend
would write, so it replays unchanged on the core `WorkflowReplayer`.

**Reach for the SQLite backend when:**

- You want a durable workflow engine **embedded in your binary** — edge devices,
  desktop/CLI apps, local-first tools — with nothing external to deploy.
- You run a **single server**, or a plugin fleet with **one writer process
  for each database file**. Plugin processes on one volume elect that writer
  for each file. See
  [Two processes on one volume](#two-processes-on-one-volume-issue-2948).
  Fleet hosts split the tenant and slot files by ownership. See
  [The write fence of a fleet file](#the-write-fence-of-a-fleet-file).
- You want a full runtime in **tests and demos** with zero setup (in-memory).

**Reach for the Postgres core ([`autumn-harvest`](../crates/autumn-harvest)) today
when** you need many writers on one database, a crash takeover across servers
that loses no acknowledged write by default, or high throughput on one data
set. The SQLite plugin shards runs over slot files, and its task market
shares queues across processes. By default its takeover across hosts can
lose up to `rpo_secs` of acknowledged writes. `ship_before_ack` loses none,
at the cost of one ship for each write. By default the control Harvest file
stays on its host. The opt-in shared control file moves it with the control
slot. See
[Shared control file](sqlite-plugin.md#shared-control-file).
`HarvestPlugin` serves every management route of Postgres on this backend:
see [`sqlite-plugin.md`](sqlite-plugin.md).

None of these is a non-goal. Every feature is meant to run on both backends.
[§12](#12-gaps-and-follow-ups) lists the differences that remain.

| | SQLite backend | Postgres core |
| --- | --- | --- |
| Deployment | Embedded, no server | Postgres server(s) |
| Writers | **One** process for each database file | Many (a fleet) |
| Wake-ups | Deadlines, and a watcher of the control database across processes | `LISTEN`/`NOTIFY` push |
| Crash recovery | Reopen; a sibling on one volume takes over; a fleet host restores a tenant or slot file from its replica | Multi-server heartbeat/reclaim |
| Throughput | One writer for each file. Activity bodies overlap while they await | High, horizontally scaled |
| Schedules, retention | Yes (issue #2031) | Yes |
| DAGs | Yes (issue #2934) | Yes |
| Worker sessions | Yes (issue #2935) | Yes |
| Full mgmt API, sharding | Yes (slot files) | Yes |

---

## 2. Adding the dependency

```toml
[dependencies]
autumn-harvest = { version = "0.12", default-features = false }
autumn-harvest-sqlite = "0.12"
serde = { version = "1", features = ["derive"] }
serde_json = "1"

# The drivers are async; use any runtime. tokio is the simplest.
tokio = { version = "1", features = ["macros", "rt", "rt-multi-thread"] }
```

You do **not** need the `autumn-harvest` `db` feature — the SQLite backend uses
the backend-neutral core only. `rusqlite` is pulled in with the `bundled`
feature, so there is no system SQLite dependency.

---

## 3. Defining a workflow and an activity

Workflows and activities are written with the ordinary `#[workflow]` /
`#[activity]` macros from the core prelude — the SQLite backend does not change
the authoring surface.

```rust
use autumn_harvest::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
struct Order { id: String, item: String, qty: u32 }

#[workflow]
async fn process_order(ctx: &WorkflowContext, order: Order) -> Result<String, String> {
    let reservation: String = ctx
        .execute_activity(&reserve_inventory_info(), order.clone())
        .await
        .map_err(|e| e.to_string())?;
    Ok(format!("order {} confirmed — {reservation}", order.id))
}

#[activity]
async fn reserve_inventory(ctx: &ActivityContext, order: Order) -> Result<String, String> {
    // Stable across retries and re-runs: safe to send to a downstream API.
    let key = ctx.idempotency_key().map_err(|e| e.to_string())?;
    Ok(format!("reserved {}x {} ({key})", order.qty, order.item))
}
```

> **The `#[activity]` body runs (issue #2024).** `register_activity(&info)` runs
> the async body itself, on the drive's async runtime, with a real
> `ActivityContext`. The same fn runs unchanged on this backend and on Postgres.
> `ctx.info()` reports the same values as the Postgres worker for one process.
> They are the run, the activity, the 1-based `attempt`, `max_attempts`, the
> task queue and the task row id. `ctx.heartbeat(..)` stores the latest payload on the task
> row, so a retry or a reopen resumes from it with `ctx.heartbeat_details()`.
> `ctx.previous_failure()` is the previous attempt's error. The cancellation
> token never fires here.
>
> Some values differ from Postgres by design:
>
> - With no declared `retry`, this backend runs one attempt, so
>   `max_attempts()` is `1`. Postgres applies its engine default.
> - A re-run after a crash, or after a dropped drive, keeps its `attempt`
>   number. Postgres counts the lost attempt.
> - `ctx.earlier_starts()` is `attempt() - 1` plus the reclaims of the task
>   (issue #3016). A crash re-run, or a re-run after a dropped drive, reads
>   at least `1`, though its `attempt` stays the same. The
>   `harvest_tasks.reclaims` column holds the count, and the open adds it
>   to an older file. Postgres also counts the starts before a redrive
>   (issue #3015).
> - `ctx.headers()` is empty.
> - `heartbeat_timeout` is honored. See
>   [Activity dispatch options](#activity-dispatch-options).

---

## 4. Opening a runtime — file vs in-memory

```rust
use autumn_harvest_sqlite::SqliteRuntime;

// Durable, restart-safe: reopening the same path resumes in-flight runs.
let mut rt = SqliteRuntime::open("workflows.db")?;

// Ephemeral: a fresh, empty, private database each call. Great for tests/demos.
let mut rt = SqliteRuntime::open_in_memory()?;
```

- Use **`open(path)`** for anything that must survive a process restart. Opening
  applies the schema idempotently and reclaims any task stranded `RUNNING` by a
  previous crash (see [§10](#10-durability-and-crash-recovery)). It first takes the
  single-writer lock, so a second open of a held file fails with
  `SqliteError::DatabaseLocked` (see [§11](#11-the-single-writer--single-server-contract)).
  `held_by_another_process(path)` asks, with no wait, whether another
  process holds that lock.
- Use **`open_in_memory()`** for tests, demos, and throwaway runs. Each call is a
  brand-new database and is **not** reopen-safe — dropping the runtime discards
  all state.

Both return `SqliteResult<SqliteRuntime>` and are synchronous (only the *drivers*
are async).

---

## 5. Registering workflows and activities

Registrations live in process memory, not the database, so **every runtime
(including a reopened one) must re-register** its handlers.

```rust
rt.register_workflow(&process_order_info());
rt.register_activity(&reserve_inventory_info());
```

- **`register_workflow(&WorkflowInfo)`** honors each field that changes
  execution or admission: `execution_timeout`, `chain_execution_timeout`
  and the workflow-level `retry_policy` (issue #2029), `sla`, and the
  admission options. See
  [Workflow admission options](#workflow-admission-options).
- **`register_activity(&ActivityInfo)`** is the default. It runs the
  `#[activity]` body with an `ActivityContext`. It honors the
  declared `#[activity(...)]` defaults it can (`schedule_to_close`, the full
  `retry` policy — `max_attempts` + backoff + non-retryable classification —
  `start_to_close`, and each
  [dispatch option](#activity-dispatch-options)). A call with no queue
  takes the declared `queue`, else `default`, as on Postgres. It **panics** only for what Postgres refuses too. This keeps a
  declared setting from taking silently-wrong effect. A `local = true`
  activity runs inline as a local activity (issue #2029). Like Postgres, it
  cannot declare `schedule_to_close`.
  A call to `ctx.record_llm_call` writes a cost ledger row when the attempt
  completes (issue #2275).
- **`register_activity_with_body(&ActivityInfo, body)`** runs the same audit,
  but runs a synchronous `Fn(Value) -> Result<Value, String>` closure in place of
  the `#[activity]` body. The closure gets no `ActivityContext`. Use it to stub an
  activity in a test, or to capture process state that the context cannot carry:

```rust
rt.register_activity_with_body(&reserve_inventory_info(), |input| {
    let order: Order = serde_json::from_value(input).map_err(|e| e.to_string())?;
    Ok(serde_json::json!(format!("stub: {}", order.id)))
});
```

- **`register_activity_with_ledger(&ActivityInfo, body)`** is the same, but the
  closure returns `Ok((output, calls))` (issue #2275). `calls` is a
  `Vec<LlmCall>`. The runtime writes one
  [cost ledger](llm-cost-ledger.md#on-the-sqlite-backend-issue-2275) row per
  call, in the transaction that appends the completion. A failed or timed-out
  attempt writes no row. `SqliteRuntime::llm_ledger(exec)` reads the rows:

```rust,ignore
use autumn_harvest_sqlite::LlmCall;

rt.register_activity_with_ledger(&summarise_info(), |input| {
    let reply = call_my_model(&input)?;
    let call = LlmCall::new("claude-sonnet-5-5", reply.input_tokens, reply.output_tokens)
        .with_latency(reply.latency);
    Ok((serde_json::json!(reply.text), vec![call]))
});
```

- **`register_activity_with_context(&ActivityInfo, body)`** runs the same
  audit, but `body` is an async closure that gets the `ActivityContext` of
  its attempt, as the `#[activity]` body does. The closure can hold its own
  values, so a later `set_shared_state` cannot drop them. The agent crate
  registers its tool call this way:

```rust,ignore
let tool = Arc::clone(&my_tool);
rt.register_activity_with_context(&reserve_inventory_info(), move |ctx, input| {
    let tool = Arc::clone(&tool);
    Box::pin(async move { tool.run(ctx.earlier_starts(), input).await })
});
```

- **`register_activity_raw(name, ActivitySpec::new(max_attempts, body))`** is the
  escape hatch — a hand-made body that carries no `ActivityInfo` and runs no
  audit. Use it when you don't have (or don't want) the macro companion:

```rust
use autumn_harvest_sqlite::ActivitySpec;

rt.register_activity_raw(
    "reserve_inventory",
    ActivitySpec::new(3 /* max_attempts */, |input| {
        Ok(serde_json::json!(format!("reserved {input}")))
    }),
);
```

### Activity dispatch options

`register_activity` honors each dispatch option of `#[activity(...)]`, as
the Postgres worker does. The drain checks each ready task before it runs
it. A task that a gate holds back stays `PENDING` and spends no attempt.

| Option | Effect on SQLite |
|---|---|
| `heartbeat_timeout` | An attempt that sends no heartbeat in the window fails with `timeout: Heartbeat for <name>`. It retries per the policy and keeps its last checkpoint. When no attempt is left, the activity ends with `ActivityTimedOut { Heartbeat }`. |
| `schedule_to_start` | A task that does not start in time ends with `ActivityTimedOut { ScheduleToStart }`. Each retry and each circuit defer moves the start. A rate-limit wait does not. `schedule_to_start_override` wins over the default. |
| `circuit_breaker` | The core `CircuitBreakerRegistry` admits each attempt. An open circuit defers the task, or fails it fast with `ActivityFailure::circuit_open`. A rate-limited task takes its token only after the breaker allows the call. A local activity is not tracked. |
| `rate_limit_*` | A token bucket per key, in `harvest_rate_limit_buckets`. A task with no token waits for the next token. A dynamic key reads the workflow input, as on Postgres. The burst must be at least one token. |
| `max_concurrent` | A task waits while its `concurrency_key` has a full count of started tasks, across runs and activity names. A published remote task counts from the admission of its start. With no key, the key is the activity name. A key with no `max_concurrent` is refused. |
| `requires` | A task waits until the worker labels meet it. Set them with `rt.set_worker_labels(..)`. `HarvestPlugin` passes `WorkerConfig::labels`. |
| A cost hold (autumn#1720) | While the signal of `rt.set_cost_hold(..)` is high, a task of a held type stays `PENDING` and spends no attempt. Its start and close deadlines still apply. The wake is the recheck time of the hold. `HarvestPlugin` passes `cost_deferrable_activities` and `WorkerConfig::with_cost_hold`. |
| `max_input_bytes`, `max_result_bytes` | The larger of the declared and the global cap applies. A declared cap never lowers the global cap. |

The registration panics on an invalid option, as the Postgres builder
refuses it. Examples are a zero `max_concurrent`, a `requires` that does not
parse, a burst below one token, a `concurrency_key` with no `max_concurrent`,
and two activities that share a key with different limits.

The cap and the bucket hold across runs of the file, and across the bodies
that one drive overlaps (see
[Concurrent activity bodies](#concurrent-activity-bodies)).
`register_activity_raw` sets no dispatch option.

#### Operator controls of breakers and buckets

An operator can force a breaker and change the pacing of a bucket while the
runtime runs. The admin routes of `HarvestPlugin` call these methods, as the
Postgres routes change the breaker registry and the bucket table.

- `rt.circuit_breakers()` returns the registry. A registration can build a
  new one, so read it for each request.
- `rt.force_circuit(activity, open)` forces a breaker open, or clears the
  force and closes it. The next claim of the activity obeys it. An activity
  with no breaker returns `None`.
- `rt.share_circuit_breakers(&shared)` gives several runtimes of one
  process one registry, as the shards of a Postgres worker share one. The
  first runtime puts its registry in the `OnceLock`, and each later runtime
  takes it. A runtime with other breaker policies keeps its own registry,
  and the call returns `false`. The plugin shares one registry over the
  files of slot mode.
- `rt.set_rate_limit(key, rate, burst)` sets the permanent baseline of a
  bucket. A new key starts full. A start throttle key writes the throttle
  bucket. A later registration keeps the baseline.
- `rt.set_rate_limit_override(key, declared, pacing)` sets a TTL'd override
  of the rate, the burst or both. `rt.clear_rate_limit_override(key)` ends
  it early. Each returns the stored baseline.

A pacing write settles the balance at the old rate first, as on Postgres.
It also moves each task that waits for a token of the bucket to now, so the
next claim gates it at the new pacing. A retry that the rate limit holds
wakes too. A task in a retry backoff, a start delay or a breaker cooldown
keeps its time, as on Postgres. When an override ends inside a refill
interval, each part accrues at its own rate. The shared
`autumn_harvest::rate_pacing` module holds these rules for both backends.
`SqliteReader::rate_limit_buckets` lists each activity and start throttle
bucket. SQLite has no idle bucket sweep yet, so no read uses
`baseline_set_at` or `last_registered_at`.

---

## 6. Starting a workflow

```rust
let exec = rt.start_workflow("process_order", serde_json::json!({
    "id": "ORD-1001", "item": "widget", "qty": 3
}))?;
```

`start_workflow(name, input)` appends the `WorkflowStarted` event and returns the
run's `ExecutionId` immediately — **nothing has executed yet**; you drive it in
step 7.

`start_workflow_with_id(name, workflow_id, input)` lets you supply a business
`workflow_id` (what `ctx.info().workflow_id` reports — idempotency-key material,
cross-backend-identical).

> **Idempotent starts by default (issue #1068).** `start_workflow_with_id`
> applies the `AllowDuplicate` reuse policy. A non-blank `workflow_id` that
> matches an existing, non-sealed execution for the same `workflow_name`
> **attaches** to it. The call returns the SAME `ExecutionId`. No second run
> starts. **The new `input` is discarded** — a duplicate delivery, e.g. a
> retried webhook, does not repeat side effects.
>
> A blank or whitespace-only `workflow_id` has no reuse key. It always
> creates a fresh, distinct run.
>
> For a different policy — reject the duplicate, replace a failed run, or
> terminate and restart — use `start_workflow_with_reuse_policy`. It applies
> the full `WorkflowIdReusePolicy` matrix and returns a `StartOutcome`, which
> reports whether the call attached to a prior run or started a fresh one.
> See the rustdoc on both methods for the full matrix
> (`cargo doc --open -p autumn-harvest-sqlite`).

An oversized start input (over the 2 MiB default cap) is rejected with
`SqliteError::PayloadTooLarge` before anything is persisted, matching the core.

`ctx.info().start_source` is `Unknown` on this backend, and
`ctx.info().continued_from` is `None` (issue #2082). The worker does not read
the `start_source` column. So `Entity::run` keeps the input of every start,
from any caller.

The store sets the `start_source` column with the Postgres values. A list
and a describe read it. Each start path below records its source and its
reference in `start_source_ref`:

| Start path | `start_source` | `start_source_ref` |
|------------|----------------|--------------------|
| `StartOptions::start_source` and `start_source_ref` | the value it names | the value it names, else none |
| The HTTP start route, the MCP start tool | `api` | none |
| A schedule tick or a manual trigger | `schedule` | the schedule id |
| A DAG trigger, from the route or the MCP tool | `schedule` | the DAG schedule id |
| A schedule backfill | `backfill` | the schedule id |
| A child | `child` | the parent run |
| A continue-as-new successor | `continue_as_new` | the predecessor run |
| A workflow retry | the source of the failed run | its reference |
| Signal-with-start, update-with-start | `signal_with_start`, `update_with_start` | the idempotency key, else the workflow id |
| A batch start item | `batch` | none |
| A reset, a fork, a rerun, a completion trigger | `reset`, `fork`, `rerun`, `completion_trigger` | the source run |
| A webhook start | `webhook` | none |
| A webhook signal-with-start | `webhook` | the delivery key `{path}:{signal}:{delivery}`, else the workflow id |
| A broker connector start or signal-with-start | `broker` | the rendered coordinates of the message, such as `orders:3:91` |
| An outbox relay start | `outbox` | none |

A held start keeps the source of its admission until its fire. A start
through `start_workflow` or a `StartOptions` with no source records none,
as a Postgres client start with no source records `unknown`. A read shows a
run with no source as `unknown`.

A start input, memo, signal payload or update input nested over
`MAX_PAYLOAD_DEPTH` (100) levels is rejected with `SqliteError::PayloadTooDeep` before anything is
persisted. Postgres has no such cap at ingress.

A value from workflow code has the same cap (issue #2224). The core context
refuses it at the call site with `HarvestError::PayloadTooDeep`, on every
backend. That covers activity, local activity, child and continue-as-new input,
external signal payloads and side-effect values. The workflow can handle the
error. A workflow result or an update result has no call site. A deep workflow
result fails the run with a non-retryable `PayloadTooDeep` failure. A deep update
result fails the update.

An activity result nested over the same cap is not stored. It becomes a
non-retryable `ActivityFailed` with `error_type = "PayloadTooDeep"`, as an
oversized result becomes `PayloadTooLarge`. A result that is too deep and too
large fails as `PayloadTooDeep`. A local activity fails with the same message
and ends on its first attempt with `LocalActivityExhausted`. A local failure
keeps no error type, so the workflow sees `Error` and the message. The workflow
sees the failure and can handle it. A heartbeat nested over the cap is dropped with
a warning, and the last good checkpoint stays.

Postgres applies the same cap to activity results, external completions and
heartbeats (issue #2225).

### The run tenant (issue #1977)

A run can carry a verified tenant, as on Postgres. Set it with
`StartOptions::tenant`, or with the `tenant` field of `SignalWithStart` and
`UpdateWithStart`. Set it only from a verified source, such as a
tenant-bound credential. Never set it from caller input.

- `validate_tenant` must accept the key. Otherwise the start returns
  `SqliteError::InvalidTenant` with the Postgres text.
- A start with a tenant refuses a live or terminal run of its key that has
  another tenant. It returns `SqliteError::TenantConflict` and writes
  nothing. A run with no tenant counts as another tenant.
- A keyed `signal_with_start` or `update_with_start` retry with a tenant
  checks the run that it replays. A run of another tenant returns
  `SqliteError::TenantConflict`, so the retry never gets that run or its
  recorded update result.
- A start with no tenant is trusted code. It attaches to a run of any
  tenant.
- A tenant start that a debounce, a batch or a throttle would hold returns
  `SqliteError::InvalidAdmission`. A held start keeps no tenant.
- Children, continue-as-new successors, retries, resets, forks and reruns
  copy the tenant.
- `ActivityContext::run_tenant` reads the tenant of the run.
  `SqliteRuntime::run_tenant` reads it too.

History never holds the tenant, so replay does not depend on it. An old
file gains the column on open, and its rows have no tenant.

### Start idempotency keys

`StartOptions::idempotency_key` dedups a start, as the Postgres start key
does (issue #808). Two starts with one key and one workflow name return
one run for the window. The second one returns that run with
`created: false` and `deduplicated: true`, and writes nothing.

- The scope is `(workflow_name, idempotency_key)`, whatever the workflow
  id. The check comes before the reuse policy of the workflow id.
- The window is 24 hours by default.
  `SqliteRuntime::set_start_idempotency_window` changes it. A claim past
  the window does not dedup, and the next start of its key writes over it.
- The claim commits in the start transaction. A start that fails leaves no
  claim, so a retry starts fresh.
- A claim whose run retention removed is taken over by the next start.
- `SqliteRuntime::sweep_expired_start_idempotency` deletes one batch of
  expired claims. The plugin driver calls it each tick.
- A tenant start that finds a claim of another tenant returns
  `SqliteError::TenantConflict`.
- A key with a debounce, a batch or a throttle start returns
  `SqliteError::InvalidAdmission`, as the Postgres route refuses it.
- A live claim returns its run before each check of a fresh start, as
  the Postgres committed-replay probe does. `start_workflow_with_options`,
  `admit_start` and `start_workflow_undeferred` read it right after the
  type lookup. So a retry still gets its run after a later deployment
  lowers the input cap or adds a debounce, a batch or a throttle.
  `SqliteRuntime::replayed_start` is that read. A claim on a run of
  another tenant is a miss, and the start then refuses the tenant. A
  claim past the window is a miss too, so its retry meets every check.

The key changes no event, so replay does not see it.

### Workflow admission options

The runtime honors each admission option of `#[workflow(...)]`, as Postgres
does.

| Option | Effect on this backend |
| --- | --- |
| `concurrency` | A start stores the key on the run. Under `cancel_running`, a new run asks the oldest open runs of its type and key to cancel, until the limit holds. The quota does not count a run that the start supersedes. An attach, a child and a successor never supersede. A `defer` limit always holds, because one workflow task runs at a time. |
| `quota` | A new run that reaches a cap returns `SqliteError::QuotaExceeded` and writes nothing. A child over its quota makes its parent wait 500 ms to 3 s. A continue-as-new and a retry keep the key and are exempt. The dead letter stock counts the stored dead letters of the key. The LLM caps bound each activity attempt. A held start that a quota refuses at its fire waits 5 s. A schedule slot that a quota refuses stays due. |
| `max_input_bytes` | Raises the input cap of the type. It never lowers the global cap. Each start path, the workflow context and replay use it. |
| `debounce` | `admit_start` holds the start. The last input wins. The fire comes after the quiet window, or at the `max_wait` cap. See [Debounced workflow starts](debounce.md). |
| `batch` | `admit_start` adds the payload to the open batch of its key. The run gets a JSON array of the payloads, and its keys come from the first payload. A full batch starts its run at once. `max_size` must be 1 to 1000, and `max_wait` at most 24 hours. |
| `throttle` | `admit_start` takes a token, or holds the start in order until a token is free. A schedule slot and a manual trigger take a token too. A held slot counts toward the run limit of its schedule. |

```rust
use autumn_harvest_sqlite::{Admission, StartOptions};

match rt.admit_start("sync_user", json!({ "user": 7 }), StartOptions::new())? {
    Admission::Started(outcome) => println!("started {}", outcome.exec_id),
    Admission::Debounced(held) => println!("fires at {}", held.fire_at),
    other => println!("held: {other:?}"),
}
```

A drive pass fires each held start when it is due. `next_wake_at` reports
that time. `pending_starts` lists the held starts. A plain start, such as
`start_workflow`, that an option can hold returns
`SqliteError::DeferrableStart`. The typed Postgres client refuses the same
start. A signal-with-start that creates a run refuses a debounce only, as on
Postgres. The plugin outbox relay starts at once, as the Postgres relay
does. Two options that apply to one input return
`SqliteError::InvalidAdmission`, with the Postgres message.

`register_workflow` panics on a concurrency limit of 0, or on a throttle
with a burst under one token or no refill. The Postgres build refuses the
same policies. In the plugin, `HarvestSqlite::admit` gives the same
admission as the start route.

`set_throttle_override` replaces the rate or the burst of the static
throttle bucket of a type until a TTL ends. The cap is one day, as on
Postgres. A start, the fire pass and `next_wake_at` use the rate in effect.
The end of an override is a wake time for a bucket with a held start.
`clear_throttle_override` ends it at once.

`SqliteReader` gives the operator views: `held_debounces`, `held_batches`,
`throttle_backlog`, `throttle_bucket`, `concurrency_usage` and
`quota_usage`. The plugin serves them on the Postgres admin routes.

### Admission gates

An admission gate stops new runs during an incident, as on Postgres (issue
#377). `create_admission_gate` adds a gate with a scope, a reason, an
optional message and an optional expiry. `lift_admission_gate` ends it.
`admission_gates` lists each gate that is not lifted, expired gates too.
A lift of an unknown or lifted gate returns `false` and changes nothing.

The gates are rows of the Harvest file, so a gate survives a reopen. Each
start producer reads the active gates in its start transaction. The match
is the Postgres `check_admission`. A `queue` gate matches the task queue
of the new run, as Postgres matches the resolved queue of each producer:

- A start, a signal-with-start, an update-with-start and a held start
  take the queue of the call, else `default`. A batch item takes
  `default`. A DAG trigger takes the declared queue of the DAG, else
  `default`.
- A rerun and a fork take the queue of their source.
- A schedule slot, a manual trigger and a backfill slot take the queue of
  the schedule. The schedule row of a DAG takes the declared queue of the
  DAG, else `default`, as the Postgres row does. An operator cadence on an
  on-demand DAG keeps that queue. So a slot, a backfill slot and a trigger
  of one DAG match the gates of one queue.
- A completion trigger and its outbox relay take the queue of the trigger.
  A trigger with no queue takes the queue of the schedule of its target
  type, else `default`. The target run gets the same queue. The trigger
  reads the schedule in its own file first. Slot mode keeps each workflow
  schedule in the file of the default slot. So a miss in another file reads
  that file through the fleet probe, as Postgres reads the default shard.
  With ownership on, the probe reads a default slot of another host through
  `SlotFileOccupancy::set_remote_schedule_queue`. The plugin sends that read
  through the control inbox, with a bound of two seconds, on each Tokio
  runtime flavor. A read with no answer is a lookup error, so the trigger
  takes `default`, as on Postgres. The read blocks the driver inside its
  terminal transaction. So after a read with no answer, the probe asks no
  other host for `REMOTE_BACKOFF`, ten seconds, and each trigger in that
  window takes `default` at once. Postgres reads the default shard at each
  trigger, with no such window. `with_remote_backoff` sets the window.

The shard is the slot of a slot file, else 0. An `owner` gate
matches the `owner` of the workflow type, or of the DAG. The expiry uses
the wall clock. The cap is `MAX_ACTIVE_GATES` active gates, and a blank
reason is refused.

Postgres keeps its gates in one store on the default shard, and a start on
each shard reads that store. `set_gate_store` gives a file the same store:
each producer then reads the gates of the store beside the gates of its own
file. `FileGateStore` reads the gates of another Harvest file, read only.
`FleetGateStore` keeps the gates of a fleet in the table
`harvest_fleet_admission_gates` of the control database. Its create, lift
and list follow the rules of a Harvest file. A fleet app with a control
database file gives that store to each slot file, each tenant file and the
control file. Each host of a fleet shares the control database, so a gate
binds the files of every host, and each host lists one gate set. The
control file moves its own gates there at its open, with their ids, then
keeps each one as lifted. The move keeps each gate, also past
`MAX_ACTIVE_GATES`, because a dropped gate admits the starts it blocked.
The gates of many hosts of an older build can pass the one cap. A create
then answers `GateLimitReached` until an operator lifts gates under the
cap, and the move logs a warning with the count. The plugin opens the
store on the file that the pool of the app opened, as SQLite decoded its
URL. So each spelling of one control database gives each host one table.
A fleet with an in-memory control database gives each file the store of
its control file. No other process can open that database, so its fleet
has one process and one gate store. A fleet of many hosts needs a
file-backed SQLite control database: autumn-web refuses `database.fleet`
with any other kind, and a SQLite build opens no Postgres pool. A store that does not answer fails
closed, as on Postgres:

- A fresh start is refused with the sentinel gate: the nil gate id and the
  reason `UNREAD_GATE_REASON`. The caller retries, as the Postgres
  `GateMode::Check` asks.
- A schedule fire fails, so its slot stays due and no decision skips it.
  The Postgres tick skips itself the same way.
- A throttle fire, a completion trigger start and its outbox relay match
  the gates of the own file and the gates of the last good read of the
  store, and go on. Each continues admitted work that cannot retry. The
  Postgres `GateMode::CheckCached` matches the last cached gates the same
  way. A store that never answered has no last read, so these producers
  then match the gates of the own file only. A Postgres cache that never
  loaded is empty the same way.

A blocked start returns `SqliteError::AdmissionBlocked` and writes no run.
Each producer follows the Postgres contract:

| Producer | Under a matching gate |
| --- | --- |
| `start_workflow`, `admit_start`, rerun, fork | Refused. An attach to a live run creates no run, so it passes. |
| Signal-with-start, update-with-start | Refused, an attach too, as the Postgres routes check first. A replayed update-with-start passes. |
| Debounce and event batch | Refused at admission. The later fire is exempt. |
| Throttle | A fresh admission is refused. The fire holds the row 5 s and drops nothing. |
| Batch start | The item is `Rejected`. An item that attaches passes. |
| Schedule tick | The slot is skipped with an `admission_blocked` decision. The schedule moves to its next slot. A buffered drain waits. |
| Manual trigger, DAG trigger | Refused before the run budget or the run limit. |
| Backfill | Each slot fails with the gate text. |
| `start_workflow_undeferred` (the outbox relay) | Exempt: the start was accepted before the gate. |
| Completion trigger | The start is dropped. The fires row records `admission_blocked`. |
| Completion trigger outbox relay | The row is dropped. The fires row records `admission_blocked`. |

Each refusal, skip, held drain pass and dropped start counts one
`harvest.admission.blocked` on the recorder of `set_metrics`, as on
Postgres. The labels are the scope kind of the gate and its reason, cut
to 64 characters by `admission_gate::reason_label`.

The gauge `harvest.admission.gates_active` has no labels, as on Postgres.
It holds the count of the gates that are not lifted and not expired:

- `create_admission_gate` records it after the write, and a lift that lifts
  a gate records it too. The Postgres gate routes record it at these steps.
  A refused create and a lift that lifts nothing record nothing.
- The count is the gates of the own file and those of the gate store. So a
  file that reads a control file counts the gates of the control file.
- A `FleetGateStore` records the count of the control database after its
  own create and lift, on the recorder of `with_metrics`. The plugin gives
  it the engine recorder.
- Each pass of `poll_once` records the count at most once a second of the
  runtime clock. The Postgres gate refresh records it once a second. A
  runtime that runs no pass records no refresh.
- A read that fails records nothing, as a failed Postgres reload records
  nothing.

A continue-as-new, a retry and a child admit no new start, so no gate
applies. `admission_producer_contract` lists the producers of this
backend with their Postgres status. The plugin serves the gates on
`GET`, `POST /admin/gates` and `DELETE /admin/gates/{id}`.

---

## 7. The drive model

SQLite has no push notification, so instead of the Postgres worker's
`LISTEN`/`NOTIFY` loop you **drive** the runtime. A drive is a polling loop: drain
all ready tasks, re-run the workflow (replay recorded history, then execute new
commands), persist the resulting events, and repeat until the run is terminal or
blocked on external input. All three drivers are `async`.

| Driver | Scope | Stops when | Returns |
| --- | --- | --- | --- |
| `poll_once().await` | Every running execution, **one cycle each** | after a single pass | `bool` — did anything make progress? |
| `run_until_blocked(exec).await` | **One** execution, plus each run it waits on | that run is terminal or blocked | `RunState` |
| `run_until_idle().await` | **Every** execution, repeatedly | the whole fleet quiesces | `()` |

```rust
use autumn_harvest_sqlite::{RunState, ExecutionOutcome};

// Drive a single run to its next stopping point:
match rt.run_until_blocked(exec).await? {
    RunState::Completed(output) => println!("done: {output}"),
    RunState::Failed(err)       => println!("failed: {err}"),
    RunState::WaitingSignal(name) => println!("blocked on signal `{name}`"),
    RunState::WaitingTimer      => println!("blocked on a durable timer"),
    RunState::WaitingExternal(token) => println!("blocked on external token {token}"),
    RunState::WaitingWorkflow(other) => println!("blocked on run {other}"),
    RunState::WaitingDelivery   => println!("blocked on a request to another file"),
    RunState::WaitingMutex(key) => println!("blocked on the `{key}` mutex"),
    RunState::Cancelled(reason) => println!("cancelled: {reason}"),
    RunState::TimedOut(error)   => println!("timed out: {error}"),
    RunState::Terminated(reason) => println!("terminated: {reason}"),
    RunState::ContinuedAsNew(next) => println!("continued as new; drive {next}"),
    RunState::Paused            => println!("paused; resume it, then drive it again"),
    RunState::QueueHeld(queue)  => println!("queue `{queue}` is held; drive it after the release"),
    RunState::InProgress        => {} // not returned by run_until_blocked
}

// Or drive the whole fleet to quiescence, then read a stored outcome:
rt.run_until_idle().await?;
match rt.outcome(exec)? {
    ExecutionOutcome::Completed(output) => println!("{output}"),
    ExecutionOutcome::Failed(err)       => println!("{err}"),
    ExecutionOutcome::Running           => println!("still running"),
    ExecutionOutcome::Terminated(state) => println!("terminal ({state}) — superseded, cancelled, terminated or timed out"),
}
```

**Which to use:**

- **`run_until_blocked(exec)`** when you care about one specific run and want its
  `RunState` (including *why* it blocked). This is the natural choice right after
  a `start_workflow` or a `send_signal`.
- **`run_until_idle()`** to settle everything — the simplest "process all
  pending work now" call. Follow it with `outcome(exec)` for a pure read.
- **`poll_once()`** for a custom loop — e.g. a background tick where you decide
  the cadence and inspect the `bool` progress flag yourself.


`poll_once()`/`run_until_idle()` drive every execution in a pass even if an
earlier one errors — see [§12](#12-gaps-and-follow-ups) for what
happens to a rejected execution. `run_until_blocked(exec)` is the one
fail-fast driver, since it targets one execution. It also drives each run that
`exec` waits on, so an error from that run can return too (see
[§9](#9-child-workflows-and-commands-between-runs)).

`outcome(exec)`, `load_history(exec)`, and `activity_attempts(exec, name)` are
**pure reads** — they never advance a run.

Every call that takes an `exec` id returns `SqliteError::ExecutionNotFound(exec)`
when no execution has that id. This includes `run_until_blocked` and the list
reads. A typo or a stale id gives this one typed error. It never gives an empty
list or a generic `SQLite` error.

Timers use the real wall clock (read once per decision cycle), so a run blocked
on a `ctx.timer(...)` that is not yet due returns `WaitingTimer`; drive it again
after the deadline passes and it proceeds.

A live `ctx.system_now()` returns the clock of its decision cycle, as the
timers do (issue #2276). A `run_until_blocked_as_of` drive therefore keeps one
clock: the timers, the activities, the ledger rows and the clock reads all use
the time that the call names.

### Concurrent activity bodies

`rt.set_max_concurrent_activities(n)` lets one drive run up to `n` activity
bodies at once. A bare runtime starts with 1. The plugin sets
`WorkerConfig::max_concurrent_activities`, which is 50 by default, for each
Harvest file.

- **What overlaps.** Bodies of one fan-out overlap in each driver. Bodies of
  different runs overlap in `poll_once()` and `run_until_idle()`. All bodies
  run on the task that awaits the drive. So they overlap while they await, for
  example on an HTTP call. A body that blocks its thread blocks the others.
  The start-to-close and heartbeat timeouts of a body do not count that time.
  They also do not count a commit of another body that waits for the file.
- **What stays serial.** The branches of an open `ctx.race()`, the members of
  a worker session, the attempts of a local activity, and each `_as_of` drive.
- **What the cap does not change.** A concurrency key, a rate limit and a
  breaker hold over the bodies that overlap. Each run still has one decision
  at a time, and its deadline ends only its own bodies.
- **What changes.** Results land in the order in which the bodies end. A
  crash can leave up to `n` started bodies, and each one runs again. Calls
  that overlap can pass an LLM budget together, because the check reads the
  calls that ended.

An activity that must not overlap declares
`#[activity(max_concurrent = 1, concurrency_key = "..")]`, as on Postgres.
[ADR 0027](adr/0027-sqlite-grouped-syncs-and-concurrent-bodies.md) has the
design, and
[`performance-sqlite-throughput.md`](performance-sqlite-throughput.md) has the
measured gain.

### The stack of the caller thread

The runtime polls each workflow on the thread that awaits the drive. A debug
build makes large poll frames, so that thread needs room. The Windows main
thread has 1 MiB, and a durable agent op could overflow it.

The engine builds its large child futures on the heap, with
[`autumn_harvest::frame::boxed`](../crates/autumn-harvest/src/frame.rs). The
`stack_budget` test of `autumn-harvest-agent` runs each agent workflow on a
small fixed stack in Linux, macOS and Windows CI.

A workflow of your own can still make large futures. If a debug build
overflows, box its large child futures. The module docs of `frame` show the
form that harvest-verify can follow. Or drive the runtime on a thread that
you spawn with a larger stack, as `autumn-harvest-cli` does.

### Cancel and terminate

Stop a run with `cancel` (cooperative) or `terminate` (at once). Both take a
reason. A blank reason gets the Postgres default text.

```rust
// Cooperative: the body sees the reason on the next drive.
rt.cancel(exec, "user stopped the session")?;
match rt.run_until_blocked(exec).await? {
    RunState::Cancelled(reason) => println!("cancelled: {reason}"),
    other => println!("not ended yet: {other:?}"),
}

// At once: the body does not run again.
rt.terminate(other_exec, "stuck for an hour")?;
```

**Cancel.** `cancel` stores the request and appends no event. The next drive
replays the body with `ctx.cancellation_reason()` set. The body can check it
and run cleanup activities:

```rust
ctx.execute_activity_raw("step", input, "default").await.map_err(|e| e.to_string())?;
if let Some(reason) = ctx.cancellation_reason() {
    ctx.execute_activity_raw("cleanup", json!(reason), "default")
        .await
        .map_err(|e| e.to_string())?;
    return Ok(json!("cleaned up"));
}
ctx.wait_for_signal("next").await.map_err(|e| e.to_string())
```

The body sees the request from the start of its replay, not from the point
where the request arrived. Put the check after the last await that records
history, as above, just before a signal wait. A check that runs before
recorded commands, such as a check at the top of a loop, diverges on replay.

The run ends `CANCELLED` when one of these occurs:

- The body returns `Ok` or `Err`, or continues as new. The output of an `Ok`
  is not kept, and no successor starts.
- The body blocks on a signal, a timer or another run (issue #2026), and no
  activity task is left to run. A parked await cannot see the request.
- The cycle diverges or deadlocks. The driver discards that cycle.
- A child start is refused, because the child is over its quota or its slot
  file is out of reach. The driver discards that cycle and does not wait for
  the quota. A child start in an open non-cancellable block still waits. A
  block that the refused cycle closed counts as closed (issue #3098).
- The drive meets an error that repeats on every drive: an unregistered
  activity or workflow, or a stuck cycle.
- The run has added 1,000 events since the request. A body that ignores the
  request and keeps working cannot run forever. The budget leaves room for
  about 500 cleanup activities. The budget acts as one more event cap: a
  cycle whose events reach it, or reach a history cap, is discarded.

The seal drops each pending task. Each one first gets a non-retryable
`ActivityFailed`, so a body that awaits it still replays. The error type
is `UnregisteredActivity` for an unregistered activity, and `CancelSealed`
otherwise. These failures must fit the history caps, but not the cleanup
budget. Failures that reach a cap roll back, and the seal then adds only
`WorkflowCancelled`. `terminate` adds no failures, as on Postgres.

So every cancel ends the run. Cleanup can run activities, but it must not
wait on a timer or a signal: that wait ends the run. A pending activity task,
such as a retry in backoff, still runs, and the body sees the request when
that await resolves. A repeat `cancel` keeps the first reason. The request
survives a crash and a reopen. An update replays the body with the pending
request too, so its handlers see `cancellation_reason()`.

**Terminate.** `terminate` ends the run `TERMINATED` in one transaction. The
body does not run again, and `terminate` drops a pending cancel request.

**Both paths:**

- The run gets the core `WorkflowCancelled { reason }` event as its last
  event, as on Postgres. Cleanup events come before it.
- The pending tasks, unfired timers and staged signals are deleted. A signal
  with an idempotency key stays, so its key still dedupes (issue #2028).
- An unknown id returns `SqliteError::ExecutionNotFound`. A terminal run
  returns `SqliteError::WorkflowNotRunning`. Postgres treats a repeat call on
  a terminal run as a no-op, but this backend refuses it.
- `outcome(exec)` reports `ExecutionOutcome::Terminated("CANCELLED")` or
  `ExecutionOutcome::Terminated("TERMINATED")`. The drive returns the reason
  in `RunState::Cancelled` or `RunState::Terminated`.
- `AllowDuplicateFailedOnly` replaces a `CANCELLED` prior, as on Postgres. A
  `TERMINATED` prior frees its `workflow_id` for every policy.
- A cleanup or an `update` that reaches a history cap or the cleanup budget
  ends the run `CANCELLED`, not `FAILED`. An unsupported command or a used-up panic budget during cleanup
  ends the run `FAILED`, as without a cancel.

A cancelled or terminated history replays on the core `WorkflowReplayer`.
The replay stops at the `WorkflowCancelled` seal. So a body that waits on a
signal, a timer or an activity with no check replays too, as on Postgres. A
body that checks `is_cancelled()` before steps that it recorded without the
cancel still reports non-determinism. A Postgres history of the same shape
does the same.

### Pause and resume a run (issue #2938)

`pause_workflow` holds a run, and `resume_workflow` releases it. The rules
follow the Postgres `pause_workflow_execution` and
`resume_workflow_execution`.

```rust
let paused = rt.pause_workflow(exec, Some("deploy freeze"), "ops")?;
assert!(paused.newly_paused);
// A paused run runs no cycle. A signal waits in the buffer.
rt.send_signal(exec, "go", json!(1))?;
let resumed = rt.resume_workflow(exec, "ops")?;
assert!(resumed.newly_resumed);
rt.run_until_blocked(exec).await?;
```

**Pause.** A pause appends `WorkflowExecutionPaused`, moves the run to
`PAUSED` and stores `paused_at`, `pause_reason` and `pause_actor`. A blank
actor becomes `anonymous`, and a blank reason is not stored. A reason over
`MAX_PAUSE_REASON_LEN` characters returns `PauseReasonTooLong`. A repeat
pause appends nothing and returns the first provenance with
`newly_paused = false`. A terminal run returns `WorkflowNotRunning`, and a
run with a pending cancel returns `PauseRefused`. An unknown id returns
`ExecutionNotFound`.

**Resume.** A resume appends `WorkflowExecutionResumed` and moves the run
back to `RUNNING`. It shifts the open deadlines by the pause span: the run
deadline, the `schedule_to_close` deadline of an open task, and the
deadline of a pending external activity. The shift has the Postgres bound
of 100 years. The pause held each pending task, so the start budget gets
the credit of an activity or queue hold, and `run_at` moves with it. The
pause puts a task that waits in the task market and that no file admitted
back to `PENDING`, so it gets the same credit. A
task with no start deadline yet keeps the credit for its first claim. A
task with no total deadline yet keeps the pause span the same way, because
Postgres sets that deadline at the schedule and shifts it. A task that is
not due yet does not move. A resume of a run that is not
paused changes nothing and returns `newly_resumed = false`.

**A paused run:**

- runs no decision cycle. A drive returns `RunState::Paused`.
- buffers each signal, also a signal from another run.
- refuses an update with `WorkflowPaused`, as on Postgres.
- accepts `cancel` and `terminate`. A cancel seals the run `CANCELLED` at
  once, because the body cannot run its cleanup. Both clear the pause.
- does not time out. Its deadline moves on at the resume.
- takes `complete_external`, `fail_external` and
  `extend_external_deadline`, as on Postgres. The deadline check of each
  one adds the shift that a resume then gives. So paused time never times
  out a token.
- keeps its `workflow_id`, and counts toward its quota, its
  `max_active_runs` and its schedule limit.
- keeps a parent waiting, and takes a parent-close cascade.

Replay skips both events, so a paused history replays on any backend.

**The run ceilings.** `set_run_ceilings` takes the
`max_workflow_execution_timeout`, `max_workflow_chain_timeout` and
`max_workflow_attempts` of `HarvestBuilder`, as the plugin does. The execution ceiling caps the run
timeout of a start. The chain ceiling caps the chain cap of a start, and it
is the default when the type declares none. Each run stores its chain
deadline. A retry and a continue-as-new carry it, across types too. A reset
and a fork count it again from their own start, with no ceiling. A rerun
applies both ceilings again. An awaited child keeps the run timeout of its
type, and the chain ceiling caps its chain cap but is no default. A
detached child gets no run timeout and no chain cap. A pause does not move
the chain deadline. A deadline past the timestamp range is stored as no
deadline. The attempts ceiling caps the `max_attempts` of the retry policy
that each start stores: a start, a schedule run, a rerun, a detached child
and a cross-type continue-as-new. It also caps the attempts of an override
at a failure.

**The chain timeout.** A drive at or past the chain deadline ends the run
`TIMED_OUT` with the error `timeout: WorkflowChain for <name>`. The event is
`WorkflowExecutionTimedOut` with the chain deadline, as on Postgres. Each
place that checks the run deadline checks the chain deadline too: the start
of a cycle, the end of a body, and each signal, update, cancel and start
that meets an overdue run. When both deadlines have passed, the chain wins,
as in the Postgres scan. A chain deadline that passes in a retry backoff
ends the retry at once. The wake read reports the chain deadline, so a
closed fleet tenant opens at it. A run past its chain deadline leaves the
active run count of its schedule. A chain timeout records
`harvest.workflow.chain_timeout`, and a run timeout records
`harvest.workflow.timeout`, with the queue of the run. The chain deadline
does not bound an activity or `ctx.deadline()`, as on Postgres. A paused
run does not time out, and a resume does not move the chain deadline.

**The pause ceiling.** A pause longer than
`max_workflow_pause_duration` resumes itself with the actor
`auto-resume(timeout)`. The default is 24 hours, as on Postgres. Set it with
`set_max_workflow_pause_duration`. A zero ceiling resumes a pause at the
next drive, and a ceiling over 100 years never ends a pause.
A drive pass resumes each expired pause, and `next_wake` reports the
expiry.

**One difference from Postgres.** A paused Postgres run holds only its
workflow task. Its activities still run and its timers still fire. On this
backend the activities and the timers run inside the cycle, so a paused run
holds them too. A due timer fires at the first cycle after the resume.

### Pause an activity type or a queue (issue #2938)

`pause_activity` holds every pending task of one activity type, and
`pause_queue` holds every pending activity task of one queue. The rules and
the result types are those of the Postgres `activity_pause` and
`queue_pause` modules.

```rust
let held = rt.pause_activity("charge_card", "vendor outage", "oncall")?;
assert!(held.newly_paused);
let released = rt.resume_activity("charge_card")?;
assert!(released.newly_resumed);

rt.pause_queue("payments", "processor outage", "oncall")?;
rt.resume_queue("payments", "oncall")?;
```

**The hold.** A hold is a durable row that the claim reads, so it applies
on every run and survives a reopen. A held task stays `PENDING` and spends
no attempt. A task that already runs is not touched. Its start budget does
not apply while it is held. Its `schedule_to_close` deadline still applies,
so the drive times out a held task at that deadline. `next_wake` counts only
that deadline for a held task. A held task with none is no wake. A task that
waits in the task market and that no file admitted goes back to `PENDING` at
the pause, so the hold covers it too. See
[The task market](#the-task-market-issue-2948).

**Idempotency.** A repeat pause succeeds with `newly_paused = false` and
keeps the first reason, actor and time. A resume of a name with no hold
succeeds with `newly_resumed = false` and changes nothing.

**Resume.** A resume deletes the hold and credits the held time to the
start budget of each due task, as Postgres credits `scheduled_at`. A task
scheduled before the hold keeps the wait it had before the hold. A task
scheduled in the hold starts its budget at the resume. A task that is not
due yet does not move. The credit also moves the due time `run_at`, as
Postgres moves `scheduled_at`. So when an activity hold and a queue hold
overlap, each resume credits the overlap, as on Postgres. But the second
credit starts from the first, so a start deadline never passes the resume
plus the budget. A task whose body was not registered yet has no start
deadline. It keeps the credit, and its first claim adds it to the
deadline. The resume returns the count of the credited tasks
and the reason and actor of the hold that it ended.

**The read.** `list_paused_activities` and `list_paused_queues` list each
hold, oldest first, with the count of the tasks that it holds. A queue hold
also counts its held decision cycles, see below. A hold that holds no task
is listed with `0`.

**Validation.** A blank name, a name with surrounding whitespace and a name
over 255 bytes return `InvalidPause`, as Postgres refuses them. A name is
matched exactly, so a trim would hold a different name. A queue pause also
refuses a blank reason.

Neither call writes to the history, so a held run replays as if it never
waited.

**The decision cycles of a held queue.** A run stores its task queue, and
a queue hold holds the decision cycles of each run on the queue. A Postgres
hold holds the workflow tasks of the queue in the same way. A drive of a
held run runs no cycle and returns `RunState::QueueHeld`, so its timers and
its local activities wait too. A run deadline still ends a held run. The
wake read skips the timers and the backoffs of a held run.

A Postgres hold holds only the rows of its own queue. So the drive of a
held run still runs its ready activity tasks of a queue with no hold, and
each such task keeps its start budget. Their close deadlines still apply.
Each branch of an activity race can run in the hold, as each branch is a
Postgres row that a worker claims while no workflow task runs. A run whose
remote decision is out runs no task, so its verdict reads the tail that it
decided.

A held verdict and an admitted local activity of a held run hold no slot
of the concurrency key of the run. A held Postgres workflow task is
`PENDING`, so it holds none either. After the resume, the admitted body
passes the slot gate again.

A Postgres claim takes no workflow task of a held queue. The task market
does not read the holds of a file, so the driver enforces the hold:

- The hold withdraws each decision of the queue that the market has not
  taken yet. The market sync withdraws each pending decision row of a held
  queue, and the driver drops its decision.
- The driver refuses the admission of each claim of a keyed run in a
  held queue. The market then deletes the row, so the claimant decides
  nothing.
- A claim of a decision that carries an admitted local body waits for its
  admission, as a claim of a keyed run waits. The driver grants it none
  in the hold, so no body runs there. The driver keeps that decision and
  its row, because a decider of an older build reads no body admission
  and can run the body at once. Its verdict then waits for the release. A
  claim that waits goes back to `PENDING` at the grace of the market, and
  the next sync withdraws the row.
- A claim with no admission runs no body. The driver reads its verdict as
  stale in the hold.

After the resume, the next drive of the run publishes again. A decision
that a decider took before the hold runs on. A verdict whose body ran waits
for the resume, as the verdict of a paused run waits. A Postgres workflow
task claimed before the hold also completes.

**The held count.** A held Postgres workflow task is a `PENDING` row of the
queue, so the held count, the paused-queue list and the resume count it. A
run here has no such row. So a queue hold counts a run when its next drive
has work, at the events that make a Postgres workflow task:

- a first drive, which a retry in its backoff also waits for;
- a staged signal;
- a timer that is due;
- a cancel request that no drive has read yet;
- an activity, child, external or update result, or a fired timer, as the
  newest event of the history. An update here appends its result at once
  and does not drive the run, so the drive that reads it is still held.

The diagnosis reports the same drive as a `PENDING` workflow task. A run
that only waits for a timer that is not due or an open activity counts no
task.

**A known difference in the count.** A Postgres workflow task completes
when a drive reads a result. A drive here that reads a result and adds no
command, for example a run that waits for a signal after the result, leaves
the result as the newest event. That run counts until its next event. The
count is an operator figure, so this changes no run.

**One difference from Postgres.** This backend has one shard, so every hold
is fleet-wide and `scope_shard_id` is `None`.

### Fairness weights and queue demand

`SqliteRuntime::set_fairness_weight` and `clear_fairness_weight` store the
fairness weight overrides of the operator in `harvest_fairness_weights`.
The rules are those of the Postgres `fairness_keys` module. A new key on a
queue that already holds 1,000 overrides is
`SqliteError::FairnessCapReached`. A change of a stored key always
succeeds. `SqliteReader::list_fairness_weights` reads them.

A run takes a `priority` and a `fairness_key` from `StartOptions`, with
the checks and the refusal texts of Postgres. A key on a throttled,
debounced or batched start is refused. Each activity task copies the
priority of its run. A child and a successor keep the key and start at
the default priority, as on Postgres. A workflow retry keeps the key and
the priority. With no explicit key, the quota key
of the run is its key. `SqliteRuntime::set_task_priority` changes the
priority of a `PENDING` or a `RUNNING` task.

The driver claims its own tasks in FIFO order. A task that goes to the
task market carries its priority, its key and the weight of that key in
the file. With `fairness_keys` on, a market claim orders by priority,
then by the fair lag of the key, as the Postgres fair claim does.

### Build routing

`SqliteRuntime::set_build_policy`, `set_build_ramp`, `clear_build_ramp`,
`declare_build_compat` and `revoke_build_compat` store the build routing
state of the file in `harvest_build_policies`, `harvest_build_compat` and
`harvest_ramp_retired_ids`. The rules are those of the Postgres
`build_routing` module, and both backends share the pure parts. A keyed
retry that a later write superseded is `SqliteError::BuildRoutingConflict`.
So is a ramp on a queue with no policy.

`SqliteReader::build_ramp_steps` reads each active ramp of the file, with
the outcome counts of each build since its step, as the Postgres guard
counts them. `SqliteRuntime::abort_build_ramp` clears one step by a
compare-and-swap on the base build, the target build and the step. It
retires the ids of the ramp, so a late keyed retry of the request is
refused. The plugin ramp guard judges the merged counts of each file with
`ramp_guard::judge`, the Postgres rule. In a slot fleet with many hosts, a
slot of another host answers the guard through its owner. See
[Build ramp guard](operations/build-ramp-guard.md#sqlite).

Load shedding runs on this backend. `SqliteReader::oldest_pending_ages`
reads the backlog age of each queue of one file. The plugin sampler reads
each file, and each runtime checks the process shedder in the start
transaction of an API create. A start asks for the check with
`StartOptions::shed_on_load`, or with the `load_shed` field of a
with-start call. See
[Automatic load shedding](operations/load-shedding.md#sqlite).

The insert of a run stores its build in `assigned_build_id`. A fresh start,
a retry, a re-run and a fork at event 0 take the build of the queue policy.
A child, a continue-as-new, a reset and a later fork keep the build of their
source.

`SqliteRuntime::set_worker_build` sets the build of the worker. A drive
decides and claims only a run that this build may run. A run with no build
runs on each worker. A worker with no build runs no pinned run. Otherwise
the build must equal the build of the run, or a compat pair must name it.
With a decision market, a drive publishes each other decision and task with
the builds that may take them. With no market, the run waits.

The serving process of a decision runs its user code.
`SqliteRuntime::decide_remote` runs each local activity of the cycle. It
resolves the defaults of each new activity from its own registry. The
verdict carries the attempts and the frozen defaults. The frozen defaults
hold each option that the driver reads for a task: the attempt cap, the
retry policy, each budget, the queue, the concurrency key and cap, the
`requires` expression, the rate limit key with its rate and burst, and the
result cap. The settle adds the bucket of the rate limit with the rate of
the decider. Each step of a remote settle and of a remote task reads the
frozen value first. Only a value that the verdict or the task row lacks
falls back to the registry of the driver. So a driver of an older build
that registers the activity with no cap or rate of its own keeps the cap
and the rate of the decider. A verdict of a decider before wire revision 1
settles only when its local body ran (see the decider revision rule of the task
market). The rules below for an older decider apply to such a verdict. A verdict
of an older decider carries no rate.
A driver that does not register the activity then adds no bucket. A start
whose bucket is missing and whose rate is unknown fails closed, as on
Postgres. It takes no token, and the task waits until a bucket exists or a
deadline ends it. The task row stores the result cap, so a finalize after a
reopen applies it. An inline claim runs the body with the registration of
its own process, so it reads its own result cap, as a Postgres worker reads
its registry. A remote result carries the result cap that the serving
process registers, and that cap wins over the row in the same way. A
result of an older serving process carries no cap, so the cap of the row
applies. The verdict also carries the type of each run that the cycle
starts: an awaited or a detached child, and the successor of a cross-type
continue-as-new. That type holds the run timeout, the chain cap, the retry
policy, the SLA, the input cap, the resolved concurrency and quota keys and
the quota caps. So a driver that does not register the type starts the run
with the values of the decider. A quota key over its cap travels as a
refusal, so the settle fails the start with the error of an inline start.
A child with such a key fails its parent, as on Postgres. That holds for a
child in another slot file too. The file of the parent checks the key
before it writes the relay row, as Postgres checks it on the parent shard.
The failure text is the Postgres text, which names the type of the refused
run and the `QuotaKey` kind. A cross-slot child carries the frozen
admission to its target file. A type that neither the decider nor the
driver registers fails the start, as on Postgres. Each decision also
carries the completion triggers of the type of its run. The decider plans
a fire for each close that the settle can seal, with the shared
`plan_trigger_fire` and the input schema of the decider. The closes come
from the rule of the settle in
`crates/autumn-harvest-sqlite/src/runtime/sealed_close.rs`. A completed or
a failed body closes the run in its own state. A pending cancel seals
`CANCELLED` over a cleanup that completes, fails or fails its task. A
deadline that passes before the settle seals `TIMED_OUT` over any outcome.
A result past the depth cap and a child that continues as new fail the
run. So one trigger can carry a target for each close. The verdict
carries the schema and the frozen type of each target that the decider
registers. That type also holds the owner and the concurrency limit of the
target. The fire of the driver reads the frozen target first: the schema
check, the gate owner, the input cap, the timeouts, the keys and the quota
caps. A deferred fire keeps the frozen type on its outbox row, so the relay
starts the target with it. A verdict of an older decider carries no target,
so its fires read the registry of the driver. So does a cascade close of
another run. A close that the decider did not plan has another state or
another error, such as a history cap failure. Each target keeps the planned
error, so a frozen key never applies to the input of another error. The
verdict also carries the policy of each target type of the held triggers
that the decider registers, with no state and no input. That policy holds
the timeouts, the retry policy, the owner, the input cap, the quota caps,
the concurrency limit, the key expressions and the input schema. A fire
that no frozen target matches reads it before the registry of the driver.
It resolves the keys of its own input with the key expressions of the
decider. So a trigger whose state no planned close reaches starts with the
declared values of the decider, for example a `FAILED` trigger of a body
that completed and then reached the history cap of the driver. Each
verdict of a failed task carries that policy too. That is a body that passed
the workflow task budget, a verdict that did not seal, and a decision whose
targets did not resolve. A cut at the strike threshold, a pending cancel and
a run whose local body ran can each close the run on such a verdict. A cut
of a stalled claim has no verdict. Its close reads the policy of each
target type that the last verdict of the run froze. A run whose stalled
claim is its first decision has no such verdict, so its close reads the
registry of the driver. So does a run whose driver restarted after its last
verdict. Each target also keeps the digest of the planned input. A
trigger whose mapping changed before the settle plans another input. Its
fire keeps the frozen owner, timeouts, retry policy, caps and limits. Only
the keys depend on the input, so the fire resolves them with the key
expressions of the registry of the driver. A driver with no key expression
for a keyed target defers the start to the outbox. The relay backs off
until the driver registers the type, and never starts the target unkeyed.
The relay checks the input of its row the same way. The settle reads the
triggers again, so an operator can add a trigger or change its target type
after the publish. The decider then froze nothing for that target. A fire
with no frozen type, on a driver that does not register the type, has no
quota key, no concurrency limit and no run timeout. It never starts so when
the decider could have frozen them. That is so when the decision did not
hold the pair of the trigger and its target type. It is also so when a
decider of an older build froze a target of that type for another close. Such a fire resolves
its pair once, and its start waits in the outbox with the `awaits_type`
mark. The relay backs off until a restart of the driver registers the type.
It then starts the target with the limits and the input cap of that
registration. The input must also meet the input schema of that
registration. The relay applies the schema check of the fire, so an input
that breaks it starts nothing. The pair then keeps no fires row, and the
fire counts `validation_failed`, as a fire that the schema refuses at the
terminal. The wait ends after 10 minutes. A driver can never register
the type, for example when only a far worker of another queue serves it.
So after the wait the relay starts the target with no declared values and
no schema check, as a Postgres worker starts a type that it does not
register. A pair that the decision held, with no frozen target and no
frozen policy of its type, starts at once in the same way. The decider
then does not register the type, so no process has limits for it. A
verdict of an older decider carries no policy of a type. A held pair of
such a verdict also starts at once when no frozen target of its type
matches. An inline cycle and a cascade close read the registry of the
driver too, as on Postgres. A target that a
decider of an older build froze has no digest. No input matches it, so
its frozen keys never apply. The start resolves the keys with the key
expressions of the driver, also for the input of a changed mapping. A cancel seal counts a
task row with frozen defaults as a registered activity, so it records
`CancelSealed`. A fork override of an activity reads the result cap that
the source run recorded on the `ActivityScheduled` event of that
occurrence, as on Postgres. The driver records the cap of the task row, so
a fork on a process of another build checks the cap that the source used.
An event with no recorded cap, such as one from an older build, falls back
to the registry of the process that serves the fork. The
first deadline of
the run is frozen into each decision. That is the run deadline or the chain
deadline. No remote local attempt starts past it, as no inline attempt
does. The frozen deadline does not bound the body: the decider cannot see
a pause, and a pause in the body suspends the real deadline. So the body
runs on its own attempt budget, as a Postgres local attempt does. The
decider keeps each attempt that ran, also past the frozen deadline. The
driver applies the deadline in force at the settle. A run past it ends
`TIMED_OUT`, and no result lands. A paused run holds the verdict, and after
the resume the moved deadline applies. So a body that outlives the frozen
deadline in a pause is kept, and it runs once. An inline attempt still
stops at the run deadline, because no pause lands in an inline body. A
recorded fork runs no
local body that its record cannot serve. The decider applies the refusal
rule of the settle to the history of the decision, before the body runs.
A local body runs only after the driver admits it. An inline cycle commits
the batch of a local activity under the history caps, then runs the body.
The market splits the same steps over two decisions. The decider of the
first decision runs no body of a fresh local activity. The driver settles
the batch with the caps of an inline cycle, so a batch at a cap fails the
run before any body runs. The event, the error, the dead letter and the
metrics are those of an inline cycle. A batch that commits admits the body,
and the next decision names it. Its decider runs the next attempt of that
activity, and the settle appends it under the caps of the batch. A decision
runs one attempt only. Another writer can append to the history while the
body runs, such as an update, a child result or a timer that fires. The
settle counts those events, and a retry runs in the next decision. So no
body runs after an attempt whose commit reaches a cap, as inline, and each
attempt that ran lands. Each local activity on the market costs one more
decision than inline. Each retry with no backoff costs one more decision
too. Postgres runs each local activity inline, so it has no such step.
A verdict that ends its run records the duration, the history size and the
terminal of an inline end. The duration is the wall time of the settle.
`apply_remote_decision` appends them, so the driver needs no registration
of either. The settle reads the clock of the driver, so a timer of the
verdict counts from the settle. A suspended verdict that appends nothing
parks the run. The next drive then publishes no decision until a signal, a
due timer or a cancel arrives. A due timer of a parked run fires before the
publish. Some waits end with no new event, and a parked run then
publishes again. A mutex release wakes the first waiter of the free key
only, so the FIFO order holds. The close of a run that an open await
names wakes the waiter. A task that the driver can claim again wakes its
run: a retry after its backoff, a rate limit token, or an operator resume.
A task that a concurrency cap or a cost hold skips does not end the wait.
The run publishes again when the gate lets a task go, such as after the
key frees. A settle
that rolls back, such as a child over its quota, parks nothing. The run
publishes again after its backoff. A child type still needs a
registration on the driver. A session of a run that the driver may not run
waits in its file.

`SqliteReader::pending_queue_demand` counts the `PENDING` activity tasks of
each queue, with five sample task ids and run ids. The queue coverage report
of the plugin reads it, as the Postgres report reads its shard.

### Retry or fail one activity task now

`retry_activity_now` and `fail_activity_now` act on one activity task of a
run, as the Postgres `force_retry_activity_now` and `force_fail_activity`
do. The task id is the `task_id` of the `harvest_tasks` row.

```rust
let retried = rt.retry_activity_now(exec, task_id)?;
assert!(retried.advanced || retried.already_eligible);
let failed = rt.fail_activity_now(exec, task_id, Some("downstream is dead"))?;
assert!(failed.forced || failed.already_forced);
```

**Retry now.** A `PENDING` task in backoff becomes claimable now. It keeps
its attempt. A claimable task is a no-op. Any other state returns
`ActivityTaskConflict`. A task of another run returns
`ActivityTaskNotFound`.

**Fail now.** A `RUNNING` task gets a non-retryable `ActivityFailed` with
the `OperatorForceFailed` error type, and its row becomes `FAILED`. The
next drive gives the failure to the body. A repeat is a no-op. A `PENDING`
task, a task of an ended run and a task with a result in history return
`ActivityTaskConflict`. The drain finalizes a result only while its claim
is current. So a body that returns after a fail-now writes no second
result.

**The difference from Postgres.** The plugin driver runs no command while a
pass runs. So a fail-now through the plugin waits until the bodies in flight
return. A drive of a run
hands a `RUNNING` row with no body back to the claim. So a fail-now finds
a `RUNNING` task in practice only in a paused run.

### Reset a run

`reset` forks a run at an event and seals the source. `preview_reset` runs
the same checks and writes nothing. The request, the plan, the result and
each refusal are the Postgres types from `autumn_harvest::reset_plan`, so
both backends accept the same reset points.

```rust
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};

let result = rt.reset(
    exec,
    WorkflowResetRequest {
        reset_to_event_id: Some(4),
        reset_point: None,
        reason: "bad deploy".into(),
        operator_id: "oncall".into(),
        signal_reapply: ResetSignalReapplyPolicy::Buffer,
        allow_terminal_source: false,
    },
)?;
rt.run_until_blocked(result.new_exec_id).await?;
```

**The new run.** It has a new exec id and the same workflow id, input, memo,
search attributes and admission keys. It copies the source events up to the
reset point with the same `seq` values and the same bytes, then appends
`WorkflowResetFork`. It starts at attempt 1, with no retry policy and no
schedule. Its deadline counts from the reset. `start_source` is `reset`, and
`start_source_ref` names the source.

**The source.** It gets `WorkflowResetTerminated` as one more event and ends
`TERMINATED` with the error `workflow reset to {new}: {reason}`. Its open
tasks are cancelled and its unfired timers are removed. Its undelivered
signals are marked delivered. With `Buffer`, each one is first copied to the
new run with its arrival time and its key. The parent-close policy of each
detached child applies, as on every terminal path. No stored event changes.

**A reset of a fork.** A source with `start_source = fork` stays a fork. The
new run also gets `WorkflowForked` with the effects mode of that fork, then
the overrides of that fork, byte for byte.

**Refusals.** Each refusal is `SqliteError::Reset` and writes nothing:

- A source that is not `RUNNING` or `PAUSED` is `TerminalSource`. The
  `allow_terminal_source` opt-in also admits `FAILED`, `CANCELLED` and
  `TIMED_OUT`. It is not on the wire. Batch reset and DAG retry set it.
- A child run, an erased input and a run that holds a mutex each have their
  own refusal. So does a fork whose lineage reaches an erased run or cannot
  be walked.
- A point with an open side effect is `InvalidPoint`, with the unresolved
  side effects and the nearest valid points before and after it.
- A new history at a history cap is `HistoryCapReached`, and the source is
  not sealed. The marker counts, so a reset can reach a cap that the source
  stayed under. Postgres refuses the same reset.

The new history replays on the core `WorkflowReplayer`.

### Fork a run

`fork` copies a history prefix of a run to a new run with a new workflow
id. It never writes a source row, so it accepts a source in any state. The
request, the result and each refusal are the Postgres types from
`autumn_harvest::fork_plan`, so both backends take the same decisions.

```rust
use autumn_harvest::event::ForkEffects;
use autumn_harvest::fork_plan::WorkflowForkRequest;

let result = rt.fork(
    exec,
    WorkflowForkRequest {
        effects: ForkEffects::Recorded,
        ..WorkflowForkRequest::default()
    },
)?;
rt.run_until_blocked(result.new_exec_id).await?;
```

**The new run.** It copies the source events up to the fork point with the
same `seq` values and the same bytes. It then appends `WorkflowForked` and
one `ForkActivityResultOverridden` for each activity override. A fork at
point 0 can take a new input. The run keeps the timeout, the memo and the
search attributes of its source. It starts at attempt 1, with no retry
policy and no schedule. Its admission keys resolve from its input under the
current policy of its type. `start_source` is `fork`, and
`start_source_ref` names the source. The workflow id is the caller's, or an
id derived from the source.

**Recorded effects.** The default mode never runs an effect again. When the
fork schedules an activity, the runtime resolves it in the same
transaction:

- An override answers first, then the source record with the same name,
  occurrence and input.
- An activity that the record cannot serve fails with the non-retryable
  `ForkEffectUnavailable` error.
- A race loser that the source cancelled stays held, so the same branch
  wins again.
- A source that retention removed or that an erasure reached serves no
  record, so each activity fails closed.

A cycle that asks for an effect that the record cannot serve fails the run
with the Postgres text. A local activity, a child, an external activity, a
signal to another run and a continue-as-new are such effects. Under a pending cancel, the run is
cancelled instead. `live` and `live_quiet` run each activity that has no
override.

**Retention.** A run stays while an open recorded fork has it in its fork
lineage. A fork is open while it runs or is paused. A `FAILED` fork with a
dead letter that is not a callback is open too, because a redrive can
reopen it, as on Postgres. A live fork keeps nothing. Kept runs do not stall a bounded purge:
the next call starts past them (see the retention section below).

**Refusals.** Each refusal is `SqliteError::Fork` and writes nothing:

- An erased source, or a fork lineage that reaches an erased run or cannot
  be walked.
- A workflow type that this runtime does not register.
- An input that fails the input schema or the input cap, and an override
  output over the activity result cap.
- A history with a continue-as-new, and a fork point that is invalid, that
  holds a mutex grant or that recorded mode cannot serve.
- An invalid activity override.
- A workflow id that equals the source id, or that another live run holds.
- A new history at a history cap. A new history over the history quota of
  its key is `SqliteError::QuotaExceeded`.

The new history replays on the core `WorkflowReplayer`.

### Rerun a run

`rerun` starts a new run from the recorded start parameters of a finished
run. The gates, their order and their texts come from
`autumn_harvest::rerun_plan`, so both backends take the same decisions.

```rust
use autumn_harvest_sqlite::SqliteRerunRequest;

let outcome = rt.rerun(exec, SqliteRerunRequest::default())?;
rt.run_until_blocked(outcome.exec_id).await?;
```

**The new run.** It takes the input of the source, or the override. An
explicit `null` override is a real input. It takes the timeout, the retry
policy, the memo and the search attributes of the source. An erased memo
field and an erased search attribute do not carry over, and neither do the
divergence attributes. It starts at attempt 1, with no schedule.
`start_source` is `rerun`, and `start_source_ref` names the source.

**The business key.** With no override, the new run takes the workflow id of
the source. The rerun then seals the source to `CONTINUED_AS_NEW` and keeps
its close time. A `TERMINATED` source does not hold its key, so nothing is
sealed. `workflow_id_override` starts the new run under another key, and
the source stays as it was.

**Refusals.** Each refusal is `SqliteError::Rerun` with the Postgres text,
and writes nothing:

- A source that is not `COMPLETED`, `FAILED`, `CANCELLED`, `TIMED_OUT` or
  `TERMINATED`. A rerun seals its source, so a second rerun of the same
  source is refused.
- A `FAILED` source that a retry already continues.
- A source whose input an erasure removed, unless the call overrides it.
- A business key that another live run holds.
- A source that a schedule started, when the rerun would seal it. A
  `workflow_id_override` is allowed.

A workflow type that this runtime does not register is
`SqliteError::UnknownWorkflow`. A debounce, throttle or batch policy that
holds the start is `SqliteError::DeferrableStart`. A start over the input
cap or over a quota answers as a start does. An override onto a key that
another run holds is `SqliteError::AlreadyExists`.

The new history replays on the core `WorkflowReplayer`.

### Batch operations

The runtime serves the three Postgres batch operations. Each one takes the
Postgres request type and answers with the Postgres texts and caps.

**Batch reset.** `batch_reset` resets each run that a `BatchFilter` names,
at one `ResetPoint`. The filter is that of the Postgres batch reset route.
With no states it takes `RUNNING`, `PAUSED`, `FAILED`, `CANCELLED` and
`TIMED_OUT`. Each run goes through the reset above, with
`allow_terminal_source` set. A run that the reset refuses is a typed skip in
its item, and the other runs go on. `preview` resolves each point and writes
nothing. An empty filter and a cohort over `BATCH_RESET_MAX_COHORT` are
`SqliteError::InvalidBatch`.

```rust
use autumn_harvest::batch::BatchFilter;
use autumn_harvest::reset_plan::{ResetPoint, ResetSignalReapplyPolicy};
use autumn_harvest_sqlite::BatchResetRequest;

let report = rt.batch_reset(&BatchResetRequest {
    filter: BatchFilter {
        workflow_name: Some("checkout".into()),
        ..BatchFilter::default()
    },
    reset_point: ResetPoint::EventId { event_id: 4 },
    reason: "bad deploy".into(),
    operator_id: "oncall".into(),
    signal_reapply: ResetSignalReapplyPolicy::Buffer,
    preview: false,
})?;
```

**Batch jobs.** `submit_batch_job` stores a job that cancels, terminates
or signals each run that its filter names. A key that a job already holds
returns that job. Each drive pass dispatches one chunk of
`DEFAULT_BATCH_CONCURRENCY` runs of each open job, so a large job cannot
hold the single writer. The job row keeps the processed ids, so a reopened
file resumes the job. The failure of one run counts as `failed` with its
reason, and the job goes on. An open job wakes the file.

- With no states, a terminate takes each run that is not sealed. A cancel
  or a signal takes `RUNNING` and `PAUSED`.
- A cancel of a cancelled run and a terminate of a terminal run are
  successes, as on Postgres.
- `batch_job`, `list_batch_jobs`, `count_batch_targets` and
  `sample_batch_targets` are the reads of the management routes. The list
  clamps its limit to 1 to 200.

**Batch start.** `batch_start` takes the body of the Postgres
`POST /workflows/batch_start` route, at most 1000 items. A bad item fails
the Postgres pre-validation with its Postgres text. Each item starts under
`AllowDuplicate`, and an item that finds an open run reports it as a
rejection that names the run. A best-effort item of a throttled type can
defer. A fresh start of a debounced type is refused. Each run that a batch
creates records `batch` as its start source.

An atomic batch starts its items in one transaction, so a failure starts
nothing. Postgres commits the items before the failure, and reports them.
An item `priority` and `fairness_key` go to its run. A bad key, or a key
on a throttled item, rejects the item with the Postgres text. The run of an item keeps its
`context_headers`, as on Postgres.

The plugin serves the management routes of the three operations, with the
Postgres bodies and audit rows. See the route table in
[`sqlite-plugin.md`](sqlite-plugin.md#the-management-api). Each new history
replays on the core `WorkflowReplayer`.

### Long-lived runs: `continue_as_new` and the history caps (issue #2023)

Each decision reloads and replays the whole history. A loop workflow, such as
an agent session or a poller, must therefore bound its history. Call
`ctx.continue_as_new(input)`. One transaction then does all of this:

- It appends `WorkflowContinuedAsNew` and seals the run `CONTINUED_AS_NEW`.
- It starts a successor with the same `workflow_name` and `workflow_id`. The
  successor's `WorkflowStarted` carries `input`.
- It appends the staged signals that the hand-off decision replayed to the
  old run (issue #2020). Such a signal stays with the old run, read or not,
  as on Postgres. A backlog past the room the history caps leave was not
  replayed. It moves to the successor, so each signal arrives exactly once.
- It deletes the old run's pending tasks and unfired timers.

`run_until_blocked` returns `RunState::ContinuedAsNew(successor)`. A later
drive of the old run returns the same successor and starts no other run.
`run_until_idle` and `poll_once` drive the successor like any other run.
`start_workflow_with_id` with the same id attaches to the newest run. Send
later signals to the successor, because the old run is terminal.

`continue_as_new` bounds the replay cost of a run, not the database size. Each
sealed run keeps its history in the file until `purge_terminal` removes it
(see [Schedules, retention and the append-only guard](#schedules-retention-and-the-append-only-guard-issue-2031)).

`ctx.continue_as_new_as_type(target, input)` starts a successor of another
type. The rules are the Postgres ones:

- The successor is a run of `target`, with the same `workflow_id`. The
  hand-off event names `target`, and `successor(old)` links the two runs.
- The successor takes the timeout, the retry policy and the admission keys
  of `target`. A same-type successor keeps those of its predecessor. Both
  are exempt from the quota.
- The run fails, and starts no successor, when `target` is blank, is a DAG
  or has no handler. It also fails when another run holds the key of
  `target`, or when the input is over the cap of `target`.

`outcome()` of the old run is `ExecutionOutcome::Terminated("CONTINUED_AS_NEW")`.
`successor(old)` returns the successor id without a drive.
`ctx.should_continue_as_new()` uses the default threshold of 10,000 events. An
event cap at or below it logs a warning, because the cap then fails the run
before the advice turns true.

The #1804 hard caps apply, with the Postgres defaults:

| Cap | Default | Setter | Reason |
| --- | --- | --- | --- |
| Events per run | `50_000` | `set_history_event_hard_cap(Some(n))` | `HistoryCapExceeded { count, cap, workflow_type }` |
| Stored bytes per run | 50 MiB | `set_history_byte_hard_cap(Some(n))` | `HistoryBytesCapExceeded { bytes, cap, workflow_type }` |

`None` removes a cap. A decision that reaches a cap rolls back. The run then
fails, and the drive returns `RunState::Failed` with the reason JSON. The
`WorkflowFailed` event holds the same JSON in `error`. The event is
byte-identical to the one the Postgres worker writes. Parse the JSON as
`HistoryCapReason`. The run gets a dead letter, so the seal closes its open
rows and keeps them for a redrive. See
[Dead letters](#dead-letters).

A continuing run is exempt, because its successor starts a new history. The
event count includes the decision's own appends. The byte count is the stored
size of the event rows. The check reads it with SQL inside the transaction
of the write, after the appends. So it counts the encoded bytes that a
payload codec wrote, not the plain JSON:

- A decision counts the stored history before the cycle and the signal and
  timer rows that the cycle ingested. It does not count its own command
  events. The Postgres worker measures in the same way when the decision
  starts.
- An update, an update-with-start and an external result or extension count
  every row that they append.

Postgres measures `pg_column_size(event_data)` instead. That size is the
stored datum of the one column, with its header. It includes no tuple or row
overhead. Postgres stores the payload as binary jsonb, and TOAST can compress
a large value. So the two byte counts can differ.

### Dead letters

A run that reaches a history cap also writes one row to
`harvest_dead_letters`, in the transaction that seals it `FAILED`. Each
Harvest file holds the dead letters of its own runs. The row has the shape
of a Postgres dead letter: `task_type` is `workflow`, the queue is the
queue of the run, and `error` holds the cap reason JSON. Parse it as
`DeadLetterReason`. The row copies the input, the triage tags, the
workflow type and the quota key of the run.

`SqliteRuntime::dead_letter(entry)` writes a dead letter of any task type,
as the Postgres `dlq::dead_letter_with_codecs` does. It takes the shared
`dlq_model::NewDeadLetterEntry`. The input is the stored form of its source
row, and the row keeps one envelope layer under the shared
`dlq_model::dead_letter_input` rule. An input that does not decode is kept
as it is. Each task here belongs to a run, so an entry with no run is
`DeadLetterRefused`.

| Method | What it does |
| --- | --- |
| `list_dead_letters(limit, owner)` | The newest rows first. `owner` filters by the triage owner. |
| `dead_letter_count()` | The number of stored rows. |
| `aggregate_dead_letters(params)` | The rows grouped by a dimension, with the shared grouping of the Postgres route. |
| `replay_dead_letter(id)` | Consumes the row of a `RUNNING` run. A run in any other state returns `WorkflowNotRunning`, as on Postgres. An `activity` row also puts its activity back on the queue, and returns the id of the new task. |
| `replay_dead_letter_batch(ids, spread_secs)` | Replays each row in its own transaction. A missing row is skipped. |
| `bulk_replay_dead_letters(filter)` | Replays each matching row, and reports each refused row in `failures`. |
| `discard_dead_letters_batch(ids)` and `bulk_discard_dead_letters(filter)` | Delete rows. A missing id is skipped. A dry run of a bulk filter deletes nothing. |
| `redrive_dead_letter(id, reason)` | Reopens a `FAILED` run, as the Postgres redrive does. |
| `redrive_dead_letters(filter, reason)` | Redrives each matching row, with the shared row cap and spread. |

A `SqliteReader` also reads `dead_letter(id)`, `count_bulk_filter_matches`
and `count_redrive_filter_matches`. The plugin reads each file with them
in slot mode, so a process that does not drive a file can count its rows.

A redrive appends `WorkflowRedriven` and moves the run back to `RUNNING`.
It clears the failure, the output, the close time and the pause record. The
deadline and the SLA start again from the redrive, and the breach flag
clears. A row of a `RUNNING` or `PAUSED` run is a skip, and the row goes. A
run in another state is refused, and so is a run with an erased input. A
spread redrive holds each run until its slot, through the start time of the
run. The redriven history replays on the core `WorkflowReplayer`.

The seal of a run with a dead letter keeps its open rows, because a redrive
can need them. It marks each pending task `FAILED` and holds each open timer.
A signal that the history does not hold yet stays staged, as on Postgres.
The redrive opens the rows that the history still waits for (issue #3095).
The activity of an `activity` row gets a new task with a fresh retry budget.
Each pending sibling activity gets its own row back, and each held timer
opens again. An activity that settled does not run again. Each task is due
at the slot of its run. The new task counts the starts of the old one in
`ActivityContext::earlier_starts`. The shared `dlq_model::redrive_plan` rule
picks the rows on both backends. Postgres also opens the closed workflow
task. Here the run row drives the workflow, so there is no such task. A run
that an older release sealed has no rows to open, because that release
deleted them.

The replay of an `activity` row follows the Postgres replay. The new task
runs the one scheduled activity of the name with no terminal event. The
shared `dlq_model::replayed_activity` rule finds it, as the Postgres worker
matches a task with no activity id at its claim. With no such activity, the
task would have no work, so the replay adds none. The Postgres claim drops
such a task. More than one such activity is `DeadLetterRefused`, because
the Postgres worker refuses that task. The task keeps the attempt cap of
the row, and takes its queue. The input is decoded once under the shared
`dlq_model::open_dead_letter_input` rule. A decoded input takes the column
form of the enqueue. An input that does not decode keeps its bytes, and no
codec sees it, so a codec that is down does not refuse the replay. A spread
replay makes each requeued task due at its slot. The slot is also the
`scheduled_at` anchor of the task, as on Postgres.

A `CALLBACK` dead letter belongs to a completion delivery, not to a run.
A replay or a redrive of one calls `redrive_completion_delivery` and never
touches the run. It returns the delivery id. A delivery that is not
`FAILED` is `DeadLetterRefused`, with the Postgres text. A spread replay or
redrive makes each delivery due at its slot.

The quota check counts the stored dead letters of a key against
`max_dead_letters`. `purge_terminal` deletes the dead letters of each run
that it removes, apart from a `CALLBACK` dead letter, as on Postgres. An
erasure tombstones the input of each dead letter of the run and of each
erased child, as on Postgres. The error text, the
attempts and the triage tags stay.

### Timers, mutex, local activities, timeout and retry (issue #2029)

These primitives work as on Postgres. Each one records the Postgres events,
so its history replays on the core `WorkflowReplayer`.

**Cancellable timers.** `ctx.start_timer(id, secs)` appends `TimerStarted`.
`TimerHandle::await_fire` arms the durable row once, so the deadline counts
from the first await. `cancel` deletes the unfired row and appends
`TimerCancelled`, and `await_fire` then returns `TimerOutcome::Cancelled`.
`reset` cancels and arms again. A cancelled id can arm a `ctx.timer` later.

**Workflow mutex.** `ctx.mutex(key).acquire()` queues the run for the key.
The first run in the queue gets a free key, with a new fencing `lock_seq`,
and the history gets `MutexGranted`. A run that waits returns
`RunState::WaitingMutex(key)`. The guard's release frees the key. A run that
ends, for any reason, releases every lock and queue place that it holds.

No step wakes a waiter. `run_until_idle` and `poll_once` drive it again, and
a release counts as progress, so `run_until_idle` makes one more pass. A held
lock survives a reopen. An acquire must be the only awaitable in its batch,
as on Postgres. Another awaitable beside it ends the run `FAILED`. A
cancellable timer await beside an acquire is bookkeeping, as on Postgres.
A run that waits for a key fires no timer. So `MutexGranted` comes before
each `TimerFired` of that run, and the replay of the grant holds.

**Local activities.** Register a `#[activity(local = true)]` fn as usual.
`ctx.execute_local_activity` then appends `LocalActivityScheduled` and runs
the body inline, after the decision commits. Each failed attempt appends
`LocalActivityFailed`. A retried attempt keeps its resolved backoff, a
`retry_after` hint or the policy delay, in `retry_delay_ms`, as on
Postgres. A Postgres cycle that a pause or a crash ends in the backoff
reads it, and waits only the rest. Success appends `LocalActivityCompleted`. A terminal
failure also appends `LocalActivityExhausted`. A crash resumes at the next
attempt. Some limits apply:

- The per-attempt budget is `start_to_close`, capped at 60 seconds. Under a
  Tokio runtime, an `#[activity]` body that runs past it is dropped, as on
  Postgres. A closure body cannot be stopped, so its budget is checked after
  it returns. The workflow deadline also bounds an attempt. An attempt that
  ends past it records no result, and the run ends `TIMED_OUT`.
- A backoff and a timeout round up to whole milliseconds.
- A retry backoff ends the cycle. A drive before its end returns
  `RunState::WaitingTimer`. Postgres sleeps inline instead. A pending cancel
  skips the wait, so the next attempt runs at once. So a signal can
  reach the run between two attempts. A signal handler that then issues a
  durable command shares a batch with the local activity, and the run ends
  `FAILED`.
- A local activity cannot share a batch with a durable awaitable, as on
  Postgres (issue #950). Such a batch ends the run `FAILED`. A batch with
  two local activities runs the first one. The second one runs on the next
  cycle, as on Postgres.

**Execution timeout.** `#[workflow(execution_timeout = "30s")]` stores a
deadline at start, from the runtime clock. Each cycle checks it first, and again after the body runs. The deadline
also bounds the activity drain and an update. A run
past it gets `WorkflowExecutionTimedOut`, ends `TIMED_OUT` with the error
`timeout: WorkflowExecution for <name>`, and loses its open rows and locks.
The drive returns `RunState::TimedOut(error)`. `ctx.deadline()` reports the
deadline. A continue-as-new successor and a retry count a new deadline from
their own start. A run that nothing drives times out at its next drive. A
signal or an update after the deadline gets `WorkflowNotRunning`.

A drive after the deadline seals the run before it reads new input. A timer
or a signal that came due before the deadline is then lost, if no drive ran
in between. Drive a run more often than its timeout to avoid this. Postgres
has the same race when its worker lags behind the timeout sweeper.

**Workflow SLA.** `#[workflow(sla = "2h")]` is a soft budget. A start
stores it, clamped to the execution timeout, and a deadline from the
runtime clock. A zero budget is no SLA. A continue-as-new successor, a
child, a retry and a reset count a new deadline from their own start, with
a clear flag. A cross-type successor takes the SLA of its new type. A pause
stops the SLA clock: a resume, a cancel or a terminate moves a deadline
that was still ahead at the pause by the pause span.

Each drive pass ends with one breach scan. It flags each run past its
deadline, records `harvest.workflow.sla_breached{workflow, queue}` once for
it with the queue of the run, and logs a warning. An open run compares the
deadline with the runtime clock. A closed run compares it with its close
time, so a run that closed late is flagged after the fact. A paused run is
not flagged. The scan ends no run, appends no event, and is no progress of
a pass. An open run with an SLA that has not breached is due one
millisecond after its deadline, so `next_wake_at` wakes a closed tenant for
the scan. Postgres runs the same scan in its timeout sweeper.

**Engine metrics.** `set_metrics` sets the recorder of the engine
catalogue, as the Postgres worker records it. A run records
`harvest.workflow.started` once, on its first drive, and its terminal
status when it ends. A decision that completes, fails or continues a run
also records its duration. A timeout seal, a cancel seal and a terminate
record the terminal status and no duration, as the Postgres timeout scan,
cancel route and terminate route do. A call that ends a run outside a cycle
records its terminal status at the call, because no cycle ends the run.
Such calls are a terminate, a cancel of a paused run, a schedule overlap
cleanup and a write that reaches a history cap. A pending cancel that ends
a run that no drive can advance records the `cancelled` terminal too, as
the Postgres cancel route does. A start that replaces a live prior records
the `cancelled` terminal of the prior. None of them records a duration or
a history size. The Postgres routes, the history ceiling scan and the
Postgres start record none either. A session acquire with an input that
is not a session id fails the run. Both backends record the `failed`
terminal for it, with no duration, and report its unfinished update
handlers. A parent-close cascade records the terminal of each detached
child that it closes: `cancelled` for `RequestCancel` and `terminated` for
`Terminate`. The Postgres cascade records the same, on one shard and
across shards. It reports the unfinished update handlers of the child
too. Each start path counts: a start, a
delayed start, a signal-with-start, an update-with-start, a child, a successor, a
fork, a reset, a rerun, a schedule run and a DAG run. Each start writes a
marker on the run row, and the first drive clears it before the body runs.
So a reopen of the file does not count the run again. A cancel in the
retry backoff and a passed deadline can end a run before its first drive.
That end clears the marker and records the start, so each terminal has its
start. A canary run clears its marker and records no start. Each activity
attempt of the inline drain records its duration and its attempt, with the
build label of the worker. A remote attempt records neither, as a later
paragraph states. Each failed attempt also records `harvest.activity.failed`, with
its error type and its `non_retryable` label. Each new timer records
`harvest.timer.started`. A continue-as-new also records
`harvest.workflow.continue_as_new`, and a failed run that schedules a retry
records `harvest.workflow.retries` once. Each activity and each child that
loses a race records its metrics after the commit of the cancel, through the
shared `telemetry::emit_race_loser_metrics`, as on Postgres. An activity
records one failed attempt with no duration and the error type `Error`, and
`harvest.activity.failed` counts it as non-retryable. A child records its
`cancelled` terminal. A child in another slot file gets a cancel request on
its row, and records no terminal here. A schedule records each run that it creates, and
each skip for a gate or a calendar. Each workflow metric names the queue
of its run, as the Postgres worker names the queue of its workflow task.
Each activity metric names the queue of its task. A local activity runs on
the workflow task of its run, so it names the queue of the run. Set the
recorder before the first drive, so that no start goes to the default
recorder.

Each signal that a cycle delivers into a history records
`harvest.signal.received{workflow, queue}` once, after the commit, as on
Postgres. A cycle that rolls back records nothing. The next cycle delivers
the signal again and records it then. An update records
`harvest.update.admitted{workflow, queue}` after the commit of its
admission. Its handler runs before that commit, so the same commit records
`harvest.update.completed` or `harvest.update.failed`, and
`harvest.update.duration`, through the shared rule of the Postgres worker.
Postgres measures that duration from the admission to a result in a later
cycle. Here both commit together, so the duration is zero. A body that runs
an admitted update in its own cycle records the result after the commit of
that cycle, as on Postgres. A validator refusal records
`harvest.update.rejected{workflow, name}`. Postgres counts only a refusal of
a declarative validator at its HTTP route. There an imperative validator
runs after the admission, so its refusal counts as a failed update. Here
each validator runs before the admission, so each refusal counts as
rejected. Each query records `harvest.query.duration{query.name, status}`
with the time of its handler, and a query that no handler serves records
nothing, as on Postgres. The runtime records it for each call of `query`,
so the HTTP route and a direct call count alike.

A cycle that ends a run whose history holds an admitted update with no
result records `harvest.workflow.unfinished_handlers{workflow, kind}` with
the kind `update`, through the shared rule. An update here commits its
result with its admission, so only a history that holds an admission
without its result can end so. A close outside a cycle checks the run too,
as on Postgres. Such closes are a cancel, a terminate, a seal at a passed
deadline, a schedule overlap cleanup, a close at a history cap and a
replacing start. Postgres also checks each child that a parent-close
cascade closes. Here a cascade checks nothing. A run that fails for a
session input that is not a session id is checked here. Postgres checks
no such run. A cycle that the
decision market runs for a remote worker records no
`harvest.signal.received` and no update result metric here. The scrape
recorder of the plugin renders none of these metrics on either backend.

Each quota refusal records `harvest.quota.rejected{workflow, resource}`
once, as on Postgres. A refused start, child, trigger start, outbox relay
and held start each count when their quota check refuses the run. The
count stays when the transaction rolls back, so each later retry that is
refused counts again. A continue-as-new successor and a workflow retry are
exempt from the quota, so they never count. A fork over the
`max_history_bytes` cap of its key does not count, on either backend. The
context of each activity attempt gets the recorder too. So `ctx.metrics()`
in an activity records on it, and so does an LLM budget refusal.

The pause, trigger and throttle metrics go through the shared rules of
`telemetry`, as on Postgres. A pause that changes a run records
`harvest.workflow.paused{workflow, queue}` after its commit. A resume that
changes it records `harvest.workflow.pause_duration`, and so does an
automatic resume at the pause ceiling. A repeat pause or resume records
nothing. A plugin activity pause or resume that changes a hold in any file
records `harvest_activity_pause_actions_total{activity, action}`. An
unregistered name records under `__unregistered__`. Each manual trigger
records `harvest.schedule.manual_trigger{schedule, outcome}` with the
Postgres outcome. An unknown schedule and an admission gate record no
outcome, as on Postgres. Each fire of a due slot records
`harvest.schedule.fire_attempts{schedule, outcome="claimed"}`. One writer
owns a file, so the outcome `lost_race` never applies here. Each start that
the start throttle holds records `harvest.workflow.start_throttled`: a
start, a retry that finds its held start, a schedule slot, a backfill slot
and a manual trigger. Each task that the claim moves to its next rate token
records `harvest.rate_limit.throttled{activity}` after the commit.

A remote start that finds no rate token records
`harvest.rate_limit.throttled{activity}` too, after the commit of its
deferral. So does a publish of the task market that defers a task. A
publish takes no token, so it defers a task only for a missing bucket that
no declared rate fills. An idle
pass counts `harvest.rate_limit.throttled` once for each activity with a due
`PENDING` task of a served queue whose bucket holds no token, as an idle
Postgres poll does. A deferral moves the run time of its task, so a pass
never counts one wait twice.

Each pass samples `harvest.rate_limit.tokens_available{key}` and
`harvest.rate_limit.refill_rate{key}` at most once per gauge interval of the
runtime clock, as the Postgres sampler does. The balance is the refill at
the clock of the pass, capped at the burst. A `dyn-rate:` or
`start-throttle:` key is no label. A file is one shard. The files of one
plugin process share a `RateGaugeBoard`, so a gauge sums the tokens of a key
over the files of the process and takes the largest refill rate, as the
Postgres sampler sums the shards. Each process records its own files only.

The lifecycle metrics go through the shared rules of `telemetry`, as on
Postgres. A saga unwind records `harvest.saga.compensated{workflow, queue}`
once, with the queue of the run. An unwind with a failed compensation also
records `harvest.saga.compensation_failed`. Each debounced admission records
`harvest.workflow.debounced{workflow}` after its commit. Both backends
count it at the engine admission. Postgres counts it in
`debounce::admit_debounced_start_recorded`, which its start route calls.
This runtime counts it in `admit_start`. So a direct call counts on both
backends. Each debounce fire that starts or finds its run records
`harvest.workflow.debounce_fired{workflow, queue}` and the exempt bypass
`harvest.admission.bypassed{producer="debounce"}` after its commit. Each
activity attempt that ends in a contained panic records
`harvest.activity.panic{activity, queue}` once, and so does each local
attempt. Each contained workflow panic records
`harvest.workflow.panic{workflow, queue}`: each strike under the panic
budget, and the strike that fails the run. A breaker that trips records
`harvest.activity.circuit.tripped`, and a breaker that closes records
`harvest.activity.circuit.closed`. Each task that an open `Defer` breaker
moves records `harvest.activity.circuit.deferred`. Each requeued retry
records `harvest.activity.retries{activity, queue}`, and so does a
heartbeat timeout that retries. A seal at the total deadline, a terminal
failure and a lost claim record no retry.

A cycle that completes, fails or continues a run records
`harvest.workflow.history_size{workflow}` with the event count of the
closed history, as a Postgres decision does. A canary records none. A seal
at a passed deadline and a cancel seal record none. The Postgres timeout
scan and cancel seal such a run outside a decision, and they record none. Postgres adds one event for its decision boundary when the
history policy turns boundaries on. Both backends take that reserve from
`WorkflowHistoryPolicy::decision_boundary_reserve`. This backend writes no
boundary, and its policy keeps them off, so the reserve here is zero. Each
offloaded payload field records
`harvest.payload.offloaded{payload.field, store.id}` on the recorder of
`set_metrics`. `set_payload_offloader` and `set_metrics` bind the
offloader to that recorder, as the Postgres builder gives its offloader the
recorder of the engine. A drive pass samples
`harvest.dlq.entries{shard}` at most once in each 15 seconds of the
runtime clock. That is the default interval of the Postgres sampler. The
first pass samples at once. The label `shard` is the slot of the file, or
`0`. A recorder that is off samples nothing, as on Postgres. The scrape
recorder of the plugin renders `harvest_dlq_entries` on both backends. It
renders none of the other metrics of this paragraph or the last one, on
either backend.

A decision that passes the workflow task budget records
`harvest.workflow.task_timeout{workflow, queue}`, as on Postgres. The
section on the workflow task timeout below gives the rule.

An activity task that the task market serves for a remote worker records
its metrics where its body runs, as a Postgres worker does. The serving
process records the attempt, its duration, `harvest.activity.failed`, a
contained `harvest.activity.panic`, each breaker transition and each
deferral. The driver records `harvest.activity.retries`, because its
finalize puts the task back. The section on the task market gives the
rule. A local activity of a decision that the market runs for a remote
worker records its panic with the queue of its run, as an inline local
activity does.

A synthetic canary probe records only the `harvest.canary.*` metrics, as on
Postgres. A completed probe records `harvest.canary.success` and its round
trip, from its start to the end of the cycle that completes it. A failed
probe and a probe past its deadline record `harvest.canary.failure`. A
cancelled or terminated probe records nothing. A probe records no duration,
no terminal status and no timeout. Each canary label `queue` is the probe
queue of the workflow name, and each label `shard` is `0`.

One record differs from Postgres. A run records its duration once, when it
ends, and Postgres records one sample for each executor cycle. A fork or a
reset whose carried history holds scheduled work records its start once on
both backends. The Postgres worker reads only the events after the fork or
reset marker, so the carried work of the source does not hide the start.
A dead-letter redrive records no second start on either backend. A redrive
here does not set the start marker again. The Postgres worker reads the
`WorkflowRedriven` event of the redrive as an earlier dispatch.
The upgrade of a file from before the marker sets it on each open run whose
history holds one event. So a run that the old runtime never drove counts
its start once.

**Workflow retry.** `#[workflow(retry = ..)]` freezes the policy at start.
A run that returns a retryable error ends `FAILED`. The same transaction then
starts a retry with the same input and the next attempt, and appends
`WorkflowRetryScheduled`. The retry has its own exec id as its `workflow_id`,
as on Postgres. It gets every signal of the failed run again. It waits for
its backoff: before then a drive returns `RunState::WaitingTimer`.
`successor(failed)` returns it. A panic, a replay divergence, a cap, a
timeout, a cancel and a non-retryable error never retry.

**The retry override.** A failure applies the retry fields of the
run-default override over the stored policy, as on Postgres:
`max_attempts`, `initial_interval` and `max_interval`. So a change reaches
the next failure of each run of the type, in flight or new. A retry stores
the policy of its source, never the effective one. So a clear restores the
code value at the next failure. A schedule policy wins over the override.
Its stored JSON holds the key `_harvest_retry_source` with the value
`schedule`, as on Postgres. A slot, a manual trigger, a backfill and a held
schedule start mark it, and a rerun keeps it. A row with no key is a type
policy, so an older file needs no change. A rerun refuses a stored policy
that does not decode, with the Postgres text.

**The SLA recompute.** `run_defaults::recompute_in_flight_sla` moves the SLA
of the open runs of a type, as its Postgres twin does on one shard. It moves
each `RUNNING` or `PAUSED` run that has not breached. It keeps the start
anchor and clamps the SLA to the run timeout. It works in batches. Each batch
reads the stored override first and stops when a newer change replaced the
SLA. A tenant file reads the override from the control file.

**The concurrency raise.** `run_defaults::raise_live_concurrency_limits`
raises the stored concurrency limit of the open runs of a type, as its
Postgres twin raises the live task rows of one shard. Each run stores the
limit of its type at its start, and the slot gate of a workflow task reads
it. The raise lifts each `RUNNING` or `PAUSED` run with a key whose limit is
below the target. It never lowers a limit. It works in batches, and each
batch reads the stored override first. The shared rule
`autumn_harvest::run_defaults::raised_concurrency_limit` gives the target.
A batch stops when a newer change replaced it. A tenant file reads the
override from the control file.

**The activity default overrides.** The control file holds
`harvest_activity_default_overrides`, with the Postgres columns and bounds.
`run_defaults::write_activity` stores a change with the rules of
`autumn_harvest::activity_defaults`, so both backends refuse the same value.
Each reload of the run-default cache loads both tables. A failed load keeps
its own map. Each schedule applies the override, as on Postgres: call site,
then override, then code. A typed call resolves its retry policy and its
`start_to_close` in the workflow context. The schedule resolves the other
values on the task row. A late registration resolves them at its first
claim. A scheduled activity keeps its stored values, and a local activity
keeps the values that its event froze. The plugin serves `GET` and `PATCH
/admin/activity-types/{activity_name}/defaults` on the control router, with
the Postgres bodies and audit rows.

**The `max_concurrent` override.** Each schedule stores the effective cap on
its task row, from the shared resolver
`RunDefaultsCache::effective_activity_cap` that the Postgres registry calls
too. An override applies only over a code cap. An engine activity and an
activity that shares its concurrency key with another one keep the code cap.
A run that a dead-letter replay or redrive puts back schedules its next task
under the current cap. `run_defaults::set_live_activity_caps` sets the cap of
each `PENDING` and `RUNNING` row of the activity, in batches. A pending task
then waits under the new cap. A running task runs on, and its retry waits
under the new cap. Each batch reads the stored override first and stops when
a newer change replaced the cap. One writer holds the file during a batch, so
the pass leaves no row unresolved. A tenant file reads the override from the
control file. The `PATCH` of the plugin runs the pass on the control file and
on each tenant file, then again at each settle wait, as on Postgres.

### Workflow task timeout (issue #494)

Each decision gets a wall-clock budget, as on a Postgres worker.
`SqliteRuntime::set_workflow_task_timeout` sets it, as
`WorkerConfig::workflow_task_timeout` does. `Duration::ZERO` turns it off.
`set_poison_pill_threshold` sets the strikes that fail a run, as
`WorkerConfig::poison_pill_threshold` does. Both defaults are the
defaults of `WorkerConfig`. The rules are in
`autumn_harvest::workflow_task_timeout`, which the Postgres worker calls
too:

- The budget rises to at least the local activity cap of 60 seconds.
- A decision past the budget is cut off. The drive drops the body and
  writes nothing, so the run stays `RUNNING`. The drive returns
  `SqliteError::WorkflowTaskTimedOut`, and the next drive decides again.
- Each cut records `harvest.workflow.task_timeout{workflow, queue}` and adds
  one strike to the run. A decision within the budget clears them.
- The cut that reaches the threshold fails the run. The run gets
  `WorkflowFailed` and a dead letter, which hold the JSON of
  `DeadLetterReason::WorkflowTaskTimeout`. The end records the terminal of
  the run, and no duration, as a Postgres quarantine does. A canary probe
  records a canary failure instead.
- A threshold of `0` or less never fails a run.

Three parts differ from Postgres, because this runtime decides in process.
The budget bounds the poll of the workflow body. The writes of a decision
are synchronous on this backend, so no budget can cut them. On Postgres
the budget also bounds the database writes of the decision. A local
activity runs after its decision commits, under its own cap, so the budget
does not bound it. The cap of a local activity is fixed at 60 seconds,
because this runtime has no `max_local_activity_start_to_close` setting.

The SQLite plugin passes `WorkerConfig::workflow_task_timeout` and
`poison_pill_threshold` to each runtime that it opens: each slot file,
tenant file and control file, a front, and the decider of the task market.

A decision that the task market runs for another process keeps the same
rules. The budget runs in two places:

- The driver publishes its effective budget with the decision. The decider
  bounds the poll of the body with it, on its own clock. So one
  configuration governs each decision of a run, and the time in the market
  and on the network never counts. A decision of an older driver carries no
  budget, and the decider applies its own. A cut verdict holds no command.
- The serving process beats the claim of the decision every 5 seconds.
  The beat runs beside the poll of the decision, in the same task. So a
  slow or hung beat write never pauses the body and takes no time from its
  budget. The driver cuts a claim that shows no beat for twice the budget,
  on its own clock. So a decider whose thread blocks cannot hold a run for
  ever. Each beat starts the window again, so a slow verdict of a live
  decider is never cut. The withdraw of the claim comes first, so a
  late verdict of that claim changes nothing.

The driver settles each cut with the rule of an inline cut. The cut adds
one strike and records `harvest.workflow.task_timeout` with the name and
the queue of the run. At the threshold the run fails with its dead letter,
and the end records the terminal of the run and no duration. A verdict
within the budget clears the strikes. `SqliteRuntime::apply_remote_decision`
and `cut_stalled_remote_decision` return `SqliteError::WorkflowTaskTimedOut`
for a cut under the threshold, as a drive does.

### Schedules, retention and the append-only guard (issue #2031)

**Schedules.** `upsert_schedule` stores a core `WorkflowSchedule` in
`harvest_schedules`. The workflow name is the key, as on Postgres. Each
`poll_once` pass fires the due schedules, then drives the fleet, so a new run
starts in the same pass. `run_until_idle` and `poll_once_as_of` fire too.
`run_until_blocked` drives one run and fires nothing.

```rust,ignore
use autumn_harvest::policy::{Schedule, WorkflowSchedule};

rt.register_workflow(&nightly_info());
// Safe on every open: the same spec keeps its next slot and its pause.
rt.upsert_schedule(
    &WorkflowSchedule::new("nightly", Schedule::Cron("0 3 * * *".into()))
        .with_input(serde_json::json!({ "full": true })),
)?;
loop {
    rt.poll_once().await?;
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
}
```

- The slot arithmetic is the core `schedule_plan` module. The Postgres
  scheduler calls it too, so both backends compute the same slots.
- One transaction checks the overlap, starts the run and moves the slot. A
  crash cannot start a slot twice. The run of a slot has the `workflow_id`
  `sched:<workflow>:<slot seconds>`.
- Catch-up follows `catchup_policy`, as on Postgres. `SkipAll` fires one
  run after a gap, then counts its next slot from now. `MostRecent` fires
  the last missed slot. `Window` fires the missed slots inside its window,
  and `Unbounded` fires each missed slot. The schedule and the decision
  log record the slots that a plan drops.
- `Skip` drops a slot while `max_active_runs` runs are active. A
  `RUNNING` run counts when its type or its schedule is the schedule
  name, as on Postgres (issue #2951). So a run that `start_workflow`
  started counts. A continue-as-new or retry successor counts. A run past its
  deadline, or with a pending cancel, does not: Postgres has already ended
  it. `AllowAll` starts a run for every slot.
- `BufferOne` and `BufferAll` keep a slot that has no room. The next pass
  starts it once a run ends. `BufferAll` keeps at most `buffer_all_max`
  slots. `CancelOther` asks the oldest run to cancel, and `TerminateOther`
  ends it at once. Then the slot starts. A run that a manual trigger
  started is never a target, as on Postgres.
- `jitter` delays each fire by a stable offset inside its window, as on
  Postgres. A five-field cron gets 10 s by default. The offset seed is the
  schedule id of this backend, so a slot gets another offset than on
  Postgres.
- A `calendar` filters the fire dates, and `skip_policy` says what a fire
  on an excluded date does. Each open adds the missing built-in calendars
  `weekends-off`, `us-federal-holidays` and `nyse`.
- `end_at` and `max_runs` end the schedule. An upsert with wider bounds
  opens it again. A manual trigger spends a slot of `max_runs`, held or
  not. Past either bound, `trigger_schedule` returns `Exhausted` and starts
  no run, as on Postgres.
- `consecutive_failure_limit` pauses the schedule after that many failed
  runs in a row. A completed run resets the count. `resume_schedule`
  clears the pause.
- The schedule `retry_policy` wins over the type policy for each of its
  runs. A manual trigger run takes it too.
- A schedule whose `dag_name` is not registered parks. It records a
  `dag_not_registered` decision and fires no more, as on Postgres.
- `schedule_decisions` reads the decision log, newest first. The reason
  codes are the Postgres codes.
- Each run of a schedule records its origin, `scheduled`, `backfill` or
  `manual_trigger`, and the slot it fired for, as on Postgres. A
  continue-as-new and a retry keep both. `schedule_runs` lists the runs,
  newest slot first, with the Postgres filters and keyset cursor.
  `schedule_run_summary` counts the `scheduled` runs by state. Only a
  `scheduled` run counts against the failure limit.
- `backfill_schedule` starts the runs of planned past slots, as the
  Postgres backfill route does. The caller plans the slots. Each slot
  passes the run budget, the run limit and the start throttle, in the
  Postgres order. A slot with a run in any state is skipped. A dry run
  starts nothing. Each backfill adds one row to the backfill log, and
  `last_backfills` reads the newest row of each schedule.
- `set_schedule_override` stores an operator override. It wins over the
  code value and survives a reopen. It can set each field that a Postgres
  override sets, `queue_name` included. A JSON `null` on a nullable
  field, such as `calendar` or `max_runs`, clears the code value. The stored
  jitter is whole seconds, as on Postgres. `clear_schedule_override`
  restores the code value.
- An upsert or an override keeps the buffered slots only under a buffer
  policy with the same spec. It keeps the oldest slots up to the new cap,
  as the Postgres update does.
- `run_until_idle` fires on its first pass only. So a slow pass cannot meet
  new slots without end. The next call fires them.
- `pause_schedule` stops the fires. `resume_schedule` counts the next slot
  from now, so the missed slots do not fire. `delete_schedule` removes the
  row, and the runs keep running. `list_schedules` reads every row.
- A schedule that cannot fire keeps its slot due. An unregistered workflow
  or a damaged row only logs a warning, so it cannot stop the fleet. The
  slot of an unregistered workflow fires once the app registers it.
  Register each workflow before you poll, or call `delete_schedule` when
  you remove one. Any other fire error, such as a failed write, is
  returned after the pass, as a run's error is.
- `execution_timeout` and `chain_execution_timeout` are accepted and
  inert, as on Postgres. A run takes the deadlines of its type.
- `queue_name` is the queue of each run of the schedule, as on Postgres. A
  backfill and a trigger take it too. A `dag_name` fires a registered DAG
  ([§9b](#9b-dags)).
- `all_writable_shards` is accepted. One file is one writable shard, so it
  holds one row and fires once each slot. In slot mode the plugin puts a
  row on each slot file. See
  [Schedules in slot mode](sqlite-plugin.md#schedules-in-slot-mode).

**Retention.** `purge_terminal(older_than)` removes each terminal run closed
more than `older_than` ago, with its events, tasks, timers, signals,
activity attempts and cost ledger rows. It returns the number of runs removed. It works in batches
of 256 runs, one short transaction each. Indexes on `closed_at` and on each
table's `exec_id` keep each batch a set of seeks. A damaged row is skipped.
`PurgePolicy::batch_size` sets another transaction size for `purge_with`.
A size of zero counts as one. `PurgePolicy::run_limit` stops a call after
it reads that many candidate runs. The SQLite plugin sets the run limit from
`RetentionConfig::batch_size`, so one pass reads at most `batch_size`
candidates, as one Postgres tick does on each shard. The next pass starts
where the pass before stopped. Each transaction keeps at most 256 runs, so a
large `batch_size` never makes a long write.

- A `RUNNING` run is never removed.
- Only the close time counts, as on Postgres. So an old run of a chain goes
  even while the newest run of the chain runs. Its `successor` is then
  `ExecutionNotFound`, and a keyed signal that it received no longer
  dedupes a retry.
- A run closed before issue #2027 has no close time, so it stays.
- A run under an active legal hold stays, as on Postgres. A hold is active
  when it is set and its end, if any, is after the purge time.
- The window counts on the real clock, because a terminal write stamps
  `closed_at` from the real clock.
- A purged id is gone. A later start with its `workflow_id` creates a fresh
  run, as after a Postgres retention sweep.
- The purge frees pages for reuse, so the file stops growing. It does not
  shrink. Run `VACUUM` to shrink it.
- The completion callback rows follow the Postgres purge. A `DELIVERED`
  delivery goes with its run. A pending, claimed or `FAILED` delivery
  stays for its retry or its redrive, and so does its `CALLBACK` dead
  letter. Each other dead letter of the run goes. Each real call of
  `purge_terminal`, `purge_with` and `purge_with_archiver` first deletes
  each `DELIVERED` delivery whose run is gone, as each Postgres tick does.
  `PurgeReport::reclaimed_deliveries` counts them. A dry run deletes none.
- `PurgePolicy::batch_limit` bounds the batches of one `purge_with` call.
  A call that stops early names its position in `PurgeReport::next_cursor`.
  `PurgePolicy::resume_from` starts the next call there, as the Postgres
  tick starts at its scan cursor. A kept run moves the cursor too, so runs
  that open recorded forks read cannot fill each call. A complete call
  clears the cursor, and the next pass starts at the oldest run.
- `PurgePolicy::tenant_age` sets the age of each run of one tenant, as
  `RetentionConfig::tenant_overrides` does on Postgres. A tenant age wins
  over `override_age` and `max_age`. Each tenant age runs its own pass
  first. A run with no tenant takes the type and global ages.
- `purge_with_archiver` ships each run to a core `HistoryArchiver` before
  it removes the run, as the Postgres tick does. The document keeps the
  stored form of each payload, so a codec keeps it ciphertext. An offloaded
  payload is inflated first. A failed or a timed-out archive keeps the run
  and stops the call with `PurgeReport::archive_failed`. A dry run archives
  nothing. The runtime stays synchronous, so the call splits into three
  steps that a host can run apart: `select_archive_batch` reads a batch with
  its histories, `ArchiveBatch::archive` ships it and holds no connection,
  and `commit_archive_batch` removes each archived run that is still a
  candidate. A hold, an open recorded fork or a redrive that lands between
  the steps keeps the run.

**The summary tier.** `PurgePolicy::summary` takes the core
`SummaryPolicy`. A purge with it demotes each removed run into a row of
`harvest_execution_summaries`, as on Postgres. The transaction of the
delete writes the row, so a run never goes without its summary. The row
keeps the identity, the state, the start and close times, the duration, the
search attributes and the parent of the run. A policy that captures the
payload also keeps the result and the error, under the core byte caps. An
offloaded result becomes the `offloaded` marker. A dry run writes no row.
`PurgeReport::summarized` counts the rows.

- `purge_expired_summaries` removes the rows that closed before the summary
  age, and records `harvest.retention.summary_deleted` for each type. An
  unbounded policy keeps every row.
- The same call then deletes each completion trigger fires row older than
  the summary age, as the Postgres summary GC does. A fire stays while its
  source run row or its outbox row exists. A dry run deletes no fire.
  Both GC passes delete 256 rows in each write transaction.
  `purge_expired_summaries_in_batches` takes another batch size, as the
  Postgres GC takes `RetentionConfig::batch_size`. The SQLite plugin passes
  `batch_size`, so both backends use the same batch.
- `SqliteReader::list_summaries` lists the rows with the Postgres
  `SummaryQuery`: the filters, the order and the keyset cursor.
- A file has one residence, so a row has no residence history. Postgres
  keeps one for a run that a shard rebalance moved.
- The row copies the run row, which holds plain values on this backend. So
  a captured result is plain too. The Postgres row copies the encoded
  column of its run.

**Triage tags and legal holds.** `annotate_workflow` sets, changes or
clears the `owner`, `severity` and note of a run. It takes the shared
`TriagePatch` and its merge rule, so the outcome names the same changed
fields as on Postgres. `set_legal_hold` and `release_legal_hold` follow the
Postgres rules. A set over an active hold keeps its provenance, and a release
reports whether a hold was set. Each write changes the run row only. None
appends an event, so a history replays as before. `describe` reads the
tags and the hold, and a listing filters on `owner`, `severity` and an
active hold.

**The append-only guard.** Two triggers keep `harvest_events` append-only, as
the Postgres trigger of issue #1817 does. The first keeps the Postgres rules
for each `UPDATE`. Only `event_json` changes, and only while a sanctioned
writer holds a row in `harvest_event_rewrite_sanction`. The `type` key never
changes, and no other column changes. The erasure is the one writer that
holds a sanction. The second trigger refuses an `INSERT` over a stored
`(exec_id, seq)`, so `INSERT OR REPLACE` cannot rewrite an event. `DELETE`
stays open for retention. A writer adds its sanction row in its transaction
and deletes it before the commit. Each open deletes a row that a crash left.
The schema creates both triggers on every open, so an older file gains the
guard. A test fixture that must damage an event calls
`autumn_harvest_sqlite::append_only::with_guard_off`. Production code must
not call it.

**PII erasure.** `SqliteRuntime::erase_workflow_payloads` erases a terminal
run, as the Postgres `erase_workflow_payloads` does. It tombstones each
payload field of the stored events, and keeps the event type, the order and
the count. It tombstones the payload columns of the run row, the signals and
the entity state snapshot that the run wrote last. It deletes the log lines
and the cost ledger rows. It also tombstones the activity input and the last
heartbeat checkpoint of each task row, and the output of each successful
attempt row. A task that sent no heartbeat keeps its empty checkpoint. This
backend keeps a finished task row until the run is purged. A second
erasure writes no task row or attempt row again. The Postgres erasure
tombstones the input, the checkpoint and the output of each task queue row
of the run and of each erased child. That output holds the activity result,
and the workflow task holds a copy of the run output. The erasure also
tombstones the input of each external activity handoff, in every state. It
destroys the write ledger digest key of each erased run and leaves a marker.
It tombstones the input of each dead letter of the run. A history cap writes
that row with a copy of the run input. It tombstones the payload of each
completion delivery of the run, and keeps its state, its attempt and its
due time, as on Postgres. A pending delivery then posts the tombstone. A
purge keeps a delivery that is not `DELIVERED` and its `CALLBACK` dead
letter, so an erasure of a purged run tombstones both too.
It deletes each completion-trigger start of the run that waits in the
outbox, and the fires row of that pair records `source_erased`, as on
Postgres. So the relay never starts the target from the erased output.
The erasure then reaches each trigger target that the run started, as on
Postgres. A fires row with no outcome names a started target. The cascade
also probes the key of a `source_erased` fire, as on Postgres. A fires row
with no target type takes the type of its trigger row. Each run of
the key `completion-trigger-{trigger}-{source}` in the tenant of the source
takes the gates and the cascade of a child. A summary of that key is
erased too. A summary-only source keeps no tenant. With no run of the key
linked to it, a failure names the key, and no run of it changes. A target that is not terminal, or under an active hold, is in
`skipped_trigger_targets`. Each target runs in its own savepoint, so a
target whose erasure fails is in `failures`, and the source still erases.
The cascade follows a chain of triggers and stops on a cycle. A target
starts in the file of its source. A fires row that names another slot is
listed by `erase_workflow_payloads_in_fleet`, and the plugin erases that
target in its own slot file. `erase_workflow_payloads` has no fleet, so it
reports such a target as a failure that names the source.
A child in another slot file is listed in the same way. Its relay row
names it until the relay delivers its result and deletes the row. The
history of the parent names it after that, because the history is
append-only and the child id is not a payload field. The plugin erases each
listed child in its own file with `erase_cross_slot_child`, through the
front of another host when that host drives the file.
`erase_workflow_payloads` reports such a child as a failure that names the
child. So the erasure never omits a child, whether or not its result was
delivered.
A summarized run keeps no marker, as on Postgres. `list_external_handoffs` then serves the tombstone.
The Postgres handoff row holds no input, so its event scrub covers it. A run
that is not terminal, or that is under an active legal hold, is refused with
the Postgres text. The cascade erases each terminal child. A child that is not
terminal, or under an active hold, is a skip, not a failure. A run that only
a summary keeps is erased too, as on Postgres. The erasure tombstones the
result and the search attributes of the summary, and keeps the error. The
cascade reaches a summarized child. One transaction
holds every gate read and every scrub. `POST /workflows/{id}/erase-payloads`
serves it on the plugin. The erasure hooks of the core take a Postgres
connection, so this backend runs none.

**The write ledger tables (issue #3072).** Each open adds
`harvest_write_ledger`, `harvest_write_ledger_keys` and
`harvest_write_ledger_cursor`, as the Postgres migration
`20261214173135_harvest_write_ledger` does. The columns, checks and guards
match Postgres. A guard refuses each `UPDATE` of a ledger row but the one
stamp of the export claim, each `UPDATE` of a key row, and a cursor that
moves back. Guards also refuse `INSERT OR REPLACE` over a stored row.
`autumn_harvest_sqlite::write_ledger` holds the store, with the functions of
its Postgres twin. `destroy_key` is the call that an erase makes.

**The write ledger writer (issue #3073).** `SqliteRuntime::set_write_ledger`
is the opt-in switch, the twin of `HarvestBuilder::write_ledger`. The
plugin passes the builder config to it. With the switch on, the completion
transaction of an attempt and of a local activity stores the entries that
the attempt staged, with keyed digests. A run that does not opt in writes
no row. A terminal timeout or a cancel records no row yet, as on Postgres.

**The write ledger key destroy (issue #3075).** An erasure destroys the
digest key of each run that it erases, each child run included, as the
Postgres erasure does. `SqliteRuntime::destroy_write_ledger_key` gives the
same step on its own. It deletes the sealed key and leaves a marker with no key material, so a
later attempt of the run records no digest. No ledger row changes, so the
keyed chain still verifies. The delete runs with `secure_delete` on, so the
live file and the root cannot recompute an old digest. A WAL frame, a fleet
replica or a backup from before the call keeps the sealed key until that
copy expires, and a fleet restore to an earlier time brings the key back.
Under `HarvestPlugin`, `HarvestSqlite::destroy_write_ledger_key` runs it on
the driver task. A retention purge deletes the key with the run, as
Postgres retention does. A fleet delete removes the file, so the key goes
with it.

**The write ledger export (issue #3074).** With an export in the switch,
the rows stream to a `WriteLedgerSink` under a dense seq and a keyed chain,
as on Postgres. Each file draws a random shard once, when it is created,
so a file that a fleet creates again never repeats a `(stream, shard, seq)`
key. One live cursor exports a file. A new stream id waits until
`retire_write_ledger_cursor` retires the old one. The claim runs under
`BEGIN IMMEDIATE`, so it stamps each row once. An embedded app calls
`SqliteRuntime::export_write_ledger_once` on its own cadence, and
`verify_write_ledger_chain` checks the chain. The plugin runs a pump at the
driver tick: the claim and the apply run on the driver, and the delivery on
a task of its own. The plugin sends the backlog of a woken tenant file
before it closes the file, and a file that closes with a backlog records a
wake. Each fleet tenant file streams under its own stream id,
`harvest_write_ledger:tenant:<id>`. A tenant id over 36 bytes does not fit
one, so that file is not streamed.
[The write ledger](audit-export.md#the-write-ledger-of-agent-writes-epic-2972)
section of the audit export guide has the switch, the fields, the OCSF
shape, the keyed digests, the chain and the erasure rule. They are the
same on both backends.

**The audit export is not the write ledger.** This backend streams both.
The two streams share no seq and no chain. The audit export streams
`harvest_audit_log`, as on Postgres
([the audit export guide](audit-export.md)). `HarvestBuilder::audit_export`
and the `audit_export_*` options set it, and `HarvestPlugin::audit_export`
passes them through. A bad webhook, a webhook with no secret and a short
chain key fail the build, as `try_build` does on Postgres.

The token and audit store of the control file holds the cursor and the
purge watermark. One file is one shard, so the exporter streams shard `0`.
A claim stamps the next seq on each row with none, links each row into the
keyed chain, and leases the batch. Each claim and each apply runs in one
`BEGIN IMMEDIATE` turn, which takes the place of the Postgres row lock. The
plugin runs the exporter at the driver tick. Each turn reads the process
config, as the Postgres scanner does on each tick. So a sink set with
`set_global_audit_export_config` gets the backlog, and a cleared config
sends nothing. The delivery, the signature,
the sink fence and the outcome rule are the core ones, so a batch has the
same bytes and headers on both backends.

A trigger lets the exporter stamp a row once. It refuses each other
change. The retention purge keeps each row that a live export still owes,
and each decommission and reactivate row, as on Postgres. The four routes
`GET /admin/audit-export` and `POST /admin/audit-export/{redrive,
decommission, reactivate}` keep the Postgres bodies, status codes and audit
rows. A shard other than `0` is not configured, so a move on it answers
`503`.

---

## 8. Signals, queries and updates

Deliver a signal from outside with `send_signal`. Read it inside the workflow
with any signal API.

```rust
// Inside the workflow — block until the signal arrives:
let approved: bool = ctx.receive_signal("approve").await.map_err(|e| e.to_string())?;
// (or the untyped `ctx.wait_for_signal("approve")` returning a serde_json::Value)

// From outside — stage the signal, then drive the run forward:
rt.send_signal(exec, "approve", serde_json::json!(true))?;
rt.run_until_blocked(exec).await?;
```

Each drive appends every staged signal to history (as `SignalReceived`)
before the workflow runs, in arrival order. Postgres does the same at task
preparation. So every signal API works here:

- the blocking waits `wait_for_signal` / `receive_signal`;
- the non-blocking reads `drain_signals` / `try_receive_signal`;
- push handlers (`register_signal_handler`), also with `await_condition`;
- the signal-or-deadline waits `wait_for_signal_timeout` /
  `receive_signal_timeout`. They race the signal against a durable deadline
  timer, and arrival time decides the winner.

A push handler runs at the next durable call (a timer, an activity or a signal
read) after it registers. Put such a call between the registration and a read
of its state. A run parked on `await_condition` emits no command, so a drive
before the signal returns `SqliteError::Stuck`. `poll_once` and
`run_until_idle` report it as a per-execution error and still drive the other
runs. The run stays `RUNNING`. Drive it again after `send_signal`.

The history caps bound this ingest. A drive reads staged signals only up to
the room the caps leave. A signal flood thus fails the run at the cap, as on
Postgres, and never loads past it into memory.

A signal that the workflow never reads also reaches history. The strict core
`WorkflowReplayer` then reports `NonDeterminismDetected(EarlyCompletion)`, as
for a Postgres history. A signal that lost a deadline race is exempt. A file
from an earlier release can hold signals staged for a name that the run never
awaited. The first drive after the upgrade appends them to history.

`send_signal` validates the target at the boundary: an unknown execution is
`SqliteError::ExecutionNotFound` and a terminal one is
`SqliteError::WorkflowNotRunning`, so a wakeup no drive could ever consume is
rejected rather than silently lost.

### Keyed signals, signals by workflow id, signal-with-start (issue #2028)

A webhook can deliver the same event twice. Give the signal an idempotency
key, and the run gets it once:

```rust,ignore
// `true`: staged. `false`: this run already holds the key.
let staged = rt.send_signal_idempotent(exec, "approve", json!(true), Some("hook-42"))?;
```

- A partial unique index on `harvest_signals (exec_id, idempotency_key)`
  enforces the key.
- The key probe runs before the state check. A retry after the run ends
  returns `Ok(false)`, not an error, as on Postgres.
- A seal (cancel, terminate, failure, replace) keeps a keyed row, so its key
  still dedupes. Unkeyed rows are deleted, as before.
- The key is scoped to the run that holds the row. A continue-as-new moves an
  undelivered row to the successor. A retry to the old `exec` then returns
  `SqliteError::WorkflowNotRunning`. Use `send_signal_by_workflow_id` for a
  key that spans the chain.
- An empty key is no key, on every path. A normal signal cannot use a
  `harvest.promise:` key. That is `SqliteError::InvalidSignal`.

Signal a run by its business id:

```rust,ignore
let delivery = rt.send_signal_by_workflow_id("order", "order-7", "approve", json!(true), None)?;
// delivery.exec_id is the run that holds the signal.
```

- The call picks the `RUNNING` run of the `(workflow_name, workflow_id)`
  key. A continue-as-new successor keeps the key, so the call reaches it.
- With no running run, the newest run is terminal, and the call returns
  `SqliteError::WorkflowNotRunning`. With no run at all, it returns
  `SqliteError::WorkflowIdNotFound`. A blank id is
  `SqliteError::BlankWorkflowId`.
- The checks run in this order: the blank id, the key rules, the chain key
  probe, the run lookup, then the run state and the payload cap. Postgres
  reports these outcomes as `ByIdSignalOutcome` values. This backend returns
  errors.
- A key that the chain already holds returns `delivered: false`, with the
  `exec_id` of the run that holds it.

Start a run and signal it, or signal the run that exists:

```rust,ignore
let out = rt.signal_with_start(SignalWithStart {
    workflow_name: "order",
    workflow_id: "order-7",
    input: json!({ "sku": "A1" }),
    reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
    signal_name: "approve",
    signal_payload: json!(true),
    idempotency_key: Some("hook-42"),
})?;
// out.started_fresh, out.signal_delivered
```

One transaction holds the key probe, the start decision, any start or
replace, and the signal stage. An error rolls back all of them. The next
drive appends the signal before the body runs.

| Prior state | `AllowDuplicate` | `RejectDuplicate` | `AllowDuplicateFailedOnly` | `TerminateIfRunning` |
|---|---|---|---|---|
| none | start + signal | start + signal | start + signal | start + signal |
| `RUNNING` | signal | `AlreadyExists` | signal | cancel + start + signal |
| `COMPLETED` / `FAILED` / `CANCELLED` | start + signal | `AlreadyExists` | start + signal | start + signal |
| `TERMINATED` / `CONTINUED_AS_NEW` | start + signal | start + signal | start + signal | start + signal |

A terminal prior is the difference from the plain start matrix in
[§6](#6-starting-a-workflow). A signal cannot land on a terminal run, so
the call starts a fresh run, as on Postgres. The fresh run seals the prior
`CONTINUED_AS_NEW`.

- A `RUNNING` run with a pending cooperative cancel counts as `CANCELLED`.
  The next drive ends it, so a signal cannot act there. Postgres sets
  `CANCELLED` at once, so its matrix gives the same result.
- A replace seals every active run of the key, as `TerminateIfRunning` does.
- The input cap applies only when the call starts a run. An attach ignores
  the input, as on Postgres.
- The new calls stamp the arrival time from the wall clock, as `send_signal`
  does.
- A cancelled `RUNNING` prior gets `WorkflowCancelled` with the reason
  `"terminated by signal-with-start"`, the Postgres text.
- After a replace, `outcome(prior)` returns
  `ExecutionOutcome::Terminated("CONTINUED_AS_NEW")`, as for a plain-start
  replace. Postgres still reports the prior's own outcome. Read the result of
  a replaced `COMPLETED` prior from the last event of `load_history(prior)`.

Both `send_signal_by_workflow_id` and `signal_with_start` dedupe a key
across every run of the key, in any state. A retry after a continue-as-new,
or after the first run ends, stages nothing and starts nothing. A promise key
dedupes per run only, as on Postgres.

### Update-with-start

`update_with_start` starts a run and admits one update, or admits it to the
run that exists. The reuse matrix is the signal-with-start matrix above. A
`PAUSED` prior refuses the update with `WorkflowPaused`, as on Postgres. A
replace cancels a `RUNNING` prior with the plain-start reason, as the
Postgres update-with-start does.

- The handler runs in the call, as `update` does. The outcome carries its
  result.
- A fresh start and its update commit in one transaction. A refused update,
  such as a validator rejection or an unknown handler, rolls the start back.
- With an idempotency key, a retry finds the first admission of the update
  id in the runs of the key. It answers that admission and its result, and
  writes nothing. Derive the update id from the key, as the HTTP route does.
- A fresh start of a workflow with a debounce, a throttle or a batch is
  refused with `DeferrableStart`. The Postgres HTTP route refuses only a
  debounce. An attach creates no run, so it passes.

### Queries (issue #2022)

Read a run's state with `query`. It calls a handler that
`ctx.register_query` registered, and it writes nothing.

```rust
// Inside the workflow — expose state:
let stage = Arc::new(Mutex::new("started"));
let read = Arc::clone(&stage);
ctx.register_query("stage", move || serde_json::json!(*read.lock().unwrap()));

// From outside — read it:
let stage = rt.query(exec, "stage", serde_json::Value::Null).await?;
```

`query` loads the history and replays the run to its frontier. It then calls
the handler. It appends no event, changes no row, delivers no staged signal,
fires no timer and runs no activity body.

- A running run answers with the state at its frontier: the first command
  that the history does not record. The replay does not know a query that
  the workflow registers past that point.
- A running run with a pending `cancel` replays with that reason, so
  `ctx.cancellation_reason()` reads as it does on the next drive.
- A terminal run answers with the state at its recorded end.
- The call reads the rows immediately. The returned future borrows nothing,
  so it can go to `tokio::spawn`. A later `set_query_timeout` does not change
  it.

> The replay runs workflow code, as a drive does. Code past the last recorded
> event runs again in each query, a `ctx.side_effect` closure included. Keep
> that code free of external effects. Put an external effect in an activity.

A declarative `#[query(workflow = "...")]` handler works too (issue #2468).
Register it with `register_query`. It serves only runs of its workflow. A
handler that the body registers with the same name wins, as on Postgres.

```rust
#[query(workflow = "order")]
fn phase(ctx: &WorkflowContext) -> Result<String, String> {
    Ok(ctx.workflow_id().to_owned())
}

for info in queries![phase] {
    rt.register_query(&info);
}
```

The future resolves to one of these errors:

| Error | Cause |
|---|---|
| `ExecutionNotFound` | The execution id is unknown. |
| `UnknownWorkflow` | The run's workflow is not registered in this runtime. |
| `QueryNotFound` | The replay registered no handler with this name. |
| `QueryFailed` | The handler returned `Err`. |
| `QueryPanicked` | The handler panicked, or the workflow panicked during the replay of a running run. |
| `QueryTimedOut` | The replay passed the query timeout. The default is 5 s. Set it with `set_query_timeout`. The timeout holds only while the replay yields. |
| `NonDeterministic` | The workflow code changed, so the replay of a running run diverges. The drive blocks the run with a backoff and returns this error. |
| `QueryUnavailable` | A terminal run cannot give a stable answer. The workflow code changed, the replay panicked, or a seal for an unsupported feature or a history cap left side effects unrecorded. |
| Other variants | A row cannot be read. |

### Updates (issue #2025)

An update is a request with a result. Register the handler in the workflow
body, or register a declarative `#[update]` with `register_update`.

```rust
// Inside the workflow — register the handler before the first wait:
ctx.register_update_handler(
    "quote",
    |input| if input.as_i64() > Some(0) { Ok(()) } else { Err("must be positive".into()) },
    |input| async move { Ok(serde_json::json!({ "price": input })) },
);

// Or register a declarative `#[update(workflow = "...")]` handler:
// rt.register_update(&quote_info());

// From outside — run the update and get its result:
let result = rt.update(exec, "quote", serde_json::json!(5)).await?;
```

`update` replays the run to rebuild its handlers. A run of a build that the
worker build of the runtime may not run refuses the update with
`SqliteError::UpdateBuildIncompatible`, and writes no event. The handler would
run the code of the wrong build. A Postgres update runs in a workflow task, which
only a worker of a compatible build claims. Then the arg schema runs. A
violation is `SqliteError::UpdateInputInvalid`. The validator runs next. A
rejection is `SqliteError::UpdateRejected`. Neither writes an event.

The handler then runs. One transaction appends `UpdateAdmitted` and then
`UpdateCompleted`. If the handler returns an error or panics, the transaction
appends `UpdateFailed` instead, and the call returns
`SqliteError::UpdateFailed`. These are the core update events, so the history
replays on the core `WorkflowReplayer`.

The update does not drive the run. Call `run_until_blocked` after it, as after
`send_signal`.

The history caps count the two update events. An update that would reach a
cap writes no update event. The run then fails at the cap, as a drive fails
it, and the call returns `SqliteError::UpdateHistoryCapReached`.

The handler runs once, on a separate replay of the run. **State that the
handler writes does not reach the workflow body.** Use an update to compute a
result from the workflow state, not to change that state. Replay returns the
recorded result and does not run the handler again.

The handler can await any future, within a 5 second limit. It cannot await a
durable command, such as an activity or a timer. Such a handler returns
`SqliteError::UpdateTimedOut` and writes no event.

### List, describe and search attributes (issue #2027)

List the runs in a file, newest first, one page at a time:

```rust
use autumn_harvest_sqlite::{ExecutionFilter, StartOptions};
use serde_json::json;

// Start a run with a memo and a first search attribute.
let mut first = serde_json::Map::new();
first.insert("tenant".into(), json!("acme"));
let started = rt.start_workflow_with_options(
    "order",
    json!({ "id": 7 }),
    StartOptions {
        workflow_id: Some("order-7".into()),
        memo: Some(json!({ "owner": "ops" })),
        search_attributes: first,
        ..StartOptions::default()
    },
)?;

// Inside a workflow, merge more attributes in:
// ctx.upsert_search_attrs([("stage".to_string(), Some(json!("paid")))])?;

let mut filter = ExecutionFilter::new()
    .workflow_name("order")
    .state("RUNNING")
    .search_attribute("tenant", json!("acme"))
    .limit(50);
loop {
    let page = rt.list_executions(&filter)?;
    for run in &page.executions {
        println!("{:?} {:?}", run.exec_id, run.state);
    }
    match page.next {
        Some(cursor) => filter = filter.before(cursor),
        None => break,
    }
}

// One run, with its input, output and error:
let run = rt.describe(started.exec_id)?;
```

- **Filters.** `workflow_name`, `exec_id`, `workflow_id` (exact),
  `workflow_id_prefix`, `exec_id_prefix` (any letter case, with the
  wildcards of a SQL `LIKE`), `state` (repeat it for several states),
  `started_after` (inclusive), `started_before` (exclusive),
  `search_attribute`, `start_source` (`unknown` also matches a run with
  no source), `min_history_events`, `live_only` (no terminal state) and
  `expression`. Set filters combine with AND. A `FilterExpr` joins search
  attribute tests and column tests with `And` and `Or`, as the Postgres
  `filter` key does. A filter holds at most
  64 states, 64 search attributes and 64 expression tests. A larger one is
  `SqliteError::InvalidFilter`.
- **History size.** `SqliteReader::history_bloat` returns the live runs
  with at least `BloatQuery::min_events` events, the largest history first.
  Each `BloatRun` carries `history_event_count`.
- **Times.** `started_at` is the `WorkflowStarted` time, to the microsecond.
  `closed_at` is the time of the first terminal write. A later reuse-policy
  seal does not move it.
- **Search attributes.** A filter tests equality. Numbers compare as numbers,
  so `1` matches `1.0`. A filter value must be a JSON string, number, boolean
  or `null`. Another value is `SqliteError::InvalidSearchAttribute`. So is a
  number of magnitude 2^63 or more, integer or float. JSON1 reads a stored
  integer of that size as a float, which cannot tell neighbouring values
  apart. A `FilterValue::Number` and an `AttrCmp` bound are decimal text,
  so no digit rounds before the test. A test on a stored integer of the
  `i64` range is exact, as on Postgres. JSON1 reads each other stored
  number as the nearest 64-bit float. A test on such a value uses the
  nearest float of the filter number. So two numbers that round to the
  same float compare as equal there. An `IN` list has no length limit.
- **Pages.** A page holds `limit` rows: 100 by default, cut to the range 1 to
  1000. `next` is the cursor of the next page, or `None` at the end. The
  newest row comes first. `order(ListOrder::OldestFirst)` reads the oldest
  row first, and the cursor then reads the rows after it. The
  cursor is the table `rowid`. A `VACUUM` can renumber it, so do not keep a
  cursor across one.
- **No payloads in a list.** `list_executions` returns no input, output or
  error. `visit_executions(&filter, |run| ...)` passes the same rows with
  their payloads, one row at a time. The visit holds one read snapshot until
  it returns, so keep the closure short. A long one stops the WAL file from
  shrinking.
- **Damaged rows.** Each field is a `Stored` value: `Value`, `Null` or
  `Unreadable`. A value in the wrong storage class or text that is not
  UTF-8 is `Unreadable`. So is a memo or search-attribute value that does
  not parse, and search attributes that are not an object. One bad row does
  not fail the page.
- **A reader beside the writer.** `SqliteReader::open(path)` opens the file
  `READ_ONLY` and takes no writer lock. It has the same three reads. It
  reads a file that an older version wrote. A column that the file does not
  have reads as `Null`.
- **Upserts.** `ctx.upsert_search_attrs` merges its patch in the cycle
  transaction, on the suspend path and on the terminal path, as on
  Postgres. `None` removes a key. A cycle that rolls back keeps no patch.
- **Memo.** The start sets it. No command changes it later. A start that
  returns an existing run leaves its memo and its search attributes as they
  are.
- **Continue-as-new and retry.** The successor keeps the memo and the
  search attributes, as on Postgres. The successor is a new write, so the
  memo takes the copy rule of Postgres, `recode_column_for_copy`. With
  column encoding on, a clear legacy memo is encoded, and an encoded memo
  is wrapped once. A reset and a fork copy the memo under the same rule.

Limits:

- A run written before issue #2027 has no `started_at`. A time filter does
  not match it.
- Search-attribute filters test equality only. There is no comparison,
  `IN` or `EXISTS` predicate.
- One state filter seeks on an index. Every other filter walks the table
  from the newest row. A filter that matches few rows in a large file walks
  far to fill a page. A run's later columns sit after its input, so the walk
  also reads past each large input.
- A start does not check search-attribute keys against the
  `upsert_search_attrs` rules, as on Postgres. Search attributes have no
  size cap of their own.
- The memo is stored as plain JSON unless column encoding is on. Then it
  holds an envelope, as on Postgres. See
  [Payload codecs](#payload-codecs-issue-2945).

### Operator reads (issue #2468)

`SqliteReader` also serves the reads behind the plugin's management routes:

| Read | Gives |
|---|---|
| `count_executions` | the number of runs per state and workflow name |
| `children`, `parents_with_children` | the child runs of a set of parents |
| `timed_history` | the history with the append time of each event |
| `pending_work` | the open tasks, the unfired timers and the undelivered signals |
| `workflow_logs`, `count_workflow_logs`, `workflow_log_truncated` | the durable log lines |
| `stream_chunks_after` | one page of the durable stream chunks |
| `events_after`, `has_event` | the stored events after a cursor, for the execution event stream |
| `replay_input` | the rows of a replay, with a context that matches the drive |
| `diagnose_facts` | the facts of a stall diagnosis, in one read transaction |
| `stalled` | the open runs with no event since a time, with the shared `StallFacts` reason of each |

`diagnose_facts` reads the facts that the Postgres diagnose report reads.
Three facts differ, because this backend differs:

- A task has no retry state. A backoff is a `PENDING` row with a later
  `run_at`.
- A run has no workflow task row. `drive_due_at` gives the time at which a
  drive has work for the run: the end of a start or retry backoff, the first
  drive of a new run, or a buffered signal. The plugin reports that time as
  a `PENDING` workflow task.
- A missing rate bucket is no refusal. A claim builds it again from the
  declared limit, so only a drained bucket is saturated.

The timer list leaves out the deadline of an external handoff. Postgres
keeps that deadline on the handoff row, not as a timer.

These reads expect the current schema. Open the file with a runtime first,
so that the runtime migrates it.

### Payload codecs (issue #2945)

`SqliteRuntime::set_payload_codecs` installs the `PayloadCodecs` of the
app. Each append encodes the payload fields of its event, as on Postgres.
These are `input`, `output`, `payload`, `details`, `value` and
`last_completion_result`. Each replay decodes them. The default is the
identity codec. It stores a plain payload as it is. It wraps a payload that
has the shape of a codec envelope, as on Postgres, so a read never takes
data for an envelope.

```rust,ignore
let mut codecs = PayloadCodecs::default();
codecs.set_default(Arc::new(MyCodec));
let mut runtime = SqliteRuntime::open("harvest.db")?;
runtime.set_payload_codecs(codecs)?;
```

The history caps, the history-bytes quota, the quota usage report and the
history cache count the stored, encoded bytes of each event. A codec that
grows or shrinks a payload changes those counts, as on Postgres.

Open a file with the codecs that wrote it. A runtime that has no codec for
an envelope refuses the history and names the codec. It never replays
ciphertext. A fork with a new input encodes that input under the active
codec. A copied event keeps its stored bytes.

`SqliteReader::set_payload_codecs` installs codecs on a reader.
`load_history` and `replay_input` then decode. `history_page`,
`timed_history` and `stored_replay_input` return each envelope as the file
holds it, as the Postgres operator reads do.

An embedder can read a run on its own connection. That connection has no
codec function. `ReplayInput::load` decodes under the default codecs, as the
Postgres `load_history` does. `ReplayInput::load_with_codecs` takes the
codecs of the app.

`PayloadCodecs::set_column_encoding` turns on column encoding, as the
Postgres `encode_payload_columns` does. Then the input, the output and the
memo of a run and each signal payload hold envelopes. The completion and
outbox payloads encode under it too. So do the activity task rows, the
context headers of a run, the schedule inputs, the buffered starts and a
batch signal job payload, as the paragraphs below say. The SQL functions
`harvest_encode_column` and `harvest_decode_column` call the shared
`encode_column` and `decode_column`. So each write site encodes, and each
engine read decodes, with the codecs of the runtime.

With column encoding off, a value with the shape of an envelope goes in an
identity envelope, as on Postgres. A plain row from an older file still
reads with column encoding on, because a cell with no envelope decodes as it
is. The operator reads, such as `describe`, return the stored cell, as the
Postgres operator reads do.

An activity task holds its input and its checkpoint in the column form, as
the Postgres task row does. The attempt log holds the output of each
successful attempt in that form, as the Postgres task row holds the result.
A failed attempt keeps its error text in clear, as on Postgres. A
stored-result reference stays as it is, because it holds no payload. An
external handoff holds the column form of its input. Postgres keeps that
input only in the encoded event.

A checkpoint that the codec cannot encode is never stored in clear. The
attempt keeps it and tries it again each second, the flush interval of the
Postgres flusher. A timer wakes the drive for each try, so a body that
waits in one long call does not hold the checkpoint back. A newer
heartbeat replaces it.

The worker decodes the input and the checkpoint after its claim, so the
body gets the plain values. A cell that does not decode fails the attempt
with `PayloadDecodeFailed`, and the body never runs. The retry policy then
applies, as on Postgres. A remote task carries the stored cells, and the
serving process decodes them in the same way. The publish decodes the
context headers of each run. A header cell that does not decode fails the
attempt of its task with `PayloadDecodeFailed`, as on Postgres, and the
other tasks of the pass still go. The dispatcher list of the external
handoffs decodes each input. An input that does not decode keeps its stored
envelope, with a warning, so one row never fails the list. Its token still
settles.
`SqliteRuntime::stored_external_handoffs` keeps the stored cell for an
operator read. The stack decodes the input and the checkpoint of each
pending activity under the read-path gate, as on Postgres. Each one then
meets the cap of its activity, so a declared `max_input_bytes` or
`max_result_bytes` raises the global cap. `raised_payload_cap` holds that
rule for both backends.

A decode failure counts as a failed attempt in the metrics, as on Postgres.
`harvest.activity.failed` records it with `PayloadDecodeFailed`. Its
`non_retryable` label follows the retry decision, so a policy that skips
the error sets it. The worker records each attempt through the shared
`emit_activity_attempt`. A short circuit of an open breaker and an attempt
past its timeout record the failure counter too. The circuit breaker
counts no decode failure, because the call never reached the downstream.

A session acquire reads its input with the shared `session_id_of_input`.
An input that does not decode, or that is not a session id, fails the run
with `session-acquire task input is not a valid SessionId`, as on Postgres.
The acquire records no attempt.

A run that fails because its headers or another run cell do not decode
writes no dead letter on either backend. The Postgres worker fails the task
and the run, and only a poison pill, a history cap, a quarantine or a
callback writes a dead letter there.

The context headers of a run hold an envelope, as on Postgres. So do a
schedule input, a schedule override input, a batch signal job payload and
the debounce, throttle and batch buffers. A batch holds one envelope per
element. The start options of a buffered start hold one envelope under
`memo` and one under `context_headers`. The other option keys stay in
clear, so a read of the callbacks needs no key.

A schedule row holds its input in `input_json`, in `code_json` and in
`effective_json`. Each cell holds the envelope. The schedule list returns
the stored input, as the Postgres operator read does. The tick, a manual
trigger and a backfill decode it before a run starts. An override read
decodes its input, as the Postgres override read does.

An upsert compares each stored input cell with its new input by the
decoded value, under the rule of Postgres registration. A cell that holds
its input keeps its bytes. So a second registration writes nothing, and a
converged schedule registers again while the encoder is down. A changed
input still needs the encoder, so it fails and never stores clear text.
While writes encrypt, a cell in clear reads as a change, so the next upsert
stores it encoded. A `PATCH` without an input keeps the stored envelope.

An override input that the codecs of the process cannot decode holds back
its own schedule only, as on Postgres. Its upsert keeps the effective row
and returns `Ok`, so every other schedule of the file still converges. The
upsert still stores the new code value in `code_json`, as the code registry
of a Postgres process holds it. A `PATCH` that keeps the stored input
fails with the Postgres text, which never holds the payload. A `PATCH` that
sets a new input does not read the old one. A clear needs no key. When the
code input does not decode either, the next upsert converges the row.

A held start that does not decode moves back by 30 seconds and starts no
run, as on Postgres. A full batch that does not decode stays buffered, and
its fire moves in to 30 seconds from the admission, as on Postgres. So a
restored key does not wait for `max_wait`. A row that does not decode never
holds up the next due row. An admission that only appends to a batch reads
no header. A start that an admission gate refuses needs no encode, and a
cancel batch job stores no payload, so neither needs the encoder. A
signal batch job whose payload does not decode stays as it is. A schedule
input that does not decode only logs a warning, so the pass goes on. Its
slot stays due, and a restored key fires it.

A run whose stored input or headers do not decode fails, as on Postgres.
Its body never runs without them, and the failure starts no retry.

The history exports and the retention archive carry the stored header
cell. The export decodes it under the read-path gate, as on Postgres, and
leaves it out with no decode. An erasure replaces an envelope with the
tombstone as a whole, so it needs no key. It clears the context headers of
the run, as on Postgres.

A remote task and a remote decision carry the stored header cell, and the
serving process decodes it. So the control database of a task market never
holds the headers in clear. The market rows hold the envelopes of each
payload, as the [task market](#the-task-market-issue-2948) section describes.

### Codec key rotation

`SqliteRuntime::sweep_codec_reencryption_once` runs one batch of the lazy
re-encryption sweep, as the Postgres `sweep_codec_reencryption_once` does.
Register the new key, make it the active key, and the sweep moves each
stored envelope under another key onto it. Only the ciphertext inside the
payload fields changes. The event type, `seq`, order and append time stay,
so each history decodes and replays as before.

The sweep keeps the Postgres rules:

- It writes each row with a compare-and-swap under the `codec_rotation`
  sanction of the append-only guard. So it loses to an erasure, and never
  writes ciphertext over a tombstone.
- `harvest_codec_rotation_cursor` holds the progress of the pass. A pass
  under another key is stale, so a rotation, a second rotation and a
  rollback each start from the first row.
- A pass that reaches the end confirms its completion with a census. A
  completed pass runs the census again every
  `COMPLETED_CURSOR_REVALIDATION_SECS`, on the clock of the runtime.
- A row that does not decode stays as it is. The pass then does not
  complete, and the next batch tries the row again.
- With no keyed codec, or with the identity codec as the active key, a
  batch sends no statement. A batch of `0` or less turns the sweep off.

The codec columns outside the event log are the input, the output and the
memo of a run, a signal payload, a summary result, the entity snapshot, the
input of a deferred completion trigger start, the payload of a completion
delivery and the input of a dead letter. The input and the checkpoint of an
activity task, the output of a successful attempt and the input of an
external handoff are codec columns too. A summary copies the stored
output, and the entity state trigger copies an encoded value. The
completion rows keep the column form of the codec, as on Postgres. A
`CALLBACK` dead letter keeps one envelope layer of its delivery. Each
column write is a compare-and-swap, so the sweep loses to an erasure. The census and the sweep read
each envelope in Rust, so the two agree on what an envelope is.

`SqliteRuntime::codec_rotation_progress` and
`SqliteReader::codec_rotation_progress_against` report the rows under each
key id and the cursor, as `load_shard_rotation_progress` does. The plugin
driver runs one batch per tick with
`WorkerConfig::codec_rotation_batch_size`, and serves
`GET /admin/codec/rotation`.

### Codec key activation and retirement

Each file holds `harvest_codec_key_state`, as each Postgres shard does. A
key row is `active`, `retiring` or `retired`, and at most one row is
`active`. The table is new, so a runtime open adds it to an older file.
`CodecKeyFiles` in `autumn_harvest_sqlite::codec_keys` takes each file
of the deployment, by its shard. Its two calls keep the Postgres rules:

- `activate_codec_key` refuses while a live worker cannot read the keyed
  envelope or does not hold the key. A `LiveWorkers` source names the live
  workers of each file. The shared rule `codec_key_state::is_live_worker`
  decides which row is live, as the Postgres liveness query does: a
  stopped worker and a worker whose heartbeat is older than the window
  never block. The SQLite plugin ships `RegistryLiveWorkers` over its
  worker registry, with that rule. A process that is the only worker of
  its files passes `NoWorkerRegistry`. The call checks each file, then
  checks each file again before its own write. The write demotes the old active key
  to `retiring`, and the codecs then use the new key.
- `retire_codec_key` refuses the active key, a key that a sweep batch
  pins and a key that the codecs do not hold. With
  `FleetWriteFence::NotConfirmed`, each file must show the key as
  `retiring` for the staleness window. The census then runs twice, with
  `recheck_delay` between the passes, and each file must hold no row
  under the key. Each file then records the key as `retired`.

Each call fails closed. A file that it cannot open, a census that fails and
a known file that the caller leaves out each block the call, as an
unreachable or omitted Postgres shard does. A key operation never creates
a file. The decisions live in the shared `codec_key_state` module, so the
two backends apply the same rules.

A file has no database clock. The clock of `CodecKeyFiles` stamps each
transition and measures the staleness window. Each driver tick calls
`SqliteRuntime::refresh_active_codec_key` before its sweep batch, as the
Postgres timeout scanner does. So an activation reaches each process that
drives the file within one tick.

### Payload store, the offload and the fan-out result writer

`SqliteRuntime::set_payload_offloader` installs the `PayloadStore` of the
app, behind its `PayloadOffloader`. Each payload field of an appended event
that passes the offload threshold then goes to the store, as on Postgres:

- The codec function `harvest_encode_event` encodes the event first, then
  moves each field over the threshold to the store. So the blob holds the
  ciphertext of a codec. A small reference replaces the field in history.
  The shared `PayloadOffloader` does the work, so no rule is copied.
- The payload fields are the input, the output, the payload, the details,
  the value and the scheduled carryover of an event. So an activity input
  and result, a signal payload, a child input and result, a
  continue-as-new input and a run output each go to the store. The start
  input of a run goes too, because this runtime appends its start event.
- The trigger `harvest_events_payload_refs_trg` adds one
  `harvest_payload_refs` row for each reference, in the transaction of the
  event. A fork and a reset copy stored rows, so the copy takes its own
  reference rows the same way.
- Each replay load, `SqliteRuntime::load_history` and each
  `SqliteReader` with `set_payload_store` read each referenced field back
  from the store, check its checksum and length, and then decode it. The
  history page and the timed history serve the stored rows with the
  references, as the Postgres operator reads do.
- The context skips the activity input cap and the continue-as-new input
  cap for a payload over the threshold, and the worker skips the result
  cap, as on Postgres. A cross-type successor and a fork override output
  skip their caps in the same way. The history byte cap counts the stored
  reference. The caps at the edge stay: a start input and a signal payload
  still meet their caps, as the Postgres client checks them.
- Erasure replaces each reference with its tombstone, as on Postgres. The
  reference rows stay, so the purge of the run releases the blobs.
- A store call runs to its end inside the write, so the file stays locked
  during an upload. On a worker thread of a multi-thread Tokio runtime,
  the runtime first moves its other tasks away. On a current-thread
  runtime, a store call must finish without the reactor of that runtime.

A fan-out with `FanOutOptions::with_result_writer(true)` stores each result
in the store, as on Postgres. The blob holds the result under the payload codecs.
`ActivityCompleted.output` records a small reference, and one
`harvest_payload_refs` row commits with that event. So each item adds the
same few bytes to the history, whatever its result size. A stored result
skips the result cap. Its reference is already out of line, so the offload
skips that event, as on Postgres.

- A fan-out with the writer and no store fails the run with the Postgres
  configuration error.
- A writer task on a runtime with no store records its value inline. A
  value that holds the reserved key `_harvest_stored_result` then fails
  with `ReservedResultKey`, as on Postgres.
- A failed upload is a retryable failure of the attempt. Postgres leaves
  that claim to its lease. This backend has no lease scanner.
- The worker checks the start-to-close and schedule-to-close deadlines
  again after the upload, and the upload time counts toward start-to-close.
  A deadline that passes during the upload ends the activity
  `ActivityTimedOut`, as the Postgres timeout scanner ends a `RUNNING` row.
  The blob then has no reference row, so it is left for the orphan sweep.
- A purge removes the reference rows of its runs. `PurgeReport::released_blobs`
  names each blob that no run references after it, and
  `SqliteRuntime::release_blobs` deletes them. `purge_terminal` keeps them
  for the orphan sweep.
- A fork and a reset take their own reference to each stored result that
  they copy, as on Postgres.
- A recorded fork also takes its own reference to each stored result that
  its record serves later, in the transaction that appends the outcome. So
  a purge of the source cannot release a blob that the fork names. A blob
  that no run references any more is not served. The activity then fails
  with the non-retryable `ForkEffectUnavailable` failure of Postgres.
- `SqliteRuntime::sweep_orphaned_blobs` deletes a blob that no run
  references, after the grace period. It needs a store that lists.
  `run_orphan_sweep_pass` is the pass of a retention loop, with the grace of
  `RetentionConfig::payload_orphan_grace_secs`.

#### A store that several files share

Postgres deletes a blob only when no shard references it. This backend
applies the same rule to the files that share one store. A host that gives
one store to several Harvest files sets a `PayloadRefScope` on each runtime
with `SqliteRuntime::set_payload_ref_scope`. The scope names every file
that shares the store, open or closed.

- The orphan sweep and `release_blobs` delete a blob only when no run of
  any named file references it. A missing file references no blob.
- A named file that cannot be read stops the sweep before any delete, and
  `release_blobs` returns `SqliteError::PayloadScope`. Neither deletes a
  blob on a guess.
- A scope that can never name every file returns
  `PayloadScopeError::Incomplete`. The sweep and the release delete then
  stay off, and the runtime logs it once. The leaked blobs wait for a
  complete scope. The plugin fleet scope is incomplete with ownership, and
  with `restore_missing` replication. A tenant file can then be on another
  host, or only in its replica.
- With no scope, a runtime checks its own file only. So give a store to
  one file only, or set a scope that names every file. A reference in a
  file that the scope does not name is invisible, and the sweep deletes
  that blob.


---

## 9. Child workflows and commands between runs

A workflow can start a child, await another run, and signal or cancel
another run (issue #2026). Each command takes effect in the caller's decision
transaction. An await of a running target stays open, and each later cycle
checks it again. One file holds every run, so a single file needs no relay.
Slot mode spreads the runs over many files. There a request to a run in
another file goes through the outbox of the caller file, as on Postgres. See
[Requests between files](#requests-between-files).

```rust
// Inside a workflow: start a child and wait for its result.
let receipt: serde_json::Value = ctx
    .spawn_child_workflow_raw("charge_card", serde_json::json!({ "cents": 500 }))
    .await
    .map_err(|e| e.to_string())?;

// Start a detached child. The parent does not wait for it.
let audit = ctx
    .spawn_child_workflow_detached_raw(
        "audit",
        serde_json::json!({}),
        autumn_harvest::ParentClosePolicy::Abandon,
    )
    .map_err(|e| e.to_string())?;

// Signal or await another run. `ctx.request_cancel_external_workflow(id)`
// cancels one.
ctx.signal_external_workflow(audit, "flush", ()).await.map_err(|e| e.to_string())?;
let report = ctx.await_external_workflow_value(audit).await.map_err(|e| e.to_string())?;
```

| Command | What the target gets | What the caller sees |
| --- | --- | --- |
| Attached child | Its own run, with a parent link | The child's output, or its typed failure |
| Detached child | Its own run, with a parent-close policy | The child's execution id at once |
| Await | Nothing | The target's output, or its typed failure |
| Signal | A staged signal | `Ok(())`, or `target_terminal` / `not_running` |
| Cancel | `WorkflowCancelled`, then `CANCELLED` | `Ok(())`, also for a terminal target |

With a single file, signal, cancel and await get `target_unknown` at once
for a run that does not exist. An await follows a target that continues as
new to its last run, as on Postgres. A `TERMINATED` target gives
`target_terminated`. Postgres waits a grace window first, because another
shard can still create the run. A single file has no other shard, so its
answer is final.

### Requests between files

Slot mode of the plugin spreads the runs over the slot files and the control
file. The caller then applies the Postgres rule of `inline_delivery_allowed`:

- A request to an execution id of another file records only its request
  event. So does each request by workflow id, because the run of a key can
  live in any file.
- A request to a run that the caller file does not hold also records only
  its request event.

`harvest_external_outbox_pending` keeps each such request, as on Postgres.
The same trigger rules write it: a request event adds a row, and an outcome
event deletes it. A request adds no row when its run already holds its
outcome. The partial index `harvest_events_external_outcome_idx` finds that
outcome by run and correlation id, so the check reads no other event. The caller parks as `RunState::WaitingDelivery`. Each pass
of a driver hands the pending rows to the relay of the plugin:

- The relay finds the target. An execution id names its file. A key fans out
  over the control file and every slot file, and the Postgres
  `merge_locations` ranks the runs. A live run wins over a terminal one.
  The fan-out opens one slot file at a time, so more slot files than
  `max_open` still give a complete read.
- It delivers through the driver of the target file, and records the
  outcome in one transaction of the caller file.
- No run anywhere fails `target_unknown` only after
  `WorkerConfig::unknown_target_grace_window`, as on Postgres. A slot of
  another host cannot be read, so a fan-out by workflow id that needs it
  stays pending. It never fails `target_unknown`.
- A target file that a sibling process or another host drives gets the op
  through the inbox of the control database. The fan-out reads a file of a
  sibling process through a reader. See
  [The inbox of the control database](#the-inbox-of-the-control-database).
- The relay needs no driver of the control file. A standby process reads
  the control file through a reader, and sends an op for it through the
  inbox.
- A cancel by workflow id that ends a live run, or that a partial fan-out
  found, holds back `ExternalCancelDelivered`. A later complete fan-out
  records it, as the Postgres cancel outbox does.
- A signal dedups on its own key in each file of the chain. With no key, it
  dedups on the delivery id: the caller run and the `seq` of its request
  event. So a retry never stages a signal twice in one target run.
- Each pass reads a bounded page of the outbox after the page of the pass
  before, and wraps to the oldest row at the end. Each Postgres sweep skips
  the rows that it has seen. So awaits of runs that never end cannot hide
  a newer signal, cancel or await of the same file.

The relay runs in each process for the files that the process drives. A
slot file with a pending request wakes about once a second for it. A
request that waits for an inbox outcome also retries at the next commit on
the control database. See
[The wake-up across processes](#the-wake-up-across-processes-issue-2948).

#### Children in another slot file

A claimed file gives its router to the workflow context and to each update
handler. So a `Distributed`, `Shard` or `ResidencyKey` child resolves to a
slot, as on a Postgres worker. A child of the slot of the parent file
starts in that file, as before. A child of another slot follows the rules
of the Postgres `cross_shard_child` module:

- The parent cycle writes its `ChildWorkflowStarted` or
  `ChildWorkflowSpawnedDetached` event and one row of
  `harvest_cross_shard_children` in its own file. It writes nothing to the
  target file. `child_spec` holds the input and the resolved run config of
  the child, as a codec column. The parent parks as
  `RunState::WaitingDelivery`.
- After each pass, a driver hands the due rows to the relay. The core
  `next_cross_shard_child_action` decides each step from observed facts
  only.
- A start creates the child in the file of its slot. The open creates a
  missing file. A file that another process or host drives gets the start
  through the inbox, and its owner creates the file. The child id dedups
  each retry. The target anchors each deadline when it creates the child.
- A terminal child gives the same parent event as a close in one file. The
  parent file writes it and deletes the row in one transaction. A due
  child deadline fires first, so a late child loses to it.
- The relay reads the last event of the child whose type ends a run, not
  the last row. A close that cascades to a live detached grandchild
  appends `ChildWorkflowCascadeApplied` after the terminal. So the output,
  the typed failure and the cancel or terminate reason still reach the
  parent. The Postgres relay reads the output column and the
  `WorkflowFailed` event, so it has the same result.
- A race loser in another file gets a cancel request on its row. The relay
  ends it in its file with the race reason. A detached child gets the
  parent-close cascade there, and the parent records
  `ChildWorkflowCascadeApplied`.
- A slot that no host serves keeps the row pending. The child never falls
  back to the parent file.
- The file of the parent resolves the quota key, the concurrency key, the
  quota caps and the concurrency limit of the child, as a Postgres parent
  shard resolves them into the spec. The row carries them, so the file of
  the child never reads its own policy of the type. It never refuses a key
  that the parent file passed. A full quota in the file of the child defers
  the start, and the row waits its backoff, as on Postgres.
- A row of an older build holds no resolved admission. The file of the
  child then resolves the keys with its own policy, and a key over its cap
  is final. The parent fails with the Postgres text, as a refusal in the
  parent file does, and the row goes. A paused parent keeps its row until
  it resumes.
- A lineage read shows a child that the relay has not started yet. It is
  on its target shard, with the status `PendingStart` in the children read
  and the state `PENDING_START` in the tree read, as on Postgres. The
  children filter `?status=PendingStart` selects these rows only. Each
  other status value leaves them out.
- Each lineage read gets the relay rows first and the child runs second,
  as on Postgres. So a child that the relay creates between the two reads
  never goes missing. A row whose child the read lists already drops.
- Each level of the tree read reads at most one row past the remaining
  `max_nodes` budget of these rows from each file, as Postgres reads each
  shard. A full window makes the tree `truncated` with the reason
  `max_nodes`. Only a target file whose window came back full can have cut
  such a child. So each level asks each such file for the children of the
  rows that it does not list, with one read for each file. A row whose
  child the file holds drops, as on Postgres. A row stays as
  `PENDING_START` when the window of its target file was not full, or when
  that file cannot answer. A file that cannot answer makes the tree
  `partial`.
- The tree read asks each file for the summary rows of retention whose
  parent the tree holds. It names each such parent in
  `retained_summary_parent_ids`, as on Postgres.
- A level reads the files of this host one after another. It sends the
  reads of the files of other hosts at the same time. So a level waits at
  most one deadline, however many hosts are down.
- A children page reads these rows newest record first, past its cursor,
  with its status and name filters, at most one row past the page size
  from each file. One read for each target file reads the runs of the rows
  that no child read listed. A run takes the place of its row when it
  passes the filters and the cursor of the page, as on Postgres. Such a run
  counts toward the window of its file. A run that the cursor or a status
  filter leaves out does not count, and the page reads the next window. A
  `?depth` read follows the same rules on each level. A page reads at most
  eight windows from one file. A backlog past that cap makes the page
  `partial`, with the reason of the cap, as on Postgres.
- The stack, the diagnosis and the UI detail list the children of a run
  from every slot file. The stack and the diagnosis also list each relay
  row that waits for its start, as on Postgres.
- A child that ends while no relay runs leaves the row in place. The next
  relay pulls the terminal from the file of the child, so no wake is lost.
- A failed step waits five seconds for each failure, up to thirty seconds,
  as on Postgres. A start or a settle that the file of the child refuses,
  or cannot answer, counts as a failure. The row records the attempt and
  the error. A file whose host does not claim the op yet counts no
  failure, and the row waits for the next pass.
- An erasure of the parent reaches each child in the file of its slot, as
  a Postgres erasure with a pool reaches each shard. The relay row names a
  child until the relay delivers its result. The history of the parent
  names it after that. A child that the relay has not created yet is a
  skip, so a retry reaches it. A file that the erasure cannot open, or a
  host that does not answer, is a failure that names the child. A runtime
  with no fleet reports each such child as a failure, as a Postgres erasure
  with no pool does.
- The relay row stays after the erasure, so the relay still settles it.
  The input and the context headers of its spec become the tombstone once
  the file of the child confirms the erasure, as on Postgres. The plugin
  runs `scrub_cross_slot_child_spec` in the file of the parent for that
  step. A started child that its file no longer holds loses the spec copy
  too. A row that waits for its start keeps its spec, because the relay
  still needs that input.
- An erasure reaches only a child whose row names the erased run as its
  parent. A reset and a fork copy the start event of each child of their
  source, so an erasure of the copy leaves the child of the source, as on
  Postgres.
- A purge removes the history of a parent. A purge with a summary policy
  keeps each started child as a link of the summary, in the transaction of
  the delete, and the summary GC removes the links with the summary. So an
  erasure of a purged parent still reaches a child whose result was
  delivered, as on Postgres. A parent purged before the links existed has
  none, on either backend. Erase a delivered child of such a parent by its
  own id.

A runtime with no fleet cannot relay. The cycle of a child of another slot
then fails closed with `SqliteError::ShardUnavailable`, and the run waits
and tries again, as a Postgres worker with no pool for the target shard
does. A file with no router keeps the `Config` refusal of a context with
no router.

#### The inbox of the control database

Only the driver of a file writes it. So a relay that must reach a file that
a sibling process or another host drives posts the op to
`harvest_fleet_inbox` on the control database. The control database is the
app database, SQLite or Postgres, so each host of a fleet reads the same
inbox. The row id is the delivery id of the request and the target run, so
a retry posts the same row.

- The owner sweep reads the rows of the slot ranges of its host, each
  tick. It opens each target file, and applies each row in one transaction
  of that file. The same transaction adds the row id to
  `harvest_inbox_applied` in the file. So a crash before the DONE write
  never applies a row twice.
- The sweep marks the row DONE with the outcome and the epoch of the open.
  A DONE write under an older epoch than the row changes nothing. So a host
  that lost its range never overwrites the outcome of the new owner.
- The relay reads the DONE outcome on a later try, and records it in the
  caller file. An await of a live run is not final, so its row stays
  PENDING until the run ends.
- A miss inside the grace window of the request is not final either. The
  relay puts the row back to PENDING, at most once a retry, and the next
  drain reads the file again. The file keeps no miss as final, so a run
  that appears late gets the op once. After the window, the relay reads
  the miss as final, and the request fails `target_unknown`.
- A drain of a file reads 64 pages of 64 rows at most. The next drain
  resumes after the last row, and wraps to the oldest row at the end. So
  pending awaits of live runs never hide a later row. The sweep keeps a
  cursor over the files in the same way.
- A slot that its owner holds no file for answers each row as a missing
  run. The request then fails `target_unknown` after the grace window.
- An admin write of the plugin over the slot files posts one front row for
  each slot of another host, as [the plugin guide](sqlite-plugin.md)
  states. Its owner answers a missing file as a file with nothing to
  change. A front row that no driver claims in ten seconds marks its slot
  as silent. The same write then fails each later slot of that owner host
  at once, with no post. The first post of a write also pings each other
  owner host of the write, all at once. A host that does not answer its
  ping fails its slots at once. So any number of hosts that are down cost
  one wait together, not one for each host or each slot. The write reads
  the owner of each slot from the lease rows of
  `[database.fleet.ownership]`.
- DONE rows stay for `rpo_secs + lease_secs`, from `[replication]` and
  `[database.fleet.ownership]`. A takeover can restore a copy of a slot file
  that lacks the last applies. The first open of the file under a new epoch
  re-applies each DONE row that its applied set lacks. A takeover after the
  window can lose such an apply. This is the RPO limit of the inbox.
  Postgres applies the op on the shard of the target, so it has no such
  limit.

Each drain forgets the applied rows of its file that are older than
`rpo_secs + lease_secs` and that the inbox no longer holds. The prune
removed such a DONE row, so no takeover re-applies it. A PENDING row whose
caller gave up stays, and its owner can still apply it.

A row can hold a payload of a run. The op of a signal holds its payload,
and the op of a front start or update holds its input. The outcome of an
await holds the output of its target, and the answer of a front update
holds the output of the update. The applied set of the file keeps the same
outcomes. Each copy names its run. A post names the run of the op, and the
DONE write names the run of the answer, such as the run that a front start
created. An erasure of the run tombstones the copies in its file. The
erase route then tombstones the op and the outcome of each row of the run,
in either state. The tombstone is the one of the event log,
`{"_harvest_erased": true}`. The memo and the search attributes of a front
start become tombstones too, and its context headers become `null`. Each
row keeps its delivery id, so a second post still changes nothing. Each
reader still parses the row. A re-apply after a takeover delivers the
tombstone.

A drain can apply an op before the erasure and write DONE after it. So the
erase route records each erased run in `harvest_fleet_inbox_erased`, in the
transaction of its tombstones. Each DONE write checks that record in its
own transaction, and tombstones the row of an erased run before its commit.
Both are immediate transactions on the control database, so SQLite runs
them in turn. In either order, the row keeps no payload of the run. The
prune removes a record after `rpo_secs + lease_secs`.

The applied set of the file has the same race. The drain applies a front
update, then records its answer in a second command on the driver. An
erasure can commit between the two. So the record reads the run row in its
own transaction. When an erasure tombstoned the input of the run, the
record takes the tombstone in each payload field. The driver runs one
command at a time, so in either order the applied set keeps no output.

A single-file deployment has a control database and its inbox too. With no
`database.url`, its control database is a control file beside the Harvest
file. A front sends its ops of the control file through that inbox. The erase route
tombstones those rows in the same way, with or without a fleet of files.

A row that an older build wrote names no run, and a start that a debounce,
a batch or a throttle holds names none either. Such a row keeps its
payload until the prune removes it, after `rpo_secs + lease_secs`.

**Children.** A child is a full run. Its `workflow_id` is its execution id.
`ctx.info().parent_execution_id` names its parent. A child failure reaches
the parent as `HarvestError::WorkflowFailed`, with the child's `error_type`,
`details` and `non_retryable`. A cancelled child fails the parent's wait with
`child workflow cancelled: <reason>`. A terminated child fails it with
`child workflow terminated: <reason>`. A child cannot continue as new. It
fails with `continue_as_new is not supported in child workflows in this
release`, as on Postgres. Under `spawn_child_workflow_timeout`, a
deadline that is due fires before a late child's result, so the deadline wins,
as on Postgres. A drive that starts an unregistered child workflow returns
`SqliteError::UnknownWorkflow`. The cycle rolls back, and the parent stays
`RUNNING`, so a fix in the same runtime can resume it.
`rt.parent_execution(child)` reads a child's parent.

**Parent-close policy.** When a parent ends, each running detached child gets
its policy. `request_cancel` cancels it with reason `parent closed`.
`terminate` fails it with `ParentClosed`. `abandon` leaves it running. The
cascade reaches every level of a chain of detached children. An attached child
is left running, as on Postgres.

**A cancel from another run is a hard seal.** It differs from the
cooperative `rt.cancel` (see [Cancel and terminate](#cancel-and-terminate)).
The target ends `CANCELLED` at once. The backend
deletes its pending tasks, unfired timers and unkeyed staged signals. A keyed
signal row stays, so a duplicate send still dedups. The target's body does not
run again, so `ctx.cancellation_reason()` stays unobserved. This matches the
Postgres external cancel. A run that its own cancel seals, through a
parent-close cascade, applies no more of its batch. A drive of a cancelled run
returns `RunState::Cancelled` with the reason, and `outcome()` returns
`Terminated("CANCELLED")`. `AllowDuplicateFailedOnly` replaces a cancelled run,
as core does.

**Driving.** A run that waits on a `RUNNING` child or await target returns
`RunState::WaitingWorkflow(target)`. `run_until_blocked` drives each such
target in the same call. So a parent whose children need no outside input
completes in one call. When every target blocks, the parent returns
`WaitingWorkflow` naming the run it waits on directly. That run can wait on
another run in turn, so call `run_until_blocked` on it to find the run that
needs input. The parent can also wait on a timer, such as a child deadline,
so drive it again after the deadline. `poll_once` and `run_until_idle` treat
`WaitingWorkflow` as blocked. Each run gets its own cycle budget in one call.
An error from a waited-on run returns from the call, unless that run is now
terminal. Such an error does not always name `exec`.

**Replay.** Every history replays on the core `WorkflowReplayer`. This change
also fixes a core replay gap: an await whose result lands after a sibling's
child or activity events now resolves on replay, on both backends. A run
cancelled while it waits ends in a `WorkflowCancelled` that its code never
saw. The replay stops at that seal, on both backends.

**Event order.** This backend writes a batch in command order. Postgres
writes the external signal, cancel and await events of a mixed batch first.
Each event is the same, and replay accepts both orders.

### Completion triggers

A completion trigger starts a run of its target type when a run of its
source type ends in one of its states. The terminal transaction of the
source evaluates its triggers, writes the fires row and starts the target.
So the target commits with the terminal of its source, and each pair
resolves once. Both backends run the fire plan of
`autumn_harvest::completion_trigger`, so a state match, a guard, an input
mapping and a schema check decide each trigger the same way.

```rust
use autumn_harvest::completion_trigger::{CompletionTrigger, TerminalState};

let mut trigger = CompletionTrigger::new("order", "receipt");
trigger.terminal_states = vec![TerminalState::Completed];
rt.sync_completion_triggers(&[trigger])?;
```

- `sync_completion_triggers` makes its list the static triggers of the
  file in one transaction, as the Postgres runner does at boot. It deletes
  each static row that the list no longer holds. A trigger stored by
  `put_completion_trigger` stays. The plugin syncs
  `HarvestPlugin::completion_triggers` at each open, and a failed sync
  fails the open.
- `put_completion_trigger` stores the trigger of a route and returns the
  stored row. A static row belongs to the builder, so its id is refused
  with `SqliteError::StaticCompletionTrigger`. Postgres answers that
  refusal with `409`.
- Stored terminal states that do not decode skip the trigger with a
  warning and the `terminal_states_invalid` skip metric, as on Postgres.
  No fires row is written.
- A complete, a failure, a cancel, a terminate and a timeout fire. Each
  detached child that a parent close ends fires too. A `terminate` policy
  ends the child `FAILED`, so it fires `Failed`, as on Postgres.
- A retry, a continue-as-new, a replaced prior and the source of a reset
  fire nothing. A recorded fork and a quiet live fork fire nothing.
- The target takes its run defaults, the operator override, the fleet
  ceilings and the tenant of its source. It records `start_source =
  completion_trigger` and the source exec id.
- A run that a remote verdict closes fires with the target types of the
  decider. The verdict freezes the schema, the timeouts, the owner, the
  keys and the quota caps of each target, and an outbox row keeps them. A
  Postgres worker reads its own registry for the terminal that it writes.
- An active admission gate on the target drops the start. The fires row
  records `admission_blocked`, and `harvest.admission.blocked` counts the
  block once.
- An oversized target input records `payload_too_large` and starts
  nothing.
- A full quota at the target defers the start to
  `harvest_completion_trigger_outbox`. The row keeps the column form of
  the input and the tenant of the source. Any other start error rolls back
  the terminal transaction.
- A latest-wins target counts `harvest.concurrency.superseded` for each
  run that it sheds, after the commit. A rollback counts nothing.
- `evaluate_completion_triggers` delivers a terminal again. A resolved
  pair dedupes, so a repeat starts no second target.

Each drive pass relays the due outbox rows, as the Postgres timeout pass
does. A pass reads at most 50 rows, and 10 of them go to rows whose
backoff ended. A retry slot that no retry needs goes to an untried row.

- A target that exists in any state is a delivery. The row goes, and
  `harvest.admission.bypassed` counts `completion_trigger_outbox`.
- An active gate drops the row and records `admission_blocked`.
- An input over the cap of the fire drops the row and records
  `payload_too_large`.
- A full quota, an input that does not decode and any other start error
  keep the row. Its next attempt moves 5 s past the runtime clock.
- The start takes the run defaults, the fleet ceilings and the
  concurrency policy at relay time, and the tenant of the row.

`next_wake_at` reports an untried row at its write, and a refused row at
the end of its backoff. The codec rotation sweep converts the outbox
input too.

One file holds every run, so a trigger never crosses a shard. The
Postgres cross-shard tests have no twin. One writer holds the file, so
two relay tests have no twin either. No row targets a shard with no pool,
and no peer claims a row while its backoff is stamped. The SQLite plugin
serves `GET` and `POST /admin/completion-triggers` with the Postgres
status codes and body. With a Harvest per tenant or in slot mode, a run
fires the triggers of its own file. So a create writes each file that a
process drives now, as Postgres writes every shard. A file of another
process takes the write through the inbox. Each other file copies the
route triggers of the control file at its open, before its driver runs. See
[Completion triggers](sqlite-plugin.md#completion-triggers) for the rules
and the multi-host gap, and
[§12](#12-gaps-and-follow-ups) for the queue gap.

### Completion callbacks

A completion callback sends the terminal result of a run to a URL. Both
backends plan the delivery rows with `autumn_harvest::completion_callback`,
so a filter, an SSRF check and an envelope decide each row the same way.
See [Completion callbacks](completion-callbacks.md) for the targets, the
allowlist and the envelope.

```rust
use autumn_harvest_sqlite::StartOptions;

let options = StartOptions::new().completion_callbacks(json!([
    { "url": "https://hook.example/done", "filter": { "type": "AnyTerminal" } }
]));
```

- `set_completion_callback_config` gives a runtime its config. Each
  runtime keeps its own, so two tenants in one process sign with their own
  secrets. The plugin builds it from `HarvestPlugin::completion_callbacks`
  and the `completion_callback_*` builder options. With no deliverer, it
  uses the HTTP deliverer, as Postgres does.
- The terminal transaction writes one `harvest_completion_deliveries` row
  for each default and per-run target whose filter matches. A repeat of the
  terminal writes no second row. The row holds the envelope in the column
  form of the codec, and the retry policy of that moment.
- A target that the live allowlist refuses writes no row. The warning
  names its origin only, so a token in the URL stays out of the logs.
- A stored value that does not decode sends no per-run callback, and logs a
  warning with the exec id. Postgres logs the same warning.
- A retry, a continue-as-new, a reset, a fork and a rerun keep the targets
  of their source. A debounce and a batch merge the targets of each
  admission. A recorded fork and a quiet live fork write no row.
- A live fork and a rerun check the stored targets of their source again.
  A value that does not decode, or a target that the allowlist now refuses,
  is `SqliteError::StoredCallbackTargets` and writes nothing.

The delivery pump sends the rows, as the Postgres scanner does:

- `claim_completion_deliveries` claims at most `COMPLETION_DELIVERY_BATCH`
  due rows in one writer turn, and sets each one `INFLIGHT` with a 30 s
  lease. It reads each payload again, and checks each target against the
  live allowlist. A refused target dead-letters at once.
- `DeliveryClaim::deliver` decodes, signs and posts each body at the same
  time. It sends no query, so it runs off the writer. A body that does not
  decode is not sent, and its attempt fails.
- `apply_completion_deliveries` classifies each attempt with the shared
  rule, and counts a backoff from the apply. Each write matches the attempt
  of the claim. A row that it gives up becomes `FAILED` with a `CALLBACK`
  dead letter on the `completion-callback` queue. The dead letter takes the
  payload that the row holds then, so it never restores an erased body.
- `fire_due_completion_deliveries` runs the three steps for an embedded
  app. `completion_delivery_due_at` gives the next due time.

Two methods manage the delivery rows of a run, as the Postgres routes do:

- `completion_deliveries(exec)` lists the rows by callback index.
  `SqliteReader` has the same read.
- `redrive_completion_delivery(exec, delivery_id)` resets a `FAILED` row
  with the shared `redrive_plan`, and deletes its `CALLBACK` dead letter in
  the same transaction. It raises the attempt cap and keeps the attempt.
  A row in another state is `NotFailed`, and a row of another run is
  `NotFound`. Neither one changes a row.

Two Postgres scanner tests have no twin here. One file is one shard, so
`scanner_scopes_claims_to_the_assigned_shard_when_shards_share_a_pool` and
`scanner_skips_an_unreachable_shard_and_still_delivers_the_next` do not
apply.

Retention keeps a delivery that still needs a retry or a redrive, and its
`CALLBACK` dead letter. An erasure tombstones the payload of each
delivery, and the codec rotation sweeps it. See the retention, erasure and
codec rotation sections.

### Context headers

A run can carry ambient context headers, such as a trace id or a tenant
tier. The workflow reads them with `ctx.header(..)`, and each activity and
local activity reads them too.

```rust
use std::collections::HashMap;
use autumn_harvest_sqlite::StartOptions;

let headers = HashMap::from([("tier".to_owned(), "gold".to_owned())]);
let options = StartOptions::new().context_headers(headers);
```

- `harvest_executions.context_headers` holds the map as plain JSON, or an
  envelope with column encoding on. An older file gains the column on
  open, and its runs carry no headers.
- A child copies the headers of its parent. A retry, a continue-as-new, a
  reset, a fork and a rerun keep the headers of their source.
- A debounce keeps the headers of its last admission, and a batch those of
  its first, as on Postgres. A batch start item keeps its own headers.
- A query, an update, the replay canary and the replay diagnosis replay
  with the headers. The history exports, the replay sample and the
  retention archive carry them, so each replay sees what the run saw.
- An erasure clears the column, as the Postgres row scrub does.
- With column encoding on, the column holds an envelope, as on Postgres.
  The engine decodes it, and the rotation sweep moves it onto the active
  key.

---

## 9a. External activities

An external (task-token) activity waits for a result from outside the
runtime (issue #2607). harvest-camel uses it for request and reply. The
body calls `ctx.execute_activity_external(name, input, queue, secs)`.

1. The decision cycle records the handoff in one transaction. It appends
   `ActivityAwaitingExternal`, inserts a `harvest_external_tasks` row and
   arms a deadline timer.
2. The drive returns `RunState::WaitingExternal(token)`. The fleet drivers
   count the park as blocked, not as progress.
3. A dispatcher reads the pending handoffs and sends each input out. A
   pending row returns on each read until a settle. Keep the tokens in
   flight, and send each input once.

   ```rust
   use autumn_harvest_sqlite::ExternalHandoffFilter;

   let filter = ExternalHandoffFilter::pending().activity_name("bridge");
   for handoff in rt.list_external_handoffs(&filter)? {
       // Send handoff.input to the external system. Keep handoff.token.
   }
   ```

4. The reply settles the token. `rt.complete_external(token, output)`
   appends `ActivityCompletedExternally`, as Postgres
   `complete_externally` does. `rt.fail_external(token, error, retryable)`
   appends `ActivityFailedExternally`. The next drive resumes the body.

The rules match Postgres:

| Case | Result |
|---|---|
| A settle of a `PENDING` token of a running run | `Ok(true)` |
| A second settle, or a settle after the run ends | `Ok(false)`, and no write |
| An unknown token | `SqliteError::ExternalTaskNotFound` |
| An output nested past `MAX_PAYLOAD_DEPTH` | The activity fails instead |
| No settle before `schedule_to_close_secs` | `ActivityTimedOut { ScheduleToClose }` |
| A settle or an extension after the deadline | The token times out first. A settle returns `Ok(false)` |
| A settle or an extension that would reach a history cap | `SqliteError::ExternalHistoryCapReached`. The run ends at the cap, as for an update |
| An external activity beside another awaitable, such as a `join!` | The run ends `FAILED` with `UnsupportedFeature` |
| A marker, side effect or timer change recorded after a pending external activity | The run ends `FAILED` with `UnsupportedFeature`. Replay cannot read past the event |

The read orders rows by deadline, then by the newest update, then by token.
Unlike the Postgres operator row, a row carries the activity input, because
a dispatcher on one file has no other read of it.

The deadline is a `harvest_timers` row with the id
`__external_deadline:<token>`. It fires in the worker pass, as any timer
does, so an `_as_of` drive and a reopen need nothing more. A settle deletes
the timer. `rt.extend_external_deadline(token, by)` moves it, and appends
`ActivityExternalDeadlineExtended`.

When a run ends, its `PENDING` tokens become `CANCELLED`. A dispatcher then
never reads a handoff that no run waits on. This differs from Postgres,
which leaves such a token `PENDING`.

`HarvestPlugin` on SQLite serves the external activity routes and the
handoff reads, with the Postgres bodies. `external_task_state` reads the
state of a token. `external_schedule_to_close` reads the window that a
heartbeat with no `extend_by_secs` uses. The filter also takes
several states, a `workflow_name`, `due_before` and `updated_before`, as
the Postgres operator read does.

---

## 9b. DAGs

A `#[dag]` runs on this backend (issue #2934). Since issue #256 a unified DAG
lowers onto a shadow workflow, and its handler is
`autumn_harvest::dag::run_unified_dag`. So the drive and the replay are the
same code on both backends. Every DAG feature works: `input_from`
bindings, `map_activity(..).over(..)` with `FailFast` and `CollectAll`,
trigger rules, `.condition(..)` skips, `.compensate(..)`, `signal_gate` and
`signal_gate_with_timeout`.

```rust,ignore
rt.register_dag(&__autumn_dag_info_etl());
rt.register_activity(&extract_info());
rt.register_activity(&load_info());

// A scheduled DAG: upsert its schedule, as for any workflow.
if let Some(schedule) = __autumn_dag_info_etl().as_workflow_schedule() {
    rt.upsert_schedule(&schedule)?;
}

let exec = rt.trigger_dag("etl", Some(json!({ "day": "2026-12-06" })))?;
rt.run_until_blocked(exec).await?;
```

- `register_dag` panics at setup on a graph that does not build, and on a
  node or a compensator that names a local activity. The Postgres builder
  fails its build on the same definitions. `HarvestPlugin::dags` calls it.
- `trigger_dag` is the Postgres trigger contract. The run's `workflow_id` is
  `<dag>-<uuid>`. A paused DAG schedule refuses the trigger, and so does a
  schedule at its `max_active_runs` under `skip`. A run that
  `start_workflow` started counts too (issue #2951). Both are
  `SqliteError::DagTriggerRejected`. A DAG with no schedule row gets a
  `Manual` row at its first trigger, as on Postgres. That row holds the
  `max_active_runs` and the `AllowAll` choice of the DAG, and never fires.
  Each trigger refreshes it from the code and keeps its pause and override.
  A trigger never installs the cadence of a scheduled DAG, so a tenant file
  gets no recurring runs from it. The run records the `manual_trigger`
  origin and no slot, so the origin filter of `schedule_runs` finds it. An
  unknown DAG is `SqliteError::UnknownDag`.
- A `WorkflowSchedule` with a `dag_name` fires while the DAG is
  registered. An unregistered DAG parks the schedule, as on Postgres.

The SQLite crate turns on `autumn-harvest/unified-dag-execution`, so a
`#[dag]` in an app on this backend always lowers.

A stored DAG (issue #3202) is a DAG in a JSON document. It runs on this
backend with no new build. Register `autumn_harvest::stored_dag::workflow_info()`
and the activities, and start `harvest_stored_dag` with a `StoredDagStart`.
`SqliteDagStore` keeps the versions and the active pointer, as the Postgres
store does. Its `open`, `open_in_memory` and `with_connector` work as those
of `SqliteOverlayLog`. It needs the `stored-dags` feature of this crate. See
[`docs/stored-dags.md`](stored-dags.md).

The plugin serves a retry from a node,
`POST /dags/{dag_name}/runs/{run_exec_id}/retry`. It forks the failed run
through the reset above, with the Postgres plan and texts.

`SqliteRuntime::set_dag_override` sets the operator override of a DAG
schedule, and `clear_dag_override` deletes it. The merge is the shared
`ScheduleOverridePatch::merge` of Postgres. An absent field keeps its value,
an explicit `null` returns it to the code value, and a value sets it. The
checks run on the merged value before any write, so a bad value writes
nothing. A trigger and a restart keep the override. `set_dag_paused` pauses
or resumes the DAG schedule. The plugin serves all three as
`PATCH /dags/{dag_name}`, with the Postgres body, answers and audit rows. A
DAG schedule lists with `kind: "dag"` and the DAG name, as on Postgres.

---

## 9c. Worker sessions

`ctx.create_session(..)` runs on this backend (issue #2935). The core
records each step as an ordinary activity, so a history replays on the
core `WorkflowReplayer` and matches Postgres.

One runtime is one worker. Each open draws a random worker id. Read it with
`worker_id()`. The acquire stores a `harvest_sessions` row and completes
with that id. A member runs only on an `ACTIVE` session of this worker.

```rust,ignore
rt.set_worker_id("edge-1"); // keep sessions across a restart
rt.set_max_concurrent_sessions(4); // the default has no cap

let exec = rt.start_workflow("transcode", json!({ "file": "a.mp4" }))?;
rt.run_until_blocked(exec).await?;
let record = rt.session(session_id)?; // state, host, lease end
```

The drain checks each session task when it claims it. Postgres runs a
scanner instead. The verdicts are the same:

| Case | Result |
| --- | --- |
| The host is not this worker, after a reopen with a new id | The session breaks: `host worker lost heartbeat` |
| The lease of 24 hours ends with no member | The session breaks: `session lease expired` |
| The run ends with the session open | The session breaks: `owning workflow execution reached a terminal state` |
| A member of a broken session | `ActivityFailed`, `SessionBroken`, non-retryable |
| No free slot | The acquire waits and spends no attempt |
| The acquisition timeout passes | `ActivityTimedOut { ScheduleToStart }`, so `SessionAcquireTimeout` |

- Each admitted member pushes the lease. Each completed member pushes it
  again, so a long member does not use up the idle time.
- A session past its lease holds no slot. It breaks at its own next claim.
  A drive of another run writes nothing to it.
- A cap of `0` turns sessions off. Each acquire then times out.
  `HarvestPlugin` passes `WorkerConfig::max_concurrent_sessions`, so its
  default is off, as on Postgres.
- `HarvestPlugin` draws one worker id per process. Each open of each file
  uses it, so a fleet that closes a tenant and opens it again keeps its
  sessions.
- A member of a broken session records the attempt that Postgres records.
- A cancel fails a pending acquire or release with `CancelSealed`. A
  pending drop release records nothing.
- A dropped session releases at the next suspension. A batch with a mutex
  acquire, a local activity or an external activity takes no release. The
  release comes back at the next suspension. The last cycle records none.
  The terminal write breaks the session instead.
- A release of a dropped session waits while a member is still queued.
- A retention purge deletes the session rows of a run with the run.

---

## 10. Durability and crash recovery

All durable state lives in the database. Dropping a runtime and re-`open`-ing the
**same file** is a faithful crash/restart:

1. `open(path)` applies the schema and **reclaims any orphaned `RUNNING` task** —
   under the single-writer assumption, a `RUNNING` row at startup was claimed by
   a process that exited without finalizing, so it is flipped back to `PENDING`.
2. Re-register your handlers (registrations are in process memory, not the file).
3. Drive the run — it **resumes purely by deterministic replay** of the recorded
   history. Completed steps are replayed from history, not re-executed; only work
   scheduled after the last durable event runs fresh.

This makes activity execution **at-least-once**: a crash *after a body runs but
before its result commits* re-runs that body on resume. **Write activity bodies
to be idempotent.** `ctx.idempotency_key()` is stable across these re-runs. A
body that checkpoints with `ctx.heartbeat(..)` resumes from the last stored
payload through `ctx.heartbeat_details()`.

A power loss can also drop the newest results of a live run. A result shares
the sync of a later commit. It waits for at most 20 ms, or for one body that
blocks its thread. The body of a dropped result runs again with the same idempotency key. The end of
a run, and each commit that a drive call returned, survives.

The [`examples/durability.rs`](../crates/autumn-harvest-sqlite/examples/durability.rs)
example proves resume-vs-restart with side-effect counters: it runs a workflow to
a signal block, **drops the runtime**, reopens the same file, delivers the signal,
and finishes — showing the reserve body ran exactly once (session 1; replayed
from history in session 2) and the ship body ran exactly once (session 2 only).

---

## 11. The single-writer / single-server contract

This backend assumes **one writer process** against **one** SQLite file:

- **`BEGIN IMMEDIATE` replaces `SELECT … FOR UPDATE SKIP LOCKED`.** A task claim
  takes SQLite's database-level write lock up front, selects the oldest ready
  task, and flips it to `RUNNING`. Under the single-writer assumption this is
  exactly-once by construction — no two claimers race. Most activities need no
  claim at all, as [the next section](#the-eager-activity-start) describes.
- **Polling replaces `LISTEN`/`NOTIFY`** (see [§7](#7-the-drive-model)).
  The progress streams, the execution event stream and the change stream
  of the plugin use an in-process hub instead. It reaches the readers of the writer process only
  (see [`sqlite-plugin.md`](sqlite-plugin.md#progress-streams)). The change
  stream of a fleet also polls the files of another process with
  `SqliteReader::runs_changed_after`.
- **Restart = drop the runtime + reopen the file** (see
  [§10](#10-durability-and-crash-recovery)).

The runtime opens the database with `journal_mode = WAL`, `synchronous = FULL`
(an fsync on each commit, but for the commits below), and a `busy_timeout` so
an occasional external *reader* (a monitoring/inspector connection) can coexist.

Some commits of a drive share a sync. These are the result of an activity, a
fired timer, the first-cycle marker, and the decisions of a pass with more
than one activity slot. The drive syncs them at these points:

- before an activity body runs, if a decision is not synced
- before the drive waits for a body
- before a drive call returns, with a result or with an error
- when the caller drops a drive that runs bodies
- 20 ms after the oldest one, or after one body that blocks its thread for
  longer

So a body never runs under an activity id that a power loss can drop. A start,
a signal, each other command and the end of a run sync alone. So does a
decision that another party can act on, such as one with a progress chunk or a
child start. A file opened
with `open_replicated`, a file under an ownership epoch and a file that is not
in WAL mode sync each commit.

A failed sync can lose the commits that wait for it, and a repeat does not
help. So the runtime then refuses each later write, and `is_fenced()` is true.
Open the file again. The open first moves the WAL into the database file, so
it builds on no commit that only the page cache holds. A failure on another
file of the same process can close this one too. A full disk or a second
writer loses nothing, so the drive then only tries again.
`has_unsynced_commits()` tells whether a commit still waits.
[ADR 0027](adr/0027-sqlite-grouped-syncs-and-concurrent-bodies.md) gives the
argument.

One commit needs no sync at all: the claim that only sets a task `RUNNING`. Each open
returns a `RUNNING` task to `PENDING`, so the file after a reopen is the same
with that commit or without it. The next synced commit also syncs the claim.
A file opened with `open_replicated` syncs each claim too.
[ADR 0019](adr/0019-sqlite-drive-path.md) gives the argument.

### The eager activity start

A decision cycle can start its first activity in its own transaction. The
cycle writes the task `RUNNING` and appends `ActivityStarted` after
`ActivityScheduled`. The drain of the same drive then runs the body at once.
There is no claim transaction and no start transaction. One activity of a
sequential run costs two transactions, the cycle and the result. They share
one sync.

```text
queue form   cycle ─► claim ─► start ─► body ─► result ─► empty claim
eager form   cycle ────────────────────► body ─► result
```

- **At most one task of a cycle starts.** It is the task that the next claim
  would take. An older ready task of the run goes first. The other tasks of a
  fan-out stay `PENDING`, and the claim takes them in order.
- **A task that needs a gate goes to the queue.** The gates are a
  concurrency key, a rate limit, a fairness key, a session, `requires`, a
  circuit breaker, an attempt timeout under one second, and a total deadline
  that is less than one second away. The rule is
  `autumn_harvest::eager_start`, which Postgres uses too.
- **These also use the queue:** a paused activity type or queue, a cost hold,
  a queue that this runtime does not serve, an activity with no registered
  body, a fork, and a decision that another process made.
- **The history is the same.** Each event and its order match the queue form,
  so a run can change between the two forms at any cycle.
- **A crash before the body** leaves a `RUNNING` task with a start, as a crash
  after a start does in the queue form. The next open puts it back. The body
  then runs with a second `ActivityStarted` and the same attempt number, and
  `ctx.earlier_starts()` reads 1. A drive that ends early leaves the task to
  the next drive of the run in the same way.

It is on by default. `rt.set_eager_activity_start(false)` turns it off. The
plugin sets it from `WorkerConfig::with_eager_activity_start`, so one setting
drives both backends.
[`performance-sqlite-hot-path.md`](performance-sqlite-hot-path.md) has the
measured costs.

### What the runtime keeps in memory

The runtime keeps the parsed history of each run that it drives, so a decision
cycle reads only the events that the last cycle added. The cache holds at most
16 MiB of stored event JSON (`DEFAULT_HISTORY_CACHE_BYTES`), and the parsed
events take a few times that. `set_history_cache_bytes(n)` changes the budget,
and `set_history_cache_bytes(0)` turns the cache off. A run that ends leaves
the cache. A write of another connection drops it, so a second writer on the
file costs speed, not correctness.
[`performance-sqlite-hot-path.md`](performance-sqlite-hot-path.md) has the
measured costs.

The cache also keeps the parked workflow of each run, as the Postgres worker
does ([Resident workflows](sticky-routing.md#resident-workflows)). The next
decision then resumes the parked body with the new events. It does not run
the body from the top again. The resume rules are the same as on Postgres, so
a delta that they do not cover replays cold, with the same result.

- The runtime keeps a parked workflow only after the transaction of its cycle
  commits. Any other outcome, and any error, keeps the history alone.
- A pending cancel, an update, or a write of another connection replays cold.
- A change of the shared state, the metrics recorder, a history cap, an
  activity input cap, the log policy or a registered handler drops every
  parked workflow.
- A run that ends outside its cycle loses its parked workflow at once. A
  terminate, a timeout, a cancel from another run and a cascade to a child
  are such ends. A trigger of the runtime connection records each run that
  leaves `RUNNING`. It is a `TEMP` trigger, so the file never holds it.
- Each parked workflow charges 8 KiB plus half its stored bytes against the
  cache budget. A budget that does not hold that keeps the history alone.
- The `<db>.lock` holder is the single writer, so no other process can
  resume a run. No epoch fence is needed.

`set_resident_workflows(false)` keeps the history cache and replays each
decision. While resident workflows are on and the cache budget is above
zero, the runtime records one `harvest.workflow.resident` outcome for each
cycle on its metrics recorder.

### Profile the SQL of the runtime

The connection of a runtime is private. An embedder that profiles its own SQL
reads the engine's statements through an observer:

```rust,ignore
rt.observe_statements(|trace| {
    // trace.sql has placeholders and never a bound value.
    record(trace.sql, trace.took, trace.runs, trace.fullscan_steps);
})?;
```

`SqliteReader::observe_statements` does the same for a reader. The observer
runs inside the statement's call into `SQLite`, so it must not block.
`runs` counts the runs of the prepared statement. A cached statement counts
up, and a statement that compiles again on each call always reports 1. The
test `the_drive_prepares_each_statement_once` uses that count to keep each
query of a drive, a timer, a signal and a listing in the statement cache.

### The contract is enforced (issue #1834)

`SqliteRuntime::open` takes an exclusive OS lock on a sidecar file,
`<database>.lock`. A second runtime on the same file fails fast with
`SqliteError::DatabaseLocked`. This applies to another process, and to a
second runtime in the same process.

- The second open fails **before** it changes the file. It runs no pragma, no
  schema step and no orphan reclaim. It cannot steal a `RUNNING` task.
- The open retries the lock for about 100 ms before it fails. A just-dropped
  runtime can hold its lock for a moment, for example while another thread
  forks a child process.
- The kernel releases the lock when the holder exits, also on a crash. A
  restart never meets a stale lock.
- The lock path comes from the canonical database path. A symlink or a
  relative path to the same file maps to the same lock. A hard link or a bind
  mount gives a second path, and so a second lock. Open the database through
  one path.
- A read-only inspector connection still works. It never touches the lock.
- `held_by_another_process(path)` probes the lock with no wait. It answers
  `true` only for a lock of another process. A lock of this process, a
  missing file and a free lock answer `false`. The probe creates no file.
- An in-memory database has no file, so its lock is an owner row inside the
  database (`harvest_memory_writer_lock`). Several URI forms share one such
  database, such as `cache=shared` or `vfs=memdb`. `SQLite` decides which
  connections reach it, so no URI alias can split the lock. A private
  `:memory:` database starts empty and never conflicts.

The lock file stays on disk after the runtime drops. **Do not delete it** while
a runtime runs: a second process could then lock a new file. On Unix the lock
file takes the database file's read and write bits. Any user who can open the
lock file can hold it, so this keeps that set to the users who reach the data.

**Do not** share one database file between servers. The lock is an
advisory lock on the local file system. A network file system may not honour
it. The only residual crash window is *mid
activity body* — a crash while a body is executing leaves the task `RUNNING` and
is recovered (re-running the body, at-least-once) by the orphan reclaim on the
next `open`. A runtime has no heartbeat-timeout reclaimer for a *live* peer.
A plugin process on the same volume takes over the files of a peer that
exits, as the next section describes. A fleet host takes over the tenant
and slot files of a lapsed host from their replica, as
[The write fence of a fleet file](#the-write-fence-of-a-fleet-file)
describes. By default the control Harvest file has no takeover across
hosts. The opt-in shared control file moves it with the control slot.

### Two processes on one volume (issue #2948)

Several processes of the SQLite plugin can share one slot fleet root and one
control database on one volume. The `flock` on `<file>.lock` elects the one
process that drives each Harvest file.

```text
process A                         process B
──────────                        ──────────
drives fleet.harvest.db           probe: held by A ──► stands by
drives slot 0 and slot 1          start on slot 0 ──► inbox ──► A applies it
                                  read of slot 0  ──► its own reader
                                  start on slot 2 ──► opens and drives it
A exits or crashes ──► the kernel frees each lock of A
                                  next tick: takes fleet.harvest.db over
                                  next sweep: opens slot 0 and slot 1
```

- **A boot never fails on a held control file.** A process that finds the
  control file held by a sibling stands by. Each tick, it tries the lock
  with no wait. The first tick that finds it free starts the control driver,
  its outbox relay, its pumps and its connectors. Until then, the control
  routes and `GET {api}/health` answer `503`. The token check, a start on a
  slot file and a route of a run in a slot file still work.
- **A sibling file gets a front handle.** Before an open, the fleet probes
  the lock of the file with no wait. The fleet keeps the answer for one
  tick, with no new probe. So a request never waits for the lock retry of
  an open. A file that a sibling drives gets a front handle, as the next
  section describes.
- **A crash hands each file over.** A driver records the time now when
  work starts, and a driver that the fleet aborts does the same. A crash
  leaves a due wake row. The wake sweep of the survivor skips the row while
  the sibling holds the lock, and opens the file on the first tick after.
  The open reclaims a `RUNNING` task, so an activity body runs again,
  at-least-once.
- **A schedule fires once.** Only the process that drives a slot file fires
  the schedules of that file. A boot skips the schedule slots that a sibling
  drives.

`crates/autumn-harvest-plugin/tests/sqlite_plugin_processes.rs` drives two
real processes against one fleet root and proves each rule above.

### The task market (issue #2948)

A Postgres worker polls only its own queues. Each driving process of a slot
fleet serves the queues of its `WorkerConfig::queues` in the same way. A
single file has a market too, with one queue rule of its own: see the end
of this section. The
driver of a file claims inline only the tasks of those queues, and each
session task. It hands each other ready activity task to the task market,
the table `harvest_fleet_tasks` on the control database. It decides only
the runs of those queues. A decision of another run goes to the market as
a row of kind `decision`.

```text
driver pass ──► publish: the task goes RUNNING as a remote task
            ──► upsert the market row: PENDING
serving process ──► claim: RUNNING, claimant = its worker id and build
driver pass ──► admit the start in the file, or hold the task
serving process ──► run the body, heartbeat the row, post DONE
driver pass ──► apply the result, fenced by attempt and reclaims
```

- **The publish runs the readiness steps.** A task past its start or
  total deadline times out at the publish. A full concurrency key leaves
  it `PENDING`. The publish counts the started tasks of the key, and each
  published task of the key that waits for an admission. The shape of a
  task is its queue, its activity, its `requires` and the build of its
  run. A publication of the same shape always counts. A process that can
  take the new task can take it too, so it waits because its processes
  are busy or absent. So the market holds at most the cap of a key for
  each shape, also while each process is busy. A publication of another
  shape counts while it is younger than `REMOTE_PUBLISH_HOLD_MS` (ten
  seconds). So a freed slot publishes one task, not one for each queue.
  After the hold, it stops counting. Its processes can be busy, or no
  process can take it, and the publish cannot tell which. So a task that
  no process can take never blocks a task of its key that a process can
  take. The admission still binds the cap. A published task holds
  no slot against an inline start until the file admits its start. The
  publish takes no rate token. It marks the task `RUNNING` with its publish time in
  `harvest_tasks.remote_at`. An open never reclaims such a task.
- **The claim runs the gates of the serving process.** A row carries the
  frozen `requires` expression of its task. A serving process claims a
  row only when its labels meet it, and leaves each activity that its
  cost hold holds. The rules are those of the inline claim. The claim
  reads a page of rows in publish order, then takes the first fit by a
  compare-and-swap. A page with no fit moves the claim to the next page,
  after the publish time, file and task id of its last row. So rows that
  this process cannot take never hide a later row that it can take. The
  inline claim filters in its query, with the same effect.
- **The file admits each start.** A claimed activity row runs no body
  until the driver of its file admits the start, in one transaction of
  the file. A pause of the queue, the activity or the run holds the task.
  So do a build that the compat pairs of now do not allow, an empty
  rate bucket and a full concurrency key. The key counts the inline
  attempts and the admitted remote starts, as a Postgres claim counts the
  claimed rows of the key. So a task that no process claims blocks no
  other task of its key. A held task goes back to `PENDING` in its file, with its
  attempt and its reclaims, and the market row goes. A task past a deadline times out. The
  admission takes the rate token, and records the start time in
  `harvest_tasks.remote_started_at`. A claim that no driver admits in the
  grace goes back to `PENDING`. So a task that waits in the market spends
  no token, and a gate that changes after the publish still applies. The
  driver can admit the claim just before that unclaim. The unclaim then
  changes no row, and the serving process reads the admission again. The
  admitted body runs, or goes back at a stop.
- **An admission that loses its row goes back.** The file admits a start
  before the market row takes the admission. A put back of the claimant
  or a sweep of a dead claimant can unclaim the row between the two
  writes. The row then takes no admission, so no claimant reads it and no
  body runs. The next sync sees the admitted task on a `PENDING` row. The
  file then puts the task back to `PENDING` with its attempt and its
  reclaims. Its slot and its rate token go back, and the next claim
  passes each gate again. A decision needs no such step, because a pending
  row gives back the slot of its decision. Postgres keeps a claim and its
  start in one row, so it has no such race.
- **A claim that goes back with no body gives back its token.** A claimant
  gives back a claim before its body at a stop in its admission wait. It
  also does so for a missing body, a passed deadline or a damaged
  admission. That give back clears the admission on its `RETURNED` row.
  The driver then returns the task and gives back the rate token of an
  admission that the file wrote. A row that keeps its admission can have
  run a body, so its token stays spent. A Postgres drain release of a
  handler that never ran also gives back its token.
- **A pause holds a published task that no file admitted.** An activity
  hold, a queue hold or a run pause puts each such task in its scope back
  to `PENDING`, in the transaction of the pause. On Postgres such a task is
  a `PENDING` row that no worker claimed. So the rules of a held pending
  task apply. Its start budget does not apply in the pause, and the
  resume credits the held time. An activity or a queue hold keeps the
  total deadline, so the publish times the task out at that deadline. A
  run pause moves that deadline by the pause span at the resume. A later
  claim of the market row fails its fence and runs no body. The pause
  spends no attempt and no reclaim. An admitted task started, so a pause
  does not touch it.
- **A held task times out on its total deadline only.** The publish reads
  the hold of a task, as the inline claim does. So a held task with a start
  and a total budget times out with `ScheduleToClose`, as on Postgres.
- **A run pause holds the total deadline of an admitted task.** The market
  sync times out no task of a `PAUSED` run, as the Postgres scanner skips
  each task of a paused execution. The resume moves the total deadline of
  the admitted task by the pause span. Each total deadline check of the
  remote path follows the same rule. A result that comes back in a pause is
  kept, past the deadline of the claim too. A failed attempt in a pause
  retries, as the Postgres retry path skips a `PAUSED` run. A claim that
  goes back unrun in a pause waits for the resume. After the resume, the
  moved deadline applies. The start-to-close and the heartbeat timeouts
  still apply in a pause, as on Postgres. The driver holds the writer lock
  of its file while an inline body runs, so no pause lands in an inline
  body. A pause lands between two drives, and a paused run runs no cycle.
  So no next local body and no local retry starts in the pause. A Postgres
  worker keeps a local attempt that a pause lands in, and parks the task
  before another local body or retry starts. It also reads the run state
  after a local backoff.
- **A remote attempt is an inline attempt.** The serving process asks its
  circuit breakers before the body and reports the outcome to them. The
  task carries its frozen retry policy. So a failure that the policy lists
  as non-retryable never counts toward a trip, as on the inline drain. A
  task of an older process has no policy, and each of its failures counts
  as its typed payload says. A silent attempt and a start-to-close overrun
  count as retryable failures. An attempt past the total deadline of the
  publish counts nothing in the serving process. That process cannot see
  a workflow pause or the move of a resume. The driver of the file counts
  such an attempt by the deadline in force, on its own breakers. A total
  deadline timeout of a started body counts one failure there, as the
  Postgres timeout enforcer counts a timeout of a started handler. A
  retryable failure that lands after a pause counts one failure there
  too. A success past the deadline of the publish clears no failure. In
  slot mode, each driver of the process shares the same breakers. An
  open `Defer` breaker sends the task back with no attempt spent. An open
  `FailFast` breaker fails it with `CircuitOpen`. Either short circuit
  gives back the rate token. The body sees the LLM budget that the file
  read at the admission. The spend comes from the ledger of the file. The
  caps come from the quota of the decider of the last batch of the run
  that scheduled an activity. A remote batch stores the quota of its
  decider on the run. An inline batch clears it, so the start reads the
  registry of the driver, as an inline claim does. So a child type that
  only the decider registers keeps its LLM caps, and a run that the driver
  decides again keeps no caps of an earlier decider. Its LLM calls go to the ledger of the run with
  the completion. It runs in the scope of its file, so
  `HarvestTenant::current()` names the slot. A decision runs in the scope
  of the file of its run too, so a local activity of a remote cycle sees
  its slot, as an inline local activity does. The force routes force the
  breakers of the serving loops of the process that gets the request, and
  the breakers of the driver of the file.
- **A remote attempt records its metrics where its body runs.** The
  serving process records the attempt, its duration, a contained panic,
  each breaker trip and close and each deferral on its own recorder. Each
  metric names the queue of the task and the build of the serving process.
  A short circuit of an open `FailFast` breaker and a cell that does not
  decode count as failed attempts, as inline. The driver records the
  retry, because its finalize puts the task back. A Postgres worker that
  runs a body records the same metrics on its own recorder. An attempt
  past the total deadline of the publish is the one exception. The
  serving process cannot see a workflow pause, so it records no such
  attempt. The driver records it at the settle, by the deadline in force,
  with the build of the serving process. A success inside a deadline that
  a pause moved then records a completed attempt and no
  `harvest.activity.failed`, as on Postgres. A success past the moved
  deadline records one failed attempt, as the Postgres timeout enforcer
  does. When the market times out a started claim before its result
  lands, the driver records that failed attempt with no build, as the
  Postgres timeout enforcer does. The late result then records nothing.
  A cancel, a reset, an operator fail-now or a close of the run can take
  the claim first. The driver then records the outcome of the body, with
  the build of the serving process, as a Postgres worker does when such a
  path takes its claim. Each path that records on the driver marks the
  claim in `harvest_tasks.remote_attempt_recorded`. So a second settle of
  the same result records nothing. A heartbeat and a start-to-close
  timeout still record on the serving process.
- **A remote attempt stages its write ledger entries.** The body stages
  its entries under the write ledger switch of the serving process. A
  completed result carries them, with each value sealed under the event
  rule. The driver checks that each entry names the run, the activity and
  the attempt of the task. Then it stores the rows with the completion,
  under its own switch and root. A result of an older peer carries no entry and
  still parses. The entry crosses the wire as plain JSON, so a field that a
  later build adds never breaks the parse of a result or a verdict. A
  driver that cannot read such an entry stores no row for the attempt, and
  the completion still applies. So the body never runs a second time. A
  local activity of a remote cycle carries its entries in the verdict, and
  the settle stores them.
- **A live chunk of a remote attempt reaches the stream of its run.**
  `RemoteServe::progress` takes a sink, and each live chunk of the body
  goes to it. The plugin passes a relay sink. Each heartbeat flush of the
  claim writes the waiting chunks, sealed with `remote_wire::seal_progress`,
  to the market row. The driver of the file hands them to its own hub with
  `SqliteRuntime::relay_remote_progress`, once each and in order, before it
  applies the result. So `/workflows/{id}/stream` on the driver gets them as
  `activity` frames, as it gets an inline chunk. Postgres sends each chunk
  with `NOTIFY`, so a reader in any process gets it. Here, as for an inline
  chunk, only a reader on the driver of the file gets it. A chunk arrives up
  to one flush interval late. A local activity that a remote decider runs
  sends its chunks the same way. `SqliteRuntime::decide_remote_relaying`
  takes a relay sink, and each beat of the decision claim writes the
  waiting chunks to the decision row. The last chunks go before the
  verdict. A chunk arrives up to one decision beat late.
- **A compat change applies to a waiting row.** Each sync writes the
  builds that may claim a `PENDING` row now over the snapshot of its
  publish.
- **A saturated key starves no other task.** The publish reads its
  candidates page after page, after the last `seq` that it read, as the
  inline claim does. It stops when it marked a full batch or read each
  ready task. A task that its gate skips stays `PENDING`. Postgres gates
  the concurrency cap inside its claim statement, with the same effect.
- **Each write is fenced.** A post, a heartbeat and each sweep write
  compare the attempt, the reclaim count, the claimant and the state. The
  apply compares the attempt and the reclaim count in the file. So a late
  result of a returned claim changes nothing, and the new claim wins.
- **A dead claimant loses its claim.** Each driving process sweeps the
  claims. A claim that waits for its admission ran no body, so the sweep
  puts it back to `PENDING` with no crash strike. It reads the claimant of each claim in the worker registry, with
  the witness of the `/workers` routes. Under the poison-pill threshold, a
  claim of a dead claimant returns at once, with one crash strike. The
  driver puts its task back to `PENDING`, with one more reclaim and the
  last heartbeat of the claim. At the threshold, the claim is quarantined
  only when two sweeps in a row saw it dead, as on Postgres.
- **A quarantine fails the run.** In one transaction, the driver writes
  an activity dead letter, records the attempt, marks the task failed and
  seals the run `FAILED`, as Postgres does. It then records the
  quarantine metric. The workflow cannot catch it.
- **A reclaimed attempt counts once.** A claim of a dead claimant whose
  body started records one attempt that timed out, with the heartbeat
  timeout, else the start-to-close timeout, as the Postgres timeout
  enforcer does. A mark on the task stops a second count. A claim with no
  started body, or a task with no attempt timeout, records none.
- **A lost row returns.** A remote task with no market row after twice the
  stale window, ten seconds at least, returns to `PENDING`.
- **A deadline holds while a task waits in the market.** Each sync times
  out a remote task past a deadline, as the Postgres timeout scanner times
  out a `PENDING` row. The sync deletes a `PENDING` row first, fenced on
  its state, so no claim can start the task. The start and the total
  deadline then apply, with the rule of the inline claim. A claimed task
  times out only at its total deadline. A remote task carries its start
  deadline, and a serving process reads both deadlines before the body. A
  late claim runs no body: it goes back, and the publish times it out
  with `ScheduleToStart` or `ScheduleToClose`. The next wake of the file
  includes the start deadline of a published task and the total deadline
  of each remote task. So the driver passes at the deadline, and does not
  wait for its five-second pass.
- **The total deadline holds after the admission wait.** A poll or a slow
  read of the market can bring an admission to its claimant after the
  total deadline. The serving process reads that deadline again after the
  wait, so such a claim runs no body. It goes back with no admission, and
  its rate token goes back. The admission started the task, so its start
  deadline no longer applies. The driver times the task out with
  `ScheduleToClose`, and no attempt starts. A Postgres claim checks the
  deadline and starts the task in one statement, so it has no such wait.
  A decider can also read its admission after the first deadline of the
  run. Its local body then never starts, and the settle ends the run
  `TIMED_OUT`, as a Postgres claim skips a task of an expired run.
- **A failed post keeps its result.** A serving process retries a post
  that fails, with a backoff from 100 milliseconds to 5 seconds, until the
  row takes it or the fence shows that the claim is gone. A Postgres
  worker also keeps its claim when its completion write fails. A give
  back and an unclaim retry in the same way, so a transient fault never
  leaves a claim `RUNNING` on a live process. The sweep returns only the
  claims of a dead process. A heartbeat write that fails keeps its
  details for the next flush or the give back.
- **A drain stops the claims of the process.** A drained process claims
  no new activity or decision. Its in-flight claims count in
  `in_flight_count`. At the drain deadline each claim in flight stops its
  body and goes back with no crash strike, with its last heartbeat. A
  sibling then claims it at once. Only then does the row go `Stopped`, so
  the sweep never returns a claim whose body still runs. A stop of the
  process gives back its claims in the same way. A claim that a failed
  write could not give back waits for the sweep, as after a crash. A
  Postgres drain also stops its claims, and releases each claim that it
  joins at its deadline.
- **An unrun claim keeps its start deadline when it goes back.** The
  claimant writes the reason in the `return_reason` column of the market
  row. A stop, a drain, a missing handler or a damaged admission writes
  `released`, and the driver keeps the start deadline of the task, as the
  Postgres `release_unstarted_claim` does. A claim past a deadline writes
  `late`, and the driver drops the start deadline, so the publish times
  the task out. A give back after the body started writes `stopped`. The
  claimant records the metrics of a body that ended, so the driver
  records no attempt for it. A new publish clears the column.
- **A market expiry and a late post count the attempt once.** Before it
  times out a claimed task, the expiry asks the driver whether a deadline
  in force passed. It then takes the row from its claimant with a write
  fenced as the post is, and the row goes `RETURNED` with the reason
  `expired`. So the expiry or the post wins, never both. A serving process
  holds the attempt metric and the breaker outcome of its body until its
  post answers. A post that took the result records them. A post that
  finds the reason `expired` records nothing: the driver recorded the
  timed-out attempt and counted its breaker, as the Postgres timeout
  enforcer does. A post whose claim a sweep returned records nothing when
  the task has a heartbeat or a start-to-close timeout, because the
  reclaim recorded the attempt. The reclaim reports nothing to a breaker,
  so the serving process reports the timeout there. A give back at a stop that the row took
  still records, with no read, because the driver records nothing for a
  `stopped` row. A post that lost its claim to another path still
  records, as before. The returned row keeps its reason for ten minutes,
  so a slow claimant still reads it.
- **A body whose claim is gone stops.** Each heartbeat flush checks the
  fence of the claim, also with no new details. When a sweep, a close or
  an expiry took the claim, the body stops, and the serving loop takes the
  next claim. A Postgres worker cancels the body when its lease is lost.
- **Each payload is sealed.** A market row holds the envelopes that the
  file holds. The driver seals the input, the history, the planned events
  and the context headers with the codecs of its file. The serving process
  opens them in memory only. It seals the heartbeat, the result and each
  command payload of a verdict before it writes the row. The driver opens
  them before it applies them. A value that does not open fails the
  attempt with `PayloadDecodeFailed`, or fails the workflow task. The
  module `autumn_harvest_sqlite::remote_wire` holds each seal and open.
- **A close fails the remote work of its run.** A terminate, a cancel, a
  completion, a failure, a reset and a continue-as-new fail each running
  remote task of the run in the same transaction, as Postgres fails the
  open tasks of a closed run. The fence of a result, a heartbeat and a
  return also requires a live run. So a late result of a closed or erased
  run changes nothing. A decision of a closed run waits no more.
- **The sync deletes each row with no live work.** A driver syncs at its
  first pass after an open. A serving process that sees a settled row of
  a file with no driver opens the file, and that pass syncs too. So a row
  that no live remote task or decision names goes, with its payloads.
- **An erasure deletes the market rows of its runs.** The erase route
  deletes each row of each erased run after the erasure commits. A row
  names its run in `exec_id`. A row of an older build names none, and the
  next sync of its driver deletes it.
- **Do not retire a key while the market holds a row sealed under it.**
  The rotation sweep does not reach a market row, as on Postgres for a
  `staged_task`. A row that does not open fails its attempt, and the next
  publish seals the work again under the active key.
- **A session task stays on its worker.** Its session lives on the driver,
  so the market never gets it. The inline claim takes it whatever the
  build of its run, as a Postgres activity claim reads no build. So a run
  that the build of the driver may not decide still gets its session, or
  its `SessionAcquireTimeout`.
- **A decision names the decider revision that it needs.** Each decision
  carries `min_revision`, the wire revision of its driver
  (`DECIDER_REVISION`). The market claim of a decider of a lower revision
  skips the row. Each verdict names the revision and the worker build of
  its decider. A verdict below the revision of its decision does not
  settle. Neither does a verdict of a build that the compat pairs of now
  do not let run the run. So a pair that an operator revokes after the
  claim still applies. The driver drops such a decision, and the next
  drive publishes a fresh one. A verdict whose local body ran settles in
  each case, because the body must not run again.
- **A commit wakes the market.** Each commit on the control database wakes
  each serving process and each driver with remote tasks. A serving
  process opens a closed file of its own slots when the market holds a
  settled row of it.

- **A decision goes to a process that serves its queue.** The driver
  publishes one decision for each tail of the run. The row holds the
  history, the planned signals and the tail seq: the largest `seq` of the
  stored history. A serving process that registers the
  workflow type runs the cycle with the core executor and posts the
  command batch. The driver applies the batch only while the run shows the
  same tail seq, the same planned signals and the same cancel request.
  Otherwise the batch changes nothing, and the next drive publishes a
  fresh decision. The write fence of the slot guards each commit of the
  apply, as it guards a local cycle.
- **A run has one decision at a time.** The driver never replaces a
  published decision. A signal, a due timer or a cancel that arrives
  meanwhile waits for the verdict. Its claimant can run a local activity,
  so a second decision could run that body twice. A Postgres run also has
  one workflow task at a time.
- **A config change starts no second cycle.** An operator can declare the
  build of the driver compatible with a run, or the driver can start to
  serve its queue, also at a restart. The driver then decides the run
  itself. But a decision of the run can still wait for its verdict, and
  its decider can run an admitted local activity. So the driver checks
  one fence before it picks a path. While a decision of the run waits, the
  driver runs no inline cycle and publishes no second decision. A
  restarted driver adopts the claimed decisions at its first market sync.
  Until then it runs no inline cycle of a run with an open local activity.
  Only such a run can carry an admitted body. Each other run runs at once,
  also while the market cannot be reached. The next pass after a
  settled verdict, a cut claim or a returned claim decides again from the
  config of now. A claim that returns while the driver decides the run
  itself does not publish again, so the driver runs the body once,
  inline. The inline cycle then drops the admission of that body, so the
  run holds no slot of its key in a later wait. A Postgres workflow task is one row that one worker claims, and
  a claim takes only a `PENDING` row. So a change of builds or of queues
  starts no second claim there either.
- **A concurrency key bounds the decisions of a file.** A Postgres claim
  of a workflow task counts the claimed workflow tasks of its key, against
  the limit of its type. The driver gives each run with a published
  decision a slot of its key. An admitted local activity keeps the slot
  until the decision that runs its body settles. A run whose key is full
  publishes no decision and runs no inline cycle until a slot frees. A
  settle with no admitted body, a cut claim and a closed run free the
  slot. A Postgres task in `PENDING` holds no slot. So a decision gives
  its slot back once the market reports its row unclaimed, and a returned
  claim gives it back too. The claim of a decision of a keyed run waits
  until the driver admits it. So does the claim of a decision that carries
  an admitted local body, so that a queue hold can refuse it. The driver
  admits a claim only while the key has a free slot. At a full key, it drops the decision, and the run
  publishes again once a slot frees. So a decision that no decider can
  claim blocks no other run of its key. A restarted driver adopts the
  claimed decisions of its file at its first market sync. Until then each
  keyed run waits, and so does each inline cycle of a run with an open
  local activity. A decision of an older driver asks for no admission. So
  it keeps its slot until it settles, as before. Each run stores the
  limit of its type with its key, as a Postgres task row stores its cap.
  A remote verdict freezes that limit for each child that it starts. The
  stored limit wins over the registry of the driver, so an older build
  with a wider limit cannot widen it. The `PATCH` of an override runs
  `run_defaults::raise_live_concurrency_limits` on each file, as the
  Postgres raise pass lifts each live task row. It raises the stored limit
  of each open run to the new effective limit, the code limit after a
  clear. It never lowers a stored limit. The gate also reads a live
  higher override, for a run that starts before the raise reaches it.
  Only a run of an older file with no stored limit reads the registry
  limit. A paused run holds its slot only while a decider holds its
  decision. A claim of that decision during the pause gives the admitted
  body of the run no slot. A verdict that waits for the resume and an admitted
  local activity of a paused run hold no slot. A paused Postgres run holds
  no claimed workflow task either. After the resume, the admitted body of
  the run passes the slot gate again. A full key holds the body with no
  strike, as a Postgres claim skips the task of a full key.
- **A verdict with local attempts keeps them.** Its body ran, so the
  apply does not discard it for input that arrived later. The driver
  appends the planned events that the decision read, then the batch. New
  signals, a due timer and a cancel request wait for the next decision. A
  verdict for a paused run waits for the resume, and replay skips the
  pause events. A local attempt that ends in a pause past the frozen run
  deadline is kept too. After the resume, the settle reads the moved
  deadline, as Postgres times out only a `RUNNING` run. The frozen
  deadline does not cut the body, so the body runs on its own attempt
  budget. Another writer can append to the run while the decision is
  out: an update and its result, a remote activity result, an operator
  activity failure, a child result or an outbox outcome. The driver then
  appends the verdict after those events. Replay finds each of them by its
  id, or drains it at the cursor, so the batch matches as it did on the
  tail that the decision read. A tail with an event of another cycle is
  stale. So no foreign event runs a local body twice.
- **Postgres keeps the attempts too.** Postgres commits the schedule of
  a local activity before its body runs. A foreign append can take the
  event id of a later attempt. The worker then appends the attempt after
  the foreign events, so no re-drive runs the body again. A Postgres timer
  fires only in the ingest of a claim, so a timer fire never lands in a
  local body.
- **A verdict waits until its settle commits.** The driver keeps the
  decision of a verdict whose local body ran and whose settle fails, such
  as on a full disk. The drive then publishes no fresh decision, and the
  same verdict settles on the next try. A verdict that ran no body keeps
  its decision over a storage fault only. Any other error, such as an
  unknown child type, drops it. The next drive publishes a fresh decision,
  so a newer decider can decide it, as a failed Postgres workflow task is
  decided again. A failure after the batch commits leaves the batch stored.
  The retry then appends only the local attempts that history lacks, with
  the caps of the first try. A fault that never ends keeps the run where
  it is, as an inline cycle with the same fault stays. Each try fails
  again, and an operator close ends the wait. A verdict for a paused run
  keeps its decision the same way.
- **A restart keeps a posted verdict.** The decisions of a driver live in
  its memory, but the market row of a claimed or posted decision outlives
  the process. A restarted driver adopts the decision of that row, see
  `SqliteRuntime::adopt_remote_decision`. It adopts a `PENDING` row too,
  because a claim can take it at any time. It publishes no fresh decision
  of the run, so no second claim runs the body. The tail can have moved
  since the publish, by foreign appends only, such as a pause or a timer
  that the restarted driver fired. The adopted verdict then settles as any
  verdict on a moved tail does. A tail that a cycle moved, such as the
  settle of the same verdict, refuses the adoption. A run with more than one row adopts the last one that its
  driver published, and the older rows go. A row of a closed run is not
  adopted and goes. A verdict that settles nothing, such as a stale one,
  loses its decision, and its row goes in the same sync.
- **Postgres keeps a result over a failed commit in one process.** A
  Postgres worker runs a local activity inline. It retries a failed commit
  of the result in place. A result that outlasts those retries stays in
  the worker for 10 minutes, and its next claim of the task commits that
  result with no body. A claim of another worker process, or a claim after
  a restart, runs the body again. That is a Postgres gap. SQLite keeps the
  verdict in the market row, so the body runs once.
- **A decision of a dead claimant returns.** The sweep returns it as it
  returns an activity claim. At the poison-pill threshold the driver fails
  the run as a poison pill, with a dead letter, as the Postgres reclaimer
  does.
- **A read route reads the market row of remote work.** A remote task is
  `RUNNING` in its file, but only its market row says who holds it.
  `SqliteReader::queue_task_counts` and `running_task_ids` leave it out,
  and `SqliteReader::remote_tasks` names it. The plugin maps it through
  its market row. A row that is `PENDING`, `RETURNED`, claimed but not
  admitted, or missing waits. A waiting task is backlog and pending
  demand, as a Postgres `PENDING` row is. An admitted task is in flight,
  and the registry row of its claimant says whether the claimant lives.
  See [Queue admin routes](sqlite-plugin.md#queue-admin-routes) and
  [Stall diagnosis](sqlite-plugin.md#stall-diagnosis).

A single-file deployment has a market too. With no `database.url`, the
market lives in a control file beside the Harvest file, which each process
of the volume opens. The driver of the file keeps the queue rule of a
driver with no market. With no `[harvest.worker] queues` and no role pin,
it claims and decides each queue, as one driver of a file did before the
market. With either one, it claims and decides only the polled queues, and
it hands each other task and decision to the market. A standby process
claims from the market the rows of its own polled queues. So a second
process of the file can serve a queue that the driver does not serve.

A front and a per-tenant deployment have no market. A front drives no
file. The drivers of a per-tenant deployment claim and decide each queue
with no list. With a list, they claim and decide only the polled queues,
as a Postgres worker does. A run of another queue then waits for a
process that serves it.

#### `[harvest.worker] queues` (issue #2479)

The SQLite boot resolves the polled queues as the Postgres runner does:
the code declares the queues, and `[harvest.worker] queues` or the role
pin narrows them. A queue that the code does not declare stops the boot
with its name and the declared list. `GET /admin/config` reports
`queues`, `declared_queues` and `queue_source`. The boot warns once when no
live worker serves a declared queue. The worker row names the polled
queues. A driver with no market that claims each queue also names the queue of
each activity. So a front reads the same coverage as the driver.

### Front processes (issue #2948)

A process that does not drive a file serves it through a front handle. A
process with `harvest.worker_enabled = false` is a front for every file. It
is the SQLite twin of a Postgres API replica.

```text
read  ──► a reader of the file, opened for the call and closed after it
write ──► post (front id, file key, op) to harvest_fleet_inbox: PENDING
          driver of the file, at the wake of the post, each tick or at
          its open:
            the applied set of the file ──► the op through its own handle
            ──► the answer to the applied set ──► DONE with the answer
          the front reads the DONE answer at its wake, or withdraws the row
```

- **A front drives nothing.** It opens no runtime, runs no task, writes no
  worker row and joins no slot ownership. It keeps the token and audit
  store of the control file, as a standby does.
- **It needs a control database.** The inbox lives there. A single file
  with no `database.url` gets a control file beside the Harvest file:
  `app.harvest.db` gives `app.harvest.control.db`. The worker registry
  lives there too. Each process of the volume opens it, so a front of a single file boots with no app database,
  as a Postgres API replica does. A per-tenant front with no control
  database still fails the boot, because the process could not write at
  all.
- **The writes are start, signal, signal by workflow id, cancel, terminate
  and update.** Each one runs on the driver through the same call as a
  request there. A signal by workflow id resolves its key on the driver, in
  the command that delivers it. So the
  answer, a refusal included, is the answer of the driver.
- **Later writes take one generic op.** The op `write` holds a typed
  write, and its answer `wrote` holds the output of the driver. Each write
  has one copy of its code, and both the driver and a front run it. The
  op and the answer list the JSON pointers of their payload fields, and an
  erasure tombstones each one. These writes take the generic op:
  signal-with-start (the route, the webhook and connector triggers, the
  compensation route and the agent API), update-with-start, the redrive
  of a completion delivery and the registration of a completion trigger.
  The holds and the overrides take it too: the pause and the resume of a
  run, a queue and an activity type, a legal hold, a fairness weight, a
  build policy, a build ramp, a compat pair, a retry-now and a fail-now, the settle and the heartbeat of an external
  token, the throttle and rate-limit overrides, the rate-limit baseline,
  a forced breaker, an admission gate, a calendar and each batch of a
  type-defaults change. The run and operator writes take it too: a batch
  reset, a batch start and its slot groups, a batch operation, a reset
  and its dry run, a fork, a rerun, a DAG patch, trigger and retry, a
  triage patch, an erasure and each trigger target cascade in another
  slot file, each schedule write and backfill, and a retention run-now.
- **A route renders a refusal on the driver.** The route of a reset, a
  fork, a rerun, a DAG retry, a triage patch, an erasure and a schedule
  write answers a refusal with a body and an audit summary of its own.
  The driver renders that answer and sends the status, the body and the
  summary back. A rendered error keeps its status, its text, its field
  errors and its problem kind. So the front answers and audits as the
  driver does.
- **A write of many runs, or of no run, leaves no row.** An erasure finds
  the row of one run. A batch names many runs, and a schedule holds the
  input of no run. So the front removes the row of such a write once it
  holds the answer, as it does for a read.
- **A read of driver memory goes the same way.** The circuit breakers
  live in the memory of the driver. So `GET /admin/circuits` sends a
  read write, and the driver records no applied row for it.
  A driver of an older build refuses a write kind that it does not know
  at once, with a `503` that names it, such as
  `write:put_completion_trigger`.
- **A query goes the same way.** A query and the list of query names
  replay the run with the workflow code of a runtime, so the front sends
  each one to the driver. A query only reads. The driver records no
  applied row for it, and the front deletes its row once it reads the
  answer. The driver replays a query on a task of its own, as it does
  for a query of its own process. So a slow replay never holds a later
  write of the file.
- **A newer op gets a refusal.** A driver refuses at once a front op that
  its build does not know, with `503`. A driver of a build before the
  query op skips the row, so the front answers `503` at its deadline.
- **A write waits ten seconds for a driver.** A front with no answer by
  then withdraws its row and answers `503` with `Retry-After`. A withdrawn
  row never applies. The driver claims each row before it applies it, and
  a withdraw leaves a claimed row. The front then waits ten more seconds
  for the answer. With no answer by then, it answers `503` that says
  that the write can still apply.
- **A lost DONE applies nothing again.** The driver records each answer in
  `harvest_inbox_applied` of the file before the DONE write. The next drain
  answers the stored outcome.
- **An erasure reaches the inbox.** Each row of a front write names its
  run. An erasure of the run tombstones the input, the payload or the
  query args in the op, and the output of an update or a query in the
  answer. A refused write names the run that it reached. A
  signal-with-start and an update-with-start name no run before the
  answer, so the driver reads the newest run of the key after a refusal.
  A settle of an external token reads the run of the token. See
  [The inbox of the control database](#the-inbox-of-the-control-database).
- **A read sees a restore.** Each read opens a new reader, so a read after
  a restore reads the restored file, never the old inode.

### The wake-up across processes (issue #2948)

Postgres wakes a worker with `LISTEN` and `NOTIFY`. Each SQLite plugin
process with a control database runs one watcher on that database instead.

```text
a post or a DONE write of any process ──► COMMIT
  ──► PRAGMA data_version changes on every other connection
watcher thread, each 25 ms: PRAGMA data_version on its own connection
  changed ──► the inbox drain, the relay and each waiting front wake
```

- **A wake follows the commit.** `data_version` changes only when another
  connection commits a change. A post that rolls back sends no wake. A post
  wakes the watcher after its commit, and not before, as the Postgres
  sender does.
- **The inbox drain wakes.** The sweep of the slot and tenant files and the
  drain of the control file run at each commit. So a front write reaches an
  idle driver at once, also with the longest tick.
- **Each waiting front wakes.** A front reads its answer at each commit,
  and every 250 ms with no wake.
- **The relay wakes.** A request that waits for an inbox outcome ends its
  retry wait at the next commit. The relay then wakes the driver of the
  caller file, and only that driver.
- **The tick stays the floor.** A wake carries no row, and the woken code
  reads its rows again. So a merged or a lost wake costs latency only.
- **The watcher is on SQLite only.** The control database of the SQLite
  plugin is a SQLite database. An in-memory control database has no other
  process, so it gets no watcher.
- **The driver drains the control file too.** A front write to a run of
  the control file goes to the key `control`. The driver of the control
  file drains it each tick.

Limits:

- The op and its record in the applied set are two commits on the driver.
  A crash between them can apply the op again at the next drain. A start
  with a workflow id then finds the run of the first apply.
- The first open after a takeover re-applies each relay row that a
  restored file lacks. It does not re-apply a front row. A front write
  that a lost file held is lost with it.
- A front forwards each write of the HTTP API and the MCP tools. A file
  that moves between two drivers answers `503` with `Retry-After`.

### The write fence of a fleet file

A fleet host serves a Harvest file only while it owns the slot of the file
at the epoch of its open. `SqliteRuntime::open_fenced(path, fence)` opens a
file behind a [`WriteFence`](../crates/autumn-harvest-sqlite/src/fence.rs).
[ADR 0026](adr/0026-sqlite-shards-on-the-fleet.md) records the design.

```rust,ignore
struct Lease(AtomicBool);

impl WriteFence for Lease {
    fn admits(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

let mut rt = SqliteRuntime::open_fenced(&path, Arc::new(Lease(true.into())))?;
```

- A commit hook asks `admits()` inside each `COMMIT`. A `false` answer turns
  the `COMMIT` into a `ROLLBACK`, so a decision leaves no partial effect. The
  call answers `SqliteError::Fenced`.
- The hook goes in before the first write of the open. The schema step, the
  migration and the open reclaim pass through it.
- The first refusal is final. The runtime refuses each later write, even when
  the fence opens again. `is_fenced()` reports it. Reads still serve. Open
  the file again to drive it.
- A fence that names an epoch records it in the file at each open, with or
  without a replica. An open refuses a file that records a newer epoch,
  before any write.
- `admits()` runs inside the `SQLite` call of the commit. It must read memory
  only, and it must not send SQL.

The SQLite plugin opens each tenant Harvest file and each slot Harvest file
behind the fleet ownership. A commit lands while the host holds the slot at
the epoch of the open, and while the fleet does not close the tenant. A fenced tenant answers `421`, as
the fleet does for a slot that another host owns. Its driver stops, and the
plugin closes the tenant. The next open needs a held epoch.

By default a takeover across hosts can lose up to `rpo_secs` of
acknowledged writes: the new owner restores the last shipped generation.
Postgres loses none. With `ship_before_ack`, each write answers only after
the replica holds it, so a takeover loses no acknowledged write. See
[Ship before the answer](sqlite-plugin.md#ship-before-the-answer).
Without a replica, the new owner starts from its own copy of each file, or
from none. The plugin warns at boot when ownership is on and the tenant or
slot Harvest files have no replica. The boot refuses nothing.

Each fleet file is one shard. `SqliteRuntime::claim_shard(shard, key)`
stamps the slot of the file, and its key name, once. A claim with another
stamp fails with `SqliteError::ShardMismatch`, so a file that moves to
another key never opens. A claimed file mints each exec id on its slot. A
file with no claim, such as the control file, mints each exec id with no
shard. Each activity claim counts once on `harvest.shard.dispatched`, under
the slot of the file. A file with no claim counts under shard `0`, as the
Postgres default shard does. A decision has no task row here, so only an
activity counts. The plugin claims the routing slot of each tenant file. In slot mode
(`HarvestPlugin::sqlite_slots`) it claims the slot of each slot file. A
start then picks its slot with the Postgres shard rules. See
[Slot mode](sqlite-plugin.md#slot-mode).

`HarvestPlugin::sqlite_tenant_replica` ships the slot files too, under the
root of the fleet `harvest`. Without it, the plugin uses the `[replication]`
settings of the app. Each slot Harvest file ships under the epoch of its
slot. With `[database.fleet] restore_missing`, a new owner restores a
missing slot file at its first open. The wake sweep opens an owned slot
with due work, so a run on a slot of a lapsed host goes on with no
request. See [Slot mode](sqlite-plugin.md#ownership).

A broker connector, a webhook, an MCP tool or an HTTP start on a slot of
another host goes through the control inbox, and the owner applies it.

---

## 12. Gaps and follow-ups

Out-of-subset workflow primitives are rejected **loudly, by name** — never
silently dropped. A workflow reaching one of these surfaces
`SqliteError::Unsupported` (or a setup-time panic at registration) naming the
specific command/feature. The run then ends `FAILED` (see below):

- **A batch that breaks a solo rule**: a mutex acquire or an external
  activity beside another awaitable, or a local activity beside a durable
  awaitable. The token is `AcquireMutex`, `ScheduleExternalActivity` or
  `RunLocalActivity`. Postgres refuses the same batches.

Search attributes are supported since issue #2027. See
[§8](#list-describe-and-search-attributes-issue-2027).

A rejected execution ends `FAILED` (issue #1834). The drive that meets the
feature rolls back the whole cycle. It then seals the run in a new
transaction, with a typed `WorkflowFailed` event:

| Field | Value |
|---|---|
| `error_type` | `"UnsupportedFeature"` (`UNSUPPORTED_FEATURE_ERROR_TYPE`) |
| `details` | `{"feature": "<stable token>", "message": "<full text>"}`. The token is a command or field name, such as `RunLocalActivity` or `AcquireMutex`. |
| `non_retryable` | `true` |
| `error` | The `SqliteError::Unsupported` message |

The seal also removes the run's pending tasks, unfired timers and unkeyed
staged signals. The cycle's own cleanup rolled back, and nothing can use them
now. A keyed signal stays, so its key still dedupes (issue #2028).

That drive still returns `SqliteError::Unsupported`, so the caller sees the
reason. When the sealed run is a child or await target, the waiter's drive does
not return the error. The waiter records the typed failure instead. A later drive returns `RunState::Failed` and does not run the handler
again. `outcome()` returns `ExecutionOutcome::Failed`.

Only an unsupported feature or a history cap seals a run `FAILED`. An
execution timeout ends a run `TIMED_OUT`. Other errors leave
the run `RUNNING`:
an unregistered workflow or activity, a replay divergence, a contained panic
under its budget, or a failed task. A fix in the same runtime can then resume
the run.

A replay divergence blocks the run, as on Postgres. The run row stamps
`nd_blocked_at`, stores `nd_block_reason` and adds one to `nd_block_count`.
The search attributes get the divergence diagnostic. Its keys are
`failure_cause`, `event_index`, `expected`, `actual` and `workflow_type`. This
drive passes no worker build to the core executor, so the diagnostic has no
`build_id`. The run waits a
jittered backoff of `5s * 2^count`, capped at 300s. Both backends share the
rule in `autumn_harvest::nd_block`. A drive in the backoff runs no cycle, and
`next_wake_at` names the end of the backoff. The drive that blocks records
`harvest.workflow.non_determinism` and
`harvest.workflow.nondeterministic_block`. The next clean cycle clears the
block. A completed, failed or timed-out end clears it too. A cancel and a
terminate keep the stale marker, as on Postgres.

A failing execution does not block unrelated executions. `poll_once` still
drives the rest of the fleet in the same pass (issue #1530). `run_until_idle`
still converges the rest of the fleet in one call (issue #1555). Both report
the first execution error to the caller. A sealed execution is terminal, so
later passes skip it.

This backend has no non-goals. Every feature runs on both backends. The
parity guard below lists no refused route, option, field or command shape.
These differences remain, and each has a follow-up issue:

- **The driver claims its own tasks in FIFO order.** Only the task market
  claims by priority and fairness key. A driver drives each running run on
  each pass, so the order matters only when a cap holds tasks back.
- **A per-tenant deployment has no task market.** Its drivers claim and
  decide each queue with no list. With a list, a run of another queue
  waits for a process that serves it. See [The task market](#the-task-market-issue-2948).
- **A per-tenant front needs a control database.** With no `database.url`
  the boot stops. See [Front processes](#front-processes-issue-2948). A
  front cannot share the control file either.
- **A tenant file runs no canary probe.** Each slot file runs one. See the
  canary section of [`sqlite-plugin.md`](sqlite-plugin.md).

Sharding runs on slot files. Every Vantage page serves, and a list reads
every file. See [Slot mode](sqlite-plugin.md#slot-mode).

### The parity guard (issue #2942)

CI fails on a gap of a guarded surface that no allow list names. Each list
is in a test, and each entry names its issue:

| Surface | Guard | List |
|---|---|---|
| `WorkflowInfo`, `ActivityInfo`, `WorkflowSchedule` and the schedule override | `runtime/parity.rs` in this crate | `RUNTIME_GAPS` |
| Command shapes | `coverage.rs` in `autumn-harvest-conformance` | `COMMAND_GAPS` |
| Plugin options | `sqlite/parity.rs` in `autumn-harvest-plugin` | `OPTION_GAPS` |
| Management routes | `tests/sqlite_plugin/route_parity.rs` in `autumn-harvest-plugin` | `ROUTE_GAPS` |
| Vantage pages | `tests/sqlite_plugin/ui_parity.rs` in `autumn-harvest-plugin` | `ROUTE_GAPS`, through the JSON route of each page |

The page guard reads each route of the Postgres Vantage router. A page
that does not serve on SQLite fails the guard, unless `ROUTE_GAPS` lists
the JSON route behind it. The page guard has no list of its own.

Each guard also fails on a stale entry. So when a gap closes, its entry
goes in the same change. `cargo xtask audit parity-gaps` fails a change
that adds an entry, so a list only shrinks.

The registration and schedule refusals are tables. The code refuses
through the table, and the guard reads the same table. A census
destructures each option struct with no `..`, so a new Postgres field does
not compile until its author classifies it. A field is honored, inert,
refused or ignored. An ignored field is a gap. A refusal that Postgres
makes too is not a gap. `runtime/parity.rs` lists each one in `SHARED`.

A command shape that Postgres refuses too is not a gap. `coverage.rs`
lists each one in `POSTGRES_RULES`, with its evidence.

The ratchet compares the keys of each list. The plugin list keys an option
by its name, so a new wording of its reason is not a new entry. A rename of
a key reads as a new entry, so do not rename one.

The option guard covers the options of `HarvestPlugin` and of its builder.
It does not cover the `harvest.*` configuration. A process with
`harvest.worker_enabled = false` boots as a front. See
[Front processes](#front-processes-issue-2948).

DAGs shipped under #2934. Schedules and retention shipped under issue #2031.
`HarvestPlugin` serves the core management routes on this backend since
issue #2467. See [`sqlite-plugin.md`](sqlite-plugin.md).

The `WorkflowIdReusePolicy` matrix (see [§6](#6-starting-a-workflow)) shipped
under issue #1068. It is no longer a non-goal. Child workflows and commands
between runs (see [§9](#9-child-workflows-and-commands-between-runs)) shipped
under issue #2026.

Six commands append no event: `SetCurrentDetails`
(`ctx.set_current_details`), `PublishProgress`, `PublishDurableProgress`,
`RecordLog`, a re-park `WaitForActivity` and `WaitForSignal`. Postgres
appends no event for them either. `WaitForSignal` only names the wait. This
backend does not keep the current details.

`PublishDurableProgress` goes to `harvest_stream_chunks`, as on Postgres
(issue #1974). The core `progress` module holds the append rules of both
backends:

- `stream_offset` is the call ordinal of a chunk. A cycle that runs again
  offers the same offsets, and the first stored copy stays.
- Only an offset above the highest stored offset is new. A hole below it
  stays empty, so a reader never misses a chunk behind its cursor.
- A run keeps at most `DURABLE_STREAM_MAX_CHUNKS` chunks. One marker row at
  `i64::MAX` records the loss, and later chunks drop.
- The chunks share the cycle transaction. A failed write fails the cycle,
  so a committed cycle holds each of its chunks.
- A terminal or erased run takes no chunk. The terminal cycle writes its
  chunks before its outcome, so it keeps them.
- A purge removes the chunks with the run. An erasure deletes them and
  reports `stream_chunks_deleted`. A fork, a reset and a rerun do not copy
  them. They are plain JSON: the payload codecs do not encode them.

Read them with `SqliteRuntime::stream_chunks_after` or
`SqliteReader::stream_chunks_after`.

`PublishProgress` and an activity's `publish_progress` are ephemeral, as
on Postgres. They write nothing. SQLite has no `NOTIFY`, so a
`ProgressSink` takes the place of `pg_notify`. Install one with
`SqliteRuntime::set_progress_sink`. Without a sink, each chunk drops.

- The runtime gives the chunks of a cycle to the sink after its commit.
  A cycle that rolls back delivers none, as a rolled-back `pg_notify`
  sends none.
- The core `collect_progress_chunks` applies the cap of 10,000 chunks per
  cycle on both backends. The runtime logs one `WARN` with the count of
  the dropped chunks.
- A workflow chunk carries the epoch-prefixed `seq` of Postgres. A run
  that is driven again at the same position sends the same `seq` again,
  so a reader keeps the first copy.
- A terminal cycle delivers the chunks that it published before its
  outcome.
- Each committed cycle with a durable chunk calls `wake_durable` once.
  That is the wake of the durable stream.
- An activity attempt gets the sink as its `ActivityProgressSink`. Its
  chunks carry the attempt number and an index from 0. An inline local
  activity gets the same sink, as a Postgres local activity sends its
  chunks with `pg_notify`. A remote decider gives a local activity the sink
  of `decide_remote_relaying`, or its own sink with `decide_remote`. An
  attempt that the task market serves for another process sends its chunks
  through the market row, and so does the local activity of a remote
  decision. The driver of the file hands them to its sink, see
  [the task market](#the-task-market-issue-2948).

The plugin installs a sink that feeds an in-process hub. The chunks and
the wakes never leave the process. `GET /workflows/{id}/stream` and
`GET /workflows/{id}/stream/durable` read the hub and the stored chunks.
See [`sqlite-plugin.md`](sqlite-plugin.md#progress-streams).

Postgres also sends a `NOTIFY` on the events channel for each appended
event, each triage change and each search attribute upsert. The execution
event stream and the change stream wake on it. Here the runtime records a
change note instead.
Turn it on with `SqliteRuntime::record_change_notes(true)`, and take the
notes with `take_change_notes`.

- `TEMP` triggers of the writer connection record the notes in a `TEMP`
  table. A write that rolls back records none.
- A note names the run, the kind (`Events` or `Row`) and a count. The
  notes of one kind of one run merge between two drains.
- A triage update records a note only when a tag changes, as on Postgres.
  A search attribute upsert always records one, as on Postgres.
- The recording is off by default, so a runtime that never drains the
  notes keeps no table. `record_change_notes(false)` drops the notes that
  were not taken.
- The notes reach the writer connection only. A process that does not
  drive the file reads `SqliteReader::event_cursor` once, then
  `SqliteReader::runs_changed_after` with the cursor of its last read. It
  counts the runs that gained an event after the cursor, a search on the
  `rowid` of `harvest_events`. A highest `rowid` below the cursor, after a
  `VACUUM` or a delete of the newest rows, sets `rewound`. A triage change
  or a search attribute upsert appends no event, so that read misses it.
- So two persistent triggers of the file count those changes in the one
  row of `harvest_row_marks`. They fire on the same changes as the `TEMP`
  triggers, with the same conditions. `SqliteReader::row_mark` reads the
  count, and a reader of another process compares two reads. A file that
  the writer did not migrate yet reads 0.

The plugin driver turns it on, and gives the notes to its stream hub after
each command, each pass and each retention step. See
[`sqlite-plugin.md`](sqlite-plugin.md#execution-event-stream) and
[`sqlite-plugin.md`](sqlite-plugin.md#workflow-change-stream).

`RecordLog` goes to `harvest_workflow_logs` when a log policy is set (issue
#2468). Set it with `set_workflow_log_policy(Some(WorkflowLogPolicy::new()))`.
The rules are those of Postgres (issue #790):

- Each line is stored once, also when a cycle runs again.
- A run keeps at most `max_lines` lines. One marker row records the loss.
- The lines share the cycle transaction. A purge removes them with the run.
- The write is best effort. A savepoint rolls back a failed write, so the
  cycle commits without those lines.

Read them with `SqliteReader::workflow_logs`, `count_workflow_logs` and
`workflow_log_truncated`.

### Parity with Postgres (issue #2030)

The `autumn-harvest-conformance` crate runs one corpus of workflows on both
backends. Each scenario must give the same outcome and a replay-equivalent
history. Each primitive that this backend rejects must fail loudly, by name.
A guard fails when a command that this backend accepts has no scenario.
Each `#[dag]` feature has a scenario too (issue #2942). See
[`crates/autumn-harvest-conformance/README.md`](../crates/autumn-harvest-conformance/README.md).

---

## 13. Runnable examples

- **[`examples/quickstart.rs`](../crates/autumn-harvest-sqlite/examples/quickstart.rs)**
  — a complete order-processing workflow: open in-memory → register a workflow +
  two activities → start → `run_until_idle` → print the terminal outcome.

  ```text
  cargo run -p autumn-harvest-sqlite --example quickstart
  ```

- **[`examples/durability.rs`](../crates/autumn-harvest-sqlite/examples/durability.rs)**
  — crash recovery: drive to a signal block, drop the runtime, reopen the same
  file, deliver the signal, resume to completion — proving the run *resumed* (via
  replay) rather than *restarted*.

  ```text
  cargo run -p autumn-harvest-sqlite --example durability
  ```

- **[`examples/claude-agent-daemon/`](../examples/claude-agent-daemon/)** — a
  whole application on this backend: a local daemon that runs Claude agent
  sessions as durable workflows. It shows the drive loop
  ([§7](#7-the-drive-model)), signals with a deadline
  ([§8](#8-signals-queries-and-updates)), and crash recovery
  ([§10](#10-durability-and-crash-recovery)) in one place, and it runs with no API
  key against a scripted offline model.

  ```text
  cargo run -p claude-agent-daemon -- serve --workspace /tmp/agent-demo
  ```

- **[`examples/autoresearch/`](../examples/autoresearch/)** — Karpathy's
  autoresearch loop on this backend: a session parent, one experiment child per
  idea, and an agent child per proposal ([§9](#9-child-workflows-and-commands-between-runs)).
  It also uses a saga, mutexes, signals, a query, an update, schedules,
  continue-as-new and search attributes. It runs offline.

  ```text
  cargo run -p autoresearch -- init /tmp/ar-lab
  cargo run -p autoresearch -- run --lab /tmp/ar-lab --tag demo --experiments 8 --explore 100
  ```

For the full API/contract reference, run
`cargo doc --open -p autumn-harvest-sqlite`.
