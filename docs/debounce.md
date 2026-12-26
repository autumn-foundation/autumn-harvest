# Debounced workflow starts (issue #499)

Triggers often come in bursts. A webhook provider retries one delivery five
times. A user clicks "save" again and again. One change upstream sends a
dozen row-change notices. Without a debounce, each trigger starts its own
run, and each run does the same work.

A **debounce** collapses a burst of starts for one key into one run. The
run starts when the key has been quiet for a window. A cap makes sure that
a key that never goes quiet still gets its run.

## Declare a debounce

Put the policy on the workflow:

```rust
use autumn_harvest::prelude::*;

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct AccountEvent {
    account_id: String,
    payload: serde_json::Value,
}

#[workflow(debounce(key = "input.account_id", window = "30s", max_wait = "5m"))]
async fn sync_account(ctx: &WorkflowContext, event: AccountEvent) -> Result<(), String> {
    let _ = (ctx, event);
    Ok(())
}
```

- `key` is a dot path into the workflow input. The `input.` prefix is
  optional, so `"input.account_id"` and `"account_id"` are the same. A
  nested path such as `"event.tenant_id"` walks into nested objects. The
  resolver is the one that per-key concurrency uses.
- `window` is the quiet time. It is required.
- `max_wait` is the cap on the total delay. It is optional.

The macro checks each duration at compile time. It accepts runs of digits
and a unit, such as `"30s"`, `"5m"`, `"1h"` or `"2d"`. A zero duration is a
build error.

A workflow that you register by hand takes the same policy through
`WorkflowInfo::with_debounce`:

```rust
use autumn_harvest::debounce::DebouncePolicy;
use std::time::Duration;

fn account_policy() -> DebouncePolicy {
    DebouncePolicy {
        key_expr: "input.account_id",
        window: Duration::from_secs(30),
        max_wait: Some(Duration::from_secs(300)),
    }
}
```

## What a debounce does

**Trailing edge.** Each start for a key sets its fire time to
`now + window`. The run starts only after `window` passes with no new start
for that key.

**One run per burst.** K starts for one key inside the window give exactly
one run.

**Last input wins.** The run gets the input of the last start, and its start
options: memo, search attributes, priority, timeouts and the reuse policy.
Do not write a workflow that expects the first input.

**The first id stays.** The run gets the workflow id of the first start in
the burst. Each later start returns that id, not its own. So every caller in
a burst can track the same run.

**The cap.** The fire time is never after `first_seen + max_wait`. A key that
gets a start every few seconds, without end, still starts a run when the cap
comes. Then the next start opens a new burst. With no `max_wait`, the cap is
`WorkerConfig::default_debounce_max_wait`, 1 hour by default. Change it with
`with_default_debounce_max_wait`.

In one formula, the fire time after each start is
`min(now + window, first_seen + max_wait)`.

**No key, no debounce.** When the key path is missing, or resolves to JSON
`null`, the start does not debounce. It starts a run at once, as a workflow
with no policy does.

## Start a debounced run

### Postgres

A debounced start goes through the HTTP start route,
`POST /workflows/{name}/start`. The route stores the start and returns
`202 Accepted`:

```json
{
  "debounced": true,
  "workflow_name": "sync_account",
  "workflow_id": "wf-6c1d...",
  "debounce_key": "acct_42",
  "fire_at": "2026-12-14T10:15:30Z",
  "pending_count": 3
}
```

`workflow_id` is the id of the run to come. `fire_at` is the fire time after
this start. `pending_count` counts the starts that the burst holds, this one
included.

The typed client cannot return a run that does not exist yet. So a typed
start of a workflow whose key resolves fails with `HarvestError::Config`,
and names the HTTP route. The same rule applies to each start-or-attach
stub that `#[workflow]` and `#[update]` generate, `signal_with_start`
included.

### SQLite

`SqliteRuntime::admit_start` holds the start and returns
`Admission::Debounced`, with `workflow_id`, `debounce_key`, `fire_at` and
`pending_count`. A drive pass starts the run when it is due, and
`next_wake_at` reports that time. A plain `start_workflow` of a workflow
whose key resolves returns `SqliteError::DeferrableStart`. Read
[the SQLite backend guide](sqlite-backend.md#workflow-admission-options) for
the other admission options.

## When the run starts

On Postgres, the timeout checker fires due debounce rows on each tick. One
transaction claims a row, starts its run and deletes the row. So a crash
between the steps cannot start two runs or lose the start. Each tick fires
at most `DEBOUNCE_FIRE_BATCH_SIZE` rows on a shard, 100 at this time. The
rest wait for the next tick.

The tick interval is `ScannerConfig::timeout_interval`. When it is `None`,
the worker poll interval applies, 500 ms by default. So a run starts up to
one interval after its fire time. A start that comes in after the fire time
but before the claim joins the same row and moves its fire time again.

The debounce row lives on the shard of its key. Every start for one key
lands on that shard, so the collapse holds. The run is created on that shard
too. Debounce is shard-local: read
[Debounce coordination is shard-local](sharding.md#debounce-coordination-is-shard-local-issue-499).

## Keys

Choose a key that names the unit of work, such as an account, a document or
a tenant. A key that is too wide, such as a constant, collapses unrelated
work into one run. A key that is too narrow, such as an event id, never
collapses anything.

A resolved key can be at most `DEBOUNCE_KEY_MAX_BYTES` (2048 bytes). A longer
key is refused at admission, and nothing is stored. Hash or cut a long
natural key before you use it.

## What a debounce cannot combine with

A debounced start is deferred, so some start options have no meaning for it.
The start route refuses a debounced start with any of these:

- `start_at` or `delay`;
- an event batch or a start throttle that also applies to the input;
- a tenant-bound start;
- `idempotency_key` or `fairness_key`;
- a `conflict_policy` other than `unspecified`;
- an explicit `shard_id` or `residency_key`.

A signal-with-start that would create a run refuses a debounce. A
continue-as-new does not consult the debounce of its target. It continues a
run and does not start one.

An admission gate applies to the shard of the debounce key. A gated start
gets `503` and changes no row. A row that was already stored stays as it was.

## Replay

The debounce runs before `WorkflowStarted` is written. It adds no
`WorkflowEvent` variant, and the run that it starts replays as any other
run. A start that a burst absorbs writes no event at all.

## Watch it

- `harvest.workflow.debounced` counts the starts that a pending row absorbs.
  Its label is `workflow`. The key is not a label, because it comes from
  user input and has no bound. The engine admission counts it after its
  commit: `debounce::admit_debounced_start_recorded` on Postgres and
  `admit_start` on SQLite. A gated admission counts nothing.
- `harvest.workflow.debounce_fired` counts the rows that fire a run. Its
  labels are `workflow` and `queue`.
- `GET /admin/debounce` lists each pending row on each shard: the workflow,
  the key, the workflow id, the fire time, the cap, the start count and the
  shard. It needs the admin role, because it shows raw keys. On SQLite,
  `SqliteReader::held_debounces` gives the same view, and the plugin serves
  it on the same route.

The ratio of `debounced` to `debounce_fired` is the collapse factor of a
workflow.

## Choose a window and a cap

The window is the cost of a trigger that comes alone: its run waits one
window. The cap is the worst delay of a key that never goes quiet. Choose
the window just longer than the gap between triggers in one burst, and the
cap from the delay that you can accept.

The debounce tape replays a recorded trigger log through the production
deadline code. It reports the runs that each window gives and the worst
delay, with or without poller lag. Read
[Debounce tape](dag-and-retry-analyses.md#debounce-tape-debounce_tape).

## Debounce, throttle or batch

| You want | Use |
| --- | --- |
| One run for a burst, with the last input | A debounce |
| Every start, at a bounded rate | A start throttle |
| One run with every payload of a burst | An event batch |

At most one of the three can apply to one input. Two that apply give an
error. [Macro Usage](architecture.md#macro-usage) lists the attributes of
each one.

## Example

`crates/autumn-harvest/examples/debounce_webhook.rs` collapses the webhook
retries of one account into one run.
