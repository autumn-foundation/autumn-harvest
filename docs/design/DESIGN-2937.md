# DESIGN-2937: activity dispatch options on SQLite

Issue: #2937. Epic: #2019.

## Facts

`register_activity` on the SQLite runtime refuses seven `#[activity]`
options. Postgres honors each one. The rule of the epic is that every
feature runs on both backends.

| Option | Postgres behavior |
|---|---|
| `heartbeat_timeout` | A silent attempt times out. The clock counts from the last heartbeat, or from the claim. The timeout retries per the retry policy. The last attempt records `ActivityTimedOut { Heartbeat }`. |
| `schedule_to_start` | A `PENDING` task past `scheduled_at + schedule_to_start` records `ActivityTimedOut { ScheduleToStart }`. It is terminal. Each retry starts a new budget. |
| `circuit_breaker` | An in-memory breaker per activity and worker. An open breaker defers the claimed task, or fails it fast with the non-retryable `CircuitOpen` error. |
| `rate_limit_*` | A token bucket per static key, or per `dyn-rate:` key from the workflow input. A task with no token waits. |
| `max_concurrent` | At most `cap` tasks of one `concurrency_key` run at one time. Other tasks wait. |
| `requires` | Only a worker whose labels meet the requirements claims the task. Other workers leave it `PENDING`. |
| raised `max_input_bytes` / `max_result_bytes` | The cap of the activity is `max(declared, global)`. |

The SQLite runtime is one writer. A drain claims one task, runs its body,
and finalizes it. A body runs between two transactions.

## Brainstorm

- Reuse the core: `CircuitBreakerRegistry`, `eligibility`,
  `resolve_concurrency_key`, `ActivityFailure::circuit_open`,
  `WorkflowContext::with_activity_input_override`.
- Move `dynamic_rate_bucket_key` out of the `db`-gated `queue` module. Then
  both backends build the same bucket key.
- Snapshot the dispatch values on the task row at schedule, as Postgres
  does. A changed registration cannot change an in-flight task.
- Turn the claim into a scan over the ready tasks of a run. Each gate can
  skip a task, and a skipped task never blocks the tasks behind it.
- Defer a rate-limited task to its next token, so `next_wake_at` reports
  the right time.
- Park a task that this worker cannot serve. Unpark it when the labels
  change.
- Race an async body against a heartbeat timer that each heartbeat resets.

## Reverse brainstorm: how could this fail?

| Failure | Guard |
|---|---|
| A gated task blocks the ready tasks behind it. | The claim scans past a gated task. |
| A parked task makes a fleet host wake at once, for ever. | `next_wake_at` reads the deadline of a parked task, not its `run_at`. A parked task with no deadline adds no wake. |
| A task waits past its start deadline because a gate holds it. | A task past a deadline skips every gate, and the drain times it out. A deferral never moves `run_at` past a deadline. |
| A rate-limit token is spent on a task that a later gate refuses. | The bucket debit is the last gate. |
| A heartbeat in the channel does not wake the drain. | The drain polls the heartbeat channel, so each send wakes it. |
| A probe stays in flight after an error path. | A guard releases the probe when the drain does not report a result. |
| A late registration skips the gates. | The claim freezes the snapshot from the spec first, then runs the gates. |
| A heartbeat timeout retry loses the checkpoint. | A requeue does not touch `heartbeat_details`. |
| An old file has no new columns. | `migrate` adds each column. |

## Six thinking hats

- **White (facts):** Postgres keeps the breaker in memory per worker. Its
  claim path leaves a rate-limited row as it is. The `max_input_bytes`
  override is not wired on Postgres. Only its management stack reads it.
- **Red (feeling):** Seven options in one change is large. Each option has
  its own tests, so a reviewer can read them one at a time.
- **Black (risks):** The claim is the hottest statement. A scan reads past a
  task only when a gate skips it. An ordinary run reads one row, as before.
- **Yellow (benefits):** The refusal list of the parity guard shrinks by
  eight entries. One `#[activity]` declaration then runs unchanged on both
  backends.
- **Green (options):** A gate could live in SQL. SQLite has no
  `SKIP LOCKED`, and the single writer needs no lock. Rust gates in the
  claim transaction are simpler to read and to test.
- **Blue (process):** Write the failing tests first, one file for each
  group. Then remove the refusals and make the tests pass. Then update the
  docs and run every gate.

## Decision

### Task row snapshot

`harvest_tasks` gets these columns. `migrate` adds each one to an older
file.

| Column | Meaning |
|---|---|
| `heartbeat_timeout_ms` | The heartbeat timeout of an attempt. |
| `schedule_to_start_ms` | The start budget. A requeue sets `schedule_to_start_at = run_at + schedule_to_start_ms`. |
| `concurrency_key`, `concurrency_cap` | The group and the cap of `max_concurrent`. |
| `rate_limit_key` | The token bucket of the task. |
| `required_capabilities` | The parsed `requires`, as JSON. |
| `parked` | `1` while no label set of this worker can serve the task. |

`harvest_rate_limit_buckets` holds the buckets: `bucket_key`,
`refill_rate`, `burst`, `tokens` and `last_refilled_at`.

### Claim

The claim reads the ready tasks of a run in `seq` order, one row at a
time. Each read starts after the `seq` of the last row. The read leaves out
a parked task until one of its deadlines passes. For each task:

1. A task at or past its start or total deadline is claimed. The drain
   times it out.
2. A task whose requirements the labels do not meet is parked. The
   claim sets `parked = 1` only. `set_worker_labels` clears each park.
3. A task whose concurrency group is full is skipped, and nothing changes.
4. A task with no token is deferred to its next token. The deferral never
   passes a deadline.
5. Else the claim debits the token and takes the task.

### Drain

- A task past `schedule_to_start_at` records `ActivityTimedOut
  { ScheduleToStart }`. It is terminal.
- The breaker decides after the deadline checks. `Defer` moves the task
  back to `PENDING` and spends no attempt. `FailFast` records the
  `CircuitOpen` failure. Each body result goes back to the breaker.
- An async body races a heartbeat timer. At the timer, the drain drops the
  body. A synchronous body is checked after it returns. A heartbeat timeout
  retries per the retry policy. The last attempt records
  `ActivityTimedOut { Heartbeat }`.
- The result cap is `max(max_result_bytes, global)`.

### Workflow context

The decision cycle passes each `max_input_bytes` of a registered activity
to the context. The cap is `max(declared, global)`, as the core resolves it.

### Registration

`register_activity` panics on the inputs that Postgres refuses at build or
at worker start:

- `max_concurrent = 0`, two caps for one concurrency key, or a
  `concurrency_key` with no `max_concurrent`;
- a rate of zero or less, a key or a burst with no rate, a burst below one
  token, a reserved key prefix, a key expression on a local activity, or two rates for one key;
- a `requires` string that does not parse.

`SqliteRuntime::set_worker_labels` sets the labels. The plugin passes
`WorkerConfig::labels`.

## Acceptance criteria

1. Each option has a SQLite test that mirrors its Postgres test.
2. `unsupported_activity_feature` refuses only `schedule_to_close` on a
   local activity.
3. Each new history replays with `ReplaySucceeded` on `WorkflowReplayer`.
4. `docs/sqlite-backend.md`, `docs/sqlite-plugin.md` and the crate docs no
   longer list the refusals.
