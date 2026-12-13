## SQLite: activity dispatch options (issue #2937)

`SqliteRuntime::register_activity` no longer panics on a dispatch option.
`unsupported_activity_feature` now refuses only `schedule_to_close` on a
local activity, as Postgres does. Each option runs with the Postgres
semantics:

- **`heartbeat_timeout`.** An attempt with no heartbeat in the window fails
  with `timeout: Heartbeat for <name>`. It retries per the policy and keeps
  its checkpoint. The last attempt records `ActivityTimedOut { Heartbeat }`.
  An async body is dropped when its watchdog fires. The check uses the send
  time of each heartbeat, so a body that blocks cannot hide a silent span.
- **`schedule_to_start`.** A task that does not start in time records
  `ActivityTimedOut { ScheduleToStart }`. A retry and a circuit defer move
  the start. A rate-limit wait does not.
- **`circuit_breaker`.** The core `CircuitBreakerRegistry` admits each
  attempt. `Defer` requeues the task with no attempt spent. `FailFast`
  records `ActivityFailure::circuit_open`. A rate-limited task takes its
  token only after the breaker allows the call.
- **`rate_limit_*`.** A token bucket per key in the new
  `harvest_rate_limit_buckets` table. A dynamic key uses the core
  `dynamic_rate_bucket_key`, now public in `autumn_harvest::rate_bucket_key`.
- **`max_concurrent`.** The claim skips a task while its key has a full
  count of `RUNNING` tasks. A `concurrency_key` with no `max_concurrent` is
  refused, as on Postgres.
- **`requires`.** A task that the worker labels do not meet is parked.
  `SqliteRuntime::set_worker_labels` sets the labels and clears each park.
  `HarvestPlugin` passes `WorkerConfig::labels`.
- **Raised caps.** The larger of the declared and the global
  `max_input_bytes` / `max_result_bytes` applies.

The claim is now a scan over the ready tasks of a run, so a gated task does
not block the tasks behind it. The registration panics on an invalid
option, with the rules of the Postgres builder.

Schema: `migrate` adds seven columns to `harvest_tasks`, the partial index
`idx_harvest_tasks_running_key`, the partial index
`idx_harvest_tasks_parked` and the bucket table. No `WorkflowEvent`
variant is new. No event is rewritten.

Both backends: the builder now refuses a rate limit burst below one token.
A claim takes one whole token, so such a bucket never admits a task.

Postgres: a declared `max_input_bytes` now raises the input cap of the
workflow context. Before, the worker applied only the global cap.

Tests: one `dispatch_*` integration file per option, each mirroring its
Postgres test. Each terminal history replays with `ReplaySucceeded` on
`WorkflowReplayer`.
