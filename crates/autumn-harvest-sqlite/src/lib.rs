//! Embedded, single-writer **`SQLite`** backend for `autumn-harvest` — an
//! edge / local-first workflow runtime.
//!
//! The hard part of `autumn-harvest` is the deterministic replay engine:
//! `run_workflow`, [`WorkflowEvent`](autumn_harvest::WorkflowEvent), the history
//! matcher and `WorkflowContext`. That core is already backend-neutral. It
//! consumes plain values (an `ExecutionId`, a `Vec<WorkflowEvent>`, a handler
//! `fn`, a JSON input) and needs no database connection or trait object.
//!
//! This crate reuses that core **wholesale** and reimplements only
//! *persistence*. It reimplements the event store ([`store`]), the task queue and
//! durable timers ([`queue`]), and the worker pass ([`worker`]). It runs on
//! embedded `SQLite` via `rusqlite` (`bundled`, so no system `SQLite` and no
//! Docker are required). It depends on `autumn-harvest` with
//! `default-features = false`, so no Diesel/Postgres is pulled in.
//!
//! A history from this backend is byte-identical, **per event**, to one the
//! Postgres backend writes. Both serialize `WorkflowEvent` in the same
//! adjacently-tagged `#[serde(tag = "type", content = "data")]` form. So the
//! history replays unchanged on the core `WorkflowReplayer`. The cross-backend
//! tests assert that property.
//!
//! # The single-writer / single-server contract
//!
//! This backend assumes **one writer process** against **one** `SQLite` file:
//!
//! - **The contract is enforced (issue #1834).** [`SqliteRuntime::open`] takes an
//!   exclusive OS lock on `<database>.lock`. A second runtime on the same file
//!   fails fast with [`SqliteError::DatabaseLocked`], before it changes the file.
//!   The lock dies with its process, so a crash leaves no stale lock. A read-only
//!   inspector connection still works. Do not delete the lock file while a
//!   runtime runs. [`held_by_another_process`] probes the lock with no wait.
//!   A fleet host on a shared volume uses it to refuse a file that a sibling
//!   process drives (issue #2948).
//! - **A fleet file fences each commit.** [`SqliteRuntime::open_fenced`] puts
//!   a commit hook in front of each write, migration included. A closed
//!   [`fence::WriteFence`] rolls the commit back with [`SqliteError::Fenced`].
//!   The first refusal is final, so a stale owner never commits again.
//! - **`BEGIN IMMEDIATE` replaces `SELECT … FOR UPDATE SKIP LOCKED`.** A task
//!   claim takes `SQLite`'s database-level write lock up front, selects the oldest
//!   ready task, and flips it to `RUNNING`. Under the single-writer assumption
//!   this is exactly-once by construction — no two claimers race.
//! - **Polling replaces `LISTEN`/`NOTIFY`.** `SQLite` has no push notification.
//!   So the driver drains all ready work, re-runs the workflow, and repeats
//!   until a run is terminal or blocked
//!   ([`SqliteRuntime::run_until_blocked`] / [`SqliteRuntime::run_until_idle`]).
//! - **Restart = drop the runtime + re-open the file.** All state is in the
//!   database. [`SqliteRuntime::open`] reclaims any task stranded `RUNNING` by a
//!   crash. There is one server, so a `RUNNING` row at startup is an orphan.
//!   The workflow then resumes purely by deterministic replay. So activity
//!   execution is **at-least-once**. A crash *after a body runs but before its
//!   result commits* re-runs the body on resume. Write activity bodies to be
//!   idempotent.
//! - **Bodies overlap on one task.**
//!   [`SqliteRuntime::set_max_concurrent_activities`] sets how many bodies one
//!   drive runs at once. They overlap while they await. The decisions and the
//!   commits stay serial.
//! - **Durable timers use the real wall clock, at millisecond precision.** A
//!   timer stores its absolute deadline at arm time (`now + duration`) in epoch
//!   MILLISECONDS (issue #1069). So a fractional-second arm never fires before
//!   its true deadline. A `duration = 1s` timer armed at `…000.900` fires at
//!   `…001.900`, not the floored `…001.001`. On any pass, timers whose deadline
//!   has passed fire. There is no virtual clock to persist or reset, so timers are
//!   naturally monotonic across restarts. The public drivers read
//!   [`jiff::Timestamp::now`] **once per decision cycle** (issue #1069). So a timer
//!   armed after a real-time activity anchors to its true arm instant, not the
//!   start of the driver call. The `*_as_of` variants inject a single as-of time
//!   for deterministic, sleep-free tests.
//!   Timers that share a `fire_at` fire in `(fire_at, arm_seq)` order, for
//!   example `tokio::join!(ctx.timer("a", 1), ctx.timer("b", 1))`. So their
//!   `TimerFired` events land in `TimerStarted`-append order. The core matcher
//!   requires that order to replay (issue #1069).
//! - **Declared/per-call retry policies are honored IN FULL.** The typed
//!   `ctx.execute_activity(&info, ...)` / `execute_activity_with_opts` path
//!   carries the resolved [`RetryPolicy`](autumn_harvest::policy::RetryPolicy).
//!   It travels in the scheduling command's `retry_policy_override`. The backend
//!   persists the WHOLE policy (`retry_policy_json` on the task row). The worker
//!   honors all of it (issue #1069). It prefers `max_attempts` to the registered
//!   [`ActivitySpec`] cap.
//!   For **backoff timing**, a retryable failure is requeued at
//!   `failure_now + compute_retry_delay_with_seed(policy, attempt, seed)`, the
//!   shared core helper. So the workflow BLOCKS on
//!   the backing-off activity until the driver advances the clock past the
//!   deadline. It does not busy-retry.
//!   For **non-retryable classification**, a typed `non_retryable` failure fails
//!   terminally on the first attempt, whatever `max_attempts` says. So does a
//!   failure that matches the policy's `non_retryable_errors` list, legacy
//!   `Err(String)` included, via the core's `is_non_retryable` rule. So a
//!   non-retryable error never repeats side effects.
//!   The backoff anchors to `failure_now`, the instant the body returned. It is
//!   re-read from the clock seam at *finalize* time. It is NOT the pre-body
//!   cycle-start `now` (issue #1069). So a body that ran for real time before it
//!   failed schedules its next attempt `delay` after the failure. That matches
//!   the Postgres path, which computes the delay AFTER it handles the result.
//!   A **zero** computed delay is an IMMEDIATE retry, requeued at the cycle-start
//!   `now`. It re-claims in the same drain pass, so the retry sequence converges
//!   in one call. This covers the raw `execute_activity_raw` path (no override,
//!   no policy non-retryable list). It also covers a zero-interval policy like
//!   `RetryPolicy::fixed(n, 0ms)`. Only a POSITIVE backoff anchors to
//!   `failure_now`.
//!   **A dispatched retry takes the seeded jitter of Postgres.** A
//!   `RetryPolicy` with `JitterPolicy::Full`/`Equal`/`Decorrelated` jitters
//!   the base delay with the seed of the run and activity ids
//!   (`retry_stream_seed_from_ids`). So both backends pick the same delay,
//!   and many failed tasks do not all retry at one time. Retry timing
//!   (`run_at`) is not recorded in `harvest_events`, so the jitter has no
//!   replay or byte-identity impact (issue #1069).
//! - **Activity `start_to_close` timeouts are honored.** The declared or per-call
//!   `start_to_close` comes from `#[activity(start_to_close = "…")]` or
//!   `execute_activity_with_opts`. It flows through the scheduling command's
//!   `start_to_close_override`. The backend persists it in milliseconds on the task
//!   row. The worker enforces it as a **post-execution outcome** (issue #1069).
//!   The drive does not cancel a body mid-flight in a single-writer runtime. So a
//!   body that runs past its budget fails its attempt, in place of its result.
//!   The attempt retries per the retry policy, as on Postgres (ADR 0005). The
//!   last attempt records `ActivityTimedOut { StartToClose }`. The
//!   workflow observes [`HarvestError::Timeout`](autumn_harvest::HarvestError::Timeout)
//!   and drives its own timeout branch. The event is byte-equivalent to the one the
//!   Postgres timeout scanner records. The wall-clock behavior differs: the body
//!   runs to completion before the timeout is recorded. The history stays
//!   replay-safe, because the outcome is recorded once and replay never re-runs the
//!   body. `None` means no budget, so the activity is unbounded, as before.
//! - **Typed workflow failures preserve their metadata.** A `#[workflow]` that
//!   returns a typed [`WorkflowFailure`](autumn_harvest::failure::WorkflowFailure)
//!   (issue #767) is decoded from its `harvest_workflow_failure_v1` wire envelope.
//!   That happens before the terminal `WorkflowFailed` event is appended. So the
//!   event carries the typed `error_type`/`details`, and the execution `error`
//!   column holds the human message. This is byte-equivalent to the Postgres
//!   terminal path (issue #1069). A legacy `Err(String)` is unchanged (all typed
//!   fields `None`).
//! - **Typed ACTIVITY failures preserve their metadata too.** A registered
//!   activity that returns an encoded
//!   [`ActivityFailure`](autumn_harvest::failure::ActivityFailure) (issue #227) is
//!   decoded (`failure::parse_error_payload_full`). That happens before the
//!   terminal `ActivityFailed` event is appended. So the event carries the typed
//!   `error_type`/`details`/`non_retryable` and the human `message`, never the raw
//!   `harvest_activity_failure_v1` envelope. This is byte-equivalent to the
//!   Postgres worker's `finalize_activity_failure` (issue #1069). A legacy
//!   `Err(String)` decodes to `error_type = "Error"`, `non_retryable = false`,
//!   `details = None`, unchanged.
//! - **Payload depth is capped at ingress and on activity output** (issues #2157 and
//!   #2216). `serde_json` reads at most
//!   128 levels. A start input, memo, signal payload or update input that nests deeper than
//!   [`MAX_PAYLOAD_DEPTH`] is refused with [`SqliteError::PayloadTooDeep`] before
//!   anything is persisted. The run stays live and the driver stays healthy.
//!   An activity result that nests too deep becomes a non-retryable
//!   [`PAYLOAD_TOO_DEEP_ERROR_TYPE`] failure, for a remote or a local activity.
//!   The workflow sees the failure. A local failure keeps only its message. A
//!   heartbeat that nests too deep is dropped, and the last good checkpoint stays.
//!   A too-deep result or heartbeat is never stored.
//!   A value from workflow code (issue #2224) is refused at the call site with
//!   `HarvestError::PayloadTooDeep`. That covers activity, local activity, child and
//!   continue-as-new input, external signal payloads and side-effect values. The
//!   workflow can handle the error. A workflow result that nests too deep fails the
//!   run with a non-retryable [`PAYLOAD_TOO_DEEP_ERROR_TYPE`] failure. An update
//!   result that nests too deep fails the update.
//! - **Payload-size caps are enforced at every boundary, matching the core** (issue
//!   #252). A caller-supplied payload over its byte cap is refused before it can
//!   enter `harvest_events`. So this backend never stores an unbounded history
//!   row. It never accepts a payload that the Postgres path rejects.
//!   Two ingress checks run BEFORE anything is persisted, and both fail with
//!   [`SqliteError::PayloadTooLarge`]. The **workflow START input**
//!   (`start_workflow`) has a cap of `DEFAULT_MAX_WORKFLOW_INPUT_BYTES` = 2 MiB.
//!   An **inbound signal payload** (`send_signal`) has a cap of
//!   `DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES` = 256 KiB. The signal cap is checked
//!   AFTER the not-found and terminal-target rejections.
//!   An oversized **activity RESULT** (over `DEFAULT_MAX_ACTIVITY_RESULT_BYTES` =
//!   2 MiB) is not stored as an unbounded `ActivityCompleted`. It is normalized
//!   into a NON-RETRYABLE `PayloadTooLarge` `ActivityFailed`, exactly as the
//!   Postgres worker's `handle_activity_result` does. The workflow observes the
//!   failure and drives its own error branch.
//!   The reused core [`WorkflowContext`] enforces the **activity INPUT**
//!   (schedule time), **side-effect value**, **continue-as-new input**,
//!   **child-workflow input** and **external-signal payload** caps itself.
//!   The last two apply because this backend supports child workflows and external
//!   signals (issue #2026). The executor threads the same global caps into the
//!   context. So the only boundaries this backend enforces directly are the two
//!   ingress rejections and the activity-result normalization. Each cap is the
//!   GLOBAL default constant. A type that declares a larger `max_input_bytes` or
//!   `max_result_bytes` raises its own cap. The payload caps of a builder do not
//!   reach this backend. A `0` cap means uncapped, matching the core convention.
//!
//! # Crash-model bound (accepted non-goal)
//!
//! The only residual crash window is **mid activity body**. A crash while a body
//! executes leaves the task `RUNNING`. The orphan reclaim on the next
//! [`open`](SqliteRuntime::open) recovers it and re-runs the body, at-least-once.
//! A power loss can also drop the newest results of a live run, and their
//! bodies re-run. It never drops a commit that a drive call returned.
//! A runtime has no heartbeat-timeout / poison-pill reclaimer for a *live* peer.
//! The plugin hands the files of a peer process that exits to a survivor on the
//! same volume. A fleet host takes over the tenant and slot files of a lapsed
//! host from their replica. The control file stays on its volume.
//!
//! # Usage sketch
//!
//! ```no_run
//! use autumn_harvest::prelude::*;
//! use autumn_harvest_sqlite::SqliteRuntime;
//!
//! #[workflow]
//! async fn greet(ctx: &WorkflowContext, name: String) -> Result<String, String> {
//!     let greeting: String = ctx
//!         .execute_activity(&say_hello_info(), name)
//!         .await
//!         .map_err(|e| e.to_string())?;
//!     Ok(greeting)
//! }
//!
//! // The `#[activity]` body runs with a real `ActivityContext` (issue #2024).
//! // The same fn runs unchanged on the Postgres backend.
//! #[activity]
//! async fn say_hello(ctx: &ActivityContext, name: String) -> Result<String, String> {
//!     Ok(format!("hello {name}, attempt {}", ctx.attempt()))
//! }
//!
//! # async fn run() -> Result<(), autumn_harvest_sqlite::SqliteError> {
//! let mut rt = SqliteRuntime::open("workflows.db")?;
//! rt.register_workflow(&greet_info());
//! // The audited, `ActivityInfo`-driven registration: any declared `#[activity(...)]`
//! // default is HONORED (e.g. `schedule_to_close`) or REJECTED LOUDLY at setup, never
//! // silently dropped. Use `register_activity_with_body` to run a synchronous stub
//! // in place of the body, or `register_activity_raw(name, ActivitySpec::new(..))`
//! // for a hand-made body that carries no declared defaults.
//! rt.register_activity(&say_hello_info());
//!
//! let exec = rt.start_workflow("greet", serde_json::json!("world"))?;
//! rt.run_until_blocked(exec).await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Child workflows and commands between runs (issue #2026)
//!
//! A workflow can start a child, await another run, and signal or cancel
//! another run. Each command takes effect in the caller's decision
//! transaction. One database holds every run, so a single file needs no
//! relay.
//!
//! - **Attached child** — `ctx.spawn_child_workflow(...)`. The parent records
//!   `ChildWorkflowStarted`. The child gets its own row, with a parent link.
//!   Its `workflow_id` is its execution id. Its terminal writes
//!   `ChildWorkflowCompleted` or `ChildWorkflowFailed` to the parent in the
//!   same transaction. A typed failure keeps `error_type`, `details` and
//!   `non_retryable`. A cancelled child fails the parent's await with
//!   `child workflow cancelled: <reason>`, and a terminated child with
//!   `child workflow terminated: <reason>`. A child cannot continue as new.
//!   It fails with the Postgres text instead. A parent child-timeout deadline
//!   that is due fires first, so a late child loses to it, as on Postgres.
//! - **Detached child** — `ctx.spawn_child_workflow_detached(...)`. The parent
//!   records `ChildWorkflowSpawnedDetached` and does not wait. When the parent
//!   closes, `request_cancel` cancels a running child (reason `parent closed`),
//!   `terminate` fails it (`ParentClosed`), and `abandon` leaves it. The parent
//!   records `ChildWorkflowCascadeApplied` for each child it cascades to. The
//!   cascade reaches every level of a chain of detached children.
//! - **Await** — `ctx.await_external_workflow(...)` reads another run's result.
//!   A running target leaves the await open. Each later cycle checks it again.
//!   An await follows a target that continues as new to its last run.
//! - **Signal** — `ctx.signal_external_workflow(...)`, also by workflow id.
//!   A running target gets a staged signal. A terminal target fails the call
//!   with `target_terminal`, or `not_running` by workflow id. An idempotency
//!   key that the target already holds reports delivered and stages nothing.
//!   By workflow id, the key dedups across every run of that id. A keyed row
//!   stays when its run closes, so the dedup outlives a cancel.
//! - **Cancel** — `ctx.request_cancel_external_workflow(...)`, also by workflow
//!   id. A running target ends `CANCELLED` with reason `cancelled by external
//!   request`. Its body does not run again, unlike the cooperative
//!   [`SqliteRuntime::cancel`]. This matches Postgres. A terminal target is a no-op
//!   success. A run that its own cancel seals, through a cascade, applies no
//!   more of its batch.
//!
//! With a single file, an unknown target fails at once with
//! `target_unknown`. Postgres waits a grace window first, because another
//! shard can still create the run. A single file has no other shard, so its
//! answer is final.
//!
//! Slot mode of the plugin spreads the runs over many files. A request to a
//! run in another file then records only its request event, as the Postgres
//! rule of `inline_delivery_allowed` decides. The outbox table
//! `harvest_external_outbox_pending` keeps it, and the run parks as
//! [`RunState::WaitingDelivery`]. The plugin relay reads it with
//! [`SqliteRuntime::next_external_requests`], delivers it in the target file,
//! and records the outcome with [`SqliteRuntime::resolve_external_request`].
//! Each read resumes after the page of the read before and wraps to the
//! oldest row. A fixed oldest-first page lets awaits of live runs hide each
//! newer request.
//! `target_unknown` then waits for the grace window, through
//! [`SqliteRuntime::fail_unknown_target`].
//!
//! A `Distributed`, `Shard` or `ResidencyKey` child resolves through the
//! router of a claimed file, as on a Postgres worker. A child of another
//! slot gets one row of `harvest_cross_shard_children` in the parent file,
//! and the parent parks as [`RunState::WaitingDelivery`]. The relay reads
//! the rows with [`SqliteRuntime::next_cross_slot_children`], and creates
//! the child in its own file. It pulls the terminal back, and moves a
//! race-loser cancel and a parent-close cascade over the boundary. A
//! runtime with no fleet cannot relay. Its cycle fails closed and waits.
//! An erasure of the parent lists each such child from its row or from
//! the history of the parent. [`SqliteRuntime::erase_cross_slot_child`]
//! erases it in its own file.
//!
//! A run that waits on a `RUNNING` child or await target parks as
//! [`RunState::WaitingWorkflow`]. [`SqliteRuntime::run_until_blocked`] then
//! drives each such run in the same call. When all of them block, the waiter
//! returns `WaitingWorkflow` naming the run it waits on directly. The fleet
//! drivers treat it as blocked. A drive that starts an unregistered child
//! workflow returns [`SqliteError::UnknownWorkflow`]. The cycle rolls back,
//! and the parent stays `RUNNING`.
//!
//! A child is a full run. `ctx.info().parent_execution_id` names its parent.
//! [`SqliteRuntime::parent_execution`] reads the same link, and
//! [`SqliteRuntime::outcome`] reads the child's result. A drive of a run that
//! another run cancelled returns [`RunState::Cancelled`] with the reason.
//!
//! # External activities
//!
//! `ctx.execute_activity_external(...)` waits for a result from outside the
//! runtime. The decision cycle records the handoff in one transaction: the
//! `ActivityAwaitingExternal` event, a `harvest_external_tasks` row and a
//! deadline timer. The drive returns [`RunState::WaitingExternal`].
//!
//! A dispatcher reads [`SqliteRuntime::list_external_handoffs`] with
//! [`ExternalHandoffFilter::pending`]. It settles each token with
//! [`SqliteRuntime::complete_external`] or [`SqliteRuntime::fail_external`].
//! A settle returns `false` for a token that is no longer `PENDING`, or for a
//! run that has ended. A settle after the deadline times the token out
//! first, and returns `false`. An external activity must be the only
//! awaitable in its batch, as on Postgres. An unknown token is
//! [`SqliteError::ExternalTaskNotFound`]. These are the Postgres rules.
//!
//! The deadline fires through the timer path and records
//! `ActivityTimedOut { ScheduleToClose }`, as the Postgres scanner does.
//! [`SqliteRuntime::extend_external_deadline`] moves it. When a run ends,
//! its `PENDING` tokens become `CANCELLED`.
//!
//! # Retry or fail one activity task now
//!
//! [`SqliteRuntime::retry_activity_now`] makes a backing-off task claimable
//! now, and keeps its attempt. [`SqliteRuntime::fail_activity_now`] fails a
//! `RUNNING` task with a non-retryable `OperatorForceFailed` error. Both
//! follow the Postgres operator rules. A drain finalizes a result only
//! while its claim is current, so a forced task gets no second result.
//!
//! # DAGs
//!
//! [`SqliteRuntime::register_dag`] registers a `#[dag]`, and
//! [`SqliteRuntime::trigger_dag`] starts one run under the Postgres trigger
//! rules (issue #2934). A unified DAG lowers onto a workflow, so the walker
//! and the replay are those of Postgres.
//!
//! # Admission gates
//!
//! [`SqliteRuntime::create_admission_gate`] adds an operator gate, and
//! [`SqliteRuntime::lift_admission_gate`] ends it, as on Postgres (issue
//! #377). Each start producer reads the active gates in its start
//! transaction. A matching gate refuses a new run with
//! [`SqliteError::AdmissionBlocked`]. An attach to a live run passes. A gate
//! matches the queue of the run. It matches the slot of a slot file as the
//! shard, and the shard 0 for any other file.
//! [`admission_producer_contract`] lists the producers of this backend.
//!
//! # Gaps
//!
//! This backend has no non-goals, and it rejects no feature by name. One
//! writer process drives each file. The plugin shares a queue across
//! processes through its task market, and shards runs over slot files.
//! `docs/sqlite-backend.md` §12 lists the differences that remain.
//!
//! Schedules, retention and worker sessions run here. See
//! [`SqliteRuntime::set_worker_id`]. The audit export runs here too. See
//! [`audit_export`]. The stored TLS key exchange policy runs here. See
//! [`tls_policy`]. The control file stores the run-default overrides. See
//! [`run_defaults`]. Each start applies them, as on Postgres. The control
//! router of the plugin reads and writes them, and moves the SLA of the runs
//! in flight with [`run_defaults::recompute_in_flight_sla`]. The admin reads
//! of the plugin list them with
//! [`SqliteAuthStore::run_default_overrides`]. The control file also stores
//! the activity default overrides. Each schedule applies them, as on
//! Postgres, the `max_concurrent` cap included.
//! [`run_defaults::set_live_activity_caps`] sets the cap of the live task
//! rows after a change. The control router of the plugin reads and writes
//! them, and lists them with [`SqliteAuthStore::activity_default_overrides`].
//!
//! ## Start-boundary reuse policy — enforced (issue #1068)
//!
//! This backend enforces the `(workflow_name, workflow_id)` start-boundary
//! reuse-policy matrix, mirroring the core Postgres PLAIN-start path.
//! [`start_workflow_with_id`](crate::SqliteRuntime::start_workflow_with_id) is
//! idempotent by default (the
//! [`AllowDuplicate`](autumn_harvest::WorkflowIdReusePolicy::AllowDuplicate)
//! policy). A duplicate delivery for the same non-sealed `workflow_id` ATTACHES.
//! It returns the same [`ExecutionId`](crate::ExecutionId) and starts no second
//! run. So a retried webhook is idempotent instead of repeating its side effects.
//! [`start_workflow_with_reuse_policy`](crate::SqliteRuntime::start_workflow_with_reuse_policy)
//! exposes the full four-policy matrix. It returns a
//! [`StartOutcome`](crate::StartOutcome) that says whether a fresh run was
//! created. [`start_workflow`](crate::SqliteRuntime::start_workflow) (no id)
//! still creates a distinct run every call, since its defaulted `workflow_id` is
//! unique per run.
//!
//! The reuse decision is atomic in the single-writer start transaction. With no
//! concurrent writers, a lookup-then-decide needs no database uniqueness index.
//! A unique index would also fail to build on reopen of a pre-#1068 file that
//! already holds duplicate active ids. A replaced or superseded prior is SEALED
//! to `CONTINUED_AS_NEW`, so the reuse lookup excludes it. This mirrors the core
//! nuance that the uniqueness index excludes terminal rows.
//!
//! ### State-model restriction vs. the Postgres core
//!
//! This backend's execution state model is a subset of the core's. An active
//! run is `RUNNING` or `PAUSED`. The terminal states
//! it writes are `COMPLETED`, `FAILED`, `CANCELLED` and `TERMINATED` (issue
//! #2021), and `TIMED_OUT` (issue #2029). It also writes the `CONTINUED_AS_NEW`
//! SEAL, for the reuse "replace" cases and for `continue_as_new` (issue #2023).
//! The reuse lookup skips `TERMINATED` and `CONTINUED_AS_NEW`, so the reuse
//! matrix is realized over
//! `{none, RUNNING, COMPLETED, FAILED, CANCELLED, TIMED_OUT}` priors only:
//!
//! - `AllowDuplicate` — attach to / return any non-sealed prior; else fresh.
//! - `RejectDuplicate` — [`SqliteError::AlreadyExists`] for any non-sealed prior;
//!   else fresh (a SEALED-only prior is invisible, so it creates fresh).
//! - `AllowDuplicateFailedOnly` — replace (seal + fresh) a FAILED or `CANCELLED`
//!   prior, as core does; return a RUNNING/COMPLETED/`TIMED_OUT` prior unchanged;
//!   else fresh.
//!   A `CANCELLED` prior comes from [`SqliteRuntime::cancel`] (issue #2021) or
//!   from another run's cancel (issue #2026).
//! - `TerminateIfRunning` — cancel a RUNNING prior, then seal it. The cancel
//!   records `WorkflowCancelled` and cleans up the prior's PENDING tasks and
//!   unfired timers. An already-terminal prior is sealed without a cancellation
//!   event. Then a fresh run starts. The single-writer runtime replaces the prior
//!   atomically and never drives it again. So this forcefully seals the prior
//!   (observably equivalent to core). It does not deliver a cooperative
//!   cancellation that the body of the prior could observe.
//!
//! See the per-method rustdoc on `start_workflow_with_reuse_policy` for the full
//! matrix table.
//!
//! ## Cancel and terminate (issue #2021)
//!
//! [`SqliteRuntime::cancel`] is cooperative. It stores the request, and the next
//! drive replays the body with `ctx.cancellation_reason()` set. The body can run
//! cleanup activities. The run ends `CANCELLED` when the body returns, when it
//! blocks with no activity task left, or when the cycle diverges or deadlocks.
//! An open `ctx.non_cancellable` block defers the seal of a blocked run until
//! the block closes (issue #1984).
//! [`SqliteRuntime::terminate`] ends the run `TERMINATED` at once, and the body
//! does not run again.
//!
//! Both paths append the core `WorkflowCancelled` event as the last event, as
//! Postgres does. Cleanup events come before it. The history replays on the
//! core `WorkflowReplayer` when the body checks the request before its next new
//! command. Both paths delete pending tasks, unfired timers and unkeyed staged
//! signals.
//! The drives report [`RunState::Cancelled`] and [`RunState::Terminated`].
//!
//! ## Pause and resume
//!
//! [`SqliteRuntime::pause_workflow`] moves a run to `PAUSED` and appends the
//! core `WorkflowExecutionPaused` event.
//! [`SqliteRuntime::resume_workflow`] moves it back to `RUNNING`, appends
//! `WorkflowExecutionResumed` and shifts the open deadlines by the pause span.
//! The rules follow Postgres. A paused run buffers signals, refuses updates
//! with [`SqliteError::WorkflowPaused`] and accepts cancel and terminate. A
//! pause past the ceiling resumes with the actor [`AUTO_RESUME_ACTOR`].
//!
//! A paused run runs no cycle, and the drives report [`RunState::Paused`].
//! Its activities and timers run inside the cycle, so they wait for the
//! resume. On Postgres they still run, because a pause holds only the
//! workflow task.
//!
//! ## Pause an activity type or a queue
//!
//! [`SqliteRuntime::pause_activity`] and [`SqliteRuntime::pause_queue`] hold
//! the pending tasks of one activity type or one queue, with the Postgres
//! rules and result types. A held task spends no attempt, and its start
//! budget does not apply while it is held. A resume credits the held time to
//! that budget. Neither call writes to the history. A queue hold also holds
//! the decision cycles of each run on the queue, as on Postgres.
//!
//! ## Fork a run
//!
//! [`SqliteRuntime::fork`] copies a history prefix of a run to a new run with
//! a new workflow id, and never writes the source. It takes the Postgres
//! request type, with the Postgres texts and caps. A recorded fork serves
//! each activity from its source record, and never runs an effect again.
//!
//! ## Rerun a run
//!
//! [`SqliteRuntime::rerun`] starts a new run from the recorded start
//! parameters of a finished run. The gates and texts come from
//! [`autumn_harvest::rerun_plan`], so both backends refuse the same sources.
//! A new run that takes the key of its source seals the source to
//! `CONTINUED_AS_NEW`.
//!
//! ## Batch operations
//!
//! [`SqliteRuntime::batch_reset`] resets each run that a filter names.
//! [`SqliteRuntime::submit_batch_job`] stores a job that cancels, terminates
//! or signals each run that a filter names. A drive pass runs one chunk of
//! each open job. [`SqliteRuntime::batch_start`] starts many runs in one
//! call. Each one takes the Postgres request type, with the Postgres texts
//! and caps. An atomic batch start rolls back each item on a failure.
//!
//! ## Unsupported workflow primitives — rejected LOUDLY, by name
//!
//! Every out-of-subset primitive a workflow can reach surfaces as
//! [`SqliteError::Unsupported`]. Its message NAMES the specific
//! `WorkflowCommand`, never an opaque `"Unknown"` (issue #1069). A workflow
//! author gets an actionable failure, not a silent gap.
//!
//! The run then ends `FAILED` (issue #1834). The drive rolls back the cycle and
//! seals the run with a typed `WorkflowFailed` event. Its `error_type` is
//! [`UNSUPPORTED_FEATURE_ERROR_TYPE`], `details.feature` names the command, and
//! `non_retryable` is `true`. A later drive returns [`RunState::Failed`] and does
//! not run the handler again. The full v0.1 non-goal set, and the command each
//! emits:
//!
//! - **A batch that breaks a solo rule.** A mutex acquire must be the only
//!   awaitable in its batch (`AcquireMutex`). So must an external activity
//!   (`ScheduleExternalActivity`). A local activity cannot share a
//!   batch with a durable awaitable (`RunLocalActivity`, issue #950). Postgres
//!   rejects these shapes too. A timer arm and a side effect are bookkeeping
//!   beside each one, as on Postgres.
//!
//! A command that the last cycle leaves unawaited is not refused. A completing
//! run records no event for it. A failing run records a fresh activity or child
//! dispatch as abandoned. These are the Postgres rules.
//!
//! The command-name table (`runtime/features.rs`) is EXHAUSTIVE. A future core
//! `WorkflowCommand` variant is a compile error in this backend. That forces an
//! explicit supported / unsupported decision, not a silent `"Unknown"`.
//!
//! Six commands append no `WorkflowEvent`: `SetCurrentDetails`
//! (`ctx.set_current_details`, the operator status breadcrumb, issue #593),
//! `PublishProgress`, `PublishDurableProgress`, `RecordLog`, a re-park
//! `WaitForActivity` and `WaitForSignal`. Postgres appends no event for them
//! either. `WaitForSignal` only names the wait. The cycle-start ingest
//! records the signal. The cross-backend conformance suite (issue #2030)
//! checks each one against Postgres.
//!
//! `PublishProgress` and the activity `publish_progress` are ephemeral, as on
//! Postgres. SQLite has no `NOTIFY`, so a [`ProgressSink`] takes the place of
//! `pg_notify`. The runtime gives it the chunks of a cycle after the commit.
//! Without a sink, each chunk drops.
//!
//! **No `ScheduleActivity` field is silently dropped** (issue #1069). Each
//! author-declared field on the core `ScheduleActivity` command is either
//! HONORED or REJECTED LOUDLY. So a declared setting never takes silently-wrong
//! effect.
//!
//! - HONORED: `activity_id`/`name`/`input`, and `queue` (persisted. An
//!   empty queue takes the declared default queue, else `default`). Also `retry_policy_override`, which
//!   carries the WHOLE `RetryPolicy`: `max_attempts`, backoff timing and
//!   non-retryable classification. Also `start_to_close_override`, above.
//!   Also `session_id` and `session_worker_id`: a member runs only on a
//!   session of this worker. Also `schedule_to_start_override`, which wins
//!   over the declared `default_schedule_to_start`. Also `result_writer`,
//!   the fan-out result writer. The worker stores each result in the
//!   `PayloadStore` of [`SqliteRuntime::set_payload_offloader`], and history
//!   records a reference, as on Postgres. With no store, the core context
//!   fails the fan-out with the Postgres configuration error.
//!
//! With a payload store, each append moves each payload field over the
//! offload threshold to the store, as on Postgres. History keeps a small
//! reference, each replay load reads the field back, and a cap counts the
//! reference. A store call runs inside the write, so the file stays locked
//! until the upload ends. Retention releases the blobs of the runs it purges, and
//! [`SqliteRuntime::sweep_orphaned_blobs`] deletes a blob that no run
//! references. A store that several files share needs a
//! [`PayloadRefScope`] on each runtime. Each delete then checks every file
//! that the scope names, as Postgres checks every shard.
//!
//! [`SqliteRuntime::sweep_codec_reencryption_once`] rotates the codec key of
//! the stored payloads, as the Postgres sweep does. It moves each envelope
//! under another key onto the active key. Only the ciphertext changes, so
//! each history replays as before. See [`codec_rotation`] for the rules.
//! [`codec_keys::CodecKeyFiles`] activates and retires a key over each file
//! with the durable key state, as the Postgres `activate_codec_key` and
//! `retire_codec_key` do over each shard.
//!
//! ## Long-lived runs (issue #2023)
//!
//! `ctx.continue_as_new(input)` seals the run `CONTINUED_AS_NEW` and starts a
//! successor with the same `workflow_id`, in one transaction. The staged
//! signals that the hand-off decision replayed stay with the old run, as on
//! Postgres (issue #2020). A backlog past the history caps moves to the
//! successor. The drive returns
//! [`RunState::ContinuedAsNew`] with the successor id.
//!
//! `ctx.continue_as_new_as_type(target, input)` starts a run of `target`
//! instead. That run takes the defaults and the admission keys of `target`,
//! as on Postgres. An unregistered target, a DAG or a held key fails the run.
//!
//! The #1804 history caps apply, with the Postgres defaults: 50,000 events and
//! 50 MiB of stored event JSON per run. A run that reaches a cap fails with a
//! [`HistoryCapReason`] in its error JSON. A continuing run is exempt. See
//! [`SqliteRuntime::set_history_event_hard_cap`] and
//! [`SqliteRuntime::set_history_byte_hard_cap`].
//!
//! A run that reaches a cap also writes one [`DeadLetter`], in the
//! transaction that seals it. Each Harvest file holds the dead letters of
//! its own runs. [`SqliteRuntime::list_dead_letters`] reads them.
//! [`SqliteRuntime::replay_dead_letter`], the discard methods and
//! [`SqliteRuntime::redrive_dead_letter`] act on them, as the Postgres
//! routes do. A redrive appends `WorkflowRedriven` and reopens the
//! `FAILED` run. [`SqliteReader`] reads the list, the count and the
//! aggregate, so the plugin routes read the file off the driver.
//!
//! ## Timers, mutex, local activities, timeout and retry (issue #2029)
//!
//! Each primitive records the Postgres events, so its history replays on the
//! core `WorkflowReplayer`.
//!
//! - **Cancellable timers.** `ctx.start_timer` appends `TimerStarted`. A parked
//!   `TimerHandle::await_fire` arms the durable row once, so the deadline counts
//!   from the first await. `cancel` deletes the unfired row and appends
//!   `TimerCancelled`.
//! - **Workflow mutex.** `ctx.mutex(key).acquire()` grants a free key to the
//!   first run in its FIFO queue and appends `MutexGranted`. A run that waits
//!   returns [`RunState::WaitingMutex`]. `lock_seq` fences each release. A run
//!   that ends releases every lock and queue place it holds. No step wakes a
//!   waiter: the fleet poll drives it again.
//! - **Local activities.** `register_activity` accepts `#[activity(local =
//!   true)]`. The cycle appends `LocalActivityScheduled`. The body runs inline
//!   after the commit. Each attempt appends `LocalActivityFailed` or
//!   `LocalActivityCompleted`, and a terminal failure adds
//!   `LocalActivityExhausted`. A retry backoff ends the cycle. A drive before
//!   its end returns [`RunState::WaitingTimer`].
//! - **Execution timeout.** A start stores the deadline. Each cycle checks it
//!   first. A run past it gets `WorkflowExecutionTimedOut`, ends `TIMED_OUT`,
//!   and returns [`RunState::TimedOut`].
//! - **Workflow retry.** A run that fails with a retryable error starts a retry
//!   in the same transaction and appends `WorkflowRetryScheduled`.
//!   [`SqliteRuntime::successor`] returns the retry. It waits for its backoff.
//!
//! ## Workflow admission options
//!
//! [`SqliteRuntime::register_workflow`](crate::SqliteRuntime::register_workflow)
//! honors each `WorkflowInfo` field that changes execution or admission. The
//! other fields are metadata, and execution never reads them.
//!
//! - **`concurrency`.** A start stores the resolved key on the run. Under
//!   `cancel_running`, a start that creates a run asks the oldest open runs
//!   of its type and key to cancel, until the limit holds. Each ends
//!   `CANCELLED` with `SUPERSEDE_CANCEL_REASON` at its next drive. An
//!   attach, a child and a successor never supersede. An inline drive runs
//!   one workflow task at a time. A remote decision holds a slot of its key
//!   until it settles, and a full key waits. A pending decision and a
//!   returned claim hold no slot. A claim takes one only through the
//!   admission of the driver. A paused run holds its slot
//!   only while a decider holds its decision. Each run stores the limit of
//!   its type with its key, also for a child of a type that only the
//!   decider registers. So a `defer` limit holds across the processes that
//!   decide the runs of one file.
//! - **`quota`.** A run that a start or a child start creates counts toward
//!   its key. A new run that reaches a cap returns
//!   [`SqliteError::QuotaExceeded`], and its transaction writes nothing.
//!   The count leaves out each run that the start supersedes. A batch run
//!   takes its key from its first payload. A
//!   child over its quota makes its parent wait 500 ms to 3 s, then try
//!   again. A continue-as-new and a retry keep the key and are exempt. The
//!   dead letter stock counts the stored dead letters of the key. The LLM caps
//!   bound each activity attempt, from the ledger spend at claim.
//! - **`max_input_bytes`.** The declared cap raises the global input cap of
//!   the type. It never lowers it. Each start path, the workflow context and
//!   replay use it.
//! - **`debounce`, `batch` and `throttle`.**
//!   [`SqliteRuntime::admit_start`](crate::SqliteRuntime::admit_start) can
//!   hold a start under them. A drive pass fires each held start when it is
//!   due, and [`SqliteRuntime::next_wake_at`](crate::SqliteRuntime::next_wake_at)
//!   reports that time. A plain start that one of them can hold returns
//!   [`SqliteError::DeferrableStart`], as the typed Postgres client refuses
//!   it. A schedule slot takes a throttle token, as on Postgres. A
//!   signal-with-start that creates a run refuses a debounce only, as on
//!   Postgres. Two of them that apply to one input return
//!   [`SqliteError::InvalidAdmission`].
//!
//! Registration panics on a policy that can never admit a start. That is a
//! concurrency limit of 0, or a throttle with a burst under one token or no
//! refill. The Postgres build refuses the same policies.
//!
//! [`SqliteRuntime::set_throttle_override`](crate::SqliteRuntime::set_throttle_override)
//! sets a TTL override on the static throttle of a type, as the Postgres
//! admin route does. [`SqliteReader`] gives the operator
//! views of the held starts and of the concurrency and quota keys.
//!
//! - **`sla`.** A start stores the budget, clamped to the execution timeout,
//!   and a deadline from its start. A successor, a child, a retry and a
//!   reset count a new deadline from their own start. A pause stops the SLA
//!   clock. Each drive pass flags a run past its deadline and records
//!   `harvest.workflow.sla_breached` once for it. The flag ends no run and
//!   appends no event.
//!
//! - **`chain_execution_timeout`.** A start stores the chain cap and a chain
//!   deadline from its start. A retry and a continue-as-new carry the
//!   deadline verbatim, so a loop of continue-as-new cannot escape it. A
//!   drive at or past the chain deadline ends the run `TIMED_OUT` with the
//!   error `timeout: WorkflowChain for <name>`. When both deadlines have
//!   passed, the chain wins, as in the Postgres scan. A chain timeout
//!   records `harvest.workflow.chain_timeout`, and a run timeout records
//!   `harvest.workflow.timeout`.
//!
//! `SqliteRuntime::set_run_ceilings` sets the three fleet ceilings of
//! `HarvestBuilder`. The execution ceiling caps the run timeout of a start.
//! The chain ceiling caps a declared chain cap, and it is the default of a
//! start. A detached child gets no run timeout and no chain cap. The
//! attempts ceiling caps the retry policy that a start stores, and the
//! attempts of an override at a failure.
//!
//! The parity guard of the runtime lists each refused or ignored field with
//! its issue. It fails on a field that it does not list. See "The parity
//! guard" in `docs/sqlite-backend.md`.
//!
//! ## `ActivityInfo`-level features — honored, or refused as on Postgres
//!
//! This closes the **third** author-declared-feature ingress surface (issue
//! #1069), after the `ScheduleActivity` command fields and the `WorkflowInfo`
//! fields. A `#[activity(...)]` can declare *dispatch-time defaults* that
//! the Postgres worker enforces from `ActivityInfo`. Those defaults are NOT
//! copied into the `ScheduleActivity` command. So a name-only body registration
//! never saw them, and they were neither honored nor rejected. The audited,
//! `ActivityInfo`-driven
//! [`register_activity`](crate::SqliteRuntime::register_activity) closes that
//! gap, as the analog of `register_workflow`. It **PANICS at registration** for
//! an unsupported field, naming it and pointing at the alternative. The escape
//! hatch [`register_activity_raw`](crate::SqliteRuntime::register_activity_raw)
//! carries no `ActivityInfo` and so runs no audit, like `execute_activity_raw`.
//! The partition:
//!
//! - **HONORED:**
//!   - `default_schedule_to_close` (#378): the total, cross-retry wall-clock
//!     deadline. The worker resolves it by name from the registry at dispatch,
//!     exactly as the Postgres worker resolves `ActivityInfo` from its
//!     `HandlerRegistry`. The task row stores it as an ABSOLUTE deadline. A task
//!     drained at or after the deadline records a terminal
//!     `ActivityTimedOut { ScheduleToClose }` instead of running. A retry whose
//!     next attempt would land at or after it records the same event instead of
//!     retrying. This is byte-equivalent to the Postgres
//!     `schedule_to_close_deadline_exceeded` path.
//!   - `default_retry_policy`: its `max_attempts` becomes the registered fallback
//!     attempt cap. The WHOLE policy also reaches the worker per dispatch via the
//!     command's `retry_policy_override` (backoff timing + non-retryable
//!     classification).
//!   - `default_start_to_close` — honored via the command's `start_to_close_override`
//!     (a per-attempt post-execution timeout). The timeout retries per the
//!     retry policy, as on Postgres (issue #1809, ADR 0005).
//!   - `default_queue` — the queue of a call with an empty queue, as on
//!     Postgres.
//!   - `is_local` — the body runs inline as a local activity (issue #2029).
//!   - The dispatch options, as on Postgres. The claim scan gates each task.
//!     - `default_heartbeat_timeout`: an attempt with no heartbeat in the
//!       window fails with a heartbeat timeout. It retries per the policy.
//!     - `default_schedule_to_start`: a task that waits too long to start ends
//!       as `ActivityTimedOut { ScheduleToStart }`. A retry moves the start.
//!     - `circuit_breaker`: an open circuit defers the task or fails it fast.
//!       A local activity is not tracked.
//!     - `rate_limit_*`: a token bucket per key. A task with no token waits
//!       for the next token.
//!     - `max_concurrent`: a task waits while its key has a full count of
//!       running tasks. A `concurrency_key` with no `max_concurrent` is
//!       refused, as on Postgres.
//!     - `requires`: a task waits until the worker labels meet it. Set them
//!       with [`set_worker_labels`](crate::SqliteRuntime::set_worker_labels).
//!     - A cost hold (autumn#1720): a task of a held type waits while the
//!       cost signal is high. Set it with
//!       [`set_cost_hold`](crate::SqliteRuntime::set_cost_hold).
//!     - A raised `max_input_bytes` / `max_result_bytes`: the larger of the
//!       declared and the global cap applies.
//! - **REJECTED:** only what Postgres refuses.
//!   - `default_schedule_to_close` on a local activity.
//! - **ACCEPTED, inert:** `name` (registration key) and `module` (diagnostics).
//!   Also `input_schema` and `output_schema`: only the schema contract reads
//!   them (issue #1994).
//! - **RUN:** `handler`. `register_activity` awaits the `#[activity]` body with a
//!   real `ActivityContext` (issue #2024). `register_activity_with_body` runs a
//!   synchronous closure in its place, after the same audit.
//!
//! **Signals.** Each decision cycle appends every staged signal to history
//! (as `SignalReceived`) before replay, in arrival order (issue #2020). This
//! mirrors the Postgres task-preparation ingest, but an unrelated due timer
//! fires after the signals of the cycle (issue #1071). So every signal API
//! works:
//! - the plain waits `ctx.wait_for_signal` / `ctx.receive_signal`;
//! - the payload-matching waits `ctx.wait_for_signal_matching` /
//!   `ctx.receive_signal_matching` (issue #1985);
//! - the non-blocking reads `ctx.drain_signals` / `ctx.try_receive_signal`
//!   (#775);
//! - the push handlers of `ctx.register_signal_handler` (#546), also with
//!   `ctx.await_condition`; and
//! - the signal-or-deadline waits `ctx.wait_for_signal_timeout` /
//!   `ctx.receive_signal_timeout` (issue #476).
//!
//! The ingest is planned before replay. The transaction that persists the
//! cycle outcome writes it first. So a discarded cycle (non-determinism, a
//! contained panic under its budget) consumes no signal. A panic seal and an
//! unsupported-feature seal write the signals that their replay saw.
//!
//! A signal that the workflow never reads also reaches history. The strict
//! core `WorkflowReplayer` then reports `NonDeterminismDetected(EarlyCompletion)`,
//! as for a Postgres history. A signal that lost a deadline race is exempt. A
//! file from an earlier release can hold signals staged for a name that the
//! run never awaited. The first drive after the upgrade appends them.
//!
//! A push handler runs at the next durable call (a timer, an activity or a
//! signal read) after it registers. Put such a call between the registration
//! and a read of its state. A run parked on `ctx.await_condition` emits no
//! command. So a drive before the signal arrives returns
//! [`SqliteError::Stuck`]. `poll_once` and `run_until_idle` report it as a
//! per-execution error and still drive the other runs. The run stays
//! `RUNNING`, and the next drive after `send_signal` resumes it.
//!
//! A signal-or-deadline wait races the signal against a durable deadline
//! timer. The signal wins if it arrives first. Otherwise the timer fires and
//! the wait resolves to `None`. **Arrival time** decides the winner, at
//! millisecond precision (issue #1069), not consumption order:
//! - The ingest reads staged signals in arrival order (`received_at`), not
//!   insertion order (`signal_seq`). An on-time signal staged after a late one
//!   still wins.
//! - Before each staged signal, the ingest compares its `received_at` with
//!   the `fire_at` of each race deadline of that name. It uses the tie rule of
//!   the Postgres `merge_wake_events`: a tie goes to the timer. Each deadline
//!   fires at most once.
//! - A deadline at or before the signal arrival records its `TimerFired` first.
//!   The timeout wins, and the late signal stays in history for a later wait.
//! - An on-time signal wins, also when the drive comes after the deadline.
//! - **Only the race deadline timer** (the core `__signal_timeout:{seq}:{name}`
//!   row) can go ahead of a signal (issue #1069). An unrelated durable
//!   timer never does.
//!
//! When the **signal** wins, the core emits a `CancelRaceLosers` bookkeeping
//! command to delete the losing deadline timer. This backend deletes the
//! `harvest_timers` row in the same cycle transaction, for a suspending batch
//! and for the terminal drain. So the run completes cleanly and leaves no
//! orphaned timer.
//!
//! **Known limitation — a plain `wait_for_signal(name)` composed with a
//! `wait_for_signal_timeout(name, ...)` on the SAME signal name concurrently.**
//! An example is
//! `tokio::join!(ctx.wait_for_signal("go"), ctx.wait_for_signal_timeout("go", ...))`.
//! The *core* determinism engine does not support this shape. The gap is in how
//! the core matcher reads history, NOT in this backend's ingest or correlation.
//! Since issue #1071, the core `HistoryMatcher::match_signal` scan crosses a
//! same-name `__signal_timeout:{seq}:go` deadline and its `TimerFired`. So the
//! plain-wait history
//! `[…, TimerFired(__signal_timeout:0:go), SignalReceived(go)]` replays as
//! `ReplaySucceeded` on the core `WorkflowReplayer`. The scan treats a same-name
//! deadline as spent. It cannot tell a spent deadline from a same-name race that
//! is still open. So the core marks the concurrent composition unsupported
//! (issue #1071). The **supported** path for a signal-with-deadline is
//! `wait_for_signal_timeout` or `receive_signal_timeout` used ALONE. That path
//! arms exactly the `__signal_timeout` deadline that this backend reorders. The
//! late-signal-vs-deadline tests cover it. Do not also add a plain
//! `wait_for_signal` on the same name in the same race.
//!
//! [`SqliteRuntime::send_signal`](crate::SqliteRuntime::send_signal) validates
//! the target at the boundary. An unknown execution is
//! [`SqliteError::ExecutionNotFound`]. A terminal one is
//! [`SqliteError::WorkflowNotRunning`]. No drive could consume a row staged for
//! either, so the call rejects it, as the Postgres engine does. A `RUNNING`
//! execution stages the signal, and the next drive consumes it.
//!
//! **Keyed signals, signals by workflow id, and signal-with-start (issue
//! #2028).**
//! [`send_signal_idempotent`](crate::SqliteRuntime::send_signal_idempotent)
//! stages a signal once per idempotency key. A partial unique index on
//! `harvest_signals (exec_id, idempotency_key)` enforces the key.
//! [`send_signal_by_workflow_id`](crate::SqliteRuntime::send_signal_by_workflow_id)
//! signals the running run of a `(workflow_name, workflow_id)` key, and refuses
//! a terminal one.
//! [`signal_with_start`](crate::SqliteRuntime::signal_with_start) starts a run
//! and signals it, or signals the run that exists, in one transaction.
//! `send_signal_by_workflow_id` and `signal_with_start` dedupe a key across
//! the whole chain of runs of the key.
//!
//! **Update-with-start.**
//! [`update_with_start`](crate::SqliteRuntime::update_with_start) starts a
//! run and admits one update, or admits it to the run that exists. The reuse
//! matrix is the one of `signal_with_start`. A fresh start and its update
//! commit together, so a refused update starts no run. The handler runs in
//! the call, so the outcome carries its result. A keyed retry answers its
//! first admission and writes nothing.
//!
//! There is deliberately **no import/seed-a-foreign-history API**. The
//! cross-backend guarantee (a history written here replays on the core engine) is
//! export-shaped and needs none. A future edge → hub sync path could ingest an
//! in-flight history. It would then have to rebuild the derived task/timer rows
//! from any open scheduled work, or reject such histories, so that no run
//! wedges. That is a follow-up.
//!
//! # Updates (issue #2025)
//!
//! [`SqliteRuntime::update`](crate::SqliteRuntime::update) runs an update and
//! returns its result. The workflow body registers the handler, or
//! [`SqliteRuntime::register_update`](crate::SqliteRuntime::register_update)
//! adds a declarative `#[update]`.
//!
//! The runtime replays the run to rebuild the handlers. The arg schema and the
//! validator run before any write, so a rejection writes no event. The handler
//! then runs. One transaction appends `UpdateAdmitted` and then
//! `UpdateCompleted` or `UpdateFailed`.
//!
//! The handler runs on that separate replay. State that the handler writes does
//! not reach the workflow body. Use an update to compute a result from the
//! workflow state, not to change that state. A `RecordUpdateResult` command
//! from the workflow body records the same events in the decision cycle, as on
//! Postgres.
//!
//! The handler can await any future, within a 5 second limit. It cannot await
//! a durable command, such as an activity or a timer. Such a handler returns
//! [`SqliteError::UpdateTimedOut`] and writes no event.
//!
//! # Robustness — healthy-run-killer containment (issue #1069)
//!
//! Failure modes that would otherwise WEDGE (or wrongly seal) a healthy run are
//! contained:
//!
//! - **A workflow-handler panic is bounded-retried, not sealed on the first
//!   strike.** The core catches a `#[workflow]` body that `panic!()`s at the
//!   dispatch boundary and surfaces a contained panic. This is distinct from an
//!   activity body panic. Sealing the run `FAILED` on the first strike would
//!   permanently close a transiently-panicking or hotfix-able run. So the
//!   backend discards the panicked decision cycle instead. It appends nothing,
//!   persists no bookkeeping command, and the state stays `RUNNING`. It surfaces
//!   [`SqliteError::WorkflowPanicked`] under a bounded consecutive-panic budget.
//!   So a fixed or rolled-back build can re-drive the UNCHANGED history to
//!   completion.
//!   Only after the budget is exhausted is the run sealed `FAILED` with the typed
//!   `HandlerPanic` error (as a normal [`RunState::Failed`]). A genuine author
//!   `Err(...)` still fails terminally on the first strike, unchanged. Mirrors the
//!   Postgres worker's issue #782 panic gate.
//!
//! - **A decision past the workflow task budget is cut off, not sealed on the
//!   first strike.** The drive drops the body and writes nothing, so the run
//!   stays `RUNNING`. It surfaces [`SqliteError::WorkflowTaskTimedOut`]. The cut
//!   at the strike threshold fails the run with a `WorkflowTaskTimeout` dead
//!   letter. This mirrors the issue #494 budget of the Postgres worker.
//!
//! - **Engine replay non-determinism is NON-TERMINAL.** If a workflow's code
//!   drifts from its recorded history (a bad deploy), the determinism core
//!   returns a non-determinism divergence. Sealing the run `FAILED` would poison
//!   history with a terminal event from the bad build. So the backend
//!   **discards** the divergent decision cycle instead. It appends nothing and
//!   persists no bookkeeping command. It leaves the execution `RUNNING` and
//!   resumable, and surfaces [`SqliteError::NonDeterministic`]. A fixed or
//!   rolled-back build then re-drives the UNCHANGED history to completion.
//!   This mirrors the Postgres engine's issue #603 semantics ("a workflow-task
//!   failure must never fail the workflow").
//!   The run row records the block, as on Postgres. It stamps
//!   `nd_blocked_at`, stores `nd_block_reason` and adds one to
//!   `nd_block_count`. The search attributes get the divergence diagnostic.
//!   The run then waits a jittered backoff of `5s * 2^count`, capped at 300s.
//!   A drive in the backoff runs no cycle. The next clean cycle clears the
//!   block, and so does a completed, failed or timed-out end. A cancel and a
//!   terminate keep the stale marker, as on Postgres.
//!   A genuine author `Err(...)` still fails terminally, unchanged.
//! - **An unregistered activity leaves its task re-claimable.** A workflow can
//!   schedule an activity whose body is not registered. The backend then
//!   RELEASES the just-claimed task back to `PENDING`, not stranded `RUNNING`.
//!   It does so before it surfaces [`SqliteError::UnregisteredActivity`]. So a
//!   later drain re-claims the task once the body is registered in the SAME
//!   runtime, with no DB reopen.
//! - **A panicking activity body is contained.** A body that `panic!()`s (rather
//!   than returning `Err`) is caught at the dispatch boundary. It goes through
//!   the NORMAL retryable-failure path: record the attempt, requeue if attempts
//!   remain, else terminal `ActivityFailed`. So it never unwinds past the
//!   finalize and strands the task `RUNNING`. Mirrors the Postgres worker's
//!   handler-panic containment (issue #782). Write bodies to be idempotent
//!   regardless — a caught panic is a retry, and (as with any failure) the body
//!   may have run partially.
//! - **Mixed timer + activity batch.** A decision cycle can emit BOTH a timer
//!   and an activity (`tokio::join!`). The cycle records their schedule events
//!   in COMMAND order. In either join order, the run drives to completion and
//!   its history replays on the core `WorkflowReplayer`. Before issue #1071, the
//!   core `HistoryMatcher::match_timer_strict` stopped its `TimerFired` scan at
//!   an unconsumed `ActivityScheduled`. The core then rejected an ideal timer-first
//!   history. The scan now crosses that event to reach its own `TimerFired`.
//!
//! # Queries (issue #2022)
//!
//! [`SqliteRuntime::query`] calls a handler that `ctx.register_query`
//! registered. It loads the history, replays the run to its frontier, then
//! calls the handler. It writes nothing. A running run answers with the state
//! at its frontier. A terminal run answers with the state at its recorded
//! end. One process holds the run, so a query needs no routing to a worker.
//!
//! # List, describe and search attributes (issue #2027)
//!
//! [`SqliteRuntime::list_executions`] returns one page of runs, newest first.
//! [`ExecutionFilter`] filters by workflow name, execution id, workflow id
//! prefix, state, start time and search-attribute equality. It also keeps
//! only the live runs that a replay divergence blocks, as on Postgres. A page
//! carries no payload. [`SqliteRuntime::visit_executions`] passes the same rows with
//! their payloads, one row at a time. [`SqliteRuntime::describe`] reads one
//! run.
//!
//! [`SqliteReader`] has the same three reads. It opens the file `READ_ONLY`
//! and takes no writer lock, so it reads beside a live runtime.
//!
//! Each field is a [`Stored`] value. A damaged value is
//! [`Stored::Unreadable`], so one bad row does not fail a page.
//!
//! `ctx.upsert_search_attrs` merges its patch into the row, in the cycle
//! transaction, as on Postgres. [`SqliteRuntime::start_workflow_with_options`]
//! sets the first search attributes and a memo. A continue-as-new and a
//! workflow retry copy both to the successor.
//!
//! # Schedules, retention and the append-only guard (issue #2031)
//!
//! [`SqliteRuntime::upsert_schedule`] stores a core
//! [`WorkflowSchedule`](autumn_harvest::policy::WorkflowSchedule). Each
//! [`poll_once`](SqliteRuntime::poll_once) pass fires the due schedules, then
//! drives the fleet. The slot moves in the start transaction, so a crash
//! cannot fire a slot twice. A reopen keeps every slot. The slot arithmetic
//! is the core [`schedule_plan`](autumn_harvest::schedule_plan) module, which
//! the Postgres scheduler also calls. The tick follows the order of the
//! Postgres tick, and honors each schedule field that Postgres honors.
//! [`SqliteRuntime::schedule_decisions`] reads its decision log.
//! [`SqliteRuntime::set_schedule_override`] overrides each schedule field
//! that a Postgres override can set, `queue_name` included.
//!
//! [`SqliteRuntime::purge_terminal`] removes each terminal run closed before
//! its window, with all its rows. It keeps every live run, and each run under
//! an active legal hold. A [`PurgePolicy`] with a summary policy demotes each
//! removed run into a summary row, as on Postgres.
//! [`SqliteReader::list_summaries`] lists those rows. [`SqliteRuntime::set_legal_hold`] places a hold, and
//! [`SqliteRuntime::annotate_workflow`] sets the triage tags of a run. Neither
//! appends an event.
//!
//! [`SqliteReader::diagnose_facts`] reads the facts of a stall diagnosis in
//! one read transaction, as the Postgres diagnose report reads them. A run has
//! no workflow task row here, so [`DiagnoseFacts::drive_due_at`] gives the time
//! at which a drive has work for the run. A missing rate bucket is no refusal,
//! because a claim builds it again from the declared limit.
//!
//! Two triggers keep `harvest_events` append-only, as the Postgres trigger of
//! issue #1817 does. They refuse each `UPDATE` that no sanctioned writer
//! makes, and an `INSERT OR REPLACE` of a stored event. `DELETE` stays open
//! for retention.
//!
//! [`SqliteRuntime::erase_workflow_payloads`] is the sanctioned writer. It
//! tombstones the payloads of a terminal run and of its terminal children,
//! as the Postgres erasure does. It also scrubs the summary of a purged run. A run under an active legal hold is
//! refused.
//!
//! # The agent cost ledger (issue #2275)
//!
//! The runtime writes one `harvest_llm_ledger` row per LLM call of a
//! completed activity attempt, as the Postgres engine does (issue #1996). An
//! `#[activity]` body records a call with `ActivityContext::record_llm_call`.
//! A closure that [`SqliteRuntime::register_activity_with_ledger`] registers
//! returns its calls with its output. The rows commit in the transaction that
//! appends the completion event, so a crash before the commit writes no row.
//! A failed or timed-out attempt writes no row.
//!
//! [`SqliteRuntime::llm_ledger`] reads the rows of one run.
//! [`SqliteRuntime::llm_ledger_between`] reads a window of `recorded_at`.
//! [`SqliteReader`] has both reads. Retention removes the rows with their run.
//!
//! # Deterministic side effects
//!
//! `ctx.system_now()`, `ctx.new_uuid()`, `ctx.random_*()`, and `ctx.side_effect()`
//! record a frozen value as a `SideEffectRecorded` event so replay never re-mints
//! it. These events are persisted **atomically with the rest of the cycle** in
//! every case. A side effect can ride a **suspending** batch, *before* an
//! activity, timer or signal, via [`apply_commands`](crate::SqliteRuntime). Or
//! it can be emitted in the cycle that **completes or fails** the workflow with
//! no further suspension, for example `ctx.new_uuid()` right before `Ok(..)`.
//! The terminal cycle drains those pending bookkeeping commands. It appends each
//! one BEFORE the terminal `WorkflowCompleted`/`WorkflowFailed` event, in the
//! same transaction. This mirrors the Postgres worker's
//! `persist_terminal_outcome_commands`. So a deterministic primitive is
//! **never** silently dropped, and a history written here always replays
//! byte-identically on the core `WorkflowReplayer`.

mod admin_reads;
mod agent_policy_log;
mod agent_store;
#[doc(hidden)]
pub mod append_only;
pub mod audit_export;
mod auth;
mod batch;
mod bloat;
mod build_routing;
#[cfg(feature = "builtin-steps")]
pub mod builtin_steps;
mod calendar;
pub mod change_notes;
mod codec;
pub mod codec_keys;
pub mod codec_rotation;
mod commit_sync;
mod completion_callback;
pub mod completion_trigger;
mod composition;
pub mod cross_slot_child;
mod dead_letter;
mod diagnose;
mod dispatch;
mod dispatch_pause;
mod eager_start;
mod eligibility;
mod entity_state;
mod erase;
mod error;
mod external_task;
mod fairness;
pub mod fence;
mod filter_expr;
pub mod fleet_epoch;
pub mod fleet_occupancy;
mod fork;
mod frozen;
mod history_cache;
mod history_cap;
mod history_export;
mod history_page;
mod llm_ledger;
mod lock;
mod mutex;
mod operator;
mod outbox;
mod overlay_log;
mod pause;
mod payload_refs;
mod payload_scope;
mod query;
mod queue;
mod rate_limit_admin;
mod refusal;
pub mod remote_decision;
pub mod remote_task;
pub mod remote_wire;
mod rerun;
mod reset;
mod retention;
mod retention_archive;
pub mod run_defaults;
mod runtime;
mod schedule;
mod schedule_backfill;
mod schedule_handoff;
mod schedule_runs;
mod schedule_tick;
mod schema;
mod session;
pub mod shard_identity;
mod sla;
mod stalled;
mod start_idempotency;
pub mod statement_trace;
mod store;
#[cfg(feature = "stored-dags")]
mod stored_dag;
pub mod stream_chunks;
mod summaries;
mod swarm_board;
pub mod tls_policy;
mod triage;
mod update;
mod version_reads;
mod visibility;
mod wake;
mod wal_mode;
mod worker;
mod workflow_log;
pub mod write_ledger;
mod write_ledger_export;

pub use autumn_harvest::llm_ledger::LlmCall;
pub use autumn_harvest::{ExecutionId, ExternalActivityToken, WorkflowEvent};

pub use crate::admin_reads::CanaryRun;
#[doc(hidden)]
pub use crate::admin_reads::{
    ScheduleOverrideRow, UNATTRIBUTED_GROUP, UsageQuery, UsageRow, schema_tables,
};
pub use crate::agent_policy_log::SqlitePolicyLog;
#[doc(hidden)]
pub use crate::agent_store::SqliteAgentStoreDb;
pub use crate::auth::{
    AuditFilter, AuditRow, MAX_AUDIT_PAGE, NewAuditRow, NewDeadLetter, NewToken, SqliteAuthStore,
    StoredToken, insert_audit_row,
};
pub use crate::bloat::{BloatQuery, BloatRun, sort_bloat_runs};
pub use crate::build_routing::RampStep;
pub use crate::calendar::{CalendarDetail, CalendarRow};
pub use crate::dead_letter::{DeadLetter, DeadLetterSelection};
pub use crate::diagnose::{DiagnoseFacts, DiagnoseRunRow, DiagnoseTaskRow};
pub use crate::dispatch::{cost_holds, labels_meet};
pub use crate::eligibility::{ELIGIBILITY_TASK_LIMIT, EligibilityFacts, EligibilityTaskRow};
pub use crate::entity_state::EntityStateRow;
pub use crate::error::{SqliteError, SqliteResult};
pub use crate::external_task::{
    DEFAULT_HANDOFF_LIMIT, ExternalHandoff, ExternalHandoffFilter, ExternalTaskState,
    MAX_HANDOFF_LIMIT,
};
pub use crate::fairness::{ClaimOrder, TaskPriorityWrite};
pub use crate::filter_expr::{FilterCmp, FilterColumn, FilterExpr, FilterValue};
pub use crate::fleet_occupancy::{
    FleetOccupancy, ProbeScope, RemoteScheduleQueue, SlotFileOccupancy,
};
pub use crate::history_cache::DEFAULT_HISTORY_CACHE_BYTES;
pub use crate::history_cap::{CapRoom, HistoryCapReason};
pub use crate::history_export::{
    HistoryExportFilter, HistoryExportRow, HistorySampleFilter, HistorySampleRow,
};
pub use crate::history_page::{
    DEFAULT_HISTORY_PAGE, HistoryFilter, HistoryPage, MAX_HISTORY_PAGE, PagedEvent,
    StreamedEventRow,
};
pub use crate::llm_ledger::LlmLedgerRow;
#[doc(hidden)]
pub use crate::lock::watch_lock_retries;
pub use crate::lock::{FileWriterLock, held_by_another_process};
pub use crate::operator::{
    BufferedSignal, ChildRun, CountFilter, ExecutionCount, HeldChildRun, PendingChildStart,
    PendingChildStartPage, PendingTask, PendingTimer, PendingWork, QUEUE_DEMAND_SAMPLE_CAP,
    QueueDemand, QueueTaskCounts, RemoteTaskRow, TimedEvent,
};
pub use crate::outbox::{
    AwaitAnswer, CancelAnswer, ChildAnswer, ExternalRequest, ExternalRequestKind, FieldVisit,
    InboxField, InboxOp, InboxOutcome, SignalAnswer, erase_field, grace_expired, open_field,
    seal_field, tombstone_fields, tombstone_listed, tombstone_pointer, visit_event, visit_fields,
    visit_listed, visit_pointer,
};
pub use crate::overlay_log::SqliteConnector;
#[doc(hidden)]
pub use crate::overlay_log::SqliteOverlayLog;
pub use crate::pause::PauseState;
pub use crate::payload_scope::{PayloadRefScope, PayloadScopeError, PayloadScopeFuture};
pub use crate::query::{DEFAULT_QUERY_TIMEOUT, ReplayInput};
pub use crate::rate_limit_admin::{RateLimitBucketRow, RatePacing};
pub use crate::remote_decision::{
    AdmittedLocal, DECIDER_REVISION, DECISION_BEAT_INTERVAL, DecisionAdmit, RemoteDecision,
    RemoteVerdict,
};
pub use crate::remote_task::{
    REMOTE_PUBLISH_HOLD_MS, RemoteAdmission, RemoteAdmit, RemoteKey, RemoteLlmBudget,
    RemoteLlmCall, RemoteResult, RemoteRunning, RemoteTask, ServedResultCap,
};
pub use crate::retention::{PURGE_BATCH, PurgeCursor, PurgePolicy, PurgeReport};
pub use crate::retention_archive::{
    ARCHIVE_BATCH, ArchiveBatch, purge_with_archiver, purge_with_archiver_as_of,
};
pub use crate::runtime::{
    AUTO_RESUME_ACTOR, ActivityBody, ActivitySpec, Admission, AdmittedUpdate,
    BATCH_RESET_MAX_COHORT, BatchAdmission, BatchResetReport, BatchResetRequest, BatchStartReport,
    BatchStartRequest, COMPLETION_DELIVERY_BATCH, ChildElsewhere, ConcurrencyUsage,
    ContextActivityBody, ContextFn, DebounceAdmission, DeliveryClaim, DeliveryReport,
    EraseElsewhere, ExecutionOutcome, FLEET_GATES_DDL, FileGateStore, FleetGateStore,
    ForceFailActivityOutcome, GateStore, HeldBatch, HeldDebounce, LedgerActivityBody,
    MAX_PAUSE_REASON_LEN, MAX_THROTTLE_OVERRIDE_TTL, PassReport, PausedWorkflowExecution,
    PendingKind, PendingStart, ProgressSink, QuotaUsage, RateGaugeBoard, ResumedWorkflowExecution,
    RetryActivityNowOutcome, RunCeilings, RunState, SignalDelivery, SignalWithStart,
    SignalWithStartOutcome, SqliteRerunRequest, SqliteRuntime, StartOptions, StartOutcome,
    ThrottleAdmission, ThrottleBacklog, ThrottleBucket, ThrottleOverride, TriggerTargetElsewhere,
    UNREAD_GATE_REASON, UNSUPPORTED_FEATURE_ERROR_TYPE, UpdateWithStart, UpdateWithStartOutcome,
    admission_producer_contract, deliver_write_ledger_claim,
};
pub use crate::schedule::{
    DecisionFilter, ScheduleDecision, ScheduleOverride, ScheduleSummary, ScheduleTrigger,
    schedule_id, schedule_id_on, schedule_key,
};
pub use crate::schedule_backfill::{BackfillLog, BackfillReport, BackfillRequest, ORIGIN_BACKFILL};
pub use crate::schedule_handoff::{HandoffOverride, ScheduleHandoff, ScheduleHandoffState};
pub use crate::schedule_runs::{ScheduleRun, ScheduleRunCount, ScheduleRunFilter};
pub use crate::session::{SessionRecord, SessionState};
pub use crate::stalled::{StalledQuery, StalledRun};
pub use crate::statement_trace::StatementTrace;
pub use crate::store::ActivityAttempt;
#[cfg(feature = "stored-dags")]
pub use crate::stored_dag::{BlockingDagStore, SqliteDagStore};
pub use crate::summaries::SummaryRow;
#[doc(hidden)]
pub use crate::swarm_board::SqliteSwarmBoard;
#[doc(hidden)]
pub use crate::version_reads::{
    CanaryCandidate, CanarySample, MarkerVersion, OpenRunCount, RunStartRow, VersionMarkerRow,
};
pub use crate::visibility::{
    DEFAULT_LIST_LIMIT, ExecutionDescription, ExecutionFilter, ExecutionPage, ExecutionSummary,
    ListCursor, ListOrder, MAX_FILTER_TERMS, MAX_LIST_LIMIT, SqliteReader, Stored,
};
pub use crate::worker::{
    RemoteRecords, RemoteServe, admitted_task_bound, reclaim_records_attempt, remote_task_bound,
    run_remote_task, run_remote_task_held,
};
pub use crate::workflow_log::{
    LogFilter, LogLine, WORKFLOW_LOG_TRUNCATION_MESSAGE, WORKFLOW_LOG_TRUNCATION_SEQ,
};
/// The connection that [`SqliteAuthStore::write_tx`] hands its closure. A
/// route that pairs a change with its audit row names it (issue #953).
pub use rusqlite::Connection;
// The depth cap is shared with the Postgres backend (issue #2225).
#[doc(inline)]
pub use autumn_harvest::payload_depth::{MAX_PAYLOAD_DEPTH, PAYLOAD_TOO_DEEP_ERROR_TYPE};
