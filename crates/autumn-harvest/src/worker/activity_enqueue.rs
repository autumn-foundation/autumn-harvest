//! The enqueue plan for scheduled activities, and the write that persists it.

use super::capability_miss::CapabilityMissKind;
use super::commands::{
    DetachedSpawnPersistence, ScheduledActivityCommand, build_suspension_events,
};
use super::eager::EagerCycle;
use super::park::fail_activities_for_broken_sessions;
use super::registry::HandlerRegistry;
use super::retry_timing::{bounded_duration_from_std, saturating_fire_at};
use super::timer_lifecycle::{apply_race_loser_cancellations, plan_timer_lifecycle};
use crate::context::WorkflowCommand;
use crate::error::{CapabilityMissPhase, HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::models::{TaskQueueItem, WorkflowExecution};
use crate::queue::TaskType;
use crate::telemetry::{ATTR_ACTIVITY_NAME, ATTR_EXECUTION_ID, ATTR_QUEUE};
use crate::types::{ActivityExecId, ExecutionId};
use crate::{queue, store};
use diesel_async::{AsyncConnection, AsyncPgConnection};

/// The activity ids of `scheduled`, in command order.
pub(super) fn scheduled_activity_ids(
    scheduled: &[ScheduledActivityCommand],
) -> Vec<ActivityExecId> {
    scheduled.iter().map(|s| s.activity_id).collect()
}

/// The pre-transaction plan for a batch of `ScheduleActivity` commands.
///
/// It holds the `ActivityScheduled` events (in `ScheduleActivity` command
/// order) and the fully-resolved [`queue::EnqueueParams`] for each. It also
/// holds the dynamic per-key rate-limit buckets (issue #699) to register
/// lazily inside the enqueue transaction.
///
/// [`persist_scheduled_activities`] and the mixed-batch path
/// ([`persist_mixed_suspension_batch`]) both build it (issue #950). So both
/// resolve an activity dispatch through the *same* code, not a drifting
/// second copy. That code covers queue/retry/timeout defaults, the #620
/// builder floor, session pinning, concurrency and rate-limit keys, and the
/// producer span.
///
/// [`persist_mixed_suspension_batch`]: super::suspension::persist_mixed_suspension_batch
pub(super) struct ActivityEnqueuePlan {
    pub(super) activity_events: Vec<WorkflowEvent>,
    pub(super) enqueued: Vec<queue::EnqueueParams>,
    /// Dynamic per-key rate-limit buckets to register, **sorted by key** — the
    /// deterministic lock order that keeps the registration's stale-bucket
    /// touch deadlock-free (issue #1127).
    pub(super) dynamic_rate_buckets: Vec<(String, f64, f64)>,
}

/// The context headers for one activity row (issue #1986).
///
/// Only the engine sets `RESULT_WRITER_HEADER`. A caller can set any
/// execution header, so this function removes an inherited copy of the
/// reserved header. A row with the result writer gets the header. The header
/// rides in the row's existing `context_headers` column, so it needs no
/// migration.
///
/// `stored` is the execution cell and `inherited` is the same cell decoded.
/// A row that adds or removes nothing copies the stored cell, so it spends no
/// new nonce and nests no second layer (issue #2043).
///
/// # Errors
///
/// [`HarvestError`] when the changed map does not encode.
fn activity_row_context_headers(
    stored: Option<&serde_json::Value>,
    inherited: Option<&std::collections::HashMap<String, String>>,
    result_writer: bool,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<serde_json::Value>> {
    let key = crate::fan_out::RESULT_WRITER_HEADER;
    if !result_writer && !inherited.is_some_and(|headers| headers.contains_key(key)) {
        return Ok(stored.cloned());
    }
    let mut headers = inherited.cloned().unwrap_or_default();
    headers.remove(key);
    if result_writer {
        headers.insert(key.to_string(), "1".to_string());
    }
    codecs.encode_headers(&headers).map(Some)
}

/// Whether the task row asks the worker to write the result (issue #1986).
///
/// The marker rides inside the header cell, so the cell is decoded first
/// (issue #2043). A cell that does not decode is not a writer row. The
/// attempt fails on that cell before it reaches a place that matters.
pub(super) fn task_writes_result(
    task: &TaskQueueItem,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> bool {
    codecs
        .decode_headers_opt(task.context_headers.as_ref())
        .is_ok_and(|headers| {
            headers
                .get(crate::fan_out::RESULT_WRITER_HEADER)
                .is_some_and(|value| value == "1")
        })
}

/// Resolves each scheduled activity into its event, its queue row and its
/// rate-limit buckets.
///
/// It reads no database. The row inherits the priority, tenant, build id and
/// context headers of the workflow task. A `schedule_to_close` deadline is
/// absolute, so it counts from the host clock at this call.
///
/// # Errors
///
/// Returns [`HarvestError::HandlerNotRegistered`] when this worker has no
/// handler for an activity, so a capable peer can take the decision. Returns
/// [`HarvestError::Config`] for bad activity requirements or an out-of-range
/// retry cap or timeout. It also returns it for a dynamic rate-limit key
/// without `rps`, and for a static key with a reserved prefix. Returns a codec or serialization error when a
/// payload or header does not encode or decode.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn build_activity_enqueue_plan(
    registry: &HandlerRegistry,
    exec_id: ExecutionId,
    scheduled_activities: &[ScheduledActivityCommand],
    execute_span: &tracing::Span,
    assigned_build_id: Option<&str>,
    parent_priority: i32,
    parent_fairness_key: Option<&str>,
    context_headers: Option<&serde_json::Value>,
    workflow_input: &serde_json::Value,
) -> HarvestResult<ActivityEnqueuePlan> {
    // `activity_events` follows `scheduled_activities`, which is the order of
    // the `ScheduleActivity` commands. The caller interleaves them with the
    // marker and detached-spawn events in full command order.
    let mut activity_events: Vec<WorkflowEvent> = Vec::with_capacity(scheduled_activities.len());
    let mut enqueued = Vec::with_capacity(scheduled_activities.len());
    let mut decoded_input: Option<serde_json::Value> = None;
    // Decode the execution headers once for the whole decision (issue #2043).
    let inherited_headers = context_headers
        .map(|stored| registry.payload_codecs().decode_headers(stored))
        .transpose()?;
    // Dynamic per-key rate-limit buckets (issue #699) to lazily register inside
    // the enqueue transaction: `(bucket_key, refill_rate, burst)`. Deduped so a
    // fan-out of N activities sharing one resolved tenant key ensures the bucket
    // once. Registration must happen so the fail-closed claim/dispatch gate has a
    // bucket row to read (else the task would stall forever).
    let mut dynamic_rate_buckets: Vec<(String, f64, f64)> = Vec::new();

    for scheduled in scheduled_activities {
        // Issue #804: enqueueing needs the activity's registered defaults
        // (queue, retry policy, timeouts), so a worker without the handler
        // cannot persist this workflow decision. Release the *workflow* task for
        // a capable peer instead of terminally failing the run.
        let activity = registry.activity(&scheduled.name).ok_or_else(|| {
            HarvestError::HandlerNotRegistered {
                kind: CapabilityMissKind::Activity.as_str(),
                name: scheduled.name.clone(),
                // Reached only while persisting a decision the body already
                // produced.
                phase: CapabilityMissPhase::AfterHandler,
            }
        })?;

        let queue_name = if scheduled.queue.is_empty() {
            activity.default_queue.unwrap_or("default").to_string()
        } else {
            scheduled.queue.clone()
        };

        // A reserved session activity carries a session id, not payload. Its
        // row keeps the id as it is, so a missing key cannot fail the run.
        let is_reserved = crate::context::is_reserved_session_activity_name(&scheduled.name);
        // Any other row stores the input as the column form (issue #2043).
        // The `ActivityScheduled` event below keeps the plain input, and the
        // event codec encodes it.
        let row_input = if is_reserved {
            scheduled.input.clone()
        } else {
            registry.payload_codecs().encode_column(&scheduled.input)?
        };
        let mut params =
            queue::EnqueueParams::new(queue_name.clone(), TaskType::Activity, row_input);
        params.workflow_exec_id = Some(exec_id.as_uuid());
        params.activity_name = Some(scheduled.name.clone());
        params.activity_id = Some(scheduled.activity_id.as_uuid());
        params.required_build_id = assigned_build_id.map(str::to_string);
        // Inherit priority from the parent workflow task so high-priority
        // workflows' activities are also claimed ahead of lower-priority work
        // on the same queue (issue #249).
        params.priority = parent_priority;
        // The activity shares its workflow's tenant (issue #1976).
        params.fairness_key = parent_fairness_key.map(str::to_owned);

        if let Some(requires) = activity.requires {
            let reqs = crate::eligibility::parse_requirements(requires).map_err(|err| {
                HarvestError::Config(format!(
                    "Invalid requirements for activity {}: {}",
                    activity.name, err
                ))
            })?;
            params.required_capabilities = Some(serde_json::to_value(&reqs)?);
        }

        // Issue #620: call-site override → activity default → builder default.
        //
        // Reserved worker-session internal activities (issue #606,
        // `__harvest_session_acquire` / `__harvest_session_release`) are
        // engine-internal machinery. schedule_to_start /
        // SessionOptions::acquisition_timeout bound them, NOT a user
        // retry/timeout floor. So they must NOT inherit the builder-level
        // default. They resolve call-site override → activity default only,
        // so an operator's floor never governs session acquire/release.
        let builder_retry_default = if is_reserved {
            None
        } else {
            registry.default_activity_retry_policy()
        };
        // The operator override replaces the code values of the activity. A
        // value that the command carries still wins. An engine activity takes
        // no override.
        let code = crate::activity_defaults::ActivityDefaults::of(activity);
        let defaults = if crate::activity_defaults::is_reserved_activity(&scheduled.name) {
            code
        } else {
            registry
                .run_defaults()
                .apply_activity(&scheduled.name, code)
        };
        let effective_retry = crate::policy::resolve_effective_retry(
            scheduled.retry_policy_override.clone(),
            defaults.retry_policy.clone(),
            builder_retry_default,
        );
        if let Some(retry_policy) = effective_retry {
            params.max_attempts = i32::try_from(retry_policy.max_attempts).map_err(|_| {
                HarvestError::Config(format!(
                    "activity '{}' retry policy max_attempts exceeds i32 range",
                    activity.name
                ))
            })?;
            params.retry_policy = Some(serde_json::to_value(retry_policy)?);
        }

        if let Some(timeout) = defaults.heartbeat_timeout {
            params.heartbeat_timeout =
                Some(bounded_duration_from_std(timeout, "heartbeat timeout")?);
        }
        // Issue #620: call-site override → activity default → builder default.
        // Reserved session-internal activities skip the builder floor (see the
        // retry resolution above for the rationale).
        // Issue #1808: an activity that declares its own attempt bound also
        // skips it. A `schedule_to_close` or a heartbeat timeout already stops
        // a hung attempt, so a 10-minute cap must not cut a long one short.
        let builder_stc_default = if is_reserved || defaults.declares_attempt_bound() {
            None
        } else {
            registry.default_activity_start_to_close()
        };
        let effective_stc = crate::policy::resolve_effective_start_to_close(
            scheduled.start_to_close_override,
            defaults.start_to_close,
            builder_stc_default,
        );
        if let Some(timeout) = effective_stc {
            params.start_to_close = Some(bounded_duration_from_std(
                timeout,
                "start_to_close timeout",
            )?);
        }
        // Issue #606: a per-call schedule_to_start override takes priority over
        // the activity's registered default, like retry_policy_override /
        // start_to_close_override above. Only the internal session-acquire
        // dispatch sets it, to bound acquisition by
        // SessionOptions::acquisition_timeout. `None` for every ordinary
        // activity.
        let effective_schedule_to_start = scheduled
            .schedule_to_start_override
            .or(defaults.schedule_to_start);
        if let Some(timeout) = effective_schedule_to_start {
            params.schedule_to_start = Some(bounded_duration_from_std(
                timeout,
                "schedule_to_start timeout",
            )?);
        }
        if let Some(timeout) = defaults.schedule_to_close {
            let deadline = saturating_fire_at(
                jiff::Timestamp::now(),
                bounded_duration_from_std(timeout, "schedule_to_close timeout")?,
            );
            params.schedule_to_close_at = Some(deadline);
        }

        // The key is the code key. The cap takes the override.
        if let (Some(key), cap) = registry.activity_concurrency(&scheduled.name) {
            params.concurrency_key = Some(key);
            params.max_concurrent = cap;
        }

        if let Some(expr) = activity.rate_limit_key_expr {
            // A dynamic per-key rate limit requires an `rps` to derive its
            // bucket refill rate from. `HarvestBuilder::try_build` rejects a
            // dynamic key without one (RateLimitKeyExprWithoutCap). So does
            // the worker-startup gate `crate::builder::validate_activity_rate_limits`,
            // which `Worker::new` runs. That startup gate is the primary one
            // (issue #699). This schedule-time guard STAYS as defense-in-depth.
            // Fail the schedule transaction loudly here rather than silently
            // enqueuing the activity with NO rate limit. Without this guard,
            // the `if let Some(refill_rate)` block below is skipped entirely.
            // Both `params.rate_limit_key` and `dynamic_rate_buckets` then
            // stay unset, so the activity runs unrated. That is the exact failure a rate-limiting feature exists
            // to prevent.
            let Some(refill_rate) = activity.rate_limit_rps else {
                return Err(HarvestError::Config(format!(
                    "activity '{}' declares a dynamic rate_limit(key = \"{}\") but has no \
                     rate_limit_rps; a dynamic per-key rate limit requires an rps. \
                     (HarvestBuilder::try_build rejects this; you likely built \
                     HandlerRegistry directly.)",
                    activity.name, expr
                )));
            };
            // Dynamic per-key rate limit (issue #699): resolve the bucket key from
            // the workflow input at enqueue time so each tenant gets its own RPS
            // bucket. A key that cannot be resolved (missing / null / non-object
            // input) is passed through as `None`. It falls back to a shared
            // `dyn-rate:{expr}:U` bucket so the execution is still bounded, not
            // unbounded. That bucket stays DISTINCT from a legitimately-resolved
            // empty-string tenant `Some("")`, which buckets under `L0:`. So the
            // two never cross-throttle (issue #699). This code deliberately
            // does NOT call `.unwrap_or_default()`, which would collapse both
            // onto the same `L0:` bucket. This path takes priority over the
            // static `rate_limit_key` path entirely.
            // The input can be a stored envelope (issue #1979). Decode it
            // once, on first use, so a key resolves against the plaintext.
            if decoded_input.is_none() {
                decoded_input = Some(registry.payload_codecs().decode_column(workflow_input)?);
            }
            let plain_input = decoded_input.as_ref().unwrap_or(workflow_input);
            let resolved = crate::concurrency::resolve_concurrency_key(expr, plain_input);
            let bucket_key = queue::dynamic_rate_bucket_key(expr, resolved.as_deref());
            // The bucket is ensured in the same transaction below. So the
            // fail-closed claim/dispatch gate always has a bucket row to read,
            // else the task would stall forever. The guard above guarantees
            // that `refill_rate` is present.
            let burst = activity.rate_limit_burst.unwrap_or(refill_rate);
            if !dynamic_rate_buckets
                .iter()
                .any(|(k, _, _)| *k == bucket_key)
            {
                dynamic_rate_buckets.push((bucket_key.clone(), refill_rate, burst));
            }
            params.rate_limit_key = Some(bucket_key);
        } else {
            // A static `rate_limit_key` that begins with the reserved
            // `dyn-rate:` prefix would collide with the generated dynamic
            // per-key buckets. Startup registration and lazy dynamic
            // registration both `INSERT ... ON CONFLICT (key) DO NOTHING`, so
            // the bucket's rate/burst would depend on insertion order. The
            // macro parse site, `HarvestBuilder::try_build` and the
            // worker-startup gate
            // (`crate::builder::validate_activity_rate_limits`, run from
            // `Worker::new`) all reject this. This schedule-time guard STAYS as
            // defense-in-depth behind the primary startup gate (issue #699). It
            // fails the schedule transaction loudly, like the dynamic-no-rps
            // guard above. The literal mirrors `queue::DYNAMIC_RATE_PREFIX`
            // (`"dyn-rate"`) + `":"`, as the builder's own static-key reject
            // does. The check uses the EFFECTIVE static key: `rate_limit_key`
            // when set, otherwise the activity NAME, under which the bucket is
            // registered (issue #1127).
            let squatted = activity.rate_limit_key.unwrap_or(activity.name);
            if activity.rate_limit_rps.is_some()
                && let Some(prefix) = crate::builder::RESERVED_RATE_LIMIT_KEY_PREFIXES
                    .into_iter()
                    .find(|prefix| squatted.starts_with(prefix))
            {
                return Err(HarvestError::Config(format!(
                    "activity '{}' resolves to the static rate-limit bucket key \"{}\" \
                     beginning with the reserved `{}` prefix (reserved for caller-keyed \
                     rate-limit/throttle buckets); this collides with the generated bucket \
                     namespace, would race first-writer-wins on the shared bucket's \
                     rate/burst, and would make the bucket collectable by the idle-bucket \
                     GC (issue #1127) with nothing to re-register it until a worker \
                     restart. (HarvestBuilder::try_build rejects this; you likely built \
                     HandlerRegistry directly.)",
                    activity.name, squatted, prefix
                )));
            }
            let effective_rate_limit_key = activity
                .rate_limit_key
                .map(ToString::to_string)
                .or_else(|| {
                    if activity.rate_limit_rps.is_some() || activity.rate_limit_burst.is_some() {
                        Some(activity.name.to_string())
                    } else {
                        None
                    }
                });
            if let Some(key) = effective_rate_limit_key {
                params.rate_limit_key = Some(key);
            }
        }

        // Worker sessions (issue #606): a member activity with a resolved host
        // worker is hard-pinned through session_id and the ordinary
        // sticky_worker_id/sticky_timeout columns. The session_id gate in
        // claim_task makes this pin unconditional. Unlike ordinary sticky
        // routing, it does not fail over on lease expiry. The session-acquire
        // dispatch never sets session_worker_id, because it has no resolved
        // host yet. So it is never hard-pinned here.
        if let (Some(session_id), Some(host_worker_id)) =
            (scheduled.session_id, &scheduled.session_worker_id)
        {
            params.session_id = Some(session_id.as_uuid());
            params.sticky_worker_id = Some(host_worker_id.clone());
            params.sticky_timeout = Some(crate::sessions::SESSION_MEMBER_STICKY_TIMEOUT);
        }

        activity_events.push(WorkflowEvent::ActivityScheduled {
            activity_id: scheduled.activity_id,
            name: scheduled.name.clone(),
            input: scheduled.input.clone(),
            queue: queue_name.clone(),
            // The cap that a real result of this occurrence meets. A fork
            // override of it reads this value. A reserved session activity
            // has no declared cap and records none, as on SQLite.
            result_cap: (!is_reserved).then(|| registry.activity_result_cap(&scheduled.name)),
        });

        params.trace_context = tracing::info_span!(
            parent: execute_span,
            "harvest.activity.schedule",
            "otel.kind" = "producer",
            { ATTR_ACTIVITY_NAME } = %scheduled.name,
            { ATTR_EXECUTION_ID } = %exec_id,
            { ATTR_QUEUE } = %queue_name,
        )
        .in_scope(|| registry.telemetry().capture_trace_context());
        params.context_headers = activity_row_context_headers(
            context_headers,
            inherited_headers.as_ref(),
            scheduled.result_writer,
            registry.payload_codecs(),
        )?;
        enqueued.push(params);
    }

    // Registration order is a LOCK order (issue #1127). Ensuring a bucket whose
    // registration has gone stale takes a row lock on it. Two concurrent
    // decisions can register the same two buckets in command-emission order,
    // which differs per workflow. They would then form a wait-for cycle.
    // Postgres resolves it by aborting one, which terminally fails an
    // otherwise-healthy decision transaction. A plan sorted by key gives every
    // decision in the fleet one deterministic order. The quota advisory locks
    // take the same precaution (issue #946). The sort runs once here, so BOTH
    // registration sites inherit it and neither can drift.
    dynamic_rate_buckets.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(ActivityEnqueuePlan {
        activity_events,
        enqueued,
        dynamic_rate_buckets,
    })
}

/// Persists a decision that suspends on activities, and parks the workflow
/// task.
///
/// In one transaction, it appends the events in command order, writes the
/// timer and detached-spawn changes and the rate-limit buckets, and enqueues
/// the activity rows. It also cancels race losers, serves a fork from its
/// record, and fails members of broken sessions. Inside a caller transaction,
/// it opens a savepoint only when [`suspension_needs_savepoint`] says so.
/// After the commit, it starts the deferred child runs. It wakes the workflow
/// when a wake raced the park or the body settled an outcome itself.
///
/// # Errors
///
/// Returns the errors of [`build_activity_enqueue_plan`], an owner-fence
/// error when this process no longer owns the decision, and a database error
/// when a write fails.
// significant_drop_tightening: the pipeline or the fallback takes `start`.
#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    clippy::significant_drop_tightening
)]
pub(super) async fn persist_scheduled_activities(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    detached_spawns: DetachedSpawnPersistence<'_>,
    task_id: uuid::Uuid,
    exec_id: ExecutionId,
    next_event_id: i32,
    commands: &[WorkflowCommand],
    scheduled_activities: &[ScheduledActivityCommand],
    sticky: Option<queue::StickyHint<'_>>,
    execute_span: &tracing::Span,
    assigned_build_id: Option<&str>,
    parent_priority: i32,
    parent_fairness_key: Option<&str>,
    context_headers: Option<&serde_json::Value>,
    workflow_input: &serde_json::Value,
    // Issue #2000: `true` when the run is a fork, so a recorded fork serves
    // each activity from its record instead of running it.
    is_fork: bool,
    // The eager starts of this decision, or `None` when it starts no row.
    eager: Option<&EagerCycle>,
) -> HarvestResult<()> {
    let ActivityEnqueuePlan {
        activity_events,
        mut enqueued,
        dynamic_rate_buckets,
    } = build_activity_enqueue_plan(
        registry,
        exec_id,
        scheduled_activities,
        execute_span,
        assigned_build_id,
        parent_priority,
        parent_fairness_key,
        context_headers,
        workflow_input,
    )?;

    let offloader = registry.payload_offloader();
    // None of these is in the batch, so nothing runs between the event
    // insert, the task insert and the park.
    let plain = !is_fork
        && offloader.is_none()
        && dynamic_rate_buckets.is_empty()
        && scheduled_activities.iter().all(|a| a.session_id.is_none())
        && !commands.iter().any(command_needs_its_own_step);
    // `had_wake_requested` closes a race that no other check in this function
    // covers (PR #901). A signal or admitted update can land while this
    // transaction still appends events or enqueues activities, before the
    // park's own atomic UPDATE. It is then captured only as `wake_requested =
    // TRUE` on the still-claimed row, and would be silently discarded. This is
    // a *fresh* dispatch: the activities scheduled here cannot have completed
    // yet. So, unlike the child-completion or activity-completion races, no
    // other in-band check catches it.
    //
    // With no caller transaction, the body opens its own. Inside one, it takes
    // a savepoint only when the caller can recover from one of its errors. See
    // [`suspension_needs_savepoint`].
    let body = async |conn: &mut AsyncPgConnection| -> HarvestResult<_> {
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(conn).await?;
        // Cancellable/renewable timer bookkeeping (issue #768): resolve the
        // ArmTimer/CancelTimer row mutations FIRST. Then build the event list
        // in command emission order. Markers, detached-spawn events,
        // interleaved TimerStarted/TimerCancelled and ActivityScheduled events
        // all sit at their actual command positions. So the sequential replay
        // cursor sees the command emission order. Armed timers are observed on
        // the next wake, and the deadline is unused here.
        let (mut timer_events, _min_fires_at) =
            plan_timer_lifecycle(conn, exec_id, commands).await?;
        let mut act_iter = activity_events.into_iter();
        let mut events = build_suspension_events(commands, &mut timer_events, |cmd| {
            if matches!(cmd, WorkflowCommand::ScheduleActivity { .. }) {
                act_iter.next()
            } else {
                None
            }
        });
        if plain {
            let scheduled_events = events.len();
            let start = eager.and_then(|cycle| {
                let picked = cycle.pick(registry, &mut enqueued)?;
                events.extend(started_events(&enqueued[..picked.rows()], cycle));
                Some(EagerRows {
                    cycle,
                    picked,
                    execution: detached_spawns.parent_execution,
                })
            });
            if let Some(append) = store::PreparedAppend::new(
                conn,
                exec_id,
                &events,
                next_event_id,
                registry.payload_codecs(),
            )? && let Some(batch) = queue::PreparedBatch::new(conn, &enqueued)?
            {
                let had_wake_requested =
                    append_enqueue_and_park(conn, task_id, sticky, append, batch, start).await?;
                return Ok((
                    super::timer_lifecycle::RaceLoserAfterCommit::default(),
                    had_wake_requested,
                    false,
                ));
            }
            // The batch does not fit in one pipeline, so no row starts here.
            events.truncate(scheduled_events);
        }
        let events_len = i32::try_from(events.len()).unwrap_or(i32::MAX);
        store::append_events_offloaded_with_codecs(
            conn,
            exec_id,
            &events,
            next_event_id,
            offloader,
            registry.payload_codecs(),
        )
        .await?;
        detached_spawns.persist(conn, commands).await?;
        // Lazily register any dynamic per-key rate-limit buckets (issue #699)
        // in the enqueue transaction. The fail-closed claim/dispatch gate then
        // always finds a bucket row, else the task would stall forever. ON
        // CONFLICT DO NOTHING preserves operator overrides and is idempotent
        // across replays and re-dispatch. The plan hands the buckets over
        // sorted by key, which keeps the rare stale-bucket row lock
        // deadlock-free (issue #1127). See `ActivityEnqueuePlan`.
        for (bucket_key, refill_rate, burst) in &dynamic_rate_buckets {
            queue::ensure_rate_limit_bucket(conn, bucket_key, *refill_rate, *burst).await?;
        }
        // One multi-row INSERT for the whole fan-out, not one INSERT per
        // activity. A decision that schedules N activities then costs one
        // statement, not N. The doc of `queue::enqueue_batch` explains the
        // mechanism and the rare sticky-pin follow-up it still sends per row.
        let activity_task_ids = queue::enqueue_batch(conn, &enqueued).await?;
        let mut race_next_event_id = next_event_id.saturating_add(events_len);
        let deferred = apply_race_loser_cancellations(
            conn,
            exec_id,
            commands,
            &mut race_next_event_id,
            registry,
        )
        .await?
        .after_commit;

        // Issue #2000: a fork resolves each activity from its record
        // here. It runs before the session check, which skips each
        // settled activity.
        let fork = crate::fork::serve_recorded_activities(
            conn,
            exec_id,
            is_fork,
            &scheduled_activity_ids(scheduled_activities),
            &mut race_next_event_id,
            registry,
        )
        .await?;
        // Worker sessions (issue #606): fail any member activity whose
        // session already left ACTIVE. The workflow then observes
        // SessionBroken on its next decision cycle. It does not hang on a
        // task hard-pinned to a dead host.
        let synthesized_broken_session_failure = fail_activities_for_broken_sessions(
            conn,
            exec_id,
            scheduled_activities,
            &activity_task_ids,
            &fork.settled,
            &mut race_next_event_id,
            registry.payload_codecs(),
        )
        .await?;
        let served_from_fork = fork.served;

        let had_wake_requested = queue::park_workflow_task(conn, task_id, sticky).await?;
        Ok((
            deferred,
            had_wake_requested,
            synthesized_broken_session_failure || served_from_fork,
        ))
    };
    let in_transaction = {
        use diesel_async::TransactionManager as _;
        diesel_async::AnsiTransactionManager::transaction_manager_status_mut(conn)
            .transaction_depth()
            .map_err(crate::error::database_error)?
            .is_some()
    };
    let (deferred, had_wake_requested, synthesized_outcome) =
        if in_transaction && !suspension_needs_savepoint(commands, is_fork) {
            body(conn).await?
        } else {
            Box::pin(conn.transaction::<_, HarvestError, _>(body)).await?
        };

    deferred.finish(registry);

    // The transaction above resolved SessionBroken failures and fork outcomes
    // itself. No external source wakes the workflow for them. So wake it
    // here. `had_wake_requested` alone misses this case.
    if had_wake_requested || synthesized_outcome {
        queue::wake_workflow_task(conn, exec_id).await?;
    }

    Ok(())
}

/// Whether `command` runs a statement of its own in the suspension body of
/// [`persist_scheduled_activities`], or can change a later one.
const fn command_needs_its_own_step(command: &WorkflowCommand) -> bool {
    matches!(
        command,
        WorkflowCommand::ArmTimer { .. }
            | WorkflowCommand::CancelTimer { .. }
            | WorkflowCommand::CancelRaceLosers { .. }
            | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
    )
}

/// The rows of a decision that start with it.
struct EagerRows<'a> {
    cycle: &'a EagerCycle,
    picked: super::eager::Picked,
    execution: &'a WorkflowExecution,
}

/// The `ActivityStarted` event of each row of `rows`.
///
/// They follow every other event of the decision, as the start of a claimed
/// row does.
fn started_events<'a>(
    rows: &'a [queue::EnqueueParams],
    cycle: &'a EagerCycle,
) -> impl Iterator<Item = WorkflowEvent> + 'a {
    rows.iter()
        .filter_map(|row| row.activity_id)
        .map(|activity_id| WorkflowEvent::ActivityStarted {
            activity_id: ActivityExecId::from_uuid(activity_id),
            worker_id: crate::types::WorkerId::new(cycle.worker_id()),
        })
}

/// Append the events, insert the task rows and park the workflow task, in one
/// pipeline. Returns the wake flag of the park.
///
/// With `start`, the first rows go in as started, and the park checks the
/// claim of the workflow task. The cycle then owns those rows.
///
/// The server runs them in that order, so the locks are taken in the order of
/// the sequential form. Every check that can fail in the client is done
/// before the first send. Each error rolls back the transaction of the
/// caller, so no statement needs the reply of an earlier one.
///
/// # Errors
///
/// Returns the first error in statement order. A later one is only the
/// aborted-transaction error, which hides a conflict that a retry can solve.
async fn append_enqueue_and_park(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
    sticky: Option<queue::StickyHint<'_>>,
    append: store::PreparedAppend<'_>,
    batch: queue::PreparedBatch<'_>,
    start: Option<EagerRows<'_>>,
) -> HarvestResult<bool> {
    let batch = match &start {
        Some(start) => batch.starting(start.picked.rows(), start.cycle.worker_id()),
        None => batch,
    };
    let written = std::time::Instant::now();
    let shared: &AsyncPgConnection = conn;
    // One phase runs at a time. So the `tasks` phase starts when the event
    // insert replies, and it ends when the task insert replies.
    let tasks_phase = std::sync::Mutex::new(None);
    let set_phase = |timer| {
        *tasks_phase
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = timer;
    };
    let events = async {
        let inserted = append.send(shared).await;
        set_phase(crate::worker::PersistPhaseTimer::start(
            crate::telemetry::PersistPhase::Tasks,
        ));
        inserted
    };
    let tasks = async {
        let sent = batch.send(shared).await;
        set_phase(None);
        sent
    };
    let park = async {
        match &start {
            Some(start) => queue::send_fenced_park(shared, start.cycle.park_fence(), sticky).await,
            None => queue::send_park(shared, task_id, sticky).await,
        }
    };
    let (inserted, sent, parked) = futures::future::join3(events, tasks, park).await;
    let (inserted, sent, had_wake_requested) = (inserted?, sent?, parked?);
    append.notify(conn, inserted).await?;
    let queued = batch.queued_rows() > 0;
    let started = batch.announce(conn, sent).await?;
    if let Some(start) = start {
        start.cycle.hold(
            start.picked,
            started,
            written,
            start.execution,
            queued || had_wake_requested,
        );
    }
    Ok(had_wake_requested)
}

/// Whether the suspension body of [`persist_scheduled_activities`] needs a
/// savepoint.
///
/// The caller recovers from two errors and then commits the persist
/// transaction: a full tenant quota and an unavailable shard (see
/// `recover_from_child_quota_exceeded`). Two steps of this body can raise
/// them: a detached child spawn, and the cancel of a losing child of a race.
/// The cancel of a child on a moving shard raises the shard error. A fork
/// reads the history of its source here. The savepoint stays for a fork, so
/// a new error path in that read stays safe. The savepoint discards the
/// events that the body appended before such an error. Every other error rolls back the whole
/// persist transaction, so it needs no savepoint.
pub(super) fn suspension_needs_savepoint(commands: &[WorkflowCommand], is_fork: bool) -> bool {
    is_fork
        || commands.iter().any(|cmd| match cmd {
            WorkflowCommand::SpawnDetachedChildWorkflow { .. } => true,
            WorkflowCommand::CancelRaceLosers { children, .. } => !children.is_empty(),
            _ => false,
        })
}

#[cfg(test)]
mod result_writer_header_tests {
    use super::activity_row_context_headers;
    use crate::fan_out::RESULT_WRITER_HEADER;
    use crate::payload_codec::PayloadCodecs;
    use serde_json::json;
    use std::collections::HashMap;

    fn map(value: &serde_json::Value) -> HashMap<String, String> {
        serde_json::from_value(value.clone()).expect("a string map")
    }

    #[test]
    fn a_plain_row_keeps_the_execution_headers() {
        let codecs = PayloadCodecs::default();
        let headers = json!({ "tenant": "a" });
        let inherited = map(&headers);
        assert_eq!(
            activity_row_context_headers(Some(&headers), Some(&inherited), false, &codecs)
                .expect("no encode"),
            Some(headers)
        );
        assert_eq!(
            activity_row_context_headers(None, None, false, &codecs).expect("no encode"),
            None
        );
    }

    #[test]
    fn a_writer_row_adds_the_header() {
        let codecs = PayloadCodecs::default();
        let headers = json!({ "tenant": "a" });
        let inherited = map(&headers);
        assert_eq!(
            activity_row_context_headers(Some(&headers), Some(&inherited), true, &codecs)
                .expect("encode"),
            Some(json!({ "tenant": "a", RESULT_WRITER_HEADER: "1" }))
        );
        assert_eq!(
            activity_row_context_headers(None, None, true, &codecs).expect("encode"),
            Some(json!({ RESULT_WRITER_HEADER: "1" }))
        );
    }

    /// A caller can set execution headers. A plain row never inherits the
    /// reserved header, so a caller cannot turn on the writer.
    #[test]
    fn a_plain_row_drops_a_caller_supplied_writer_header() {
        let codecs = PayloadCodecs::default();
        let headers = json!({ "tenant": "a", RESULT_WRITER_HEADER: "1" });
        let inherited = map(&headers);
        assert_eq!(
            activity_row_context_headers(Some(&headers), Some(&inherited), false, &codecs)
                .expect("encode"),
            Some(json!({ "tenant": "a" }))
        );
    }
}
