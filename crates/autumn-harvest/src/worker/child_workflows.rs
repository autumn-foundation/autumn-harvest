//! The persist of started child workflows, with row chunks and shard placement.

use super::capability_miss::CapabilityMissKind;
use super::child_completion::{create_detached_child_executions, detached_child_quota_lock_keys};
use super::commands::{StartedChildWorkflowCommand, StartedTimerCommand, build_suspension_events};
use super::registry::HandlerRegistry;
use super::retry_timing::{db_clock_now, saturating_fire_at, signed_duration_from_secs};
use super::suspended::{recover_from_child_quota_exceeded, requeue_child_spawn_admission_error};
use super::terminal_persist::resolve_workflow_concurrency;
use super::timer_lifecycle::{apply_race_loser_cancellations, plan_timer_lifecycle};
use crate::cached_stmt::CachePreparedDsl as _;
use crate::context::WorkflowCommand;
use crate::error::{CapabilityMissPhase, HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::models::{HarvestTimer, NewHarvestTimer, NewWorkflowExecution, WorkflowExecution};
use crate::queue::TaskType;
use crate::schema::{harvest_timers, harvest_workflow_executions};
use crate::telemetry::{ATTR_EXECUTION_ID, ATTR_SHARD_ID, ATTR_WORKFLOW_ID, TraceContextCarrier};
use crate::types::ExecutionId;
use crate::{queue, store};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[allow(clippy::too_many_arguments)]
/// Atomically create zero or more child workflow executions and park the parent.
///
/// Children whose `child_id` already exists in `harvest_workflow_executions`
/// are silently skipped. This is the idempotent re-park path: the parent wakes
/// after one of several parallel children completes while others still run.
/// Only genuinely new children get rows inserted and tasks enqueued.
///
/// A child-quota rejection or an unreachable target shard rolls the
/// transaction back and requeues the parent task with a backoff. Both return
/// `Ok(())`.
///
/// # Errors
///
/// Returns [`HarvestError::HandlerNotRegistered`] when a child has no handler
/// here, before anything is written. Returns
/// [`HarvestError::PayloadTooLarge`] for an oversized child quota key, the
/// error of the decision fence, and any append, codec or database error.
#[allow(clippy::too_many_lines)]
pub(super) async fn persist_all_started_child_workflows(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    task_id: uuid::Uuid,
    parent_execution: &WorkflowExecution,
    commands: &[WorkflowCommand],
    children: &[StartedChildWorkflowCommand],
    sticky: Option<queue::StickyHint<'_>>,
    execute_span: &tracing::Span,
    // The parent's fairness key. A child inherits it (issue #1976).
    parent_fairness_key: Option<&str>,
    // The EXPLICIT context-local router this placement was resolved against,
    // if any (issue #1263 items 11/15/17) — see `effective_placement_router`.
    resolved_router: Option<&crate::shard::ShardRouter>,
) -> HarvestResult<()> {
    // Capability miss (#804): this worker cannot resolve the CHILD's handler,
    // so releasing the parent's task lets a capable peer persist the decision.
    // Terminally failing the parent here would turn a rolling deploy that
    // introduces a new child type into a lost parent execution. Checked for
    // every child before any is inserted, so the dispatch stays all-or-nothing.
    for child in children {
        if !registry.workflows.contains_key(&child.workflow_name) {
            return Err(HarvestError::HandlerNotRegistered {
                kind: CapabilityMissKind::Workflow.as_str(),
                name: child.workflow_name.clone(),
                phase: CapabilityMissPhase::AfterHandler,
            });
        }
    }

    let parent_exec_id = ExecutionId::from_uuid(parent_execution.id);
    let queue_name = parent_execution.queue_name.clone();
    let children = children.to_vec();
    // Pre-compute the position-tagged pre-suspension events (markers +
    // detached-spawns) and the command indices of StartChildWorkflow commands.
    // Inside the transaction, after it learns which children are genuinely new,
    // everything merges into one event list in command emission order.
    let pre_events_by_pos: Vec<(usize, WorkflowEvent)> = commands
        .iter()
        .enumerate()
        .filter_map(|(i, cmd)| match cmd {
            WorkflowCommand::RecordMarker { name, details } => Some((
                i,
                WorkflowEvent::MarkerRecorded {
                    name: name.clone(),
                    details: details.clone(),
                },
            )),
            WorkflowCommand::RecordSideEffect { kind, name, value } => Some((
                i,
                WorkflowEvent::SideEffectRecorded {
                    kind: *kind,
                    name: name.clone(),
                    value: value.clone(),
                },
            )),
            WorkflowCommand::SpawnDetachedChildWorkflow {
                child_id,
                workflow_name,
                input,
                parent_close_policy,
            } => Some((
                i,
                WorkflowEvent::ChildWorkflowSpawnedDetached {
                    child_id: *child_id,
                    workflow_name: workflow_name.clone(),
                    input: input.clone(),
                    parent_close_policy: *parent_close_policy,
                },
            )),
            _ => None,
        })
        .collect();
    // children[k] corresponds to the k-th StartChildWorkflow command in `commands`.
    let start_child_cmd_indices: Vec<usize> = commands
        .iter()
        .enumerate()
        .filter_map(|(i, cmd)| {
            if matches!(cmd, WorkflowCommand::StartChildWorkflow { .. }) {
                Some(i)
            } else {
                None
            }
        })
        .collect();
    let shard_id = parent_execution.shard_id;

    // Clone telemetry and execute_span before the transaction closure, so the
    // async closure owns them and captures no references.
    let telemetry = registry.telemetry().clone();
    let execute_span = execute_span.clone();

    let deferred = match Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(conn).await?;
        let children = children.clone();
        let pre_events_by_pos = pre_events_by_pos.clone();
        let start_child_cmd_indices = start_child_cmd_indices.clone();
        let queue_name = queue_name.clone();
        let telemetry = telemetry.clone();
        let execute_span = execute_span.clone();
        // Determine which children are genuinely new vs. already running.
        let requested_ids: Vec<uuid::Uuid> =
            children.iter().map(|c| c.child_id.as_uuid()).collect();
        let existing_ids: HashSet<uuid::Uuid> = harvest_workflow_executions::table
            .filter(harvest_workflow_executions::id.eq_any(&requested_ids))
            .select(harvest_workflow_executions::id)
            .load::<uuid::Uuid>(conn)
            .await
            .map_err(crate::error::database_error)?
            .into_iter()
            .collect();

        // A cross-shard child's execution row never appears on THIS shard. So
        // `existing_ids` alone would classify it as new on every re-park. It
        // would append a SECOND `ChildWorkflowStarted` for it, which corrupts
        // the parent's history and parks it forever. The parent's OWN history
        // is the dedupe record. `ChildWorkflowStarted` is append-only and is
        // written in the same transaction as the child's creation. So it is a
        // true "already started" test at every point in the child's lifetime.
        // The outbox row is NOT (issue #956): it is deleted when the terminal
        // is delivered. A decision cycle that spans two transactions can
        // straddle that. History is read at T0, still in progress. The terminal
        // is delivered and the row deleted at T1. The persist at T2 finds
        // neither and re-emits.
        let recorded_remote: HashSet<uuid::Uuid> =
            crate::cross_shard_child::already_started_child_ids(
                conn,
                parent_exec_id,
                &requested_ids,
            )
            .await?
            .into_iter()
            .collect();

        let new_children: Vec<&StartedChildWorkflowCommand> = children
            .iter()
            .filter(|c| {
                !existing_ids.contains(&c.child_id.as_uuid())
                    && !recorded_remote.contains(&c.child_id.as_uuid())
            })
            .collect();

        // Issue #956: a child whose `ExecutionId` encodes a shard other than
        // the parent's was placed there deliberately (an opt-in
        // `ChildPlacement`). Its rows cannot be created here, because the
        // parent's decision transaction is shard-local by design. So it is
        // recorded as a cross-shard child, and the relay creates it on its
        // target shard. `existing_ids` above only covers this shard. So
        // `record_cross_shard_child`'s own `ON CONFLICT DO NOTHING` on the
        // child id dedupes a re-park's already-recorded remote child instead.
        //
        // The split is by ENCODED SHARD, not by the placement enum. An explicit
        // `ChildPlacement::Shard` that happens to name the parent's own shard
        // is genuinely same-shard. It must take the untouched local path.
        let (remote_new_children, local_new_children): (
            Vec<&StartedChildWorkflowCommand>,
            Vec<&StartedChildWorkflowCommand>,
        ) = new_children
            .iter()
            .copied()
            .partition(|c| child_target_shard(c.child_id, shard_id) != shard_id);

        // AC8: refuse a placement this node cannot honour, rather than silently
        // landing the child on the parent's shard. The check runs BEFORE any
        // insert, inside the transaction. So the failure rolls the whole
        // decision cycle back with nothing recorded. The outer match below then
        // parks and re-wakes the parent, so the failure is retryable, not
        // fatal.
        if !remote_new_children.is_empty() {
            let pool = placement_sharded_pool();
            let router = effective_placement_router(resolved_router);
            for child in &remote_new_children {
                crate::cross_shard_child::preflight_target_shard(
                    pool.as_ref(),
                    router.as_ref(),
                    child.child_id.shard(),
                )?;
            }
        }

        // ADR-0001 §2.8: emit harvest.child_workflow.start PRODUCER spans only
        // for genuinely new children (after the existing_ids filter).
        // `parent: &execute_span` makes each span a child of this executor
        // cycle's harvest.workflow.execute span. That holds although the span's
        // instrumented future already returned, because the handle is still
        // open. EnteredSpan is !Send, so each span must be fully dropped (via
        // .in_scope) before the next .await.
        let child_trace_ctxs: std::collections::HashMap<uuid::Uuid, Option<TraceContextCarrier>> =
            new_children
                .iter()
                .map(|child| {
                    let ctx = tracing::info_span!(
                        parent: &execute_span,
                        "harvest.child_workflow.start",
                        "otel.kind" = "producer",
                        { ATTR_WORKFLOW_ID } = %child.workflow_name,
                        { ATTR_EXECUTION_ID } = %child.child_id,
                        { ATTR_SHARD_ID } = shard_id,
                    )
                    .in_scope(|| telemetry.capture_trace_context());
                    (child.child_id.as_uuid(), ctx)
                })
                .collect();

        // Build the parent event list in command emission order. Markers,
        // detached-spawn events and ChildWorkflowStarted events sit at their
        // actual command positions. So the sequential replay cursor sees the
        // command emission order. append_single_event (not append_events)
        // re-reads MAX(event_id) for each insert under the parent-row FOR
        // UPDATE lock. That serialises against concurrent
        // ChildWorkflowCompleted/Failed appends from sibling children that
        // complete while this parent task is still RUNNING.
        let new_child_id_set: HashSet<uuid::Uuid> =
            new_children.iter().map(|c| c.child_id.as_uuid()).collect();
        let mut child_events_by_pos: Vec<(usize, WorkflowEvent)> = start_child_cmd_indices
            .iter()
            .zip(children.iter())
            .filter_map(|(pos, child)| {
                if new_child_id_set.contains(&child.child_id.as_uuid()) {
                    Some((
                        *pos,
                        WorkflowEvent::ChildWorkflowStarted {
                            child_id: child.child_id,
                            workflow_name: child.workflow_name.clone(),
                            input: child.input.clone(),
                        },
                    ))
                } else {
                    None
                }
            })
            .collect();
        // Cancellable/renewable timer bookkeeping (issue #768): resolve the
        // ArmTimer/CancelTimer row mutations. Then merge their
        // TimerStarted/TimerCancelled events into the parent event list at
        // their command-emission positions. Armed timers are observed on the
        // next wake, and the deadline is unused here.
        let (timer_events, _min_fires_at) =
            plan_timer_lifecycle(conn, parent_exec_id, commands).await?;
        let mut timer_events_by_pos: Vec<(usize, WorkflowEvent)> = timer_events
            .into_iter()
            .enumerate()
            .filter_map(|(i, ev)| ev.map(|e| (i, e)))
            .collect();
        let mut all_events_by_pos = pre_events_by_pos;
        all_events_by_pos.append(&mut child_events_by_pos);
        all_events_by_pos.append(&mut timer_events_by_pos);
        all_events_by_pos.sort_unstable_by_key(|(i, _)| *i);
        let parent_events: Vec<WorkflowEvent> =
            all_events_by_pos.into_iter().map(|(_, e)| e).collect();
        for event in parent_events {
            // Issue #1243: `ChildWorkflowStarted.input` is payload-bearing.
            store::append_single_event_with_codecs(
                conn,
                parent_exec_id,
                event,
                registry.payload_codecs(),
            )
            .await?;
        }
        // Issue #1484: this transaction can spawn BOTH detached
        // children (below, via `create_detached_child_executions`) and
        // awaited children (further below, via the `local_new_children`
        // loop). Locking each set in its own separately-sorted pass does not
        // prevent an ABBA cycle across the two phases. A parent with
        // detached key B and awaited key A can race a peer with detached
        // key A and awaited key B. Each can then hold its phase-one key
        // while it waits on the other's phase-two key. Issue #946 and issue
        // #1228 Finding 2 each sorted one phase alone. This combines BOTH
        // phases' keys into ONE `BTreeSet` instead. It locks the union
        // before either insertion phase begins. No transaction can then
        // ever hold a key here that another is waiting on.
        let mut quota_lock_keys =
            detached_child_quota_lock_keys(conn, registry, parent_execution, commands).await?;
        // Local children only (issue #956). The relay enforces a cross-shard
        // child's quota on ITS shard, under that shard's own advisory lock.
        // Taking the lock here would serialise unrelated parents on a key this
        // transaction never admits against.
        for child in &local_new_children {
            let defaults = resolve_child_workflow_defaults(registry, &child.workflow_name);
            if let Some(policy) = defaults.quota
                && policy.has_any_cap()
                && let Some(key) = crate::quota::resolve_quota_key(policy.key_expr, &child.input)
            {
                quota_lock_keys.insert((child.workflow_name.clone(), key));
            }
        }
        for (workflow_name, key) in &quota_lock_keys {
            crate::quota::lock_quota_key(conn, workflow_name, key).await?;
        }

        create_detached_child_executions(
            conn,
            registry,
            parent_execution,
            commands,
            &execute_span,
            parent_fairness_key,
            resolved_router,
        )
        .await?;

        let mut race_next_event_id =
            store::load_history_with_codecs(conn, parent_exec_id, registry.payload_codecs())
                .await?
                .next_event_id;
        let (race_deferred, _race_loser_events) = apply_race_loser_cancellations(
            conn,
            parent_exec_id,
            commands,
            &mut race_next_event_id,
            registry,
        )
        .await?;

        // Insert rows and enqueue tasks for new children.
        // Provenance ref for every child in this fan-out is the parent
        // execution id (issue #740); compute it once outside the loop.
        let parent_exec_id_str = parent_exec_id.to_string();

        // Cross-shard children (issue #956): one durable row each, written in
        // THIS transaction so the row and the parent's `ChildWorkflowStarted`
        // commit together. No committed row means no child was ever promised, so
        // an orphan on the target shard is impossible.
        for child in &remote_new_children {
            let spec = cross_shard_child_spec(
                registry,
                parent_execution,
                &child.workflow_name,
                &child.input,
                None, // awaited child
                child_trace_ctxs
                    .get(&child.child_id.as_uuid())
                    .cloned()
                    .flatten(),
                parent_fairness_key,
            )?;
            crate::cross_shard_child::record_cross_shard_child_with_codecs(
                conn,
                parent_exec_id,
                child.child_id,
                &child.workflow_name,
                None, // awaited child
                &spec,
                registry.payload_codecs(),
            )
            .await?;
        }

        // Issue #1589 (direction a): route each local child to the
        // sequential insert-then-admit path, or to a batched-insert path.
        // The routing checks whether its OWN `enforce_quota_admission` call
        // would touch the database at all. That function no-ops (zero
        // queries) in exactly three cases: no declared policy, no active
        // cap, or no resolved key -- checked below. A child in that shape
        // can never reject a sibling or be rejected by one. The insert-
        // then-admit ORDER carries no information for it. So the whole
        // group can be inserted, appended, and enqueued as one batch each,
        // instead of one row each.
        let mut sequential_children: Vec<LocalChildPlan<'_>> = Vec::new();
        let mut batchable_children: Vec<LocalChildPlan<'_>> = Vec::new();
        // Issue #1589: `RetryPolicy::non_retryable_errors` is an unbounded
        // `Vec<String>`. Without this cache, a same-type fan-out would
        // resolve and hold one independent deep copy per child. All
        // copies stay alive at once before the first insert chunk runs.
        // The cache lets same-type children in this fan-out share ONE
        // resolved `Arc`. Peak memory then scales with distinct workflow
        // types, not with child count.
        let mut retry_policy_cache: HashMap<&str, Arc<serde_json::Value>> = HashMap::new();
        for child in &local_new_children {
            let mut defaults = resolve_child_workflow_defaults(registry, &child.workflow_name);
            if let Some(policy) = defaults.retry_policy.take() {
                defaults.retry_policy = Some(cached_retry_policy(
                    &mut retry_policy_cache,
                    child.workflow_name.as_str(),
                    policy,
                ));
            }
            // Resolve + bound the CHILD's own quota key from ITS OWN declared
            // policy (issue #946). A spawned child
            // accumulates its own history/DLQ/active-execution footprint
            // against its own key. So it must be visible to quota
            // accounting exactly like any other registry-aware start. This
            // mirrors the same resolve-then-bound-check sequence the plain
            // start path runs in `execution.rs`, applied per child here.
            let child_quota_key: Option<String> = defaults
                .quota
                .filter(crate::quota::QuotaPolicy::uses_key)
                .and_then(|p| crate::quota::resolve_quota_key(p.key_expr, &child.input));
            if let Some(key) = child_quota_key.as_deref()
                && let Some(observed_bytes) = crate::quota::quota_key_over_cap(key)
            {
                return Err(HarvestError::PayloadTooLarge {
                    kind: crate::error::PayloadKind::QuotaKey,
                    observed_bytes,
                    cap_bytes: crate::quota::MAX_QUOTA_KEY_BYTES,
                    workflow_type: child.workflow_name.clone(),
                    activity_name: None,
                });
            }
            let admission_is_noop = defaults
                .quota
                .as_ref()
                .is_none_or(|policy| !policy.has_any_cap() || child_quota_key.is_none());
            let plan = LocalChildPlan {
                child,
                defaults,
                child_workflow_id: child.child_id.to_string(),
                child_quota_key,
            };
            if admission_is_noop {
                batchable_children.push(plan);
            } else {
                sequential_children.push(plan);
            }
        }

        // Children with an active cap on their own declared policy keep the
        // original sequential insert-then-admit contract, one child at a
        // time, unchanged. `enforce_quota_admission`'s graduated "admit
        // first K, reject the rest" property (see that function's own doc
        // comment) is therefore unaffected by this split.
        for plan in &sequential_children {
            let child = plan.child;
            // A spawned child is enforced against its OWN declared quota policy
            // (issue #946), resolved and bound-checked above via
            // `child_quota_key`. `build_child_row` stamps that key on the row,
            // not `None`, so the row stays tagged for usage accounting.
            let child_row = build_child_row(
                plan,
                shard_id,
                &queue_name,
                parent_exec_id,
                parent_execution,
                &parent_exec_id_str,
                registry.payload_codecs(),
            )?;
            let child_started_event = WorkflowEvent::WorkflowStarted {
                input: child.input.clone(),
                timestamp: jiff::Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None, // child workflows are not scheduler-fired
            };
            let mut params = queue::EnqueueParams::new(
                queue_name.clone(),
                TaskType::Workflow,
                registry.payload_codecs().encode_column(&child.input)?,
            );
            params.workflow_exec_id = Some(child.child_id.as_uuid());
            // A child's workflow id is its execution id.
            params = params.with_decision_partition(&child.child_id.to_string());
            params.required_build_id = parent_execution.assigned_build_id.clone();
            (params.concurrency_key, params.max_concurrent) =
                resolve_workflow_concurrency(registry, &child.workflow_name, &child.input);
            params.fairness_key = crate::queue_fairness::fairness_key_for(
                parent_fairness_key,
                plan.child_quota_key.as_deref(),
            );
            params.trace_context = child_trace_ctxs
                .get(&child.child_id.as_uuid())
                .cloned()
                .flatten();

            diesel::insert_into(harvest_workflow_executions::table)
                .values(&child_row)
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
            // Enforce the child's OWN declared quota (issue #946) against the
            // row this transaction just inserted. Every other registry-aware
            // start path has the same insert-then-enforce contract with
            // `enforce_quota_admission`. Run this BEFORE the child's own
            // `WorkflowStarted` event is appended below.
            // `enforce_quota_admission` documents that the row it is called
            // about has appended no events yet. The plain start path in
            // `execution.rs` establishes the same. So `history_bytes` reports
            // usage strictly BEFORE this admission. Appending the event first
            // would let the child's own start event count toward the very cap
            // that decides its admission. That off-by-one could wrongly reject
            // a spawn that should have succeeded. A violation rolls back the
            // WHOLE transaction: this child, any siblings already inserted in
            // this loop, and any parent-side event appends recorded above. The
            // `QuotaExceeded` arm after the transaction catches it. That arm
            // requeues the parent task with a backoff, so the error never
            // reaches `fail_execution_on_error`. That would terminally fail the
            // parent over an unrelated tenant's quota.
            crate::execution::enforce_quota_admission(
                conn,
                plan.defaults.quota,
                plan.child_quota_key.as_deref(),
                &child.workflow_name,
                Some(registry.telemetry().metrics.as_ref()),
                None, // no dry-run credit on a child spawn (children never declare cancel_running)
                child.child_id,
            )
            .await?;
            store::append_events_offloaded_with_codecs(
                conn,
                child.child_id,
                &[child_started_event],
                0,
                registry.payload_offloader(),
                registry.payload_codecs(),
            )
            .await?;
            queue::enqueue(conn, &params).await?;
        }

        // Children whose admission is a proven no-op get one multi-row
        // INSERT per table for the whole group, chunked under Postgres's
        // bind-parameter ceiling. That replaces one INSERT per child --
        // issue #1589's own measured N -> 3N shape. `enforce_quota_admission`
        // is not called here at all. The `admission_is_noop` routing above
        // already proves it would return immediately without a query.
        // Chunk boundaries are decided up front from `batchable_children`'s
        // own borrowed `child.input` (issue #1589), before
        // any row is built. Each chunk then builds its own small row
        // `Vec`s for all three tables, inserts them, and drops them. Peak
        // memory therefore stays bounded by one chunk's payload, not the
        // whole batchable group's.
        //
        // `shared_context_headers_bytes` (issue #1589): `build_child_row`
        // clones the PARENT's own `context_headers` into every row. Unlike
        // `child.input`, that clone is never validated against
        // `payload_max_workflow_input`. It must be counted once per row
        // too. Otherwise a large inherited header could build an oversized
        // chunk the byte budget never saw coming.
        let shared_context_headers_bytes = parent_execution
            .context_headers
            .as_ref()
            .map_or(0, json_byte_len);
        for (start, end) in
            compute_local_child_chunk_bounds(&batchable_children, shared_context_headers_bytes)
        {
            let plan_chunk = &batchable_children[start..end];

            let child_rows: Vec<NewWorkflowExecution<'_>> = plan_chunk
                .iter()
                .map(|plan| {
                    build_child_row(
                        plan,
                        shard_id,
                        &queue_name,
                        parent_exec_id,
                        parent_execution,
                        &parent_exec_id_str,
                        registry.payload_codecs(),
                    )
                })
                .collect::<HarvestResult<_>>()?;
            diesel::insert_into(harvest_workflow_executions::table)
                .values(&child_rows)
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
            drop(child_rows);

            let started_events: Vec<(ExecutionId, WorkflowEvent)> = plan_chunk
                .iter()
                .map(|plan| {
                    (
                        plan.child.child_id,
                        WorkflowEvent::WorkflowStarted {
                            input: plan.child.input.clone(),
                            timestamp: jiff::Timestamp::now(),
                            last_completion_result: None,
                            last_error: None,
                            scheduled_time: None, // child workflows are not scheduler-fired
                        },
                    )
                })
                .collect();
            store::append_new_execution_started_events_batch(
                conn,
                &started_events,
                registry.payload_offloader(),
                registry.payload_codecs(),
            )
            .await?;
            drop(started_events);

            let enqueue_params: Vec<queue::EnqueueParams> = plan_chunk
                .iter()
                .map(|plan| {
                    let child = plan.child;
                    let mut params = queue::EnqueueParams::new(
                        queue_name.clone(),
                        TaskType::Workflow,
                        registry.payload_codecs().encode_column(&child.input)?,
                    );
                    params.workflow_exec_id = Some(child.child_id.as_uuid());
                    // A child's workflow id is its execution id.
                    params = params.with_decision_partition(&child.child_id.to_string());
                    params
                        .required_build_id
                        .clone_from(&parent_execution.assigned_build_id);
                    (params.concurrency_key, params.max_concurrent) =
                        resolve_workflow_concurrency(registry, &child.workflow_name, &child.input);
                    params.fairness_key = crate::queue_fairness::fairness_key_for(
                        parent_fairness_key,
                        plan.child_quota_key.as_deref(),
                    );
                    params.trace_context = child_trace_ctxs
                        .get(&child.child_id.as_uuid())
                        .cloned()
                        .flatten();
                    Ok(params)
                })
                .collect::<HarvestResult<_>>()?;
            queue::enqueue_batch(conn, &enqueue_params).await?;
        }

        // Check for already-terminal children only in the re-park path
        // (new_children is empty). In the initial park path, this transaction
        // just created all children. They are invisible to other transactions
        // until commit, so they cannot be terminal and the check would always
        // return false. Skipping it also avoids a lock-order inversion.
        // append_single_event (for new ChildWorkflowStarted events) holds the
        // parent execution row lock. Taking child execution row locks via FOR
        // UPDATE after it would invert the child-completion order. That order
        // is child exec row → parent exec row, via wake_parent
        // append_single_event.
        //
        // The re-park path makes no append_single_event calls. So its lock
        // order is child exec rows → parent task queue row, which matches the
        // child-completion path. A terminal child here means wake_workflow_task
        // was a no-op while the parent was RUNNING. So the code re-wakes after
        // parking.
        let any_terminal = if new_children.is_empty() {
            let child_states: Vec<String> = harvest_workflow_executions::table
                .filter(harvest_workflow_executions::id.eq_any(&requested_ids))
                .for_update()
                .select(harvest_workflow_executions::state)
                .load::<String>(conn)
                .await
                .map_err(crate::error::database_error)?;
            child_states.iter().any(|s| {
                matches!(
                    s.as_str(),
                    "COMPLETED" | "FAILED" | "TIMED_OUT" | "CANCELLED" | "TERMINATED"
                )
            })
        } else {
            false
        };

        // `had_wake_requested` closes the residual race window that the
        // `any_terminal` check above cannot cover. A child can turn terminal
        // and call `wake_workflow_task` between that check and this park's own
        // atomic UPDATE. `wake_workflow_task` no-ops against a still-claimed
        // (`worker_id IS NOT NULL`) row, so that wake would otherwise be
        // silently dropped.
        let had_wake_requested = queue::park_workflow_task(conn, task_id, sticky).await?;

        if any_terminal || had_wake_requested {
            queue::wake_workflow_task(conn, parent_exec_id).await?;
        }

        Ok(race_deferred)
    }))
    .await
    {
        Ok(deferred) => deferred,
        // A child's declared quota (issue #946) is an ADMISSION constraint on
        // an unrelated tenant key, not a genuine parent-workflow failure. Any
        // other `Err` that reaches `fail_execution_on_error` in
        // `handle_suspended_workflow` fails the parent terminally. Doing that
        // here would be strictly worse than the pre-#946 behavior, where a
        // spawned child was simply invisible to quota accounting. Instead, the
        // whole transaction above already rolled back (no child rows, no parent
        // event appends, nothing committed). This arm requeues the parent task
        // with a backoff, so a LATER poll re-drives the identical decision
        // cycle. That mirrors `requeue_parent_on_transient_ingest_conflict`'s
        // "no event appended, no state changed, no retry attempt consumed"
        // contract (issue #779) for the closely analogous transient-conflict
        // case. The backoff requeue resets the capability-miss counters, and
        // that is correct here. This catch is reached only AFTER the
        // transaction's capability-miss pre-check and handler resolution
        // succeeded. So capability is proven; only the quota-governed key's
        // admission is blocked.
        // Issue #1227 (follow-up to #946/#1221): a park immediately followed by
        // an unconditional wake degenerates into a zero-delay retry loop
        // against a durably exhausted quota. An example is `max_dead_letters`,
        // which only clears via manual operator action. The loop hot-spins this
        // parent's decision cycle on every poll with no backoff at all. So
        // route through the bounded jittered backoff of
        // `recover_from_child_quota_exceeded`. That helper already serves the
        // other `QuotaExceeded` catch sites. Do not
        // re-implement the park+wake pattern that its own doc comment warns
        // against.
        Err(error @ HarvestError::QuotaExceeded { .. }) => {
            recover_from_child_quota_exceeded(conn, task_id, parent_exec_id, &error).await?;
            return Ok(());
        }
        // A cross-shard child's target shard is unreachable from this node
        // (issue #956 AC8). Like the quota arm above, this is an ADMISSION
        // condition, not a workflow failure. The transaction rolled back with
        // nothing committed (no child rows, no outbox rows, no parent event
        // appends). So the cycle is retried rather than the parent failed, and
        // the child is never quietly placed on the parent's shard.
        //
        // This is deliberately a *backoff* requeue, like the quota arm, not a
        // park-and-wake. An unreachable shard is a property of THIS process's
        // topology, not of other work draining on this shard. So an immediate
        // re-wake would re-claim, replay the whole history, fail identically,
        // and spin at full poll cadence forever.
        // `requeue_child_spawn_admission_error` also clears the claim, so a
        // peer that *does* hold the shard's pool can pick the task up after
        // the backoff.
        Err(e @ HarvestError::ShardUnavailable { .. }) => {
            requeue_child_spawn_admission_error(conn, task_id, parent_exec_id, &e).await?;
            return Ok(());
        }
        Err(e) => return Err(e),
    };

    for start in deferred {
        start.spawn();
    }
    Ok(())
}

/// Per-child spawn defaults resolved from the target's OWN registered
/// `WorkflowInfo`, never inherited from the parent — a child is its own
/// logical workflow (issue #617/#487/#523).
///
/// Shared by every awaited-child spawn site ([`insert_awaited_child_execution`]
/// and the fan-out loop in [`persist_all_started_child_workflows`]). So the
/// resolution logic, with its `Duration::MAX`-overflow guard on the chain
/// deadline, can never drift between them.
pub(super) struct ChildWorkflowDefaults {
    pub(super) owner: Option<&'static str>,
    pub(super) runbook_url: Option<&'static str>,
    pub(super) severity: Option<&'static str>,
    pub(super) sla: Option<jiff::SignedDuration>,
    pub(super) sla_deadline_at: Option<jiff::Timestamp>,
    pub(super) execution_timeout: Option<jiff::SignedDuration>,
    pub(super) deadline_at: Option<jiff::Timestamp>,
    pub(super) chain_execution_timeout: Option<jiff::SignedDuration>,
    pub(super) chain_deadline_at: Option<jiff::Timestamp>,
    /// Shared, not owned per child (issue #1589).
    /// `RetryPolicy::non_retryable_errors` is an unbounded `Vec<String>`.
    /// A same-type fan-out with a large policy would otherwise hold one
    /// independent deep copy per `LocalChildPlan`. All copies stay alive
    /// at once before the first insert chunk runs. `Arc` lets same-type
    /// children in one fan-out share the one resolved value.
    pub(super) retry_policy: Option<Arc<serde_json::Value>>,
    /// The child's OWN declared quota policy (issue #946), resolved from its
    /// registered `WorkflowInfo` — never inherited from the parent. A child
    /// spawn is a genuine fresh admission from a resource-accumulation
    /// standpoint. It can itself fan out further children, run its own
    /// activities, and accrue its own history/DLQ footprint. So the target
    /// type's own quota accounting must see it, exactly like any other
    /// registry-aware start path.
    pub(super) quota: Option<crate::quota::QuotaPolicy>,
}

/// Postgres's per-statement bind-parameter ceiling (issue #1589). Mirrors
/// `queue.rs`'s and `store.rs`'s identical constant -- kept as a separate
/// copy here since each chunker bounds a different row shape.
pub(super) const POSTGRES_MAX_BIND_PARAMS: usize = 65_535;

/// [`NewWorkflowExecution`]'s field count. A regression test in `tests.rs`
/// pins it, so an added column is caught, not silently under-counted.
pub(super) const NEW_WORKFLOW_EXECUTION_COLUMNS: usize = 36;

/// Rows per chunk, floored so `ROWS_PER_EXECUTION_INSERT_CHUNK *
/// NEW_WORKFLOW_EXECUTION_COLUMNS` never reaches [`POSTGRES_MAX_BIND_PARAMS`].
pub(super) const ROWS_PER_EXECUTION_INSERT_CHUNK: usize =
    POSTGRES_MAX_BIND_PARAMS / NEW_WORKFLOW_EXECUTION_COLUMNS;

/// Byte budget on one chunk's summed `input` size. Mirrors
/// `queue::enqueue_batch`'s identical-purpose `MAX_CHUNK_PAYLOAD_BYTES`.
///
/// [`ROWS_PER_EXECUTION_INSERT_CHUNK`] alone bounds parameter count, not
/// memory. A child's input may validly reach
/// [`crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES`] (2 MiB). This row's
/// `input` is never offloaded -- offload (issue #524) applies to event
/// history, not the execution row itself. Without this bound, a fan-out of
/// thousands of near-max-size children could still build one
/// multi-gigabyte `INSERT`.
pub(super) const MAX_EXECUTION_CHUNK_PAYLOAD_BYTES: usize = 8 * 1024 * 1024; // 4x DEFAULT_MAX_WORKFLOW_INPUT_BYTES

const _: () = assert!(
    MAX_EXECUTION_CHUNK_PAYLOAD_BYTES as u64
        == 4 * crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES
);

/// Exact byte length `serde_json::to_vec(value)` would produce, without
/// allocating that `Vec`. Mirrors `queue.rs`'s identical helper.
pub(super) fn json_byte_len(value: &serde_json::Value) -> usize {
    struct CountingWriter(usize);
    impl std::io::Write for CountingWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = CountingWriter(0);
    let _ = serde_json::to_writer(&mut counter, value);
    counter.0
}

/// One local awaited child's precomputed spawn inputs (issue #1589).
///
/// Built once per child in `persist_all_started_child_workflows`. Then
/// routed to either the sequential insert-then-admit path, or the
/// batched-insert path. The routing depends on whether its
/// `enforce_quota_admission` call would be a no-op -- see that function's
/// own early returns.
pub(super) struct LocalChildPlan<'a> {
    pub(super) child: &'a StartedChildWorkflowCommand,
    pub(super) defaults: ChildWorkflowDefaults,
    pub(super) child_workflow_id: String,
    pub(super) child_quota_key: Option<String>,
}

/// One plan's contribution to a chunk's summed payload: its own
/// `child.input`, plus `shared_row_bytes`, plus its own resolved retry
/// policy (issue #1589).
///
/// `build_child_row` clones `plan.defaults.retry_policy` into every row
/// (an owned `Value` is unavoidable there -- diesel needs one per row).
/// The `Arc` cache in the fan-out loop only bounds how many independent
/// copies exist BEFORE chunking. It says nothing about how much of that
/// policy lands in a single chunk's `INSERT`. Without this term, a
/// large same-type retry policy packed to the row-count ceiling could
/// still build a chunk far over [`MAX_EXECUTION_CHUNK_PAYLOAD_BYTES`].
/// This holds even though every child's own `input` is tiny.
fn plan_row_bytes(plan: &LocalChildPlan<'_>, shared_row_bytes: usize) -> usize {
    let retry_policy_bytes = plan
        .defaults
        .retry_policy
        .as_deref()
        .map_or(0, json_byte_len);
    json_byte_len(&plan.child.input) + shared_row_bytes + retry_policy_bytes
}

/// Splits `plans` into `[start, end)` index ranges, each within both
/// [`ROWS_PER_EXECUTION_INSERT_CHUNK`] rows and
/// [`MAX_EXECUTION_CHUNK_PAYLOAD_BYTES`] of summed row payload. Whichever
/// bound is reached first ends a chunk.
///
/// Measured directly from each plan via [`plan_row_bytes`] (issue #1589). This
/// runs before any `NewWorkflowExecution`/event/enqueue row is built. The
/// batched-insert loop then builds, inserts, and drops each chunk's own small
/// row `Vec`s in turn. Peak memory therefore stays bounded by one chunk's
/// payload, not the whole group's.
///
/// Mirrors `queue.rs`'s `compute_chunk_bounds` shape. A non-empty `plans`
/// always returns at least one range, and every plan falls into exactly
/// one of them, in order.
pub(super) fn compute_local_child_chunk_bounds(
    plans: &[LocalChildPlan<'_>],
    shared_row_bytes: usize,
) -> Vec<(usize, usize)> {
    let mut chunk_bounds = Vec::new();
    let mut chunk_start = 0_usize;
    while chunk_start < plans.len() {
        let mut chunk_end = chunk_start + 1;
        let mut payload_bytes = plan_row_bytes(&plans[chunk_start], shared_row_bytes);
        while chunk_end < plans.len() && chunk_end - chunk_start < ROWS_PER_EXECUTION_INSERT_CHUNK {
            let next_bytes = plan_row_bytes(&plans[chunk_end], shared_row_bytes);
            if payload_bytes + next_bytes > MAX_EXECUTION_CHUNK_PAYLOAD_BYTES {
                break;
            }
            payload_bytes += next_bytes;
            chunk_end += 1;
        }
        chunk_bounds.push((chunk_start, chunk_end));
        chunk_start = chunk_end;
    }
    chunk_bounds
}

/// Returns the cached retry-policy `Arc` for `workflow_name`, storing
/// `policy` as the entry on first use (issue #1589).
///
/// `RetryPolicy::non_retryable_errors` is an unbounded `Vec<String>`.
/// Without this cache, a same-type fan-out would resolve and hold one
/// independent deep copy per child. All copies stay alive at once
/// before the first insert chunk runs. Same-type children in one
/// fan-out then share ONE `Arc`. Peak memory then scales with distinct
/// workflow types, not with child count.
pub(super) fn cached_retry_policy<'a>(
    cache: &mut HashMap<&'a str, Arc<serde_json::Value>>,
    workflow_name: &'a str,
    policy: Arc<serde_json::Value>,
) -> Arc<serde_json::Value> {
    Arc::clone(cache.entry(workflow_name).or_insert(policy))
}

/// Builds one local awaited child's insert row from its [`LocalChildPlan`].
///
/// Shared by both the sequential and the batched-insert paths in
/// `persist_all_started_child_workflows` (issue #1589). So the two paths
/// cannot drift on which fields a child row carries.
///
/// # Errors
///
/// Fails when the codec cannot encode the child input (issue #1979).
fn build_child_row<'p>(
    plan: &'p LocalChildPlan<'_>,
    shard_id: i32,
    queue_name: &'p str,
    parent_exec_id: ExecutionId,
    parent_execution: &'p WorkflowExecution,
    parent_exec_id_str: &'p str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<NewWorkflowExecution<'p>> {
    let child = plan.child;
    // Absolute deadlines are anchored HERE, not read from `plan.defaults`
    // (issue #1589). `plan.defaults` is resolved once, up
    // front, for every local child before any is inserted. A later chunk's
    // row can be built well after that -- behind the sequential group's
    // own admission checks, or behind earlier batched chunks' round trips.
    // Reading a deadline computed that early would anchor it to a stale
    // "now", not the row's real `started_at`. A short-timeout child could
    // then be born already overdue. `execution_timeout`/`sla`/
    // `chain_execution_timeout` are plain durations. Recomputing the
    // absolute deadline from `Timestamp::now()` at build time is exactly what
    // `resolve_child_workflow_defaults` itself does for every other,
    // immediate-use caller.
    let now = jiff::Timestamp::now();
    // A deadline past the jiff range saturates inside the `chrono` range, as at
    // the start path.
    let deadline_at = plan
        .defaults
        .execution_timeout
        .and_then(|d| crate::time::checked_add_chrono_range(now, d));
    let sla_deadline_at = plan
        .defaults
        .sla
        .and_then(|d| crate::time::checked_add_chrono_range(now, d));
    let chain_deadline_at = plan
        .defaults
        .chain_execution_timeout
        .and_then(|d| crate::time::checked_add_chrono_range(now, d));
    Ok(NewWorkflowExecution {
        continued_from_exec_id: None,
        first_exec_id: None,
        chain_execution_timeout: plan.defaults.chain_execution_timeout,
        chain_deadline_at,
        id: child.child_id.as_uuid(),
        workflow_name: &child.workflow_name,
        workflow_id: &plan.child_workflow_id,
        run_id: uuid::Uuid::new_v4(),
        shard_id,
        input: codecs.encode_column(&child.input)?.into(),
        parent_id: Some(parent_exec_id.as_uuid()),
        queue_name,
        execution_timeout: plan.defaults.execution_timeout,
        deadline_at,
        sla: plan.defaults.sla,
        sla_deadline_at,
        memo: None,
        search_attrs: None,
        assigned_build_id: parent_execution.assigned_build_id.clone(),
        parent_close_policy: None, // awaited child
        owner: plan.defaults.owner,
        runbook_url: plan.defaults.runbook_url,
        severity: plan.defaults.severity,
        context_headers: parent_execution.context_headers.clone(),
        schedule_id: None, // child workflows are not scheduled fires
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: plan.defaults.retry_policy.as_deref().cloned(),
        retry_of_exec_id: None,
        origin: None, // child workflow, not a schedule fire (issue #534)
        // Children get only builder-wide default callback targets,
        // resolved at their own terminal transition (issue #605) -- no
        // per-execution override here.
        completion_callbacks: None,
        start_source: Some(crate::types::StartSource::Child.as_str()),
        start_source_ref: Some(parent_exec_id_str),
        started_by: None,
        quota_key: plan.child_quota_key.as_deref(),
        // A child belongs to the tenant of its parent (issue #1977).
        tenant: parent_execution.tenant.as_deref(),
    })
}

/// Apply `max_workflow_attempts_ceiling` to a detached child's serialized retry
/// policy (issue #956, mirroring the local detached path).
fn clamp_detached_retry_policy(
    registry: &HandlerRegistry,
    policy: Option<serde_json::Value>,
) -> Option<serde_json::Value> {
    let ceiling = registry.max_workflow_attempts_ceiling?;
    let policy = policy?;
    let mut parsed: crate::policy::RetryPolicy = serde_json::from_value(policy.clone()).ok()?;
    parsed.max_attempts = parsed.max_attempts.min(ceiling);
    serde_json::to_value(&parsed).ok().or(Some(policy))
}

/// The shard a child's recorded `ExecutionId` actually targets, relative to its
/// parent (issue #956).
///
/// `ExecutionId::shard()` returns the raw two encoded bytes. They are
/// [`ShardId::UNENCODED`] for an id minted by `ExecutionId::new()`. The start
/// path explicitly supports that shape for single-shard deployments, tests and
/// legacy call sites. The execution row's `shard_id` column, by contrast, is
/// **normalised**: `StartWorkflowParams::shard_id` maps the sentinel to the
/// default shard. A raw comparison of the two would read `65535 != 0`. It would
/// classify a perfectly ordinary *default-placement* child of an unencoded
/// parent as cross-shard. The child would go to the relay, where no pool for
/// shard 65535 can ever exist. The parent would then park/re-wake forever on a
/// child that is created nowhere.
///
/// Every other consumer of the encoded bits already normalises
/// (`ShardRouter::shard_for_execution`, `ShardedDbPool::exact_pool_for_execution`);
/// this is the same rule for the spawn path. An unencoded child id means "the
/// parent's shard", which is exactly what the default placement produces from an
/// unencoded parent.
pub(super) fn child_target_shard(child_id: ExecutionId, parent_shard_id: i32) -> i32 {
    let encoded = child_id.shard();
    if encoded.is_unencoded() {
        parent_shard_id
    } else {
        encoded.as_i32()
    }
}

/// Build the fully-resolved creation spec for a **cross-shard** child
/// (issue #956).
///
/// Every default is resolved here, on the spawning worker, through the same
/// [`resolve_child_workflow_defaults`] call that the same-shard path makes, at
/// the same moment. So a cross-shard child cannot silently pick up other
/// defaults than its same-shard twin would have. The relay never re-derives
/// anything; it only replays this spec onto the target shard.
///
/// # Errors
///
/// [`HarvestError::PayloadTooLarge`] when the child's resolved quota key
/// exceeds the key cap — the identical bound-check the same-shard child paths
/// apply before inserting the row. A codec error when the parent's stored
/// `context_headers` do not decode.
pub(super) fn cross_shard_child_spec(
    registry: &HandlerRegistry,
    parent_execution: &WorkflowExecution,
    workflow_name: &str,
    input: &serde_json::Value,
    // `Some(_)` for a detached child. Detached children differ in shape from
    // awaited ones on the local path. They must take the same shape here:
    // placement changes WHERE a child runs, never what it is.
    parent_close_policy: Option<crate::types::ParentClosePolicy>,
    trace_context: Option<TraceContextCarrier>,
    // The parent's fairness key. The child inherits it (issue #1976).
    parent_fairness_key: Option<&str>,
) -> HarvestResult<crate::cross_shard_child::CrossShardChildSpec> {
    let detached = parent_close_policy.is_some();
    let defaults = resolve_child_workflow_defaults(registry, workflow_name);
    let quota_key: Option<String> = defaults
        .quota
        .filter(crate::quota::QuotaPolicy::uses_key)
        .and_then(|p| crate::quota::resolve_quota_key(p.key_expr, input));
    if let Some(key) = quota_key.as_deref()
        && let Some(observed_bytes) = crate::quota::quota_key_over_cap(key)
    {
        return Err(HarvestError::PayloadTooLarge {
            kind: crate::error::PayloadKind::QuotaKey,
            observed_bytes,
            cap_bytes: crate::quota::MAX_QUOTA_KEY_BYTES,
            workflow_type: workflow_name.to_string(),
            activity_name: None,
        });
    }
    let (concurrency_key, max_concurrent) =
        resolve_workflow_concurrency(registry, workflow_name, input);
    Ok(crate::cross_shard_child::CrossShardChildSpec {
        input: input.clone(),
        queue_name: parent_execution.queue_name.clone(),
        assigned_build_id: parent_execution.assigned_build_id.clone(),
        // The spec is one encoded cell. It holds the headers in plaintext, so
        // an old-key envelope cannot hide inside it from the rotation census.
        // The relay encodes them again for the child row (issue #2043).
        context_headers: parent_execution
            .context_headers
            .as_ref()
            .map(|stored| registry.payload_codecs().decode_column(stored))
            .transpose()?,
        tenant: parent_execution.tenant.clone(),
        owner: defaults.owner.map(str::to_string),
        runbook_url: defaults.runbook_url.map(str::to_string),
        severity: defaults.severity.map(str::to_string),
        // Durations only, never absolute deadlines (issue #956). The relay
        // turns them into absolute deadlines when it actually creates the
        // child. A relay that runs late cannot then hand the child an
        // already-expired deadline.
        //
        // Issue #1263 item 7 extended this to the chain deadline too. A
        // child is its own fresh chain origin (issue #617), never an
        // inherited one, so there is no absolute value to preserve.
        sla_secs: defaults.sla.map(|d| d.as_secs()),
        // A detached child resolves NO execution timeout at spawn on the local
        // path, and so no chain cap either. A remotely placed one must not
        // acquire one. Copying the awaited-child defaults here would let a mere
        // placement change start timing out a formerly unbounded detached
        // child. The placed API's location-only contract forbids that.
        execution_timeout_secs: (!detached)
            .then(|| defaults.execution_timeout.map(|d| d.as_secs()))
            .flatten(),
        chain_execution_timeout_secs: (!detached)
            .then(|| defaults.chain_execution_timeout.map(|d| d.as_secs()))
            .flatten(),
        // Clamp a detached child's declared retry policy by the server-side
        // ceiling, exactly as the local detached path does. Detached children
        // bypass `StartWorkflowParams`, where the ceiling is normally applied.
        // Without this clamp, a workflow whose declared policy exceeds the
        // ceiling would get all its declared attempts only because it was
        // placed remotely.
        retry_policy: if detached {
            clamp_detached_retry_policy(registry, defaults.retry_policy.as_deref().cloned())
        } else {
            defaults.retry_policy.as_deref().cloned()
        },
        trace_context,
        fairness_key: crate::queue_fairness::fairness_key_for(
            parent_fairness_key,
            quota_key.as_deref(),
        ),
        quota_key,
        quota: defaults
            .quota
            .as_ref()
            .map(crate::cross_shard_child::QuotaCaps::from_policy),
        concurrency_key,
        max_concurrent,
    })
}

/// The sharded pool this process can reach, for cross-shard placement
/// preflight (issue #956).
pub(super) fn placement_sharded_pool() -> Option<crate::shard::ShardedDbPool> {
    crate::shard::GLOBAL_SHARDED_POOL
        .read()
        .ok()
        .and_then(|guard| guard.clone())
}

/// The installed router, for the preflight's drain check (issue #956).
///
/// The drain check is made at this persist boundary rather than in the handler
/// because only here is a rejection retryable — see
/// [`crate::cross_shard_child::preflight_target_shard`].
fn placement_router() -> Option<crate::shard::ShardRouter> {
    crate::shard::GLOBAL_SHARD_ROUTER
        .read()
        .ok()
        .and_then(|guard| guard.as_ref().cloned())
}

/// The router a persist-time preflight should validate a placement against
/// (issue #1263 items 11/15/17).
///
/// Returns `resolved` when the [`WorkflowContext`] that decided this
/// placement had an EXPLICIT router installed via `with_shard_router`.
/// That is for tests and embedders running more than one topology in a
/// single process. Else the process-global one, asked fresh.
///
/// Without this, the preflight always asked the global router. Even when a
/// context-local one — potentially a different topology, with different
/// drain state — was what actually resolved the placement. So the router
/// that decided and the router that checks could silently disagree.
pub(super) fn effective_placement_router(
    resolved: Option<&crate::shard::ShardRouter>,
) -> Option<crate::shard::ShardRouter> {
    resolved.cloned().or_else(placement_router)
}

/// Resolves the spawn defaults of a child from the registered `WorkflowInfo`
/// of `workflow_name`.
///
/// An unregistered name gives all-`None` defaults. Operator overrides win
/// over declared values. The fleet chain ceiling caps the chain timeout.
/// Absolute deadlines are anchored at the current time, so use them at once.
pub(super) fn resolve_child_workflow_defaults(
    registry: &HandlerRegistry,
    workflow_name: &str,
) -> ChildWorkflowDefaults {
    let child_wf_info = registry.workflows.get(workflow_name);
    let (owner, runbook_url, severity, sla, execution_timeout, retry_policy, quota) = child_wf_info
        .map_or((None, None, None, None, None, None, None), |w| {
            (
                w.owner,
                w.runbook_url,
                w.severity,
                w.sla,
                w.execution_timeout,
                w.retry_policy.clone(),
                w.quota,
            )
        });
    // Issues #2387 and #2406: an operator override wins over the declared value.
    let (execution_timeout, sla) =
        registry.apply_run_defaults(workflow_name, execution_timeout, sla);
    let chain_execution_timeout = registry.chain_execution_timeout(workflow_name);
    let execution_timeout = execution_timeout.and_then(crate::time::from_std_bounded);
    let sla = sla.and_then(crate::time::from_std_bounded);
    // A deadline past the jiff range saturates inside the `chrono` range, as at
    // the start path.
    let now = jiff::Timestamp::now();
    let deadline_at = execution_timeout.and_then(|d| crate::time::checked_add_chrono_range(now, d));
    let sla_deadline_at = sla.and_then(|d| crate::time::checked_add_chrono_range(now, d));
    // A child is its own logical workflow → fresh chain origin (issue #617).
    // Issue #2406: the fleet chain ceiling caps the chain cap of a child, so
    // an override cannot exceed it. A child type with no cap stays uncapped.
    let chain_ceiling = registry
        .max_workflow_chain_timeout
        .and_then(crate::time::from_std_bounded);
    let chain_execution_timeout = crate::timeout_rules::child_chain_timeout(
        chain_execution_timeout.and_then(crate::time::from_std_bounded),
        chain_ceiling,
    );
    // `checked_add_chrono_range` guards against `Duration::MAX` overflow
    // (issue #617): `DateTime + Duration` panics; yield `None` instead.
    let chain_deadline_at =
        chain_execution_timeout.and_then(|d| crate::time::checked_add_chrono_range(now, d));
    ChildWorkflowDefaults {
        owner,
        runbook_url,
        severity,
        sla,
        sla_deadline_at,
        execution_timeout,
        deadline_at,
        chain_execution_timeout,
        chain_deadline_at,
        retry_policy: retry_policy
            .and_then(|p| serde_json::to_value(&p).ok())
            .map(Arc::new),
        quota,
    }
}

/// Insert a single genuinely-new **awaited** child execution row, append its own
/// `WorkflowStarted` event, and enqueue its workflow task (issue #779).
///
/// It repeats the per-child body of [`persist_all_started_child_workflows`],
/// scoped to exactly one child. Its callers are [`persist_child_timeout_race`]
/// and `persist_mixed_suspension_batch`. The caller appends the parent's own
/// `ChildWorkflowStarted` event, in command-emission order with its sibling
/// events. This helper only touches the child row, the child's history, and
/// the child's task. A cross-shard child gets a relay record instead.
///
/// # Errors
///
/// Returns a cross-shard preflight error,
/// [`HarvestError::PayloadTooLarge`] for an oversized quota key, the
/// `QuotaExceeded` error of quota admission, and any codec or database error.
// Long by construction: the cross-shard early return (#956), and a wide,
// fully-explicit `NewWorkflowExecution` literal, as in
// `build_child_row`.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) async fn insert_awaited_child_execution(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    parent_execution: &WorkflowExecution,
    parent_exec_id: ExecutionId,
    child: &StartedChildWorkflowCommand,
    trace_context: Option<TraceContextCarrier>,
    // The parent's fairness key. A child inherits it (issue #1976).
    parent_fairness_key: Option<&str>,
    // The EXPLICIT context-local router this placement was resolved against,
    // if any (issue #1263 items 11/15/17) — see `effective_placement_router`.
    resolved_router: Option<&crate::shard::ShardRouter>,
) -> HarvestResult<()> {
    let shard_id = parent_execution.shard_id;
    let queue_name = parent_execution.queue_name.clone();

    // Issue #956: a child placed on another shard cannot be inserted on this
    // connection — the parent's decision transaction is shard-local. Record it
    // instead, in this same transaction, and let the cross-shard relay create it
    // over there. This single early return covers BOTH callers
    // (`persist_child_timeout_race` and `persist_mixed_suspension_batch`), so
    // placement can never be honoured by one child-spawn shape and silently
    // dropped by another.
    if child_target_shard(child.child_id, shard_id) != shard_id {
        crate::cross_shard_child::preflight_target_shard(
            placement_sharded_pool().as_ref(),
            effective_placement_router(resolved_router).as_ref(),
            child.child_id.shard(),
        )?;
        let spec = cross_shard_child_spec(
            registry,
            parent_execution,
            &child.workflow_name,
            &child.input,
            None, // awaited child
            trace_context,
            parent_fairness_key,
        )?;
        return crate::cross_shard_child::record_cross_shard_child_with_codecs(
            conn,
            parent_exec_id,
            child.child_id,
            &child.workflow_name,
            None, // awaited child
            &spec,
            registry.payload_codecs(),
        )
        .await;
    }

    let child_workflow_id = child.child_id.to_string();
    // Provenance ref for the child is the parent execution id (issue #740).
    let parent_exec_id_str = parent_exec_id.to_string();
    let defaults = resolve_child_workflow_defaults(registry, &child.workflow_name);
    // A child-timeout-race child (issue #779) accumulates its own
    // history/DLQ/active-execution footprint exactly like any other
    // registry-aware start. So it is resolved against and enforced under
    // its OWN declared quota (issue #946). It is not exempt as "in-flight
    // continuation" the way #946 AC3 exempts
    // continue-as-new/reset/workflow-level-retry.
    let child_quota_key: Option<String> = defaults
        .quota
        .filter(crate::quota::QuotaPolicy::uses_key)
        .and_then(|p| crate::quota::resolve_quota_key(p.key_expr, &child.input));
    if let Some(key) = child_quota_key.as_deref()
        && let Some(observed_bytes) = crate::quota::quota_key_over_cap(key)
    {
        return Err(HarvestError::PayloadTooLarge {
            kind: crate::error::PayloadKind::QuotaKey,
            observed_bytes,
            cap_bytes: crate::quota::MAX_QUOTA_KEY_BYTES,
            workflow_type: child.workflow_name.clone(),
            activity_name: None,
        });
    }
    let child_row = NewWorkflowExecution {
        continued_from_exec_id: None,
        first_exec_id: None,
        chain_execution_timeout: defaults.chain_execution_timeout,
        chain_deadline_at: defaults.chain_deadline_at,
        id: child.child_id.as_uuid(),
        workflow_name: &child.workflow_name,
        workflow_id: &child_workflow_id,
        run_id: uuid::Uuid::new_v4(),
        shard_id,
        input: registry
            .payload_codecs()
            .encode_column(&child.input)?
            .into(),
        parent_id: Some(parent_exec_id.as_uuid()),
        queue_name: &queue_name,
        execution_timeout: defaults.execution_timeout,
        deadline_at: defaults.deadline_at,
        sla: defaults.sla,
        sla_deadline_at: defaults.sla_deadline_at,
        memo: None,
        search_attrs: None,
        assigned_build_id: parent_execution.assigned_build_id.clone(),
        parent_close_policy: None, // awaited child
        owner: defaults.owner,
        runbook_url: defaults.runbook_url,
        severity: defaults.severity,
        context_headers: parent_execution.context_headers.clone(),
        schedule_id: None, // child workflows are not scheduled fires
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: defaults.retry_policy.as_deref().cloned(),
        retry_of_exec_id: None,
        origin: None, // child workflow, not a schedule fire (issue #534)
        // Children get only builder-wide default callback targets, resolved at
        // their own terminal transition (issue #605) — no per-execution override.
        completion_callbacks: None,
        start_source: Some(crate::types::StartSource::Child.as_str()),
        start_source_ref: Some(parent_exec_id_str.as_str()),
        started_by: None,
        quota_key: child_quota_key.as_deref(),
        // A child belongs to the tenant of its parent (issue #1977).
        tenant: parent_execution.tenant.as_deref(),
    };
    let child_started_event = WorkflowEvent::WorkflowStarted {
        input: child.input.clone(),
        timestamp: jiff::Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None, // child workflows are not scheduler-fired
    };
    let mut params = queue::EnqueueParams::new(
        queue_name.clone(),
        TaskType::Workflow,
        registry.payload_codecs().encode_column(&child.input)?,
    );
    params.workflow_exec_id = Some(child.child_id.as_uuid());
    // A child's workflow id is its execution id.
    params = params.with_decision_partition(&child.child_id.to_string());
    params.required_build_id = parent_execution.assigned_build_id.clone();
    (params.concurrency_key, params.max_concurrent) =
        resolve_workflow_concurrency(registry, &child.workflow_name, &child.input);
    params.fairness_key =
        crate::queue_fairness::fairness_key_for(parent_fairness_key, child_quota_key.as_deref());
    params.trace_context = trace_context;

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&child_row)
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    // Enforce quota BEFORE the child's own `WorkflowStarted` event is appended
    // (issue #946). `enforce_quota_admission` subtracts 1 from
    // `active_executions` to exclude the row it is called about. Its
    // `history_bytes` check has NO such compensation: it relies on a call
    // before any event exists for this row. A call AFTER the append counts the
    // child's own `WorkflowStarted` payload against the very admission that
    // decides it. That can wrongly reject a spawn whose usage was truly zero.
    // This mirrors the
    // reference ordering in `start_or_load_workflow_execution_collect`
    // (execution.rs): INSERT -> enforce_quota_admission -> append event.
    crate::execution::enforce_quota_admission(
        conn,
        defaults.quota,
        child_quota_key.as_deref(),
        &child.workflow_name,
        Some(registry.telemetry().metrics.as_ref()),
        None, // no dry-run credit on a child spawn (children never declare cancel_running)
        child.child_id,
    )
    .await?;
    store::append_events_offloaded_with_codecs(
        conn,
        child.child_id,
        &[child_started_event],
        0,
        registry.payload_offloader(),
        registry.payload_codecs(),
    )
    .await?;
    queue::enqueue(conn, &params).await?;
    Ok(())
}

/// Persist the child-timeout race suspension batch (issue #779).
///
/// Spawn the child **and** arm the deadline timer atomically. Then park the
/// parent, so whichever resolves first wakes it.
///
/// Mirrors the #476 signal-or-deadline mechanism ([`persist_started_timer`]).
/// The parent task is rescheduled to `fires_at`, so the durable timer fires it
/// when due. It is stamped `activity_name = 'mixed_signal_suspension'`, so an
/// *early* wake re-pends the future-scheduled `PENDING` row through
/// `primary_repend_workflow_task_query`'s second arm. Here the early wake is a
/// child terminal, delivered by `wake_parent_for_child_completion` /
/// `wake_parent_for_child_failure` via [`queue::wake_workflow_task`]. Without
/// that sentinel, the child-completion wake would match neither arm and be
/// silently dropped. The parent would then sleep until the deadline even when
/// the child finished first.
///
/// The parent's `ChildWorkflowStarted` is appended **before** `TimerStarted` (the
/// `StartChildWorkflow` command is emitted first), in one transaction, because
/// `match_child_or_timer` positionally matches the pair.
///
/// A child-quota rejection rolls the transaction back and requeues the parent
/// task with a backoff, and returns `Ok(())`.
///
/// # Errors
///
/// - [`HarvestError::HandlerNotRegistered`] when the child has no handler
///   here.
/// - [`HarvestError::Config`] for an out-of-range timer duration.
/// - The error of the decision fence.
/// - The errors of [`insert_awaited_child_execution`] other than
///   `QuotaExceeded`.
/// - Any database error.
///
/// [`persist_started_timer`]: super::suspension::persist_started_timer
#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_lines)]
pub(super) async fn persist_child_timeout_race(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    task_id: uuid::Uuid,
    parent_execution: &WorkflowExecution,
    commands: &[WorkflowCommand],
    child: &StartedChildWorkflowCommand,
    timer: &StartedTimerCommand,
    sticky: Option<queue::StickyHint<'_>>,
    execute_span: &tracing::Span,
    // The parent's fairness key. A child inherits it (issue #1976).
    parent_fairness_key: Option<&str>,
    // The EXPLICIT context-local router this placement was resolved against,
    // if any (issue #1263 items 11/15/17) — see `effective_placement_router`.
    resolved_router: Option<&crate::shard::ShardRouter>,
) -> HarvestResult<()> {
    // Capability miss (#804): release the parent's task for a capable peer
    // rather than terminally failing it because the child type is unknown here.
    if !registry.workflows.contains_key(&child.workflow_name) {
        return Err(HarvestError::HandlerNotRegistered {
            kind: CapabilityMissKind::Workflow.as_str(),
            name: child.workflow_name.clone(),
            phase: CapabilityMissPhase::AfterHandler,
        });
    }

    let parent_exec_id = ExecutionId::from_uuid(parent_execution.id);
    let child_id = child.child_id;
    let telemetry = registry.telemetry().clone();
    let execute_span = execute_span.clone();

    let (deferred, had_wake_requested) =
        match Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            use crate::schema::harvest_task_queue::dsl as queue_dsl;
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            let telemetry = telemetry.clone();
            let execute_span = execute_span.clone();

            // ── child new-vs-existing ──
            // A cross-shard child (issue #956) has no row on THIS shard. So the
            // parent's own append-only `ChildWorkflowStarted` history is the
            // "already started" record here. Without it, every re-park of this
            // race would append a second one. The outbox row cannot serve: it
            // is deleted on terminal delivery, inside the window a re-park
            // spans.
            let child_is_new = harvest_workflow_executions::table
                .find(child.child_id.as_uuid())
                .select(harvest_workflow_executions::id)
                .first::<uuid::Uuid>(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?
                .is_none()
                && crate::cross_shard_child::already_started_child_ids(
                    conn,
                    parent_exec_id,
                    &[child.child_id.as_uuid()],
                )
                .await?
                .is_empty();

            // ADR-0001 §2.8: emit a harvest.child_workflow.start PRODUCER span
            // only for a genuinely new child. Parent it to this executor
            // cycle's execute span (EnteredSpan is !Send, so capture inside
            // .in_scope before any await).
            let child_trace_ctx = if child_is_new {
                tracing::info_span!(
                    parent: &execute_span,
                    "harvest.child_workflow.start",
                    "otel.kind" = "producer",
                    { ATTR_WORKFLOW_ID } = %child.workflow_name,
                    { ATTR_EXECUTION_ID } = %child.child_id,
                    { ATTR_SHARD_ID } = parent_execution.shard_id,
                )
                .in_scope(|| telemetry.capture_trace_context())
            } else {
                None
            };

            // ── timer new-vs-existing + fires_at (DB clock) ──
            let existing_timer: Option<HarvestTimer> = harvest_timers::table
                .filter(harvest_timers::workflow_exec_id.eq(parent_exec_id.as_uuid()))
                .filter(harvest_timers::timer_id.eq(timer.timer_id.as_str()))
                .filter(harvest_timers::fired.eq(false))
                .first::<HarvestTimer>(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?;
            let timer_is_new = existing_timer.is_none();
            let fires_at = if let Some(ref ext) = existing_timer {
                ext.fires_at
            } else {
                let fire_delay =
                    signed_duration_from_secs(timer.duration_secs, "child timeout duration")?;
                let db_now = db_clock_now(conn).await?;
                saturating_fire_at(db_now, fire_delay)
            };

            // ── append parent events in command emission order ──
            // StartChildWorkflow is pushed first, StartTimer second, so
            // ChildWorkflowStarted precedes TimerStarted (the positional
            // matcher relies on this). Tolerated bookkeeping (markers,
            // side-effects) is interleaved at its position by
            // build_suspension_events.
            //
            // Use `append_single_event` (parent-row FOR UPDATE + MAX(event_id)
            // re-read per insert), as the plain
            // `persist_all_started_child_workflows` path does. Do NOT use a
            // batch `append_events` at the stale pre-handler `next_event_id`.
            // The child spawned by *this* batch is new and cannot complete
            // concurrently. But this cycle may ALSO carry a `CancelRaceLosers`
            // for a still-RUNNING race-loser child.
            // `extract_child_timeout_race` deliberately tolerates it, so a
            // resolved `ctx.race()` immediately followed by
            // `spawn_child_workflow_timeout` lands here. That loser child can
            // append its OWN terminal (`ChildWorkflowCompleted`/`Failed`) onto
            // the parent via `wake_parent_for_child_completion`'s own
            // `append_single_event`, concurrently, at the same id. A stale
            // batch append would then collide on UNIQUE(workflow_exec_id,
            // event_id). Routed through `fail_execution_on_error`, that would
            // terminally FAIL a healthy parent. The FOR UPDATE re-read
            // serialises the two appends instead (issue #779).
            let mut timer_event = timer_is_new.then(|| WorkflowEvent::TimerStarted {
                timer_id: timer.timer_id.clone(),
                duration_secs: timer.duration_secs,
            });
            let mut child_started_event =
                child_is_new.then(|| WorkflowEvent::ChildWorkflowStarted {
                    child_id: child.child_id,
                    workflow_name: child.workflow_name.clone(),
                    input: child.input.clone(),
                });
            let events = build_suspension_events(commands, &mut [], |cmd| match cmd {
                WorkflowCommand::StartChildWorkflow { .. } => child_started_event.take(),
                WorkflowCommand::StartTimer { .. } => timer_event.take(),
                _ => None,
            });
            for event in events {
                // Issue #1243: a raced `ChildWorkflowStarted.input` is
                // payload-bearing.
                store::append_single_event_with_codecs(
                    conn,
                    parent_exec_id,
                    event,
                    registry.payload_codecs(),
                )
                .await?;
            }

            // Defensive: a suspension batch never carries CancelRaceLosers in
            // the common case. A resolved `ctx.race()` in the same cycle can,
            // as described above. So apply them for symmetry with
            // persist_all_started_child_workflows. No-op when absent. Re-read
            // the true next id under the same FOR UPDATE lock, because the
            // appends above wrote a variable number of events. So the cursor
            // never reuses a consumed id.
            let mut race_next_event_id = store::next_event_id_for(conn, parent_exec_id).await?;
            let (deferred, _race_loser_events) = apply_race_loser_cancellations(
                conn,
                parent_exec_id,
                commands,
                &mut race_next_event_id,
                registry,
            )
            .await?;

            // ── insert the child row + enqueue its task (only when new) ──
            if child_is_new {
                insert_awaited_child_execution(
                    conn,
                    registry,
                    parent_execution,
                    parent_exec_id,
                    child,
                    child_trace_ctx,
                    parent_fairness_key,
                    resolved_router,
                )
                .await?;
            }

            // ── arm the durable deadline timer (only when new) ──
            if timer_is_new {
                let new_timer = NewHarvestTimer {
                    workflow_exec_id: parent_exec_id.as_uuid(),
                    timer_id: timer.timer_id.as_str(),
                    fires_at,
                };
                diesel::insert_into(harvest_timers::table)
                    .values(new_timer)
                    .execute(conn)
                    .await
                    .map_err(crate::error::database_error)?;
            }

            // ── park the parent: PENDING at fires_at + mixed-signal sentinel ──
            // reschedule_task defers the row to fires_at (the timer fire). The
            // sentinel makes a child-terminal wake re-pend it early via the
            // second arm of primary_repend_workflow_task_query.
            //
            // NOTE: a child-timeout parked row deliberately reuses the
            // `mixed_signal_suspension` sentinel, although it has NO
            // WaitForSignal command. A future signal-wait edit keyed on this
            // exact literal must keep re-pending child-timeout rows too.
            // Otherwise a child-terminal wake would silently fail to pull this
            // row forward.
            //
            // Read-and-clear `wake_requested` first (issue #950).
            // `reschedule_task` never touches the flag. A wake can land on this
            // still-claimed row before the transaction takes its lock: an
            // admitted update, a mutex head-of-line grant, a session break.
            // Every such waker is NOT serialized behind this execution's row
            // lock. Its wake would otherwise be discarded here and then zeroed
            // by the next `claim_task`. The post-commit re-check below covers
            // only the child's own terminal. Without this read, the parent
            // would sleep to the deadline with its wake already delivered and
            // lost.
            let had_wake_requested = queue::take_wake_requested(conn, task_id).await?;
            queue::reschedule_task(conn, task_id, fires_at).await?;
            diesel::update(queue_dsl::harvest_task_queue.find(task_id))
                .set(queue_dsl::activity_name.eq(Some("mixed_signal_suspension".to_string())))
                .cache_prepared()
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
            if sticky.is_some() {
                queue::set_task_sticky_affinity(conn, task_id, sticky).await?;
            }

            Ok((deferred, had_wake_requested))
        }))
        .await
        {
            Ok(pair) => pair,
            // Same rationale as the fan-out awaited-child path. A quota-full
            // TARGET tenant must never terminally fail the PARENT over a
            // transient capacity condition. The parent may belong to an
            // entirely unrelated tenant. The whole transaction above rolled
            // back (no child row, no timer row, no parent events persisted).
            //
            // Issue #1227 (follow-up to #946/#1221): park immediately
            // followed by an unconditional wake is a zero-delay retry loop
            // against a durably exhausted quota. So route through the
            // bounded jittered backoff of `recover_from_child_quota_exceeded`.
            // Do not re-implement the anti-pattern that its own doc comment
            // warns against.
            Err(error @ HarvestError::QuotaExceeded { .. }) => {
                recover_from_child_quota_exceeded(conn, task_id, parent_exec_id, &error).await?;
                return Ok(());
            }
            Err(e) => return Err(e),
        };

    for start in deferred {
        start.spawn();
    }

    // A wake raced this park and was captured as `wake_requested` (see the
    // read-and-clear above). Re-pend now that the park is committed.
    if had_wake_requested {
        queue::wake_workflow_task(conn, parent_exec_id).await?;
        return Ok(());
    }

    // Self-wake re-check (R3): the child-completion wake
    // (`wake_parent_for_child_completion`/`_failure`) targets the parent task
    // row via `wake_workflow_task`. On the first live park, this transaction
    // just created the child, so it cannot be terminal yet. On a re-park (both
    // already started), a concurrent child terminal can commit between the
    // history check and this park's reschedule UPDATE. Its `wake_workflow_task`
    // then lands on a row this cycle re-parked over. Re-check now that the park
    // is committed: if the child is already terminal, re-wake, so the parent
    // does not sleep until the deadline. If it is not terminal yet, a later
    // child terminal's own `wake_workflow_task` re-pends the committed PENDING
    // mixed-signal row, with no gap.
    let child_terminal = harvest_workflow_executions::table
        .find(child_id.as_uuid())
        .select(harvest_workflow_executions::state)
        .first::<String>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .is_some_and(|s| {
            matches!(
                s.as_str(),
                "COMPLETED" | "FAILED" | "TIMED_OUT" | "CANCELLED" | "TERMINATED"
            )
        });
    if child_terminal {
        queue::wake_workflow_task(conn, parent_exec_id).await?;
    }

    Ok(())
}
