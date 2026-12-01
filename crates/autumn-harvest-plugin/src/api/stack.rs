//! The workflow stack route.

use super::db_access::{db_conn_for_execution, load_execution};
use super::decode::{audit_decoded_read, decode_error_field, extension_session, read_path_decoder};
use super::errors::map_error;
use super::list_filters::MAX_EXTERNAL_HANDOFF_LIMIT;
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use super::workflow_detail::{
    BufferedSignal, ExternalHandoffResponse, LastFailure, PendingActivity, PendingChildWorkflow,
    PendingTimer, WorkflowStackResponse, apply_checkpoint_response_budget,
    apply_input_response_budget, fold_pending_local_activities, is_terminal_state,
    latest_failures_by_activity, project_heartbeat_details,
};
use autumn_harvest::audit::TARGET_WORKFLOW;
use autumn_harvest::error::database_error;
use autumn_harvest::payload_codec::LossyDecodeOutcome;
use autumn_harvest::queue;
use autumn_harvest::schema::{
    harvest_events, harvest_signals, harvest_task_queue, harvest_timers,
    harvest_workflow_executions,
};
use autumn_harvest::time::sql::SqlTimestamp;
use autumn_harvest::types::ShardId;
use autumn_harvest::{WorkflowEvent, external_task};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::Path;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::RunQueryDsl;
use std::collections::HashSet;

/// Returns the deadline `timeout` after `from` for a pending activity.
///
/// An activity timeout can be up to `i64::MAX` milliseconds, and a stored
/// time can read clamped to the end of the jiff range. A plain sum then
/// panics, where `chrono` reached a far year. A sum past the jiff range
/// saturates to [`jiff::Timestamp::MAX`] or [`jiff::Timestamp::MIN`].
fn pending_activity_deadline(
    from: jiff::Timestamp,
    timeout: jiff::SignedDuration,
) -> jiff::Timestamp {
    from.checked_add(timeout).unwrap_or_else(|_| {
        if timeout.is_negative() {
            jiff::Timestamp::MIN
        } else {
            jiff::Timestamp::MAX
        }
    })
}

#[allow(clippy::too_many_lines)]
pub(super) async fn get_workflow_stack(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> Result<Json<WorkflowStackResponse>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    // Read-path payload decoding (issue #608): decode-only-when-admin.
    let decoder = read_path_decoder(&api_state, extension_session(maybe_session)).await;
    let exec_uuid = exec_id.as_uuid();
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let execution = load_execution(&mut conn, exec_id)
        .await
        .map_err(map_error)?;
    let is_terminal = is_terminal_state(&execution.state);
    let last_event_id = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_uuid))
        .select(diesel::dsl::max(harvest_events::event_id))
        .first::<Option<i32>>(&mut conn)
        .await
        .map_err(database_error)?
        .map_or(0_i64, i64::from);
    if is_terminal {
        return Ok(Json(WorkflowStackResponse {
            exec_id: exec_id.to_string(),
            workflow_id: execution.workflow_id,
            workflow_name: execution.workflow_name,
            state: execution.state,
            is_terminal,
            pending_activities: Vec::new(),
            pending_external_handoffs: Vec::new(),
            pending_local_activities: Vec::new(),
            pending_timers: Vec::new(),
            pending_signals: Vec::new(),
            buffered_signals: Vec::new(),
            pending_child_workflows: Vec::new(),
            checkpoints_truncated_for_budget: false,
            // A terminal stack never decodes anything (empty lists), so the
            // decode-only budget flag stays absent regardless of the decoder.
            inputs_truncated_for_budget: None,
            last_event_id,
        }));
    }

    let tasks = harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_uuid)))
        .filter(harvest_task_queue::task_type.eq("activity"))
        .filter(harvest_task_queue::state.eq_any(["PENDING", "CLAIMED", "RUNNING", "BACKOFF"]))
        // Stable ordering so the cumulative checkpoint budget (#503) keeps/omits
        // the same checkpoints deterministically across calls and query plans.
        .order((
            harvest_task_queue::scheduled_at.asc(),
            harvest_task_queue::id.asc(),
        ))
        .select(autumn_harvest::models::TaskQueueItem::as_select())
        .load::<autumn_harvest::models::TaskQueueItem>(&mut conn)
        .await
        .map_err(database_error)?;

    // Most-recent LOCAL-activity failure per activity (issue #773). One
    // read-only query over the `LocalActivityFailed` events for this
    // execution. Regular (task-queue) activities are handled inline from the
    // task-row `error` column below. A retryable regular failure appends no
    // `ActivityFailed` event: it re-queues with the message in `error`. Keyed
    // by the event's `activity_id`, which equals the `LocalActivityScheduled`
    // /`LocalActivityFailed` id-space. Restricting the query to
    // `LocalActivityFailed` also keeps the #608 read-path decode scoped to the
    // failures actually surfaced on the local panel.
    let failures_by_activity = {
        let failure_events = harvest_events::table
            .filter(harvest_events::workflow_exec_id.eq(exec_uuid))
            .filter(harvest_events::event_type.eq("LocalActivityFailed"))
            .order(harvest_events::event_id.asc())
            .select((
                harvest_events::event_id,
                harvest_events::event_data,
                harvest_events::timestamp,
            ))
            .load::<(i32, serde_json::Value, SqlTimestamp)>(&mut conn)
            .await
            .map_err(database_error)?
            .into_iter()
            .filter_map(|(event_id, data, ts)| {
                serde_json::from_value::<WorkflowEvent>(data)
                    .ok()
                    .map(|event| (i64::from(event_id), event, ts.to_jiff()))
            })
            .collect::<Vec<_>>();
        latest_failures_by_activity(&failure_events)
    };

    let rate_limit_keys: Vec<String> = tasks
        .iter()
        .filter(|t| t.state == "PENDING")
        .filter_map(|t| t.rate_limit_key.as_ref())
        .cloned()
        .collect();

    let mut blocked_keys = HashSet::new();
    if !rate_limit_keys.is_empty() {
        #[derive(diesel::QueryableByName)]
        struct KeyRow {
            #[diesel(sql_type = diesel::sql_types::Text)]
            key: String,
        }
        // Honors a live TTL'd rate-limit override (issue #945) via
        // `queue::effective_available_tokens_expr`. Otherwise a task the
        // operator just unblocked by raising its limit would keep showing as
        // `activity_rate_limited` here.
        let effective_tokens = queue::effective_available_tokens_expr("harvest_rate_limit_buckets");
        let rows: Vec<KeyRow> = diesel::sql_query(format!(
            "SELECT key FROM harvest_rate_limit_buckets \
             WHERE key = ANY($1) \
               AND {effective_tokens} < 1.0"
        ))
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(&rate_limit_keys)
        .load(&mut conn)
        .await
        .map_err(database_error)?;
        for r in rows {
            blocked_keys.insert(r.key);
        }
    }

    // Reuse the #252 activity-result payload cap as the response-side guard
    // for heartbeat checkpoints (issue #503). Fall back to the documented
    // default when no runtime is installed (read-only mount). The effective
    // cap is resolved per activity below. So an activity configured with a
    // higher `max_result_bytes` keeps full checkpoint visibility.
    let stack_runtime = api_state.runtime().ok();
    let default_heartbeat_cap = stack_runtime.as_ref().map_or(
        autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES,
        |rt| rt.registry.max_activity_result_bytes,
    );
    // The decoded pending-activity inputs (issue #608) are bounded the same
    // way, against the #252 activity-*input* cap. The per-activity override is
    // resolved below. This global value doubles as the cumulative
    // per-response input budget, mirroring the checkpoint budget.
    let default_input_cap = stack_runtime.as_ref().map_or(
        autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
        |rt| rt.registry.max_activity_input_bytes,
    );
    // Snapshot the current time once above the loop so all tasks in the same
    // response are judged against a consistent instant (Finding 7 / #516).
    let now = jiff::Timestamp::now();
    // Accumulated across every decoded field on this response (issue #608).
    // The surfaced #773 `last_failure` errors are decoded inline at each join
    // site below. A regular one comes from the task-row `error`. A local one
    // comes from the failure map, restricted to the surfaced local activities.
    // So a ciphertext error is rewritten exactly for the rows returned. Every
    // decode folds into this outcome for the best-effort audit row.
    let mut decode_outcome = LossyDecodeOutcome::default();
    let pending_activities = tasks
        .into_iter()
        .map(|t| {
            // Read-path payload decoding (issue #608): the task input is
            // surfaced (decoded) only when the decoder is active for this
            // request. Heartbeat checkpoints are decoded in place before the
            // cap projection. Both operate on the response copy only. The
            // decoded input is projected against the effective input cap of
            // the activity further below (PR #936). That mirrors the
            // checkpoint projection, so a large fan-out cannot bloat the
            // response.
            let mut heartbeat_details = t.heartbeat_details;
            let decoded_input = if let Some(codecs) = decoder.as_ref() {
                if let Some(checkpoint) = heartbeat_details.as_mut() {
                    decode_outcome = decode_outcome.merged(codecs.decode_value_lossy(checkpoint));
                }
                let mut input = t.input;
                decode_outcome = decode_outcome.merged(codecs.decode_column_lossy(&mut input));
                Some(input)
            } else {
                None
            };
            // Populate next_retry_at for backing-off tasks (issue #516). A
            // PENDING task waits out a retry backoff when its scheduled_at is in
            // the future AND no rate-limit bucket gates it. A rate-limited task
            // shows task_status="waiting on rate_limit_key=…" instead of a retry
            // countdown. So next_retry_at is suppressed for it, to avoid
            // misleading the operator. Compute it before task_status moves
            // t.state.
            let next_retry_at = (t.state == "PENDING"
                && t.scheduled_at > now
                && t.rate_limit_key
                    .as_ref()
                    .is_none_or(|k| !blocked_keys.contains(k)))
            .then_some(t.scheduled_at);

            let task_status = if t.state == "PENDING" {
                if let Some(ref key) = t.rate_limit_key {
                    if blocked_keys.contains(key) {
                        format!("waiting on rate_limit_key={key}")
                    } else {
                        t.state
                    }
                } else {
                    t.state
                }
            } else {
                t.state
            };

            // Judge the checkpoint against the effective result cap of this
            // activity (per-activity override raised against the global ceiling).
            // That matches the worker, so configured large-payload activities are
            // not wrongly truncated (#503).
            let heartbeat_cap = stack_runtime
                .as_ref()
                .zip(t.activity_name.as_deref())
                .map_or(default_heartbeat_cap, |(rt, name)| {
                    rt.registry.activity_result_cap(name)
                });
            let (heartbeat_details, heartbeat_details_truncated, heartbeat_details_bytes) =
                project_heartbeat_details(heartbeat_details, heartbeat_cap);
            // Judge the decoded input against this activity's effective
            // *input* cap (per-activity override raised against the global
            // ceiling), reusing the pure #503 projection (PR #936 review).
            // The companion fields are populated whenever decoding is active
            // so an over-cap withholding is signaled rather than silent.
            let (input, input_truncated, input_bytes) =
                decoded_input.map_or((None, None, None), |decoded| {
                    let input_cap = stack_runtime
                        .as_ref()
                        .zip(t.activity_name.as_deref())
                        .map_or(default_input_cap, |(rt, name)| {
                            rt.registry.activity_input_cap(name)
                        });
                    let (payload, truncated, bytes) =
                        project_heartbeat_details(Some(decoded), input_cap);
                    (payload, Some(truncated), bytes)
                });
            let input_omitted_for_budget = input_truncated.map(|_| false);
            // Regular (task-queue) activity last_failure (issue #773). It comes
            // from the task-row `error` column. `requeue_for_retry` sets that on
            // every RETRYABLE (backing-off) failure. That is the primary #773
            // case, which appends no `ActivityFailed` event. When the row has no
            // recorded error (never failed / external-handoff synthetic), it is
            // omitted (AC3). Decoded inline (issue #608) when the decoder is
            // active, folding into `decode_outcome` for the audit row.
            let last_failure = t.error.map(|raw| {
                let mut error = raw;
                if let Some(codecs) = decoder.as_ref() {
                    decode_outcome = decode_outcome.merged(decode_error_field(codecs, &mut error));
                }
                LastFailure {
                    error_type: "Error".to_string(),
                    error,
                    attempt: t.attempt,
                    non_retryable: false,
                    failed_at: None,
                    details: None,
                }
            });
            PendingActivity {
                activity_exec_id: t.id.to_string(),
                activity_name: t.activity_name.unwrap_or_default(),
                queue: t.queue_name,
                scheduled_at: t.scheduled_at,
                attempt: t.attempt,
                max_attempts: t.max_attempts,
                task_status,
                claimed_by_worker_id: t.worker_id,
                input,
                input_truncated,
                input_omitted_for_budget,
                input_bytes,
                last_heartbeat_at: t.last_heartbeat_at,
                heartbeat_details,
                heartbeat_details_truncated,
                heartbeat_details_omitted_for_budget: false,
                heartbeat_details_bytes,
                next_retry_at,
                schedule_to_start_deadline: t
                    .schedule_to_start
                    .map(|d| pending_activity_deadline(t.scheduled_at, d)),
                start_to_close_deadline: t
                    .started_at
                    .zip(t.start_to_close)
                    .map(|(s, d)| pending_activity_deadline(s, d)),
                heartbeat_deadline: t
                    .last_heartbeat_at
                    .zip(t.heartbeat_timeout)
                    .map(|(h, d)| pending_activity_deadline(h, d)),
                last_failure,
            }
        })
        .collect::<Vec<_>>();
    let handoff_filters = external_task::ExternalHandoffFilters {
        states: vec!["PENDING".to_string()],
        execution_id: Some(exec_id),
        limit: MAX_EXTERNAL_HANDOFF_LIMIT,
        ..external_task::ExternalHandoffFilters::default()
    };
    let external_handoff_rows = external_task::list_external_handoffs(&mut conn, &handoff_filters)
        .await
        .map_err(map_error)?;
    // External-handoff rows expose `task.activity_id` (the handoff PK) as
    // activity_exec_id, which is a different id-space from the task-queue PKs
    // used by task-queue activities. The `retry-now` endpoint operates on
    // task-queue PKs only; calling it with an external-handoff activity_id will
    // return 404 since no harvest_task_queue row matches.
    let external_pending = external_handoff_rows
        .iter()
        .map(|task| PendingActivity {
            activity_exec_id: task.activity_id.to_string(),
            activity_name: task.activity_name.clone(),
            queue: "external".to_string(),
            scheduled_at: task.created_at,
            attempt: 1,
            max_attempts: 1,
            task_status: task.state.clone(),
            claimed_by_worker_id: None,
            input: None,
            input_truncated: None,
            input_omitted_for_budget: None,
            input_bytes: None,
            last_heartbeat_at: None,
            heartbeat_details: None,
            heartbeat_details_truncated: false,
            heartbeat_details_omitted_for_budget: false,
            heartbeat_details_bytes: None,
            next_retry_at: None,
            schedule_to_start_deadline: None,
            start_to_close_deadline: Some(task.deadline_at),
            heartbeat_deadline: None,
            // External-handoff rows are a different id-space: the handoff PK is
            // surfaced as activity_exec_id. They carry no ActivityFailed events
            // keyed by a task-queue activity_id, so no failure joins here (#773).
            last_failure: None,
        })
        .collect::<Vec<_>>();
    let pending_external_handoffs = external_handoff_rows
        .into_iter()
        .map(ExternalHandoffResponse::from)
        .collect::<Vec<_>>();
    let mut pending_activities = pending_activities;
    pending_activities.extend(external_pending);
    // Bound the total checkpoint bytes returned across all pending activities so
    // a large fan-out cannot return roughly `count × cap` bytes (#503 review).
    // The per-response budget reuses the global activity-result cap.
    let checkpoints_truncated_for_budget =
        apply_checkpoint_response_budget(&mut pending_activities, default_heartbeat_cap);
    // Same cumulative bound for the decoded inputs (issue #608, PR #936),
    // reusing the global input cap as the per-response budget. Gated on the
    // decoder, so flag-off responses omit the field entirely. They stay
    // byte-identical to pre-#608 builds. With decoding off every `input` is
    // `None`, so there would be nothing to budget anyway.
    let inputs_truncated_for_budget = decoder
        .as_ref()
        .map(|_| apply_input_response_budget(&mut pending_activities, default_input_cap));
    let local_rows = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_uuid))
        .filter(harvest_events::event_type.eq_any([
            "LocalActivityScheduled",
            "LocalActivityCompleted",
            "LocalActivityFailed",
            "LocalActivityExhausted",
        ]))
        .order(harvest_events::event_id.asc())
        .select((
            harvest_events::event_type,
            harvest_events::event_data,
            harvest_events::timestamp,
        ))
        .load::<(String, serde_json::Value, SqlTimestamp)>(&mut conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .map(|(event_type, data, ts)| (event_type, data, ts.to_jiff()));
    let mut pending_local_activities =
        fold_pending_local_activities(local_rows, &failures_by_activity);
    // Decode each SURVIVING pending local activity's `last_failure` error
    // inline (issue #608), folding into `decode_outcome` for the audit row.
    // This runs here, not inside the fold's `LocalActivityScheduled` arm. A
    // later `LocalActivityCompleted`/`Exhausted` event can remove a pending
    // entry. A removed entry is not surfaced, so it is never decoded or
    // audited. Otherwise `decode_outcome` would get a spurious
    // `payload.decode_read` audit row for data that never left the handler
    // (PR #1022).
    if let Some(codecs) = decoder.as_ref() {
        for pla in &mut pending_local_activities {
            if let Some(failure) = pla.last_failure.as_mut() {
                decode_outcome =
                    decode_outcome.merged(decode_error_field(codecs, &mut failure.error));
            }
        }
    }
    let pending_timers = harvest_timers::table
        .filter(harvest_timers::workflow_exec_id.eq(exec_uuid))
        .filter(harvest_timers::fired.eq(false))
        .select((harvest_timers::timer_id, harvest_timers::fires_at))
        .load::<(String, SqlTimestamp)>(&mut conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .map(|(timer_id, fires_at)| PendingTimer {
            timer_id,
            name: None,
            created_at: None,
            fires_at: fires_at.to_jiff(),
        })
        .collect::<Vec<_>>();
    let buffered_signals = harvest_signals::table
        .filter(harvest_signals::workflow_exec_id.eq(exec_uuid))
        .filter(diesel::dsl::not(harvest_signals::consumed))
        .select((harvest_signals::signal_name, harvest_signals::received_at))
        .load::<(String, SqlTimestamp)>(&mut conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .fold(
            std::collections::BTreeMap::<String, (i64, jiff::Timestamp)>::new(),
            |mut acc, (name, ts)| {
                let ts = ts.to_jiff();
                acc.entry(name)
                    .and_modify(|entry| {
                        entry.0 += 1;
                        if ts < entry.1 {
                            entry.1 = ts;
                        }
                    })
                    .or_insert((1, ts));
                acc
            },
        )
        .into_iter()
        .map(
            |(signal_name, (buffered, oldest_received_at))| BufferedSignal {
                signal_name,
                buffered,
                oldest_received_at,
            },
        )
        .collect::<Vec<_>>();
    // Signal waiters are not directly materialized in a dedicated table today.
    // Avoid inferring waiters from generic workflow-task rows because parked
    // workflow tasks represent several suspension causes (timers, activities,
    // children, etc.) and would over-report signal waits.
    let pending_signals = Vec::new();
    let pending_child_workflows = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq(Some(exec_uuid)))
        .filter(harvest_workflow_executions::state.ne_all([
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
            "CONTINUED_AS_NEW",
            "TERMINATED",
        ]))
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::workflow_name,
            harvest_workflow_executions::state,
        ))
        .load::<(uuid::Uuid, String, String)>(&mut conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .map(
            |(child_exec_id, child_workflow_name, state)| PendingChildWorkflow {
                child_exec_id: child_exec_id.to_string(),
                child_workflow_name,
                state,
            },
        )
        .collect::<Vec<_>>();
    if decoder.is_some() {
        // One best-effort audit row per stack read that decoded ≥1 envelope
        // (issue #608); audit_decoded_read no-ops on an untouched outcome.
        let target = exec_id.to_string();
        // Reuse the handler's own (execution-shard) connection (PR #936 review).
        audit_decoded_read(
            &api_state,
            Some(&mut conn),
            &headers,
            TARGET_WORKFLOW,
            Some(&target),
            "GET /workflows/{id}/stack",
            // The row's own residence, not the id's origin (issue #1317).
            Some(ShardId::new(execution.shard_id)),
            decode_outcome,
            None,
        )
        .await;
    }
    Ok(Json(WorkflowStackResponse {
        exec_id: exec_id.to_string(),
        workflow_id: execution.workflow_id,
        workflow_name: execution.workflow_name,
        state: execution.state,
        is_terminal,
        pending_activities,
        pending_external_handoffs,
        pending_local_activities,
        pending_timers,
        pending_signals,
        buffered_signals,
        pending_child_workflows,
        checkpoints_truncated_for_budget,
        inputs_truncated_for_budget,
        last_event_id,
    }))
}

#[cfg(test)]
mod pending_activity_deadline_tests {
    use super::pending_activity_deadline;
    use jiff::{SignedDuration, Timestamp};

    #[test]
    fn a_deadline_past_the_jiff_range_saturates() {
        let now = Timestamp::constant(1_700_000_000, 0);
        let huge = SignedDuration::from_secs(400_000_000_000);
        assert_eq!(pending_activity_deadline(now, huge), Timestamp::MAX);
        assert_eq!(
            pending_activity_deadline(Timestamp::MAX, SignedDuration::from_secs(1)),
            Timestamp::MAX
        );
        assert_eq!(pending_activity_deadline(now, -huge), Timestamp::MIN);
        assert_eq!(
            pending_activity_deadline(now, SignedDuration::from_secs(30)),
            Timestamp::constant(1_700_000_030, 0)
        );
    }
}
