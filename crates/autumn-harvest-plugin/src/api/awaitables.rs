//! The workflow awaitables route.

use super::db_access::{db_conn_for_execution, load_execution};
use super::decode::undecodable_stored_payload;
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use super::workflow_detail::is_terminal_state;
use autumn_harvest::context::WorkflowContext;
use autumn_harvest::error::HarvestError;
use autumn_harvest::executor::{QueryReplayOutcome, drive_query_replay_async};
use autumn_harvest::schema::{harvest_task_queue, harvest_timers};
use autumn_harvest::types::ExecutionId;
use autumn_harvest::{WorkflowEvent, store};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::RunQueryDsl;

// ── Open-awaitables diagnostic (issue #615) ───────────────────────────────

/// Response of `GET /workflows/{id}/awaitables`.
#[derive(Debug, serde::Serialize)]
pub struct WorkflowAwaitablesResponse {
    /// The execution's id (echoed).
    pub execution_id: String,
    /// The business workflow id.
    pub workflow_id: String,
    /// The workflow type name.
    pub workflow_name: String,
    /// The execution's current state (echoed for terminal runs too).
    pub state: String,
    /// `true` when the execution is in a terminal state (empty awaitables).
    pub is_terminal: bool,
    /// How the wait-set was derived: `"replayed"` (all six categories
    /// observable), `"history_only"` (best-effort event-log scan — see
    /// `wait_set_reason`), or `"terminal"` (nothing to derive).
    pub wait_set: String,
    /// Why the wait-set degraded to `history_only`, when it did:
    /// `handler_not_registered`, `classic_dag`, `payload_decode_required`,
    /// `replay_reached_terminal`, `replay_timed_out`, `replay_panicked`, or
    /// `replay_diverged`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_set_reason: Option<String>,
    /// The open awaitables, bounded per category (see `category_cap`).
    pub awaitables: Vec<autumn_harvest::awaitables::Awaitable>,
    /// `true` when any category overflowed `category_cap`.
    pub truncated: bool,
    /// The categories that overflowed (first-N kept per category).
    pub truncated_kinds: Vec<autumn_harvest::awaitables::AwaitableKind>,
    /// The per-category bound that was applied.
    pub category_cap: usize,
}

/// Builds the open-awaitables report for one execution (issue #615).
///
/// It loads the recorded history from the owning shard. It replays it
/// read-only to the current suspension point (the #612 `drive_query_replay`
/// machinery). It projects the drained pending-command buffer into a bounded,
/// payload-free awaitables list. That buffer is the authoritative "what is
/// this run parked on" set. It includes awaited-but-unsent signals and
/// `await_condition` parks that no side table can see.
///
/// Shared by the HTTP handler and the Vantage UI blocked-on panel so the two
/// can never disagree.
///
/// Degradation contract: this triage endpoint degrades, it does not error.
/// These cases fall back to a best-effort history-only scan:
///
/// - An unregistered handler or a classic DAG run.
/// - An encrypted history (identity-codec `UnknownPayloadCodec`).
/// - A replay that times out, panics, or reaches terminal on a non-terminal run.
///
/// `wait_set_reason` names the case.
///
/// Read-only by construction: no events appended, no state mutated, no audit
/// row (classified `RouteClass::ReadOnly`). Shard-local via
/// `db_conn_for_execution` — no cross-shard fan-out. The connection is dropped
/// before user code is driven (the #612 pool-slot discipline).
#[allow(clippy::too_many_lines)]
pub async fn build_awaitables_report(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> Result<WorkflowAwaitablesResponse, AutumnError> {
    use autumn_harvest::awaitables::{AWAITABLE_CATEGORY_CAP, WaitSetInput, project_awaitables};

    let runtime = api_state.runtime().map_err(map_error)?;
    let mut conn = db_conn_for_execution(api_state, exec_id).await?;
    let mut execution = match load_execution(&mut conn, exec_id).await {
        Ok(execution) => execution,
        Err(HarvestError::NotFound(_)) => {
            return Err(AutumnError::not_found_msg(format!(
                "workflow execution {exec_id} not found \
                 (classic DAG runs are not on the execution path)"
            )));
        }
        Err(err) => return Err(map_error(err)),
    };

    // AC (issue #615): a terminal execution returns an EMPTY awaitables list
    // with the terminal state echoed — HTTP 200, never an error. Nothing is
    // loaded or replayed.
    if is_terminal_state(&execution.state) {
        return Ok(WorkflowAwaitablesResponse {
            execution_id: exec_id.to_string(),
            workflow_id: execution.workflow_id,
            workflow_name: execution.workflow_name,
            state: execution.state,
            is_terminal: true,
            wait_set: "terminal".to_string(),
            wait_set_reason: None,
            awaitables: Vec::new(),
            truncated: false,
            truncated_kinds: Vec::new(),
            category_cap: AWAITABLE_CATEGORY_CAP,
        });
    }

    // Raw timestamped rows: the SINGLE full-history load. They feed the
    // projection's `since`/`deadline` metadata index. Re-derived in memory
    // below, they also feed the replay drive's event history. So the endpoint
    // never reads `harvest_events` twice. Payload fields ride along as opaque
    // Values (codec envelopes included) and are never read here. So this load
    // cannot fail on an encrypted deployment.
    let rows = store::load_history_with_timestamps(&mut conn, exec_id)
        .await
        .map_err(map_error)?;

    // Task-row deadline enrichment for open activity awaitables: the earliest
    // of the cross-retry `schedule_to_close_at` (#378) and the current
    // attempt's start-to-close deadline (`started_at + start_to_close`).
    // Best-effort: this query only *enriches* activity awaitables with a
    // deadline. Its failure degrades to no-deadline rather than failing the
    // whole triage report.
    let activity_deadlines: std::collections::HashMap<String, jiff::Timestamp> =
        harvest_task_queue::table
            .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
            .filter(harvest_task_queue::task_type.eq("activity"))
            // Open task-row states: backoff is PENDING with a future
            // scheduled_at, and claimed work is RUNNING. The task-queue
            // vocabulary has no other non-terminal states.
            .filter(harvest_task_queue::state.eq_any(["PENDING", "RUNNING"]))
            .select(autumn_harvest::models::TaskQueueItem::as_select())
            .load::<autumn_harvest::models::TaskQueueItem>(&mut conn)
            .await
            .map_err(|err| {
                tracing::warn!(
                    execution_id = %exec_id,
                    error = %err,
                    "awaitables: task-row deadline enrichment failed; serving without deadlines"
                );
            })
            .unwrap_or_default()
            .into_iter()
            .filter_map(|task| {
                let activity_id = task.activity_id?;
                let start_to_close_deadline = match (task.started_at, task.start_to_close) {
                    (Some(started), Some(stc)) => started.checked_add(stc).ok(),
                    _ => None,
                };
                let deadline = match (task.schedule_to_close_at, start_to_close_deadline) {
                    (Some(cross_retry), Some(attempt)) => Some(cross_retry.min(attempt)),
                    (cross_retry, attempt) => cross_retry.or(attempt),
                };
                deadline.map(|deadline| (activity_id.to_string(), deadline))
            })
            .collect();

    // Live unfired timer ids for the history-only fire-eligibility filter. A
    // history-only scan reports every unclosed `TimerStarted`. But a
    // cancellable `ctx.start_timer` arm (issue #768,
    // `ArmTimer { for_await: false }`) records a `TimerStarted` with NO
    // `harvest_timers` row. It cannot fire until `await_fire()`. The live
    // table is the authoritative fire-eligibility signal. It reaches the
    // projection through `WaitSetInput::HistoryOnly { fire_eligible_timers }`
    // below. So dormant arms are dropped BEFORE the per-category cap, and
    // never crowd out a fire-eligible timer beyond the cap position. The
    // replayed projection does not use it: it excludes dormant arms by
    // construction. Best-effort: on failure the filter is skipped (`None`, a
    // dormant arm may be over-reported) rather than failing the whole triage
    // report.
    let fire_eligible_timer_ids: Option<std::collections::HashSet<String>> = harvest_timers::table
        .filter(harvest_timers::workflow_exec_id.eq(exec_id.as_uuid()))
        .filter(harvest_timers::fired.eq(false))
        .select(harvest_timers::timer_id)
        .load::<String>(&mut conn)
        .await
        .map_err(|err| {
            tracing::warn!(
                execution_id = %exec_id,
                error = %err,
                "awaitables: live-timer read failed; not filtering dormant timer arms"
            );
        })
        .ok()
        .map(|ids| ids.into_iter().collect());

    // No further DB reads: release the pool slot before any payload-store
    // fetch or user-code drive below. This widens the #612 pool-slot
    // discipline, since offload inflation is network I/O too.
    drop(conn);

    let workflow = runtime.registry.workflows.get(&execution.workflow_name);
    let (wait_set, wait_set_reason, mut projection) = if let Some(workflow) = workflow {
        // Derive the replay-fidelity event history IN MEMORY from the rows
        // already loaded. Re-serialize each event (lossless, since payload
        // fields are opaque Values) and inflate offloaded payloads (#524).
        // Decode codec envelopes with the runtime-mirrored registry (#608), so
        // an encrypted deployment still gets the full replayed wait-set.
        // The real codecs here are deliberate and need no #608 read-decode
        // opt-in or audit row. Decoded plaintext only feeds the replay drive,
        // exactly as every live worker cycle does. The response is
        // payload-free by construction, so nothing decoded is ever surfaced.
        // ANY failure in this pass, such as an unknown codec id, a blob-store
        // outage or a checksum mismatch, degrades to the history-only scan.
        // That scan needs no payloads. This is a triage endpoint, so it does
        // not error.
        let offloader = runtime.registry.payload_offloader();
        let codecs = api_state.payload_codecs();
        let mut events = Vec::with_capacity(rows.len());
        let mut decode_failed = false;
        for (_, event) in &rows {
            let inflated = match serde_json::to_value(event) {
                Ok(mut value) => {
                    if let Some(offloader) = offloader {
                        match offloader.inflate_event_value(&mut value).await {
                            Ok(()) => {}
                            Err(err) => {
                                tracing::warn!(
                                    execution_id = %exec_id,
                                    error = %err,
                                    "awaitables: payload inflate failed; degrading to history-only"
                                );
                                decode_failed = true;
                                break;
                            }
                        }
                    }
                    codecs.decode_event(value)
                }
                Err(err) => Err(HarvestError::from(err)),
            };
            match inflated {
                Ok(event) => events.push(event),
                Err(err) => {
                    tracing::warn!(
                        execution_id = %exec_id,
                        error = %err,
                        "awaitables: payload decode failed; degrading to history-only"
                    );
                    decode_failed = true;
                    break;
                }
            }
        }

        // The headers decode with the same registry as the history. A cell
        // that does not decode degrades the report the same way (issue #2043).
        let decoded_headers = codecs.decode_headers_opt(execution.context_headers.as_ref());
        if decoded_headers.is_err() {
            decode_failed = true;
        }
        if decode_failed {
            (
                "history_only",
                Some("payload_decode_required"),
                project_awaitables(
                    &rows,
                    WaitSetInput::HistoryOnly {
                        fire_eligible_timers: fire_eligible_timer_ids.as_ref(),
                    },
                    AWAITABLE_CATEGORY_CAP,
                ),
            )
        } else {
            // Thread the same execution-row values hydrate_ctx_for_query
            // threads (issues #772/#698/#481) so a deadline-aware /
            // parent-aware / identity-reading / header-branching workflow
            // replays cleanly instead of spuriously degrading.
            let context_headers = decoded_headers.unwrap_or_default();
            let ctx = WorkflowContext::for_replay_with_state_and_history_policy(
                exec_id,
                events,
                runtime.registry.shared_state(),
                runtime.registry.history_policy(),
            )
            .with_execution_timeout(execution.execution_timeout)
            .with_deadline(execution.deadline_at)
            .with_parent_execution_id(execution.parent_id.map(ExecutionId::from_uuid))
            // Issue #2082: the replay needs the row's start source.
            .with_start_provenance(autumn_harvest::types::StartProvenance::from_row(
                execution.start_source.as_deref(),
                execution.continued_from_exec_id,
            ))
            .with_workflow_name(execution.workflow_name.clone())
            .with_workflow_id(execution.workflow_id.clone())
            .with_context_headers(context_headers);
            // Worker-fidelity (replay review): register declarative
            // query/update handlers BEFORE the drive, exactly as the live
            // worker does (worker.rs `dq`/`du` filter → executor
            // registration). Without the update handlers, replaying an
            // admitted-but-unresolved update pushes a synthetic
            // `RecordUpdateResult(Err(handler not found))`, which would make
            // the projection drop the pending update from the wait-set.
            for h in runtime
                .registry
                .query_handlers
                .iter()
                .filter(|h| h.workflow == execution.workflow_name)
            {
                ctx.register_declarative_query_handler(h);
            }
            for h in runtime
                .registry
                .update_handlers
                .iter()
                .filter(|h| h.workflow == execution.workflow_name)
            {
                ctx.register_declarative_update_handler(h);
            }
            // The replayed handler gets the plaintext input (issue #1979).
            let input = api_state
                .payload_codecs()
                .decode_column(&std::mem::take(&mut execution.input))
                .map_err(|_| map_error(undecodable_stored_payload()))?;
            let outcome =
                drive_query_replay_async(&ctx, workflow.handler, input, api_state.query_timeout())
                    .await;
            classify_replayed_wait_set(&ctx, outcome, &rows, fire_eligible_timer_ids.as_ref())
        }
    } else {
        let reason = if runtime.is_registered_dag(&execution.workflow_name) {
            "classic_dag"
        } else {
            "handler_not_registered"
        };
        (
            "history_only",
            Some(reason),
            project_awaitables(
                &rows,
                WaitSetInput::HistoryOnly {
                    fire_eligible_timers: fire_eligible_timer_ids.as_ref(),
                },
                AWAITABLE_CATEGORY_CAP,
            ),
        )
    };

    enrich_activity_deadlines(&mut projection, &activity_deadlines);

    Ok(WorkflowAwaitablesResponse {
        execution_id: exec_id.to_string(),
        workflow_id: execution.workflow_id,
        workflow_name: execution.workflow_name,
        state: execution.state,
        is_terminal: false,
        wait_set: wait_set.to_string(),
        wait_set_reason: wait_set_reason.map(str::to_string),
        awaitables: projection.awaitables,
        truncated: projection.truncated,
        truncated_kinds: projection.truncated_kinds,
        category_cap: projection.category_cap,
    })
}

/// The wait-set of a replay that ran to `outcome` (issue #615).
///
/// A clean suspension serves the drained commands. Any other outcome
/// degrades to the history-only scan, and the reason names why. The
/// Postgres and the SQLite report (issue #2468) both call it.
pub fn classify_replayed_wait_set(
    ctx: &WorkflowContext,
    outcome: QueryReplayOutcome,
    rows: &[(jiff::Timestamp, WorkflowEvent)],
    fire_eligible_timer_ids: Option<&std::collections::HashSet<String>>,
) -> (
    &'static str,
    Option<&'static str>,
    autumn_harvest::awaitables::AwaitablesProjection,
) {
    use autumn_harvest::awaitables::{AWAITABLE_CATEGORY_CAP, WaitSetInput, project_awaitables};
    match outcome {
        // A deferred non-determinism error means an infallible primitive
        // (`system_now`/`new_uuid`/`random_*`) absorbed a divergence and
        // parked anyway. The suspension point and its drained commands are
        // then NOT trustworthy. Degrade to the history-only scan rather than
        // serve a wait-set derived from diverged code. A broader
        // unconsumed-history drift check is deliberately NOT applied: a
        // delivered-but-not-yet-awaited signal legitimately leaves
        // unconsumed history on a healthy parked run.
        QueryReplayOutcome::Suspended if ctx.take_deferred_nd_error().is_some() => (
            "history_only",
            Some("replay_diverged"),
            project_awaitables(
                rows,
                WaitSetInput::HistoryOnly {
                    fire_eligible_timers: fire_eligible_timer_ids,
                },
                AWAITABLE_CATEGORY_CAP,
            ),
        ),
        QueryReplayOutcome::Suspended => {
            // The drained command buffer at the suspension point IS
            // the open wait-set — the six #615 categories.
            let commands = ctx.drain_commands();
            (
                "replayed",
                None,
                project_awaitables(
                    rows,
                    WaitSetInput::Replayed {
                        commands: &commands,
                    },
                    AWAITABLE_CATEGORY_CAP,
                ),
            )
        }
        // A NON-terminal execution whose replay reaches Poll::Ready is in one
        // of two cases. Either it is about to complete, and the worker has not
        // persisted the terminal yet. Or it has diverged from its recorded
        // history (code drift / nd-block). Either way the drained command set
        // is not a trustworthy wait-set.
        QueryReplayOutcome::ReachedTerminal => (
            "history_only",
            Some("replay_reached_terminal"),
            project_awaitables(
                rows,
                WaitSetInput::HistoryOnly {
                    fire_eligible_timers: fire_eligible_timer_ids,
                },
                AWAITABLE_CATEGORY_CAP,
            ),
        ),
        QueryReplayOutcome::TimedOut => (
            "history_only",
            Some("replay_timed_out"),
            project_awaitables(
                rows,
                WaitSetInput::HistoryOnly {
                    fire_eligible_timers: fire_eligible_timer_ids,
                },
                AWAITABLE_CATEGORY_CAP,
            ),
        ),
        QueryReplayOutcome::Panicked => (
            "history_only",
            Some("replay_panicked"),
            project_awaitables(
                rows,
                WaitSetInput::HistoryOnly {
                    fire_eligible_timers: fire_eligible_timer_ids,
                },
                AWAITABLE_CATEGORY_CAP,
            ),
        ),
    }
}

/// Give each open activity awaitable its task deadline, when the projection
/// derived none. Timers and handoffs carry their own.
pub fn enrich_activity_deadlines(
    projection: &mut autumn_harvest::awaitables::AwaitablesProjection,
    activity_deadlines: &std::collections::HashMap<String, jiff::Timestamp>,
) {
    for awaitable in &mut projection.awaitables {
        if awaitable.kind == autumn_harvest::awaitables::AwaitableKind::Activity
            && awaitable.deadline.is_none()
            && let Some(deadline) = awaitable
                .id
                .as_ref()
                .and_then(|id| activity_deadlines.get(id))
        {
            awaitable.deadline = Some(*deadline);
        }
    }
}

/// `GET /workflows/{id}/awaitables` — enumerate what the execution is parked on.
///
/// Read-only open-awaitables diagnostic (issue #615). It replays recorded
/// history to the current suspension point. It names every open awaitable
/// across six categories: pending activities, unfired timers,
/// awaited-but-unfulfilled signals, pending child workflows, unresolved
/// `await_condition` parks and pending updates. Admin-gated (`require_admin`),
/// same posture as the eligibility endpoints. Payload-free: names/ids/timestamps
/// only, so read-path payload decoding (issue #608) is deliberately skipped.
pub(super) async fn get_workflow_awaitables(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
) -> Result<Json<WorkflowAwaitablesResponse>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let report = build_awaitables_report(&api_state, exec_id).await?;
    Ok(Json(report))
}
