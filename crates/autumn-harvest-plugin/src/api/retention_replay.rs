//! Retention, replay canary and replay diagnosis routes.

use super::audit_list::audit_context;
use super::db_access::{acquire_conn, db_conn_for_execution, load_execution};
use super::decode::{audit_decoded_read, extension_session, read_path_decoder};
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::state::{HarvestApiRuntime, HarvestApiState};
use super::workflow_bodies::BasicAck;
use super::workflow_detail::is_terminal_state;
use autumn_harvest::audit::{
    self, OP_RETENTION_RUN_NOW, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_RETENTION, TARGET_WORKFLOW,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::executor::history_reached_terminal_seal;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::retention::{RetentionMonitor, RetentionStatus};
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::{erase, store};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::Path;
use axum::{Extension, Json};

/// The body of `GET /admin/retention`.
///
/// `placed_elsewhere` is in the body only when it is `true`. So every other body is the plain
/// `RetentionStatus`.
#[derive(serde::Serialize)]
pub(super) struct RetentionStatusBody {
    #[serde(flatten)]
    status: RetentionStatus,
    /// Retention is on, but this process does not run the janitor. An
    /// empty `per_shard` then means "not here", not "idle".
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    placed_elsewhere: bool,
}

pub(super) async fn retention_status(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<RetentionStatusBody>, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let status = runtime.retention.monitor.as_ref().map_or_else(
        || RetentionStatus {
            config: runtime.retention.config.clone(),
            per_shard: Vec::new(),
        },
        RetentionMonitor::snapshot,
    );
    Ok(Json(RetentionStatusBody {
        status,
        placed_elsewhere: runtime.retention.placed_elsewhere,
    }))
}

/// The 503 of `run-now` on a process with no placed janitor.
const RETENTION_PLACED_ELSEWHERE_MESSAGE: &str = "retention run-now unavailable: this \
     process does not run the retention janitor. Set harvest.retention.run_on = \"all\" to run \
     retention here";

pub(super) async fn retention_run_now(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
) -> Result<Json<BasicAck>, AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /admin/retention/run-now";

    let runtime = api_state.runtime().map_err(map_error)?;
    let Some(trigger) = runtime.retention.trigger.as_ref() else {
        let (summary, message) = if runtime.retention.placed_elsewhere {
            (
                "retention not placed on this process",
                RETENTION_PLACED_ELSEWHERE_MESSAGE,
            )
        } else {
            (
                "no local retention runtime owner",
                "retention run-now unavailable: no local retention runtime owner",
            )
        };
        if let Ok(pool) = api_state.storage_pool()
            && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
        {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_RETENTION_RUN_NOW,
                target_type: TARGET_RETENTION,
                target_id: None,
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(summary),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
        return Err(AutumnError::service_unavailable_msg(message));
    };

    let send_result = trigger.try_send(());

    let pool = api_state.storage_pool().map_err(map_error)?;
    if send_result.is_ok() {
        let mut conn = acquire_conn(pool.default_pool()).await?;
        let ar = NewAuditRecord {
            actor: &actor,
            operation: OP_RETENTION_RUN_NOW,
            target_type: TARGET_RETENTION,
            target_id: None,
            route_or_command: route,
            request_id: request_id.as_deref(),
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: None,
            source: &source,
        };
        audit::insert_audit(&mut conn, &ar)
            .await
            .map_err(map_error)?;
    } else if let Err(ref e) = send_result {
        let err_str = e.to_string();
        if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_RETENTION_RUN_NOW,
                target_type: TARGET_RETENTION,
                target_id: None,
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
        }
    }

    send_result.map_err(|error| {
        AutumnError::service_unavailable_msg(format!(
            "retention run-now unavailable: failed to enqueue trigger ({error})"
        ))
    })?;
    Ok(Json(BasicAck { ok: true }))
}

/// The build id **this process** is configured with, for the two in-process replay gates.
///
/// The deploy replay canary and the replay-diagnosis endpoint run inside the
/// deployed candidate. They ask what *the currently deployed code* does with a
/// recorded history. So the replay context must report the same
/// [`WorkerConfig::build_id`] that the live worker puts on span metadata. The
/// execution's recorded `assigned_build_id` would replay the branch the **old**
/// build took. That is exactly the blind spot these gates exist to remove.
///
/// Returns `None` when no snapshot was captured (a runtime booted without the
/// `with_effective_config` seam). Also returns `None` when the configured build
/// id is empty, the default for a deployment without build routing. In both
/// cases `ctx.build_id()` reports `None`, matching the live worker.
fn running_build_id(runtime: &HarvestApiRuntime) -> Option<String> {
    normalize_running_build_id(runtime.effective_config().map(|view| view.worker.build_id))
}

/// The pure half of [`running_build_id`]: an absent snapshot **or** an empty
/// configured build id both resolve to `None`.
///
/// Split out so the rule is unit-testable without a full [`HarvestApiRuntime`],
/// which needs eight collaborators. Empty is the default for a deployment
/// without build routing, and the live worker then reports no build. `Some("")`
/// would make the gate replay under a build id that no worker reports.
pub(super) fn normalize_running_build_id(configured: Option<String>) -> Option<String> {
    configured.filter(|build_id| !build_id.is_empty())
}

/// The audit status and summary of one replay canary request.
///
/// Both backends write this row, so an operator reads one audit shape. A
/// `fail` verdict or an error writes `failed`.
pub fn replay_canary_audit(
    outcome: Result<&autumn_harvest::testing::ReplayCanaryReport, &str>,
) -> (&'static str, String) {
    use autumn_harvest::audit::{STATUS_FAILED, STATUS_SUCCEEDED};
    match outcome {
        Ok(report) => {
            let summary = format!(
                "verdict={:?}, sampled={}, succeeded={}, failed={}, truncated={}",
                report.verdict,
                report.sampled,
                report.replay_succeeded,
                report.replay_failed,
                report.truncated
            );
            let status = if report.verdict == autumn_harvest::testing::CanaryVerdict::Fail {
                STATUS_FAILED
            } else {
                STATUS_SUCCEEDED
            };
            (status, summary)
        }
        Err(error) => (STATUS_FAILED, error.to_owned()),
    }
}

pub(super) async fn run_replay_canary_handler(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Json(options): Json<autumn_harvest::testing::canary::ReplayCanaryOptions>,
) -> Result<Json<autumn_harvest::testing::ReplayCanaryReport>, AutumnError> {
    use autumn_harvest::audit::{OP_WORKFLOW_REPLAY_CANARY, TARGET_WORKFLOW, insert_audit};
    use autumn_harvest::testing::WorkflowReplayer;

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /admin/workflows/replay-canary";

    let pool = api_state.storage_pool().map_err(map_error)?;
    let runtime = api_state.runtime().map_err(map_error)?;

    // Thread the runtime's shared state, like the single-execution replay-diagnosis route below. A
    // workflow can read typed shared state during replay, as `ctx.state::<BusinessCalendars>()`
    // does. Without this it sees an empty map and fails a prologue guard. The canary would then
    // report `workflow_failed` for code that replays cleanly on every real worker.
    let mut replayer = WorkflowReplayer::new().with_shared_state(runtime.registry().shared_state());
    // Thread this process's own configured build id. The canary runs *inside* the deployed
    // candidate, so `WorkerConfig::build_id` here IS the candidate build. The live worker reports
    // that same value through span metadata, never the execution's recorded `assigned_build_id`.
    // Without it, `ctx.build_id()` is `None` during the canary. A candidate-only branch such as `if
    // ctx.build_id() == Some("v2")` is then unreachable, and the historical path replays clean. The
    // canary reports success for code that diverges the moment it takes traffic.
    if let Some(build_id) = running_build_id(&runtime) {
        replayer = replayer.with_build_id(build_id);
    }
    for (name, info) in &runtime.registry().workflows {
        replayer = replayer.register_fn(name.clone(), info.handler);
    }
    // A run replays under the history policy and the codecs of the live
    // worker. A classic DAG run has no handler, so no replay can match it.
    replayer = replayer
        .with_history_policy(runtime.registry().history_policy())
        .with_payload_codecs(runtime.registry().payload_codecs().clone())
        .skip_canary_workflows(runtime.registered_dag_names().iter().cloned());

    let result = replayer
        .run_canary(pool.sharded_pool(), options.clone())
        .await;

    let mut audit_conn = acquire_conn(pool.default_pool()).await?;

    match result {
        Ok(report) => {
            let (status, summary) = replay_canary_audit(Ok(&report));
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_REPLAY_CANARY,
                target_type: TARGET_WORKFLOW,
                target_id: None,
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status,
                error_summary: Some(&summary),
                shard_id: None,
                source: &source,
            };
            let _ = insert_audit(&mut audit_conn, &ar).await;
            Ok(Json(report))
        }
        Err(e) => {
            let error_str = e.to_string();
            let (status, summary) = replay_canary_audit(Err(&error_str));
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_REPLAY_CANARY,
                target_type: TARGET_WORKFLOW,
                target_id: None,
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status,
                error_summary: Some(&summary),
                shard_id: None,
                source: &source,
            };
            let _ = insert_audit(&mut audit_conn, &ar).await;
            Err(map_error(e))
        }
    }
}

/// `POST /workflows/{id}/replay-diagnosis` — read-only, single-execution replay diagnosis.
///
/// Loads ONE execution's recorded history from its owning shard. Replays it against the currently
/// registered `#[workflow]` handler via
/// [`WorkflowReplayer`](autumn_harvest::testing::WorkflowReplayer). Returns a structured verdict:
/// clean, diverged, `workflow_failed`, `not_registered` or `not_replayable_dag`. It tells an
/// operator whether this run will diverge, or did, under the code deployed right now. The
/// non-determinism-block incident signal raises that question fleet-wide. This route scopes it to
/// one execution. The headline use is a PAUSED or nd-blocked RUNNING run. A terminal FAILED run
/// also qualifies, for retroactive forensics. The `divergence` object mirrors the block diagnostic
/// vocabulary (`kind` / `event_index` / `expected` / `actual`). An operator can compare it directly
/// against a blocked run's `search_attrs`.
///
/// Status contract:
///   * `200` — a structured verdict for EVERY reachable diagnosis, including the
///     two "not replayable on this node" verdicts. The diagnosis, not the
///     HTTP status, carries the answer.
///   * `400` — malformed execution id.
///   * `404` — unknown execution.
///   * `408` — replay exceeded the bounded budget (`WorkerConfig::query_timeout`).
///     The `query_timeout` bound applies to async-yielding replays. A workflow
///     function that busy-loops synchronously without ever `.await`-ing is out
///     of scope, as for the live executor. A large but healthy history is
///     not at risk. The executor suspends only when the handler is pending on
///     a parked Harvest future. It never cuts off a CPU-bound
///     replay that consumes recorded events. A completed history therefore
///     replays to its verdict, bounded only by this outer `query_timeout`. That
///     gives ample headroom for the ~<200 ms/10k-event replay budget.
///   * `410` — history unavailable. Either a terminal execution has an
///     incomplete recorded history, or its payloads were PII-erased.
///     Retention pruning, or a release on reset, can truncate a history before
///     its terminal seal. Both cases would yield a misleading verdict. So they
///     are refused, mirroring the terminal-query path.
///
/// Read-only: the DB connection is dropped before user code runs. The replay is pure and in memory.
/// It appends no events and changes no workflow state. The one write is the audit row of
/// [`audit_decoded_read`]. That row is written only when read-path decoding decodes a codec
/// envelope.
#[allow(clippy::too_many_lines)]
pub(super) async fn replay_diagnosis(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    // Gates and audits read-path codec decoding of this execution's payloads (see the load block
    // below).
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> Result<Json<crate::replay_diagnosis::ReplayDiagnosisResponse>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let runtime = api_state.runtime().map_err(map_error)?;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;

    let execution = match load_execution(&mut conn, exec_id).await {
        Ok(e) => e,
        Err(HarvestError::NotFound(_)) => {
            return Err(AutumnError::not_found_msg(format!(
                "workflow execution {exec_id} not found"
            )));
        }
        Err(err) => return Err(map_error(err)),
    };

    let workflow_name = execution.workflow_name.clone();
    let state = execution.state.clone();

    // 410 — a PII-erased terminal execution replays structurally, but over `{"_harvest_erased":
    // true}` payload tombstones. Any verdict would use scrubbed inputs and mislead. Erasure is
    // terminal-only and always tombstones the row's own `input` column, so this O(1) check is
    // authoritative. Mirrors hydrate_ctx_for_query.
    if is_terminal_state(&execution.state) && erase::execution_input_is_erased(&execution.input) {
        return Err(map_error(HarvestError::HistoryUnavailable {
            exec_id,
            reason: "payloads erased".to_string(),
        }));
    }

    // Registration pre-check, BEFORE loading history / replaying. A workflow type not registered on
    // this node has no handler to replay against. A classic (non-unified) DAG is not on the replay
    // path. Both are 200 verdicts ("this node cannot answer"), never errors.
    if !runtime
        .registry
        .workflows
        .contains_key(&execution.workflow_name)
    {
        if runtime.is_registered_dag(&execution.workflow_name) {
            return Ok(Json(crate::replay_diagnosis::not_replayable_dag_response(
                exec_id,
                workflow_name,
                state,
            )));
        }
        return Ok(Json(crate::replay_diagnosis::not_registered_response(
            exec_id,
            workflow_name,
            state,
        )));
    }

    // The registered handler to replay against.
    #[expect(
        clippy::expect_used,
        reason = "the check above returns early for an unregistered workflow"
    )]
    let handler = runtime
        .registry
        .workflows
        .get(&execution.workflow_name)
        .expect("workflow presence just checked above")
        .handler;

    // Load the recorded history as the live worker loads it for replay. Codec-decode payloads and
    // inflate offloaded payloads via the registry's offloader. An encrypted or offloaded history
    // then replays faithfully. It does not hard-error on ciphertext or false-diverge on an offload
    // reference envelope. Then DROP the DB connection before driving user code. WorkflowReplayer
    // needs no DB. Holding a pool slot for the whole replay would starve other management and
    // worker DB operations (the pool-slot discipline).
    //
    // Read-path decode gate: decoding is gated behind the deployment opt-in
    // (`decode_payloads_on_read`) and admin. That is the exact `read_path_decoder` predicate of
    // every other read surface. An ungated decode would surface encrypted payloads via
    // `failure.error`, `divergence.expected` and `divergence.actual` with the decode gate OFF. It
    // would also skip the required `payload.decode_read` audit row. This route is already
    // admin-gated (`require_admin`), so in practice the gate is the `decode_payloads_on_read` flag.
    // Offload inflation is not gated: it is a storage indirection, not decryption. Both branches
    // keep it, so an offloaded history replays faithfully regardless of the decode gate. That
    // matches the closest replay-driving sibling.
    //
    // Design choice: build a HistorySnapshot from the loaded execution row and this history, and
    // replay via `replay_canary_snapshot` (drop-first). `WorkflowReplayer::replay_from_db` instead
    // reloads history and meta and holds its connection across the whole replay. Both are correct.
    // Drop-first keeps the pool slot free for the bounded replay duration.
    let offloader = runtime.registry.payload_offloader();
    // Decode ON (deployment opt-in + admin): decode with the runtime's real
    // codecs as the live worker does. Write the audit row when ≥1 codec envelope
    // was decoded. `load_history_inflated` strict-decodes, matching the worker's
    // replay fidelity. The audit count comes from a lossy scan of the raw stored
    // payloads and never feeds the replay. Offloaded-then-encrypted payloads
    // (PayloadStore and a non-identity codec both configured) are not inflated
    // for the count. So the audit counts inline-encrypted envelopes only. This
    // rare edge under-counts and never leaks.
    let decode_codecs = read_path_decoder(&api_state, extension_session(maybe_session)).await;
    let history = if let Some(codecs) = decode_codecs.as_ref() {
        let history = store::load_history_inflated(&mut conn, exec_id, codecs, offloader)
            .await
            .map_err(map_error)?;
        let mut outcome = LossyDecodeOutcome::default();
        if let Ok(raw) = store::load_history_undecoded(&mut conn, exec_id).await {
            for event in &raw.events {
                if let Ok(mut value) = serde_json::to_value(event) {
                    outcome = outcome.merged(codecs.decode_value_lossy(&mut value));
                }
            }
        }
        // The replay below decodes the header cell too. The audit counts it, so a run whose
        // payloads are all offloaded still leaves a record.
        if let Some(cell) = execution.context_headers.as_ref() {
            let mut cell = cell.clone();
            outcome = outcome.merged(codecs.decode_value_lossy(&mut cell));
        }
        let target = exec_id.to_string();
        // Reuse the handler's own (execution-shard) connection, like the history-export audit. A
        // second pool acquire while it is live can stall a size-1 pool.
        audit_decoded_read(
            &api_state,
            Some(&mut conn),
            &headers,
            TARGET_WORKFLOW,
            Some(&target),
            "POST /workflows/{id}/replay-diagnosis",
            // The row's own residence, not the id's origin.
            Some(ShardId::new(execution.shard_id)),
            outcome,
            None,
        )
        .await;
        drop(conn);
        history
    } else {
        // Decode OFF (or non-admin): do NOT codec-decode. Load with the identity codec, which still
        // inflates offloaded refs. An identity-codec deployment has no envelopes, so the result is
        // the same as a full decode. On a non-identity deployment the identity decode hard-errors
        // `UnknownPayloadCodec` on the first encrypted envelope. Map that to an HONEST 410 via
        // `HistoryUnavailable`, the endpoint's existing "history not diagnosable" contract. Never
        // leak ciphertext into the verdict, false-diverge, or return 503. The operator must enable
        // read-path decoding (admin) to diagnose an encrypted execution.
        let identity = PayloadCodecs::default();
        match store::load_history_inflated(&mut conn, exec_id, &identity, offloader).await {
            Ok(history) => {
                drop(conn);
                history
            }
            Err(HarvestError::UnknownPayloadCodec { .. }) => {
                return Err(map_error(HarvestError::HistoryUnavailable {
                    exec_id,
                    reason: "payload decoding is required to diagnose this execution; \
                             enable decode-on-read (admin)"
                        .to_string(),
                }));
            }
            Err(error) => return Err(map_error(error)),
        }
    };

    // Whether the recorded history reached its terminal seal. The sealed-mid-await reclassification
    // below needs it. Compute it before `history.events` moves into the snapshot.
    let history_reached_seal = history_reached_terminal_seal(&history.events);
    let terminal_state = is_terminal_state(&state);

    // 410 — a TERMINAL execution whose recorded event rows end BEFORE the terminal lifecycle event
    // (pruned by retention, released on reset, or otherwise incomplete). Such a prefix-only history
    // replays to a frontier suspension, which canary treats as `clean`. That falsely implies "no
    // divergence, safe to rule out" for a run whose real seal is no longer visible. Refuse it, as
    // the sibling terminal-query path does, and serve no misleading verdict. There
    // `classify_terminal_query` maps a terminal execution with no seal to `HistoryUnavailable`.
    //
    // Gate ONLY terminal executions. A seal-less prefix is the NORMAL shape of a
    // healthy in-flight RUNNING/PAUSED/SUSPENDED run, the endpoint's headline
    // case. Those runs still proceed to the canary replay and report
    // `clean`/`diverged`. This check runs after the O(1) erased-guard, which
    // already 410s the terminal-erased subset before history loads. So it
    // catches the remaining truncated-but-not-erased terminal histories.
    if terminal_state && !history_reached_seal {
        return Err(map_error(HarvestError::HistoryUnavailable {
            exec_id,
            reason: "terminal execution history is incomplete (no terminal seal)".to_string(),
        }));
    }

    // Thread the execution row's own execution_timeout, deadline_at, parent id, workflow_id and
    // context headers into the snapshot. hydrate_ctx_for_query threads exactly these values for the
    // query path. A deadline-aware, parent-aware, or header-branching run then replays cleanly,
    // without FALSE non-determinism. The headers decode under the same gate as the history. A cell
    // this caller may not decode makes the run undiagnosable. It never replays without its headers.
    let context_headers = decode_codecs
        .clone()
        .unwrap_or_default()
        .decode_headers_opt(execution.context_headers.as_ref())
        .map(|headers| execution.context_headers.is_some().then_some(headers))
        .map_err(|_| {
            map_error(HarvestError::HistoryUnavailable {
                exec_id,
                reason: "payload decoding is required to diagnose this execution; \
                         enable decode-on-read (admin)"
                    .to_string(),
            })
        })?;
    let snapshot = autumn_harvest::testing::HistorySnapshot {
        workflow_name: execution.workflow_name.clone(),
        execution_id: exec_id,
        events: history.events,
        context_headers,
        execution_timeout: execution.execution_timeout,
        deadline_at: execution.deadline_at,
        // Carry the row's start source and predecessor.
        start_provenance: Some(autumn_harvest::types::StartProvenance::from_row(
            execution.start_source.as_deref(),
            execution.continued_from_exec_id,
        )),
        parent_execution_id: execution.parent_id.map(ExecutionId::from_uuid),
        workflow_id: Some(execution.workflow_id.clone()),
        queue_name: None,
    };

    // Register ONLY the target handler and replay in CANARY mode. Strict replay classifies a
    // frontier suspension as `NonDeterminismDetected`, a false `diverged`. Every healthy in-flight
    // RUNNING/SUSPENDED/PAUSED run parks at such a frontier, and that is the endpoint's headline
    // use case. Canary excepts exactly that frontier suspension as `clean`. A genuine mid-history
    // divergence still surfaces, because it resolves synchronously during the drive. Bound by
    // `query_timeout` (the contract): when the timer wins, return 408. Thread the runtime
    // registry's shared state into the diagnosis replay. It then sees the SAME typed state as the
    // live worker's replay path (`registry.shared_state()`, `worker.rs`). Without this the replayer
    // defaults to `empty_shared_state()`. A workflow that reads `ctx.state::<T>()` during replay
    // would find nothing and falsely report `workflow_failed` or `diverged`. The same execution
    // replays cleanly on the worker. Thread the runtime registry's history policy as well. The
    // diagnosis replay then uses the SAME `continue_as_new_threshold` and
    // `continue_as_new_deadline_fraction` as the live worker's replay (`registry.history_policy()`,
    // worker.rs). Without this the canary replay defaults to `WorkflowHistoryPolicy::default()`. A
    // workflow that branches command-affecting control flow on `ctx.should_continue_as_new()` would
    // emit a different command set than it did live. Under a non-default policy it would falsely
    // report `diverged` or `workflow_failed`, though the same execution replays cleanly on the
    // worker.
    let mut replayer = autumn_harvest::testing::WorkflowReplayer::new()
        .with_shared_state(runtime.registry().shared_state())
        .with_history_policy(runtime.registry().history_policy())
        .register_fn(execution.workflow_name.clone(), handler);
    // Same reasoning as the replay canary. Diagnosis asks whether this execution diverges under the
    // code deployed *right now*. So the replay context must report the build id this process is
    // configured with. Left unset, `ctx.build_id()` is `None` and a build-gated branch takes the
    // wrong path, so the diagnosis verdict describes code that will not run.
    if let Some(build_id) = running_build_id(&runtime) {
        replayer = replayer.with_build_id(build_id);
    }
    let report = match tokio::time::timeout(
        api_state.query_timeout(),
        replayer.replay_canary_snapshot(snapshot),
    )
    .await
    {
        Ok(report) => report,
        Err(_elapsed) => {
            return Err(map_error(HarvestError::QueryTimedOut {
                query_name: "replay-diagnosis".to_string(),
                timeout_ms: u64::try_from(api_state.query_timeout().as_millis())
                    .unwrap_or(u64::MAX),
            }));
        }
    };

    // Reclassify a false `diverged` into `clean` on a terminal run that was externally sealed
    // mid-await: TIMED_OUT, externally cancelled, or terminated. The workflow replayed its recorded
    // history faithfully. It then issued the next command exactly where the external terminal seal
    // sits. That is no code divergence: an outside force killed the run. A genuine mid-history
    // divergence is never masked. Nor is new code that does MORE work than a COMPLETED or FAILED
    // run. There the divergence's `actual` names a real command event or the workflow's own outcome
    // seal, not an external seal. See `reclassify_sealed_mid_await`.
    let response = crate::replay_diagnosis::reclassify_sealed_mid_await(
        crate::replay_diagnosis::report_to_response(exec_id, workflow_name, state, report),
        terminal_state,
        history_reached_seal,
    );
    Ok(Json(response))
}
