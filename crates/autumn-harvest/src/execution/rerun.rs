//! Operator rerun of a terminal workflow (issue #777).

use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;

use super::params::StartCancelledRun;
use super::params::StartWorkflowParams;
use super::params::emit_start_cancel_metrics;
use super::start::start_or_load_workflow_execution_collect_with_codecs;
use super::unfinished_handlers::check_and_report_unfinished_handlers_batch;
use super::with_start::try_load_active_execution_for_update;
use crate::completion_trigger::DeferredTriggerStart;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::models::WorkflowExecution;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::telemetry::TraceContextCarrier;
use crate::types::ExecutionId;
use crate::types::Priority;
use crate::types::StartSource;
use crate::types::WorkflowIdReusePolicy;

// ---------------------------------------------------------------------------
// Operator re-run of a terminal workflow (issue #777)
// ---------------------------------------------------------------------------

/// The execution states a re-run SOURCE may be in (issue #777, AC2).
///
/// Deliberately NOT the set of [`crate::erase::is_terminal_state`]. That set
/// includes `CONTINUED_AS_NEW`. A re-run of a chain predecessor would
/// duplicate the work its successor does or did. The LATEST run of the chain
/// is the re-runnable one.
pub const RERUNNABLE_SOURCE_STATES: &[&str] = &[
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "TIMED_OUT",
    "TERMINATED",
];

/// Caller-supplied inputs for [`rerun_workflow_execution`] (issue #777).
///
/// Everything the new run needs that is NOT cloned from the source row. That
/// is the optional operator overrides, the attribution actor, and the
/// server-side ceilings/caps that the calling layer resolves.
pub struct RerunRequest<'a> {
    /// Replacement input for the new run. `None` = clone the stored input of
    /// the source VERBATIM. `Some(Value::Null)` IS a real override: it
    /// replaces the clone with `null`. The `Option` distinguishes "field
    /// absent" from "explicit JSON null", which a bare `Value` could not.
    pub input_override: Option<serde_json::Value>,
    /// Business-key override. `None` = reuse the source's `workflow_id`.
    pub workflow_id_override: Option<&'a str>,
    /// Operator attribution stamped on the new run's `started_by` column
    /// (issue #740). Re-run joins the existing actor-attribution writers
    /// (the plain start, signal-/update-with-start, batch start, manual
    /// schedule trigger, and the Vantage UI trigger all stamp it too).
    pub started_by: Option<&'a str>,
    /// Pre-resolved per-key concurrency group key (issue #247), resolved by the
    /// caller from the target `WorkflowInfo` against the EFFECTIVE input.
    pub concurrency_key: Option<String>,
    /// Per-key concurrency cap (issue #247); required whenever
    /// [`Self::concurrency_key`] is `Some`.
    pub concurrency_limit: Option<u32>,
    /// Per-key overflow strategy (issue #811).
    ///
    /// A re-run is a **new** admission for the key, so a workflow declaring
    /// `cancel_running` supersedes the incumbent here too. With `Defer`, an
    /// operator re-run could wait behind the very run the author declared
    /// should be superseded. Then the "at most N non-terminal runs per key,
    /// newest wins" invariant would hold on the start route but not here.
    pub concurrency_on_conflict: crate::concurrency::ConcurrencyOnConflict,
    /// Effective workflow-input byte cap (issue #252).
    pub max_workflow_input_bytes: u64,
    /// Server-side ceiling on the per-run execution timeout (issue #243).
    pub max_execution_timeout_ceiling: Option<jiff::SignedDuration>,
    /// Server-side ceiling on the chain-scoped lifetime cap (issue #617).
    pub max_workflow_chain_timeout_ceiling: Option<jiff::SignedDuration>,
    /// Server-side ceiling on workflow-level retry attempts (issue #523).
    pub max_workflow_attempts_ceiling: Option<u32>,
    /// W3C trace context captured at the call site (ADR-0001 §3).
    pub trace_context: Option<TraceContextCarrier>,
}

/// Outcome of a successful [`rerun_workflow_execution`] (issue #777).
#[derive(Debug, Clone)]
pub struct RerunOutcome {
    /// The brand-new execution started by the re-run.
    pub exec_id: ExecutionId,
    /// Workflow type (always the source's — a re-run never changes it).
    pub workflow_name: String,
    /// Business key the new run was started under.
    pub workflow_id: String,
    /// State of the new run (normally `RUNNING`).
    pub state: String,
    /// The source execution this run was re-run from.
    pub reran_from: ExecutionId,
    /// The terminal state of the source as observed BEFORE any sealing. After
    /// the seal to `CONTINUED_AS_NEW`, this and the `workflow.rerun` audit row
    /// that carries it are the only ROW-level record of how the source
    /// finished. The `harvest_events` history of the source survives the seal
    /// untouched. So the terminal event is still the authoritative forensic
    /// record.
    pub source_prior_state: String,
    /// Whether the source row was sealed to `CONTINUED_AS_NEW` to free its
    /// business key for the new run.
    pub source_sealed: bool,
}

/// Run the shard-consistency guard's occupancy fan-out for a `workflow_id`
/// override, reusing the source's own connection for its own shard (issue
/// #1308).
///
/// Reports [`crate::external_target_location::CrossShardOccupancy::Indeterminate`]
/// with no uninspected shards when no sharded pool is configured. That
/// matches the fail-closed posture the pre-#1308 hash rejection took for
/// every divergent override. So an embedder that never wires one up sees no
/// behavior change.
pub async fn rerun_cross_shard_occupancy(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    target_wf_id: &str,
    source_shard: crate::types::ShardId,
) -> crate::external_target_location::CrossShardOccupancy {
    let Some(pool) = crate::shard::GLOBAL_SHARDED_POOL
        .read()
        .ok()
        .and_then(|p| p.clone())
    else {
        return crate::external_target_location::CrossShardOccupancy::Indeterminate {
            uninspected: Vec::new(),
        };
    };
    let router = crate::shard::GLOBAL_SHARD_ROUTER
        .read()
        .ok()
        .and_then(|g| g.clone());
    crate::external_target_location::check_cross_shard_occupancy(
        &pool,
        router.as_ref(),
        workflow_name,
        target_wf_id,
        Some((source_shard, conn)),
    )
    .await
}

/// Re-run a terminal workflow execution: start a BRAND-NEW execution from the
/// source run's recorded start parameters (issue #777).
///
/// The complement to reset (issue #148), which forks an execution *mid-history*
/// so the surviving prefix is replayed. A re-run replays nothing. It starts the
/// whole workflow over with the same inputs. An operator wants that after a fix
/// to a transient downstream failure.
///
/// ## Cloned from the source row
///
/// - input (unless overridden), queue, and memo.
/// - search attributes, minus the six replay-non-determinism diagnostic keys
///   (issue #603). They are dropped entirely when the source was PII-erased
///   (issue #495).
/// - execution timeout, chain timeout, SLA, and `owner`/`runbook_url`/`severity`.
/// - context headers, workflow retry policy, and completion callbacks.
///
/// The input is passed VERBATIM and is never decoded. The stored bytes are
/// byte-for-byte what the original start wrote. So an encrypted or
/// codec-encoded input re-runs identically.
///
/// ## NOT carried over
///
/// - `priority` (issue #249) is not stored on the execution row, so it cannot
///   be recovered; the new run starts at [`Priority::default`].
/// - `schedule_id` / `scheduled_for` / `origin` are cleared, like a reset fork.
///   Scheduled carryover deliberately excludes an operator intervention (issue
///   #488). So a re-run of an old slot cannot roll the incremental cursor of a
///   later run backward.
/// - Continue-as-new backlinks and the retry chain: the new run is a fresh
///   chain origin at attempt 1.
///
/// ## Business-key handling
///
/// When the new run reuses the `workflow_id` of the source (the default), the
/// source row is SEALED to `CONTINUED_AS_NEW`. The partial active-uniqueness
/// index then frees the key. Its `output` and `error` stay untouched. An
/// explicit repair keeps its original `completed_at`. So the seal loses no
/// forensic information beyond the state string, which is returned as
/// [`RerunOutcome::source_prior_state`].
///
/// A **schedule-attributed** source (`schedule_id IS NOT NULL`) may NOT be
/// sealed. `CONTINUED_AS_NEW` falls outside the state sets of
/// `resolve_carryover`. A seal of the most recent slot would roll the
/// incremental cursor of the next fire backward (issue #488). It would also
/// deflate the success ratio of the schedule (issue #534). Such a source is
/// rejected with [`HarvestError::Config`]; re-run it under an explicit
/// `workflow_id` override, which never seals.
///
/// ## Lock ordering
///
/// This is the only primitive that locks TWO execution rows. It locks in
/// **source-PK order first, then business-key-occupant order**. The source
/// row is taken `FOR UPDATE` by primary key (step 1). Only then is the current
/// holder of the target `workflow_id` locked (step 4). Two concurrent re-runs
/// of the SAME source serialize correctly on the first lock. The loser sees
/// the sealed `CONTINUED_AS_NEW` state and is rejected, not double-started.
///
/// The one contrived ABBA window is two concurrent re-runs that cross-reference
/// each other's `workflow_id` override (A's source is B's target key and vice
/// versa). Postgres self-heals that via `deadlock_timeout`, aborting one side —
/// which surfaces as a `Database` error (500) the operator simply retries. It is
/// not prevented by construction because no total order over the two rows exists
/// without a lookup that would itself need a lock. Compare the per-table
/// conventions documented in `timeout.rs`.
///
/// ## Errors
///
/// - [`HarvestError::NotFound`] when `source_exec_id` does not exist.
/// - [`HarvestError::Config`] (a 409-shaped state conflict). This covers
///   several source states and guard failures:
///   - the source is non-terminal, or is `CONTINUED_AS_NEW`.
///   - the source already has an automatic workflow-level retry successor
///     (issue #523 — see the retry-chain gate above).
///   - the source has an erased input (issue #495) and no explicit override
///     was supplied.
///   - the source is schedule-attributed and would need to be sealed (see
///     above).
///   - the source's shard has been drained out of `writable_shards` (see the
///     shard-writability gate above).
///   - the target business key is held by a different live execution.
///   - a `workflow_id` override routes to a different shard than the source.
///     That shard is occupied by a live run elsewhere, or could not be
///     checked (see the shard-consistency guard above).
///   - a stored `context_headers` / `workflow_retry_policy` value cannot be
///     parsed. A faithful clone must never silently drop a field.
/// - [`HarvestError::AlreadyExists`] when a `workflow_id` override collides with
///   a live execution.
/// - [`HarvestError::AdmissionBlocked`] when an active gate blocks the start.
/// - [`HarvestError::Database`] for query failures.
#[allow(clippy::too_many_lines)] // one atomic transaction: lock, gate, clone, start, seal-repair
pub async fn rerun_workflow_execution(
    conn: &mut AsyncPgConnection,
    source_exec_id: ExecutionId,
    request: RerunRequest<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<RerunOutcome> {
    rerun_workflow_execution_with_codecs(
        conn,
        source_exec_id,
        request,
        metrics,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`rerun_workflow_execution`], encoding `WorkflowStarted.input` /
/// `last_completion_result` through `codecs` (issue #1243).
///
/// # Errors
///
/// Same as [`rerun_workflow_execution`].
#[allow(clippy::too_many_lines)]
pub async fn rerun_workflow_execution_with_codecs(
    conn: &mut AsyncPgConnection,
    source_exec_id: ExecutionId,
    request: RerunRequest<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<RerunOutcome> {
    let (outcome, deferred_starts, deferred_checks, cancel_metrics) =
        Box::pin(conn.transaction::<(
            RerunOutcome,
            Vec<DeferredTriggerStart>,
            Vec<(ExecutionId, String)>,
            Vec<StartCancelledRun>,
        ), HarvestError, _>(async |conn| {
            let request = request;

            // 1. Lock the source row FIRST, checks after. Two concurrent
            // re-runs of the same source must serialize. The loser then sees
            // the sealed CONTINUED_AS_NEW state and is rejected, so only one
            // run starts.
            let source: WorkflowExecution = harvest_workflow_executions::table
                .find(source_exec_id.as_uuid())
                .select(WorkflowExecution::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(database_error)?
                .ok_or_else(|| {
                    HarvestError::NotFound(format!("workflow execution {source_exec_id}"))
                })?;

            // 2. Source-state gate (AC2), with distinct operator-actionable messages.
            if !RERUNNABLE_SOURCE_STATES.contains(&source.state.as_str()) {
                return Err(HarvestError::Config(
                    if source.state == "CONTINUED_AS_NEW" {
                        format!(
                            "workflow execution {source_exec_id} continued-as-new; \
                         re-run the chain's latest run instead"
                        )
                    } else {
                        format!(
                            "workflow execution {source_exec_id} is not terminal (state {}); \
                         re-run is for finished work — cancel or terminate it first, \
                         or use reset to fork a live run",
                            source.state
                        )
                    },
                ));
            }

            // 2b. Retry-chain gate (issue #777 PR #1152). A FAILED source may
            // already have an automatic workflow-level retry successor (issue
            // #523). While attempts remain, `persist_workflow_failure` starts
            // one atomically, with `retry_of_exec_id` pointing back here. It
            // does so in the SAME transaction that seals this row FAILED. A
            // re-run of such a predecessor races a THIRD execution against the
            // successor the engine already started. That duplicates the side
            // effects of the workflow. The CONTINUED_AS_NEW branch above
            // enforces the same rule: the LATEST run of the chain is the
            // re-runnable one. This applies it to the retry chain. Existence
            // alone disqualifies, whatever the state of the successor. Even a
            // successor that SINCE completed means this failure was already
            // superseded. Only FAILED sources can have a retry successor.
            // Workflow-level retry never fires from
            // COMPLETED/CANCELLED/TIMED_OUT/TERMINATED. So the query is
            // skipped for the other four re-runnable states.
            if source.state == "FAILED" {
                let has_retry_successor: bool = diesel::select(diesel::dsl::exists(
                    harvest_workflow_executions::table.filter(
                        harvest_workflow_executions::retry_of_exec_id
                            .eq(Some(source_exec_id.as_uuid())),
                    ),
                ))
                .get_result(conn)
                .await
                .map_err(database_error)?;
                if has_retry_successor {
                    return Err(HarvestError::Config(format!(
                        "workflow execution {source_exec_id} already has an automatic retry \
                         successor (issue #523); re-run the chain's latest attempt instead"
                    )));
                }
            }

            // 3. Erasure gate (issue #495): a tombstoned input would re-run the
            // workflow against `{"_harvest_erased": true}`. Applies only when
            // the input would be cloned.
            if request.input_override.is_none()
                && crate::erase::execution_input_is_erased(&source.input)
            {
                return Err(HarvestError::Config(format!(
                    "workflow execution {source_exec_id} has had its input erased (issue #495); \
                     supply an explicit `input` to re-run"
                )));
            }

            // 2c. Shard-writability gate (issue #777 PR #1152). The caller
            // pins this whole transaction to `source.shard_id`. It acquires
            // the connection via `db_conn_for_execution(source_exec_id)`
            // before this function runs. So a re-run can only land the NEW
            // execution on that same physical shard, with or without a
            // `workflow_id` override. A re-run is a brand-new admission (a
            // fresh `WorkflowStarted`). That is exactly the operation
            // `writable_shards` gates: "placing new work on a shard the
            // operator is draining contradicts the drain" (`docs/sharding.md`).
            // The override path is protected indirectly. The
            // shard-consistency guard below uses
            // `ShardRouter::pick_for_new_workflow`, which resolves only to a
            // WRITABLE shard. The DEFAULT (no-override) path had no
            // protection. So reject up front, and never land the new run on
            // a shard the operator removed from `writable_shards`. When the
            // process-global router is unavailable, assume writable. The
            // shard-consistency guard below uses the same documented fallback.
            let source_shard = crate::types::ShardId::new(source.shard_id);
            let source_shard_writable = crate::shard::GLOBAL_SHARD_ROUTER
                .read()
                .ok()
                .and_then(|guard| guard.as_ref().cloned())
                .is_none_or(|router| router.is_writable(source_shard));
            if !source_shard_writable {
                return Err(HarvestError::Config(format!(
                    "source execution {source_exec_id} lives on shard {source_shard}, which \
                     is not currently accepting new workflows; it is being drained — re-run \
                     is not supported while its shard is non-writable"
                )));
            }

            let target_wf_id = request
                .workflow_id_override
                .unwrap_or(source.workflow_id.as_str());

            // 3b. Shard-consistency guard (issue #777 PR #1152; occupancy
            // check added for issue #1308). A `workflow_id` override
            // routing to a DIFFERENT shard than the source's is not itself
            // refused any more. This whole transaction runs on ONE connection.
            // That connection is pinned to `source.shard_id`, acquired by the
            // caller before this function is even entered. So the new run can
            // only ever be created THERE — never on the override's
            // hash-derived shard. That is fine when the override key is
            // actually free. The new run lands on the source's shard,
            // residency-correct when the source was pinned there (issue
            // #697), and reachable by business key (issue #1146). It is
            // unsafe only when a live run of the override key already exists
            // elsewhere. The override's own `RejectDuplicate` check below can
            // see only the source's shard. So this asks
            // [`crate::external_target_location::check_cross_shard_occupancy`]
            // (issue #1146's observation-based fan-out) instead of refusing on
            // the hash mismatch alone.
            //
            // The occupancy fan-out is a READ, not a lock. A live run of the
            // key could still be created elsewhere between this check and the
            // insert below. This narrows the pre-#1308 race window rather
            // than closing it. The pre-#1308 window was the whole operation,
            // unconditionally refused. A shard that cannot be inspected is
            // reported `Indeterminate` and rejected exactly like a confirmed
            // occupant. This transaction must decide now, with no retry queue
            // to fall back on, matching the pre-#1308 posture for every
            // divergent override.
            //
            // When the process-global router is unavailable, no divergence is
            // knowable, so do not refuse. The doc of
            // `shard::external_target_owning_shard` records the same rule for
            // its remaining callers. This guard calls `pick_for_new_workflow`
            // directly, not through that function.
            if target_wf_id != source.workflow_id {
                let expected_shard = crate::shard::GLOBAL_SHARD_ROUTER
                    .read()
                    .ok()
                    .and_then(|guard| guard.as_ref().cloned())
                    .map(|router| {
                        router.pick_for_new_workflow(&source.workflow_name, target_wf_id)
                    });
                if let Some(expected) = expected_shard
                    && expected != source_shard
                {
                    let occupancy = rerun_cross_shard_occupancy(
                        conn,
                        &source.workflow_name,
                        target_wf_id,
                        source_shard,
                    )
                    .await;
                    match occupancy {
                        crate::external_target_location::CrossShardOccupancy::Free => {}
                        crate::external_target_location::CrossShardOccupancy::Occupied {
                            shard,
                        } => {
                            return Err(HarvestError::Config(format!(
                                "workflow_id override '{target_wf_id}' is already held by a \
                                 live run on shard {shard}; re-run without an override, or \
                                 start a fresh execution directly under the target \
                                 workflow_id"
                            )));
                        }
                        crate::external_target_location::CrossShardOccupancy::Indeterminate {
                            uninspected,
                        } => {
                            let uninspected = uninspected
                                .iter()
                                .map(|u| format!("shard {} ({})", u.shard, u.reason))
                                .collect::<Vec<_>>()
                                .join(", ");
                            return Err(HarvestError::Config(format!(
                                "workflow_id override '{target_wf_id}' routes to shard \
                                 {expected}, but the fan-out could not check every expected \
                                 shard for a live run of the key: {uninspected}. Refusing to \
                                 risk two live runs sharing one business key — retry the re-run"
                            )));
                        }
                    }
                }
            }

            // 4. Resolve the reuse policy against whoever currently holds the
            // target business key, under this transaction's lock.
            let (reuse_policy, will_seal) = if target_wf_id == source.workflow_id {
                match try_load_active_execution_for_update(
                    conn,
                    &source.workflow_name,
                    target_wf_id,
                )
                .await?
                {
                    // The source itself still holds the key (COMPLETED / FAILED /
                    // CANCELLED / TIMED_OUT are all inside the active-uniqueness
                    // index). Seal it via the replace path to free the key.
                    Some(other) if other.id == source.id => {
                        (WorkflowIdReusePolicy::TerminateIfRunning, true)
                    }
                    // A DIFFERENT execution now holds the key — never seal it.
                    Some(other) => {
                        return Err(HarvestError::Config(format!(
                            "workflow_id '{target_wf_id}' is now held by a different execution \
                             {} (state {}); re-run that execution instead, or supply a \
                             workflow_id override",
                            ExecutionId::from_uuid(other.id),
                            other.state
                        )));
                    }
                    // The source is sealed (TERMINATED) and nothing holds the
                    // key: a plain fresh insert.
                    None => (WorkflowIdReusePolicy::RejectDuplicate, false),
                }
            } else {
                // An override key: create only if free (an occupied key surfaces
                // as AlreadyExists → 409).
                (WorkflowIdReusePolicy::RejectDuplicate, false)
            };

            // 4b. A schedule-attributed source may NOT be sealed (issues #488 /
            // #534). `replace_execution` sets only `state` + `completed_at`.
            // So the sealed row keeps its `schedule_id`/`scheduled_for`, and
            // its state becomes `CONTINUED_AS_NEW`. That state is in NEITHER
            // set of `resolve_carryover`. The next scheduled fire would then
            // resolve `last_completion_result` from the PRIOR slot. That would
            // roll an incremental cursor BACKWARD. Also `schedule_run_state_summary`
            // would silently move the slot out of `succeeded` and deflate the
            // cadence success ratio. The `workflow_id`-override path does not
            // seal and stays fully available. Its new run carries
            // `schedule_id: None`, like a reset fork: scheduled carryover
            // excludes operator interventions.
            if will_seal && source.schedule_id.is_some() {
                return Err(HarvestError::Config(format!(
                    "source execution {source_exec_id} is schedule-attributed (schedule {}, \
                     slot {}); sealing it would break the schedule's carryover and \
                     run-history lineage — re-run with an explicit workflow_id override \
                     instead",
                    source
                        .schedule_id
                        .map_or_else(|| "?".to_string(), |s| s.to_string()),
                    source
                        .scheduled_for
                        .map_or_else(|| "?".to_string(), crate::time::rfc3339),
                )));
            }

            // 5. Capture the pre-seal forensic values BEFORE the start path can
            // overwrite them: the state string is otherwise lost to the seal, and
            // `replace_execution` stamps `completed_at = now()`.
            let source_prior_state = source.state.clone();
            let source_completed_at = source.completed_at;
            let source_exec_id_str = source_exec_id.to_string();

            // issue #495 interaction: `erase_workflow_payloads` tombstones the
            // `memo` and `search_attrs` columns to `{"_harvest_erased": true}`
            // as well as `input`. The erasure gate in step 3 inspects only
            // `input`, and an override skips it. Without this, a re-run with
            // an override of an erased source clones those tombstones verbatim
            // onto a fresh, NEVER-erased run. That pollutes `?search_attr=`
            // filtering. It also misleads compliance tooling into the belief
            // that the new run was erased. Drop them.
            // (`context_headers` is NULLed rather than tombstoned by the row
            // scrub. So it needs no equivalent test.)
            //
            // The start path below encodes memo and input itself, so it needs
            // the plaintext (issue #1979). A tombstone is not an envelope, so
            // it decodes to itself and the filter still sees it.
            let source_memo = codecs
                .decode_column_opt(source.memo.as_ref())?
                .filter(|v| !crate::erase::is_erasure_tombstone(v));
            let source_input = match &request.input_override {
                Some(input) => input.clone(),
                None => codecs.decode_column(&source.input)?,
            };

            // Strip the six replay-non-determinism diagnostic keys (issue
            // #603). A re-run has never diverged, so it must not show a phantom
            // "blocked" reason from the source. Guarded on `Some` so a source
            // with no search_attrs does not gain a stray `{}`.
            let rerun_search_attrs = source
                .search_attrs
                .clone()
                .filter(|v| !crate::erase::is_erasure_tombstone(v))
                .map(|attrs| {
                    crate::worker::apply_raw_search_attrs_patch_in_memory(
                        Some(attrs),
                        &crate::worker::nd_search_attrs_clear_patch(),
                    )
                    .unwrap_or_default()
                });

            // Faithful clone of the two stored-JSON start parameters (issue
            // #777). A parse failure must NOT silently DROP the field. The new
            // run would then start without the retry policy or the context
            // headers the operator believes it inherited. A validated start
            // path wrote both values, so this is defensive. A corrupt stored
            // value fails loudly on an operator route and does not degrade
            // the re-run. That matches the fail-loud posture of the repo.
            let rerun_context_headers = match source.context_headers.clone() {
                None => None,
                // The start path encodes the headers again (issue #2043). The
                // error text names no value, because the value is plaintext.
                Some(v) => Some(serde_json::from_value(codecs.decode_column(&v)?).map_err(
                    |_| {
                        HarvestError::Config(format!(
                            "source execution {source_exec_id} has an unparseable stored \
                             `context_headers` value; re-run cannot faithfully clone it"
                        ))
                    },
                )?),
            };
            // A re-run keeps the source of the stored policy too (issue #2409).
            let (rerun_retry_policy, rerun_retry_source) = match &source.workflow_retry_policy {
                None => (None, crate::workflow_retry::RetryPolicySource::Type),
                Some(v) => {
                    let (policy, source_of_policy) = crate::workflow_retry::decode_stored(v)
                        .ok_or_else(|| {
                            HarvestError::Config(format!(
                                "source execution {source_exec_id} has an unparseable stored \
                                 `workflow_retry_policy` value; re-run cannot faithfully \
                                 clone it"
                            ))
                        })?;
                    (Some(policy), source_of_policy)
                }
            };

            let params = StartWorkflowParams {
                workflow_name: &source.workflow_name,
                workflow_id: target_wf_id,
                // Stay on the source's shard: a re-run is the same logical work.
                exec_id: ExecutionId::new_for_shard(source_shard),
                // Decoded above. The start path encodes it once more, under
                // the active key (issue #1979).
                input: source_input.into(),
                parent_id: None,
                queue_name: &source.queue_name,
                // The row value IS the effective (already ceiling-clamped) timeout.
                execution_timeout: source.execution_timeout,
                memo: source_memo,
                search_attrs: rerun_search_attrs,
                reuse_policy,
                conflict_policy: crate::types::WorkflowIdConflictPolicy::Unspecified,
                trace_context: request.trace_context.clone(),
                max_execution_timeout_ceiling: request.max_execution_timeout_ceiling,
                chain_execution_timeout: source.chain_execution_timeout,
                max_workflow_chain_timeout_ceiling: request.max_workflow_chain_timeout_ceiling,
                // A re-run is a fresh chain ORIGIN, never a continuation.
                inherited_chain_deadline_at: None,
                concurrency_key: request.concurrency_key.clone(),
                concurrency_limit: request.concurrency_limit,
                concurrency_on_conflict: request.concurrency_on_conflict,
                // Documented gap: priority (issue #249) lives on the task-queue
                // row, not the execution row, so it cannot be recovered here.
                priority: Priority::default(),
                // The re-run keeps the source run's tenant: a valid source
                // quota key is its fairness key (issue #1976).
                fairness_key: crate::queue_fairness::fairness_key_for(
                    None,
                    source.quota_key.as_deref(),
                ),
                max_workflow_input_bytes: request.max_workflow_input_bytes,
                start_at: None,
                delay: None,
                max_workflow_start_delay: None,
                owner: source.owner.as_deref(),
                runbook_url: source.runbook_url.as_deref(),
                severity: source.severity.as_deref(),
                context_headers: rerun_context_headers,
                sla: source.sla,
                // Reset-fork precedent: an operator intervention is excluded
                // from scheduled carryover (issue #488), so re-running an old
                // slot cannot roll a later run's cursor backward.
                schedule_id: None,
                scheduled_for: None,
                origin: None,
                // A fresh retry chain.
                workflow_attempt: 1,
                workflow_retry_policy: rerun_retry_policy,
                workflow_retry_source: rerun_retry_source,
                retry_of_exec_id: None,
                max_workflow_attempts_ceiling: request.max_workflow_attempts_ceiling,
                completion_callbacks: source.completion_callbacks.clone(),
                start_source: StartSource::Rerun,
                start_source_ref: Some(source_exec_id_str.as_str()),
                started_by: request.started_by,
                // A re-run belongs to the tenant of its source (issue #1977).
                tenant: source.tenant.as_deref(),
            };

            let (started, deferred_starts, deferred_checks, cancel_metrics) =
                start_or_load_workflow_execution_collect_with_codecs(
                    conn,
                    params,
                    /* in_outer_transaction = */ true,
                    /* reject_fresh_if_debounced = */ false,
                    metrics,
                    Some(crate::admission_gate::GateMode::Check),
                    codecs,
                )
                .await?;

            // 6. A re-run MUST create. An attach would return 201 for a run the
            // operator did not start — reject it and roll the transaction back.
            if !started.created {
                return Err(HarvestError::Config(format!(
                    "re-run of workflow execution {source_exec_id} did not create a new \
                     execution (attached to {} in state {}); re-run that execution instead",
                    started.exec_id, started.state
                )));
            }

            // 7. `completed_at` repair. `replace_execution` stamps the seal with
            // `now()`. That rewrites the real finish time of the source, the
            // one durable record of when the original work ended. Restore it,
            // and touch NOTHING else (never state/output/error).
            //
            // Guarded on `Some`. A NULL write would UNDO the `now()` stamp of
            // `replace_execution`. The sealed row would then never be eligible
            // for retention, which requires `completed_at IS NOT NULL`. So a
            // source with no recorded finish time keeps the stamp of the seal.
            // Defensive — every engine writer that reaches a re-runnable terminal
            // state stamps `completed_at`, so a `None` here is not reachable today.
            if let (true, Some(completed_at)) = (will_seal, source_completed_at) {
                diesel::update(
                    harvest_workflow_executions::table
                        .find(source.id)
                        .filter(harvest_workflow_executions::state.eq("CONTINUED_AS_NEW")),
                )
                .set(harvest_workflow_executions::completed_at.eq(completed_at.to_diesel()))
                .execute(conn)
                .await
                .map_err(database_error)?;
            }

            Ok((
                RerunOutcome {
                    exec_id: started.exec_id,
                    workflow_name: started.workflow_name,
                    workflow_id: started.workflow_id,
                    state: started.state,
                    reran_from: source_exec_id,
                    source_prior_state,
                    source_sealed: will_seal,
                },
                deferred_starts,
                deferred_checks,
                cancel_metrics,
            ))
        }))
        .await?;

    // Post-commit side effects (mirrors `signal_with_start_workflow_execution_with_metrics`):
    // a rolled-back transaction must never leave trigger workflows started.
    for start in deferred_starts {
        start.spawn();
    }
    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, metrics).await;
    if let Some(m) = metrics {
        emit_start_cancel_metrics(m, &cancel_metrics);
    }

    Ok(outcome)
}

#[cfg(test)]
mod rerun_tests {
    use super::RERUNNABLE_SOURCE_STATES;

    /// Issue #777 AC2: the re-runnable source-state set must EXCLUDE
    /// `CONTINUED_AS_NEW`. It is deliberately NOT `erase::TERMINAL_STATES`,
    /// which includes it. A re-run of a chain predecessor would duplicate the
    /// work its successor does or did.
    #[test]
    fn rerunnable_source_states_exclude_continued_as_new() {
        assert!(
            !RERUNNABLE_SOURCE_STATES.contains(&"CONTINUED_AS_NEW"),
            "a continued-as-new source must not be re-runnable (issue #777)"
        );
        assert_eq!(
            RERUNNABLE_SOURCE_STATES.len(),
            5,
            "exactly the five genuinely-finished terminal states are re-runnable"
        );
        for state in [
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
            "TERMINATED",
        ] {
            assert!(
                RERUNNABLE_SOURCE_STATES.contains(&state),
                "{state} must be re-runnable"
            );
        }
        // Non-terminal states are never re-runnable.
        for state in ["RUNNING", "PAUSED"] {
            assert!(
                !RERUNNABLE_SOURCE_STATES.contains(&state),
                "{state} is not terminal and must not be re-runnable"
            );
        }
    }
}
