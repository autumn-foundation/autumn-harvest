//! The shared admission steps of the with-start routes (issue #1440).

use crate::cached_stmt::CachePreparedDsl as _;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

use super::params::StartCancelledRun;
use super::params::StartWorkflowParams;
use super::params::StartedWorkflowExecution;
use super::params::emit_start_cancel_metrics;
use super::signal_with_start::check_sws_input_schema;
use super::signal_with_start::check_sws_payload_cap;
use super::start::start_or_load_workflow_execution_collect_with_codecs;
use super::unfinished_handlers::check_and_report_unfinished_handlers_batch;
#[cfg(test)]
use super::update_with_start::UpdateWithStartParams;
use crate::completion_trigger::DeferredTriggerStart;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::info::WorkflowInfo;
use crate::models::NewHarvestSignal;
use crate::models::WorkflowExecution;
use crate::queue;
use crate::schema::harvest_signals;
use crate::schema::harvest_workflow_executions;
use crate::types::ExecutionId;
use crate::types::WorkflowIdReusePolicy;

// ─────────────────────────────────────────────────────────────────────────────
// Shared with-start step (issue #1440)
// ─────────────────────────────────────────────────────────────────────────────
//
// Signal-with-start and update-with-start run the same admission steps. They
// differ in the second action, the live states, and the start provenance. The
// items below hold the shared steps. Each route passes its differences as data.

/// States in which signal-with-start attaches to a prior run.
pub(super) const SWS_LIVE_STATES: &[&str] = &["RUNNING", "PAUSED"];

/// States in which update-with-start attaches to a prior run.
///
/// The engine does not store `SUSPENDED` today. Update-with-start accepts it
/// as a defensive measure.
pub(super) const UWS_LIVE_STATES: &[&str] = &["RUNNING", "SUSPENDED", "PAUSED"];

pub(super) fn is_live_state(state: &str, live_states: &[&str]) -> bool {
    live_states.contains(&state)
}

/// Whether a start that loaded a terminal prior must start a fresh run.
///
/// The second action cannot land on a terminal run. A debounced call never
/// escalates, because a fresh start must go through debounce admission.
fn should_escalate_terminal_prior(
    state: &str,
    live_states: &[&str],
    reject_fresh_if_debounced: bool,
    reuse_policy: WorkflowIdReusePolicy,
) -> bool {
    !is_live_state(state, live_states)
        && !reject_fresh_if_debounced
        && matches!(
            reuse_policy,
            WorkflowIdReusePolicy::AllowDuplicate | WorkflowIdReusePolicy::AllowDuplicateFailedOnly
        )
}

/// Build a [`StartWorkflowParams`] from a with-start request.
///
/// `$request` must expose the shared fields of [`SignalWithStartParams`] and
/// [`UpdateWithStartParams`]. The caller passes the start provenance as data,
/// so the macro never derives it.
///
/// A with-start call always begins a fresh chain origin, so the macro sets no
/// inherited chain deadline (issue #617). The start step enforces the input
/// cap, so the macro sets none. The macro leaves priority, the fairness key
/// and `started_by` at their defaults. The run then takes its quota key as
/// its fairness key.
macro_rules! with_start_params {
    ($request:ident, $exec_id:expr, $policy:expr, $source:expr, $source_ref:expr) => {
        crate::execution::StartWorkflowParams {
            workflow_name: $request.workflow_name,
            workflow_id: $request.workflow_id,
            exec_id: $exec_id,
            input: $request.input.clone().into(),
            parent_id: $request.parent_id,
            queue_name: $request.queue_name,
            execution_timeout: $request.execution_timeout,
            memo: $request.memo.clone(),
            search_attrs: $request.search_attrs.clone(),
            reuse_policy: $policy,
            conflict_policy: crate::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: $request.trace_context.clone(),
            max_execution_timeout_ceiling: $request.max_execution_timeout_ceiling,
            chain_execution_timeout: $request.chain_execution_timeout,
            max_workflow_chain_timeout_ceiling: $request.max_workflow_chain_timeout_ceiling,
            inherited_chain_deadline_at: None,
            concurrency_key: $request.concurrency_key.clone(),
            concurrency_limit: $request.concurrency_limit,
            concurrency_on_conflict: $request.concurrency_on_conflict,
            priority: crate::types::Priority::default(),
            fairness_key: None,
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: $request.owner,
            runbook_url: $request.runbook_url,
            severity: $request.severity,
            context_headers: $request.context_headers.clone(),
            sla: $request.sla,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: $request
                .workflow_retry_policy
                .as_ref()
                .and_then(crate::workflow_retry::decode_stored)
                .map(|(policy, _)| policy),
            workflow_retry_source: $request.workflow_retry_policy.as_ref().map_or(
                crate::workflow_retry::RetryPolicySource::Type,
                crate::workflow_retry::stored_source,
            ),
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: $request.max_workflow_attempts_ceiling,
            origin: None,
            completion_callbacks: None,
            start_source: $source,
            start_source_ref: $source_ref,
            started_by: None,
            tenant: $request.tenant,
        }
    };
}

pub(super) use with_start_params;

/// Deferred starts, unfinished-handler checks, and cancel metrics of one start.
type DeferredStartWork = (
    Vec<DeferredTriggerStart>,
    Vec<crate::execution::DeferredCheck>,
    Vec<StartCancelledRun>,
);

/// Work that start calls defer until the outer transaction commits.
#[derive(Default)]
pub(super) struct StartEffects {
    pub(super) starts: Vec<DeferredTriggerStart>,
    pub(super) checks: Vec<crate::execution::DeferredCheck>,
    pub(super) cancels: Vec<StartCancelledRun>,
}

impl StartEffects {
    fn absorb(&mut self, (mut starts, mut checks, mut cancels): DeferredStartWork) {
        self.starts.append(&mut starts);
        self.checks.append(&mut checks);
        self.cancels.append(&mut cancels);
    }

    /// Run the deferred work after the outer transaction commits.
    pub(super) async fn run_after_commit(
        self,
        conn: &mut AsyncPgConnection,
        metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    ) {
        for start in self.starts {
            start.spawn();
        }
        let _ = check_and_report_unfinished_handlers_batch(conn, &self.checks, metrics).await;
        if let Some(m) = metrics {
            emit_start_cancel_metrics(m, &self.cancels);
        }
    }
}

/// Inputs of the shared start step. Each route fills it from its request.
pub(super) struct WithStartStep<'a> {
    pub(super) workflow_name: &'a str,
    pub(super) workflow_id: &'a str,
    pub(super) exec_id: ExecutionId,
    pub(super) reuse_policy: WorkflowIdReusePolicy,
    pub(super) debounced: bool,
    pub(super) input: &'a serde_json::Value,
    pub(super) max_workflow_input_bytes: u64,
    /// Schema source for the fresh-start input check. `None` skips the check.
    pub(super) workflow_info: Option<&'a WorkflowInfo>,
    pub(super) live_states: &'static [&'static str],
    pub(super) metrics: Option<&'a (dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    pub(super) gate: Option<crate::admission_gate::GateMode>,
    pub(super) codecs: &'a crate::payload_codec::PayloadCodecs,
}

impl WithStartStep<'_> {
    /// Start or load one run and collect its deferred work.
    ///
    /// A debounced call runs without the admission gate. Debounce owns its own
    /// admission (issue #618).
    async fn start_collecting(
        &self,
        conn: &mut AsyncPgConnection,
        params: StartWorkflowParams<'_>,
        reject_fresh: bool,
        effects: &mut StartEffects,
    ) -> HarvestResult<StartedWorkflowExecution> {
        let gate = if reject_fresh { None } else { self.gate };
        let (started, starts, checks, cancels) =
            start_or_load_workflow_execution_collect_with_codecs(
                conn,
                params,
                true,
                reject_fresh,
                self.metrics,
                gate,
                self.codecs,
            )
            .await?;
        effects.absorb((starts, checks, cancels));
        Ok(started)
    }

    /// Enforce the input cap and schema. Only a fresh start writes the input.
    fn check_fresh_input(&self) -> HarvestResult<()> {
        check_sws_payload_cap(
            self.input,
            crate::error::PayloadKind::WorkflowInput,
            self.max_workflow_input_bytes,
            self.workflow_name,
        )?;
        check_sws_input_schema(self.input, self.workflow_info)
    }
}

/// Resolve the reuse policy, then start a fresh run or attach to a live one.
///
/// Steps, in order:
/// 1. Resolve the effective reuse policy under the row lock. The resolver
///    upgrades `AllowDuplicate` to `TerminateIfRunning` when the prior run is
///    terminal. The second action then lands on a live run (issue #244).
/// 2. Start or load the run.
/// 3. Check the input cap and schema when the start created a run. An attach
///    writes no input, so it skips the check (issue #918).
/// 4. Escalate a terminal prior to a fresh start (TOCTOU guard).
/// 5. Reject a debounced call that did not attach to a live run.
///
/// Step 4 covers a concurrent completion between the policy lock and the
/// start. The second action must land on a live run, not drop silently. A
/// PAUSED run is live (issue #383). The second action attaches to it and does
/// not cancel it.
///
/// A debounced call may only attach to a live run. A fresh start returns
/// `DebounceFreshStart` and rolls back. The rollback cancels no prior run and
/// spawns no follow-up work (issue #499). The caller holds the transaction
/// lock, so the decision is atomic.
pub(super) async fn start_or_attach<'p>(
    conn: &mut AsyncPgConnection,
    step: &WithStartStep<'_>,
    build: impl Fn(ExecutionId, WorkflowIdReusePolicy) -> StartWorkflowParams<'p>,
    effects: &mut StartEffects,
) -> HarvestResult<StartedWorkflowExecution> {
    let debounced = step.debounced;
    let effective_policy = if debounced {
        step.reuse_policy
    } else {
        resolve_effective_signal_with_start_policy(
            conn,
            step.workflow_name,
            step.workflow_id,
            step.reuse_policy,
        )
        .await?
    };

    let started = step
        .start_collecting(
            conn,
            build(step.exec_id, effective_policy),
            debounced,
            effects,
        )
        .await?;
    if started.created {
        step.check_fresh_input()?;
    }

    let started = if should_escalate_terminal_prior(
        &started.state,
        step.live_states,
        debounced,
        step.reuse_policy,
    ) {
        let fresh_exec_id = ExecutionId::new_for_shard(started.exec_id.shard());
        let params = build(fresh_exec_id, WorkflowIdReusePolicy::TerminateIfRunning);
        let fresh = step.start_collecting(conn, params, false, effects).await?;
        if fresh.created {
            step.check_fresh_input()?;
        }
        fresh
    } else {
        started
    };

    if debounced && (started.created || !is_live_state(&started.state, step.live_states)) {
        return Err(HarvestError::DebounceFreshStart {
            workflow_name: step.workflow_name.to_string(),
            workflow_id: step.workflow_id.to_string(),
        });
    }
    Ok(started)
}

/// Pick the policy for `start_or_load_workflow_execution`, from the requested
/// policy and the current prior-run state. For signal-with-start,
/// `AllowDuplicate` and `AllowDuplicateFailedOnly` become `TerminateIfRunning`
/// when the prior run is non-RUNNING. So the "no signal silently dropped"
/// invariant of the spec holds on terminal priors. `RejectDuplicate` and
/// `TerminateIfRunning` are returned unchanged.
async fn resolve_effective_signal_with_start_policy(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    requested: WorkflowIdReusePolicy,
) -> HarvestResult<WorkflowIdReusePolicy> {
    if !matches!(
        requested,
        WorkflowIdReusePolicy::AllowDuplicate | WorkflowIdReusePolicy::AllowDuplicateFailedOnly
    ) {
        return Ok(requested);
    }
    // Take the row lock here so the observed state persists through the
    // `FOR UPDATE` lookup of `start_or_load_workflow_execution` below.
    // Without it, a workflow could go RUNNING -> terminal between this read
    // and the lock of the start path. The spec-prohibited "attach to
    // terminal, drop signal" outcome could then come back. Both calls share
    // one connection and outer transaction. So this lock is held through the
    // start path and released only on outer commit or rollback.
    let Some(existing) =
        try_load_active_execution_for_update(conn, workflow_name, workflow_id).await?
    else {
        return Ok(requested);
    };
    if matches!(existing.state.as_str(), "RUNNING" | "PAUSED") {
        // PAUSED is a non-terminal active state (issue #383). Keep the
        // requested policy so the start path attaches to the existing run.
        // The signal is queued for delivery on resume, as with a direct
        // send_signal. Only a truly terminal prior is upgraded below.
        Ok(requested)
    } else {
        // Non-RUNNING prior under a non-rejecting policy. Upgrade, so the
        // start transaction takes the `replace_execution` path (seal prior,
        // insert fresh, append WorkflowStarted). Then the signal can land.
        Ok(WorkflowIdReusePolicy::TerminateIfRunning)
    }
}

/// Domain-separated advisory-lock namespace for one `(workflow_name,
/// workflow_id)` business key (issue #948, comment 4053489196).
///
/// Length-prefixes `workflow_name` so two distinct keys can never resolve to
/// the same namespace string. A bare `format!("{workflow_name}:{workflow_id}")`
/// would let `("ab", "c")` and `("a", "b:c")` hash identically, since both
/// join to `"ab:c"`-shaped text once either field itself contains the `:`
/// separator. Recording the decimal length up front fixes exactly where
/// `workflow_name` ends, so no content in either field can shift the
/// boundary.
#[cfg(feature = "db")]
fn admission_lock_namespace(workflow_name: &str, workflow_id: &str) -> String {
    format!(
        "exec_admission:v1:{}:{workflow_name}:{workflow_id}",
        workflow_name.len()
    )
}

/// Serialize the whole admission decision for one `(workflow_name,
/// workflow_id)` business key behind a transaction-scoped advisory lock
/// (issue #948, comment 4053489196, follow-up to c52d895).
///
/// Taken unconditionally, first, inside the admission transaction in
/// [`start_or_load_workflow_execution_collect_with_codecs_and_quota_override`].
/// Every reuse policy funnels through that one transaction. This single
/// call point therefore serializes the occupant check, the reconciled-seal
/// lookup, and the fresh `INSERT`, against every other start racing the
/// same key.
///
/// Also taken first, for the same reason, at the top of the outer
/// transactions in `signal_with_start_workflow_execution_with_metrics_and_
/// codecs` and `update_with_start_workflow_execution_with_metrics_and_
/// codecs` (issue #1596 review, `comment_id` 4055601101). Both resolve their
/// effective reuse policy through a `FOR UPDATE` row lock on the incumbent
/// row. Taking that row lock before this advisory lock would let a
/// concurrent ordinary start -- which takes this lock first -- form a
/// row-lock/advisory-lock cycle. One lock order, taken first on every
/// admission path, closes it.
///
/// # Why the partial unique index does not already do this
///
/// The active-uniqueness index only covers non-sealed rows. A reconciled
/// `MIGRATED` seal is deliberately excluded from it too (issue #1317). Two
/// concurrent starts can therefore both find no occupant, and both read
/// the same reconciled seal, and both act on it. A third transaction's
/// plain `INSERT` for the same key can land in between. Nothing in the
/// index serializes that interleaving. This lock closes the window for
/// every reuse policy, not only the two that read the reconciled seal.
///
/// `pg_advisory_xact_lock` releases automatically at commit or rollback, so
/// it needs no explicit unlock and cannot outlive the admission
/// transaction it guards.
///
/// A shared reference lets a start send it in the pipeline of its `BEGIN`.
#[cfg(feature = "db")]
pub(super) async fn lock_execution_admission(
    shared: &AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<()> {
    let mut shared = shared;
    let namespace = admission_lock_namespace(workflow_name, workflow_id);
    diesel::sql_query("SELECT pg_advisory_xact_lock(hashtext($1)::bigint)")
        .bind::<diesel::sql_types::Text, _>(namespace)
        .cache_prepared()
        .execute(&mut shared)
        .await
        .map_err(database_error)?;
    Ok(())
}

/// Locking variant of [`try_load_by_key`] used by
/// [`signal_with_start_workflow_execution`]'s resolver. Returns `None` when
/// no active execution exists. Takes `FOR UPDATE`, so the outer transaction
/// of the caller holds the row lock until commit. That prevents a RUNNING ->
/// terminal race between the resolver decision and the `FOR UPDATE` lookup of
/// the start path.
pub(super) async fn try_load_active_execution_for_update(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<Option<WorkflowExecution>> {
    // An observed-terminal `MIGRATED` seal no longer occupies the
    // active-uniqueness slot (issue #1317). The widened index already
    // excludes it. Callers of this function read `Some` as "a prior
    // occupies the slot": the admission gate's
    // `start_will_create_new_execution` check, and the `signal_with_start`
    // policy resolver. Neither has a `seal_observed_terminal` check of its
    // own. A sole reconciled seal must therefore read as `None` here,
    // matching the INSERT it would not actually block.
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::state.ne_all(["CONTINUED_AS_NEW", "TERMINATED"]))
        .filter(harvest_workflow_executions::migrated_run_terminal_at.is_null())
        .select(WorkflowExecution::as_select())
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(database_error)
}

/// Cross-execution idempotency dedupe for `signal_with_start`.
///
/// Returns the most recent workflow execution of `(workflow_name, workflow_id)`
/// that has a `harvest_signals` row with this `idempotency_key`. The per-shard
/// partial unique index on `(workflow_exec_id, idempotency_key)` enforces
/// uniqueness within one execution only. This query scopes the dedupe to the
/// logical workflow. A webhook retry can arrive after the prior signal drove
/// its execution to a terminal state. It is then recognised as a duplicate
/// and short-circuited before any fresh start or replacement.
/// Read-only shared committed-replay lookup for `signal_with_start`
/// idempotency, scoped `(workflow_name, workflow_id, idempotency_key)`, joining
/// `harvest_signals` → `harvest_workflow_executions` (no state filter, newest
/// signal first). BOTH the in-lock authoritative dedup and the read-only
/// handler-edge fast-path probe use it. One source of truth means the two can
/// never drift.
pub async fn lookup_idempotent_signal_dedupe(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    idempotency_key: &str,
) -> HarvestResult<Option<WorkflowExecution>> {
    use diesel::JoinOnDsl;

    harvest_signals::table
        .inner_join(
            harvest_workflow_executions::table
                .on(harvest_signals::workflow_exec_id.eq(harvest_workflow_executions::id)),
        )
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_signals::idempotency_key.eq(idempotency_key))
        // A reset with the `Buffer` policy copies a keyed row onto the fork
        // with the source `received_at` (issue #2004). The source row stays.
        // On a tie, the newer execution is the live run.
        .order_by((
            harvest_signals::received_at.desc(),
            harvest_workflow_executions::created_at.desc(),
        ))
        .select(WorkflowExecution::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(database_error)
}

/// Insert a signal row, returning `false` when the idempotency key collides
/// with an already-staged signal for the same execution.
pub(super) async fn stage_signal_with_idempotency(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    signal_name: &str,
    payload: serde_json::Value,
    idempotency_key: Option<&str>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<bool> {
    let row = NewHarvestSignal {
        workflow_exec_id: exec_id.as_uuid(),
        signal_name,
        payload: codecs.encode_column(&payload)?,
        idempotency_key,
    };

    let inserted = diesel::insert_into(harvest_signals::table)
        .values(&row)
        .on_conflict_do_nothing()
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(database_error)?;

    if inserted == 0 {
        // Idempotency-key collision — the prior insert already queued an
        // equivalent signal. This is the dedup happy path.
        return Ok(false);
    }

    queue::wake_workflow_task(conn, exec_id).await?;
    Ok(true)
}

/// Locking lookup used inside the start transaction when a policy decision may
/// modify or replace the existing row.
pub(super) async fn load_workflow_execution_by_key_for_update(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<WorkflowExecution> {
    // A reconciled `MIGRATED` seal (`migrated_run_terminal_at` set) and a
    // fresh replacement row can both match this filter at once (issue
    // #1317 review). The seal is excluded from the active partial index.
    // It is not excluded from this non-sealed filter, which only excludes
    // `CONTINUED_AS_NEW`/`TERMINATED`. Order the released seal LAST so a
    // live replacement always wins the `for_update` lock. The seal is
    // only ever returned when it is the sole match.
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::state.ne_all(["CONTINUED_AS_NEW", "TERMINATED"]))
        .order(
            harvest_workflow_executions::migrated_run_terminal_at
                .is_null()
                .desc(),
        )
        .select(WorkflowExecution::as_select())
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(database_error)?
        .ok_or_else(|| {
            HarvestError::NotFound(format!("workflow execution {workflow_name}/{workflow_id}"))
        })
}

#[cfg(test)]
mod with_start_shared_unit_tests {
    use super::{
        SWS_LIVE_STATES, StartCancelledRun, StartEffects, StartWorkflowParams, UWS_LIVE_STATES,
        UpdateWithStartParams, is_live_state, should_escalate_terminal_prior,
    };
    use crate::types::{ExecutionId, StartSource, UpdateId, WorkflowIdReusePolicy as R};

    #[test]
    fn live_states_differ_only_by_suspended() {
        for state in ["RUNNING", "PAUSED"] {
            assert!(is_live_state(state, SWS_LIVE_STATES));
            assert!(is_live_state(state, UWS_LIVE_STATES));
        }
        assert!(!is_live_state("SUSPENDED", SWS_LIVE_STATES));
        assert!(is_live_state("SUSPENDED", UWS_LIVE_STATES));
        for state in ["COMPLETED", "FAILED", "CANCELLED", "TERMINATED"] {
            assert!(!is_live_state(state, SWS_LIVE_STATES));
            assert!(!is_live_state(state, UWS_LIVE_STATES));
        }
    }

    #[test]
    fn escalation_needs_a_terminal_prior_and_an_allow_policy_and_no_debounce() {
        let go = |state, debounced, policy| {
            should_escalate_terminal_prior(state, SWS_LIVE_STATES, debounced, policy)
        };
        assert!(go("COMPLETED", false, R::AllowDuplicate));
        assert!(go("FAILED", false, R::AllowDuplicateFailedOnly));
        assert!(!go("RUNNING", false, R::AllowDuplicate));
        assert!(!go("PAUSED", false, R::AllowDuplicate));
        assert!(!go("COMPLETED", true, R::AllowDuplicate));
        assert!(!go("COMPLETED", false, R::RejectDuplicate));
        assert!(!go("COMPLETED", false, R::TerminateIfRunning));
        // SUSPENDED is live only for update-with-start.
        let suspended =
            |live| should_escalate_terminal_prior("SUSPENDED", live, false, R::AllowDuplicate);
        assert!(suspended(SWS_LIVE_STATES));
        assert!(!suspended(UWS_LIVE_STATES));
    }

    fn update_request() -> UpdateWithStartParams<'static> {
        UpdateWithStartParams {
            workflow_name: "wf",
            workflow_id: "id-1",
            exec_id: ExecutionId::new(),
            input: serde_json::json!({"in": 1}),
            parent_id: Some(uuid::Uuid::nil()),
            queue_name: "q",
            execution_timeout: Some(jiff::SignedDuration::from_secs(10)),
            memo: Some(serde_json::json!({"m": 1})),
            search_attrs: Some(serde_json::json!({"s": 1})),
            reuse_policy: R::AllowDuplicate,
            trace_context: None,
            max_execution_timeout_ceiling: Some(jiff::SignedDuration::from_secs(20)),
            chain_execution_timeout: Some(jiff::SignedDuration::from_secs(30)),
            max_workflow_chain_timeout_ceiling: Some(jiff::SignedDuration::from_secs(40)),
            concurrency_key: Some("ck".to_string()),
            concurrency_limit: Some(3),
            concurrency_on_conflict: crate::concurrency::ConcurrencyOnConflict::CancelRunning,
            update_id: UpdateId::new(),
            update_name: "u".to_string(),
            update_args: serde_json::json!({}),
            idempotency_key: None,
            max_workflow_input_bytes: 99,
            owner: Some("o"),
            runbook_url: Some("r"),
            severity: Some("s"),
            context_headers: Some([("h".to_string(), "v".to_string())].into()),
            sla: Some(jiff::SignedDuration::from_secs(5)),
            workflow_retry_policy: Some(serde_json::json!({"max_attempts": 3})),
            max_workflow_attempts_ceiling: Some(4),
            reject_fresh_if_debounced: false,
            tenant: None,
        }
    }

    #[test]
    fn builder_forwards_common_fields_and_takes_provenance_as_data() {
        let request = update_request();
        let exec_id = ExecutionId::new();
        let p: StartWorkflowParams<'_> = with_start_params!(
            request,
            exec_id,
            R::TerminateIfRunning,
            StartSource::Webhook,
            Some("ref-x")
        );
        assert_eq!(p.exec_id, exec_id);
        assert_eq!(p.reuse_policy, R::TerminateIfRunning);
        assert_eq!(p.start_source, StartSource::Webhook);
        assert_eq!(p.start_source_ref, Some("ref-x"));
        assert_eq!(p.workflow_id, "id-1");
        assert_eq!(p.queue_name, "q");
        assert_eq!(p.input, request.input);
        assert_eq!(p.parent_id, request.parent_id);
        assert_eq!(p.memo, request.memo);
        assert_eq!(p.search_attrs, request.search_attrs);
        assert_eq!(p.execution_timeout, request.execution_timeout);
        assert_eq!(p.chain_execution_timeout, request.chain_execution_timeout);
        assert_eq!(
            p.max_workflow_chain_timeout_ceiling,
            request.max_workflow_chain_timeout_ceiling
        );
        assert_eq!(p.inherited_chain_deadline_at, None);
        assert_eq!(p.concurrency_key.as_deref(), Some("ck"));
        assert_eq!(p.concurrency_limit, Some(3));
        assert_eq!(
            p.concurrency_on_conflict,
            crate::concurrency::ConcurrencyOnConflict::CancelRunning
        );
        assert_eq!(
            p.max_execution_timeout_ceiling,
            request.max_execution_timeout_ceiling
        );
        assert_eq!(p.context_headers, request.context_headers);
        assert_eq!(p.owner, Some("o"));
        assert_eq!(p.runbook_url, Some("r"));
        assert_eq!(p.severity, Some("s"));
        assert_eq!(p.sla, request.sla);
        assert_eq!(p.max_workflow_attempts_ceiling, Some(4));
        assert_eq!(p.workflow_attempt, 1);
        // The start step enforces the input cap; the builder never sets it.
        assert_eq!(p.max_workflow_input_bytes, 0);
    }

    #[test]
    fn absorb_appends_every_deferred_list() {
        let check = || crate::execution::DeferredCheck::new(ExecutionId::new(), "wf".to_string());
        let cancel = || StartCancelledRun::terminated("wf".to_string(), "q".to_string());
        let mut effects = StartEffects::default();
        effects.absorb((Vec::new(), vec![check()], vec![cancel(), cancel()]));
        effects.absorb((
            Vec::new(),
            vec![check()],
            vec![cancel(), cancel(), cancel()],
        ));
        assert_eq!(effects.starts.len(), 0);
        assert_eq!(effects.checks.len(), 2);
        assert_eq!(effects.cancels.len(), 5);
    }
}
