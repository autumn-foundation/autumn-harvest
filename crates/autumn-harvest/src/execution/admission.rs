//! Admission checks of a fresh start: the start gate, load shedding and quota.

use diesel_async::AsyncPgConnection;

use super::params::StartWorkflowParams;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::types::ExecutionId;

/// Evaluate the admission gate for a start against the process-global gate cache
/// (issue #618, PR #1014). Returns `Some((gate_id, reason, scope_kind))` on a
/// match, `None` when no gate matches or no cache is installed.
fn evaluate_start_gate(
    mode: crate::admission_gate::GateMode,
    workflow_name: &str,
    queue_name: &str,
    shard_id: i32,
    owner: Option<&str>,
) -> Option<(uuid::Uuid, String, &'static str)> {
    let cache = crate::admission_gate::global_admission_gate_cache()?;
    match mode {
        crate::admission_gate::GateMode::Check => {
            cache.check(workflow_name, queue_name, shard_id, owner)
        }
        crate::admission_gate::GateMode::CheckCached => {
            cache.check_cached(workflow_name, queue_name, shard_id, owner)
        }
    }
}

/// Admit or refuse a start that will create a new execution.
///
/// The manual gate runs first and returns [`HarvestError::AdmissionBlocked`].
/// Load shedding (issue #1794) runs second and returns
/// [`HarvestError::LoadShed`]. Each refusal records its metric once.
pub fn admit_fresh_start(
    mode: crate::admission_gate::GateMode,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    workflow_name: &str,
    queue_name: &str,
    shard_id: i32,
    owner: Option<&str>,
) -> HarvestResult<()> {
    if let Some((gate_id, reason, scope_kind)) =
        evaluate_start_gate(mode, workflow_name, queue_name, shard_id, owner)
    {
        record_start_gate_block(metrics, scope_kind, &reason);
        return Err(HarvestError::AdmissionBlocked { gate_id, reason });
    }
    if let Some(decision) = evaluate_load_shed(mode, queue_name) {
        record_load_shed_rejected(metrics, &decision.queue);
        return Err(HarvestError::LoadShed {
            queue: decision.queue,
            oldest_pending_age_secs: decision.oldest_pending_age_secs,
            retry_after_secs: decision.retry_after_secs,
        });
    }
    Ok(())
}

/// Ask the published load shedder whether to shed a start on `queue_name`.
///
/// Only [`GateMode::Check`](crate::admission_gate::GateMode::Check) sheds. A
/// `CheckCached` caller is an internal producer or a continuation. It cannot
/// act on `Retry-After`.
fn evaluate_load_shed(
    mode: crate::admission_gate::GateMode,
    queue_name: &str,
) -> Option<crate::load_shed::ShedDecision> {
    if mode != crate::admission_gate::GateMode::Check {
        return None;
    }
    let cache = crate::admission_gate::global_admission_gate_cache()?;
    cache
        .load_shedder()
        .check(queue_name, std::time::Instant::now())
}

/// Record a `harvest.load_shed.rejected` count (issue #1794).
///
/// The recorder choice is the same as in [`record_start_gate_block`].
fn record_load_shed_rejected(
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    queue: &str,
) {
    if let Some(m) = metrics {
        m.record_load_shed_rejected(queue);
    } else if let Some(g) = crate::admission_gate::global_admission_metrics() {
        g.record_load_shed_rejected(queue);
    }
}

/// Record a `harvest.admission.blocked` count for a gated start (issue #618, PR
/// #1014). Prefer the caller-supplied recorder, else the process-global one the
/// plugin publishes at boot. So a block on a metrics-less internal start path
/// (cancel / terminate / parent-close cascade) is still counted.
fn record_start_gate_block(
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    scope_kind: &str,
    reason: &str,
) {
    let label = crate::admission_gate::reason_label(reason);
    if let Some(m) = metrics {
        m.record_admission_blocked(scope_kind, label);
    } else if let Some(g) = crate::admission_gate::global_admission_metrics() {
        g.record_admission_blocked(scope_kind, label);
    }
}

/// Emit `harvest.quota.rejected{workflow, resource}` (issue #946) for a fresh
/// start rejected by a declared per-tenant [`crate::quota::QuotaPolicy`] cap.
///
/// Mirrors [`record_start_gate_block`] exactly. It prefers the caller-supplied
/// `metrics` recorder, which the live worker/HTTP-request path always has. It
/// falls back to the process-global admission-metrics recorder the plugin
/// publishes at boot. That serves the rarer background-scanner call sites that
/// carry no recorder of their own. The resolved tenant key is deliberately
/// never passed here -- see [`crate::telemetry::METRIC_QUOTA_REJECTED`] for why.
fn record_quota_rejected_metric(
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    workflow_name: &str,
    resource: crate::quota::QuotaResource,
) {
    if let Some(m) = metrics {
        m.record_quota_rejected(workflow_name, resource.as_str());
    } else if let Some(g) = crate::admission_gate::global_admission_metrics() {
        g.record_quota_rejected(workflow_name, resource.as_str());
    }
}

/// A `cancel_running` supersede pass that has not run yet.
///
/// Described so [`enforce_quota_admission`] can dry-run its own credit, under
/// its own quota lock. See that function's doc comment (issue #1228).
pub struct PendingSupersede<'a> {
    pub(crate) concurrency_key: &'a str,
    pub(crate) concurrency_limit: u32,
    pub(crate) self_exec_id: ExecutionId,
}

/// The policy and the key that [`enforce_quota_admission`] enforces.
///
/// `None` means that it sends no statement and admits.
pub(super) fn applicable_quota(
    quota_policy: Option<crate::quota::QuotaPolicy>,
    quota_key: Option<&str>,
) -> Option<(crate::quota::QuotaPolicy, &str)> {
    let policy = quota_policy.filter(crate::quota::QuotaPolicy::has_any_cap)?;
    Some((policy, quota_key?))
}

/// Refuse a start whose input is over the cap of the request (issue #252).
///
/// Only a start that creates a run asks. A duplicate resolves against the run
/// that exists, and it does not read the input.
pub(super) fn refuse_input_over_cap(request: &StartWorkflowParams<'_>) -> HarvestResult<()> {
    if request.max_workflow_input_bytes == 0 {
        return Ok(());
    }
    let observed = serde_json::to_string(&request.input).map_or(0, |s| s.len() as u64);
    if observed <= request.max_workflow_input_bytes {
        return Ok(());
    }
    Err(HarvestError::PayloadTooLarge {
        kind: crate::error::PayloadKind::WorkflowInput,
        observed_bytes: observed,
        cap_bytes: request.max_workflow_input_bytes,
        workflow_type: request.workflow_name.to_string(),
        activity_name: None,
    })
}

/// Enforce the declared per-tenant resource quota (issue #946) against a
/// row this transaction just inserted, before its `WorkflowStarted` event is
/// appended.
///
/// **The single source of truth for quota enforcement.** Both row-creation
/// branches inside [`start_or_load_workflow_execution_collect`]'s transaction
/// share it: the `on_conflict_do_nothing()` fresh-insert branch, and
/// [`replace_execution`]. The second is reached by
/// `AllowDuplicateFailedOnly`/`TerminateIfRunning`/a conflict-driven
/// `Terminate` replacing a prior row. Before this helper existed,
/// `replace_execution`'s three call sites bypassed enforcement entirely. A
/// caller could loop `TerminateIfRunning` or `AllowDuplicateFailedOnly`
/// against one stable `workflow_id`. That accumulated unbounded active
/// executions/history/DLQ rows for a key well past its declared cap.
///
/// `pub(crate)` (not private) so `worker.rs`'s spawned-child insertion paths
/// can call the SAME enforcement after inserting a child's row. These are
/// [`crate::worker::persist_all_started_child_workflows`]'s fan-out loop and
/// [`crate::worker::insert_awaited_child_execution`]. They do not duplicate
/// the "subtract 1 for the row this call just inserted" contract documented
/// below (issue #946). A spawned child accumulates its own
/// history/DLQ/active-execution footprint against its own declared quota,
/// exactly like any other registry-aware start. So it must not be invisible
/// to enforcement.
///
/// Two cases skip enforcement entirely. One is `has_any_cap()` false (a
/// declared `QuotaPolicy` with no `with_max_*` calls). The other is an
/// unresolvable key (missing/null/non-object input field). That mirrors the
/// fail-open behavior `concurrency_key IS NULL` already has at claim time for
/// issue #247. A no-policy workflow pays only the one cheap `Option` check
/// (AC9's "zero default overhead").
///
/// `pending_supersede` (issue #1228): describes a `cancel_running`
/// admission's supersede pass, which has not run yet. It WILL shed some
/// incumbents, and their history bytes, on the same key before the
/// transaction commits. This function dry-runs that shed count itself (see
/// below) and excludes those incumbents from usage, beyond the caller's own
/// row. Every caller except the fresh-insert path in
/// `start_or_load_workflow_execution_collect` and `replace_execution`
/// passes `None` (no effect).
///
/// The dry run happens HERE, after taking the quota lock below, not in the
/// caller (issue #1228). A scan taken before the lock can go
/// stale. A concurrent admission for the SAME quota key could consume the
/// credited capacity between the scan and this function's check. Taking the
/// lock first serializes every admission for this key through this
/// function. No such race survives.
///
/// `self_exec_id` (issue #1228) is always excluded from usage too,
/// via the SAME query as the credited incumbents -- see
/// [`crate::quota::load_quota_usage_excluding`]. It is not necessarily the
/// row `pending_supersede.self_exec_id` names. That field describes the
/// supersede pass specifically. `self_exec_id` here is whichever row THIS
/// admission's own quota check is being run for. They agree on the
/// fresh-insert and `replace_execution` paths, the only two that ever pass
/// `Some(pending_supersede)`. `self_exec_id` alone still matters on
/// [`run_latest_wins_supersede`]'s post-supersede recheck, which always
/// passes `None` for `pending_supersede`.
///
/// Returns the exact execution ids this admission credited (issue #1228).
/// The list is empty when `pending_supersede` was `None` or credited nothing.
/// The caller passes it on to [`run_latest_wins_supersede`], which reconciles
/// it against the real supersede pass's actual outcome once that pass runs.
pub async fn enforce_quota_admission(
    conn: &mut AsyncPgConnection,
    quota_policy: Option<crate::quota::QuotaPolicy>,
    quota_key: Option<&str>,
    workflow_name: &str,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    pending_supersede: Option<PendingSupersede<'_>>,
    self_exec_id: ExecutionId,
) -> HarvestResult<Vec<uuid::Uuid>> {
    let Some((policy, key)) = applicable_quota(quota_policy, quota_key) else {
        return Ok(Vec::new());
    };
    // The operator override of the caps applies here (issue #2408). Every
    // admission path calls this function, so none can skip the override.
    let policy = crate::run_defaults::current_quota_policy(workflow_name, policy);

    // Serialize check-then-admit for this key under a transaction-scoped
    // advisory lock (auto-released at commit or rollback). Concurrent starts
    // for the same key then cannot all observe stale pre-admission usage and
    // jointly overshoot the cap. `lock_concurrency_key` closes the same race
    // for issue #247. This lock uses a namespace-disjoint key, so the two
    // primitives' advisory locks can never collide.
    crate::quota::lock_quota_key(conn, workflow_name, key).await?;
    let credited_ids = if let Some(info) = pending_supersede {
        crate::concurrency::dry_run_supersede_credit(
            conn,
            workflow_name,
            info.concurrency_key,
            info.concurrency_limit,
            info.self_exec_id,
            key,
        )
        .await?
        .credited_ids
    } else {
        Vec::new()
    };
    // `self_exec_id` is excluded unconditionally. It is already `RUNNING`,
    // and would otherwise double-count itself against the very cap it is
    // being checked against (issue #946's original "-1" adjustment). That
    // adjustment is now folded into the same query as the credited
    // exclusions below, instead of a later, separately-computed
    // subtraction. See `load_quota_usage_excluding`'s own doc comment for
    // why that removes a staleness window rather than merely narrowing it.
    let mut excluded_ids = credited_ids.clone();
    excluded_ids.push(self_exec_id.as_uuid());
    let usage =
        crate::quota::load_quota_usage_excluding(conn, workflow_name, key, &excluded_ids).await?;
    if let Some(violation) = crate::quota::check_quota(&usage, &policy) {
        record_quota_rejected_metric(metrics, workflow_name, violation.resource);
        return Err(HarvestError::QuotaExceeded {
            workflow_name: workflow_name.to_string(),
            key: key.to_string(),
            resource: violation.resource,
            limit: violation.limit,
            current: violation.current,
        });
    }
    Ok(credited_ids)
}
