//! Execution rows, successors and workflow retries.

use autumn_harvest::payload_depth::PAYLOAD_TOO_DEEP_ERROR_TYPE;
use autumn_harvest::run_defaults::RunDefaultsCache;
use autumn_harvest::{ExecutionId, WorkflowEvent};
use rusqlite::Connection;
use serde_json::Value;

use crate::error::SqliteResult;
use crate::shard_identity::IdMint;
use crate::{queue, store};

use super::admission;
use super::outcome::StartOutcome;
use super::spec::chain_deadline_at;
use super::start_tx::FreshRun;
use super::support::duration_to_millis_ceil;

/// Delete the pending tasks, unfired timers and staged signals of a sealed
/// `exec`, inside the caller's transaction. Fail its running remote tasks,
/// so a late result of the market changes nothing. No drive uses them again, and
/// retention removes them only with the whole run (issue #2031). A keyed
/// signal stays, so a retry of its key still dedupes (issue #2028).
pub(super) fn delete_open_rows(conn: &Connection, exec: ExecutionId) -> SqliteResult<()> {
    crate::remote_task::close_running(conn, exec)?;
    queue::delete_pending_tasks_for_execution(conn, exec)?;
    queue::delete_unfired_timers_for_execution(conn, exec)?;
    queue::delete_undelivered_signals_for_execution(conn, exec)?;
    Ok(())
}

/// Close the open rows of the failed `exec`, and keep them for a redrive
/// (issue #3095).
///
/// A run with a dead letter can reopen. Its history still holds each
/// scheduled activity and each started timer, so the reopened run never adds
/// these rows again. A delete would make it wait for ever. So a pending task
/// goes `FAILED`, as the Postgres seal does, and an open timer is held. An
/// undelivered signal stays, as on Postgres. A run with no dead letter never
/// reopens, so its rows go.
pub(super) fn close_failed_rows(conn: &Connection, exec: ExecutionId) -> SqliteResult<()> {
    if !crate::dead_letter::run_has_one(conn, exec)? {
        return delete_open_rows(conn, exec);
    }
    crate::remote_task::close_running(conn, exec)?;
    queue::close_pending_tasks(conn, exec)?;
    queue::hold_open_timers(conn, exec)?;
    Ok(())
}

/// Insert a fresh execution row + its `WorkflowStarted` event inside the caller's
/// start transaction (issue #1068), returning a `created == true`
/// [`StartOutcome`]. `Some(id)` in `business_id` records the caller's verbatim
/// business `workflow_id`. `None` defaults it to the new exec-id string form, so
/// `ctx.info().workflow_id` is never empty and is distinct per run (issue #698).
/// A claimed file takes a planned id instead (see [`IdMint::workflow_id`]).
/// The exec id encodes the slot of a claimed file.
/// The `input` is moved into the `WorkflowStarted` event (borrowed once for the
/// row insert first), so it is serialized exactly once.
///
/// The concurrency and quota options of `fresh.admission` apply to the new
/// run. A quota refusal returns an error, so the caller drops the
/// transaction.
pub(super) fn insert_fresh_execution(
    conn: &Connection,
    workflow_name: &str,
    business_id: Option<&str>,
    input: Value,
    fresh: FreshRun<'_>,
) -> SqliteResult<StartOutcome> {
    let exec = fresh.mint.exec_id();
    let workflow_id = match business_id {
        Some(id) => id.to_string(),
        None => fresh.mint.workflow_id(workflow_name, exec)?,
    };
    // The keys come from the input before the insert takes it. Keys that a
    // remote verdict resolved win.
    let keys = match fresh.frozen_keys {
        Some(keys) => Some(keys.clone()),
        None => fresh.admission.map(|p| p.run_keys(&input)).transpose()?,
    };
    insert_run(conn, exec, workflow_name, &workflow_id, input, fresh)?;
    if let (Some(policy), Some(keys)) = (fresh.admission, &keys) {
        admission::admit_run(
            conn,
            fresh.metrics,
            exec,
            workflow_name,
            policy,
            keys,
            Some((fresh.superseded, fresh.started_at)),
        )?;
    }
    Ok(StartOutcome {
        exec_id: exec,
        created: true,
        deduplicated: false,
    })
}

/// The fields that a new run starts with. These are the memo and the search
/// attributes (issue #2027), the tenant of a caller start (issue #1977), the
/// callback targets and the context headers.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct RunFields<'a> {
    pub(super) memo: Option<&'a Value>,
    pub(super) search_attrs: Option<&'a serde_json::Map<String, Value>>,
    /// The verified tenant of a caller start. The start copies it into the
    /// [`store::RunConfig`] of the run, which stores it.
    pub(super) tenant: Option<&'a str>,
    /// The per-run completion-callback targets of a caller start.
    pub(super) completion_callbacks: Option<&'a Value>,
    /// The ambient context headers of a caller start.
    pub(super) context_headers: Option<&'a std::collections::HashMap<String, String>>,
    /// The task queue of a caller start. The start copies it into the
    /// [`store::RunConfig`] of the run, which stores it.
    pub(super) queue: Option<&'a str>,
    /// How the run started, as the Postgres `start_source` column records
    /// it. `None` stores no source.
    pub(super) start_source: Option<&'a str>,
    /// The run or the key that the run started from, as the Postgres
    /// `start_source_ref` column records it.
    pub(super) start_source_ref: Option<&'a str>,
    /// The claim priority of a caller start, as `Priority::as_i32` gives it.
    pub(super) priority: i32,
    /// The fairness key of a caller start. `None` reads the quota key.
    pub(super) fairness_key: Option<&'a str>,
}

/// Insert a `RUNNING` row for `exec` and its `WorkflowStarted` event. A
/// start, a continue-as-new successor and a retry successor share it.
///
/// `started_at` is the epoch-millisecond start of the run. `WorkflowStarted`
/// carries it, as Postgres stamps its target start time. `ctx.deadline()`
/// counts from it, so it matches the stored deadline (issue #2029).
///
/// The row stores the event time as `started_at` in microseconds (issue
/// #2027), so a time filter and the history agree.
pub(super) fn insert_run(
    conn: &Connection,
    exec: ExecutionId,
    workflow_name: &str,
    workflow_id: &str,
    input: Value,
    fresh: FreshRun<'_>,
) -> SqliteResult<()> {
    store::insert_execution_with_config(
        conn,
        exec,
        workflow_name,
        workflow_id,
        &input,
        fresh.config,
    )?;
    let started_at = autumn_harvest::time::from_millisecond_clamped(fresh.started_at);
    store::set_start_fields(
        conn,
        exec,
        started_at.as_microsecond(),
        store::StartFields {
            memo: fresh.fields.memo,
            search_attrs: fresh.fields.search_attrs,
            completion_callbacks: fresh.fields.completion_callbacks,
            context_headers: fresh.fields.context_headers,
        },
    )?;
    if let Some(source) = fresh.fields.start_source {
        store::stamp_start_source(conn, exec, source, fresh.fields.start_source_ref)?;
    }
    store::append_event(
        conn,
        exec,
        &WorkflowEvent::workflow_started(input, started_at),
    )
}

/// How a successor run takes the chain lifetime cap of its source.
#[derive(Debug, Clone, Copy)]
pub(super) enum ChainMode {
    /// A retry or a same-type continue-as-new. The successor belongs to the
    /// chain of its source, so both chain values carry over verbatim.
    Continue,
    /// A reset or a fork. A new chain origin keeps the chain cap of its
    /// source, and its chain deadline counts from its own start. No ceiling
    /// applies, as on Postgres.
    NewOrigin,
    /// A rerun. A new chain origin that applies the fleet ceilings again, as
    /// a fresh start does.
    Rerun(super::RunCeilings),
}

/// The [`store::RunConfig`] of a successor of a run with `config` (issue
/// #2029).
///
/// The successor keeps the timeout, the SLA budget and the retry policy. Its
/// deadline and its SLA deadline count from `anchor`, its own start. Its SLA
/// has not breached. A continue-as-new starts at attempt 1. A
/// retry passes the next attempt and the failed run. The successor keeps the
/// tenant (issue #1977). `chain` says how it takes the chain lifetime cap.
pub(super) fn successor_config(
    config: store::RunConfig,
    anchor: i64,
    start_at: Option<i64>,
    attempt: u32,
    retry_of: Option<ExecutionId>,
    chain: ChainMode,
) -> store::RunConfig {
    let (timeout_ms, chain_ms) = match chain {
        ChainMode::Continue | ChainMode::NewOrigin => (
            config.execution_timeout_ms,
            config.chain_execution_timeout_ms,
        ),
        ChainMode::Rerun(ceilings) => rerun_timeouts(&config, ceilings),
    };
    let chain_deadline_at = match chain {
        ChainMode::Continue => config.chain_deadline_at,
        ChainMode::NewOrigin | ChainMode::Rerun(_) => {
            chain_ms.and_then(|ms| chain_deadline_at(anchor, ms))
        }
    };
    // A capped timeout clamps the SLA again, as the Postgres start does.
    let sla_ms = config
        .sla_ms
        .map(|sla| timeout_ms.map_or(sla, |hard| sla.min(hard)));
    store::RunConfig {
        execution_timeout_ms: timeout_ms,
        deadline_at: timeout_ms.map(|ms| anchor.saturating_add(ms)),
        start_at,
        attempt,
        retry_policy_json: config.retry_policy_json,
        retry_of,
        local_retry_at: None,
        sla_ms,
        sla_deadline_at: sla_ms.map(|ms| anchor.saturating_add(ms)),
        tenant: config.tenant,
        chain_execution_timeout_ms: chain_ms,
        chain_deadline_at,
        queue_name: config.queue_name,
        build: config.build,
        // A retry keeps the priority of the failed run, as on Postgres.
        // Another successor starts at the default priority.
        priority: if retry_of.is_some() {
            config.priority
        } else {
            0
        },
        fairness_key: config.fairness_key,
    }
}

/// The run timeout and the chain cap of a rerun of a run with `config`.
///
/// The execution ceiling caps the timeout of the source. The chain ceiling
/// resolves with the chain cap of the source under the start rule. So the
/// ceiling is also the default of a source with no chain cap.
fn rerun_timeouts(
    config: &store::RunConfig,
    ceilings: super::RunCeilings,
) -> (Option<i64>, Option<i64>) {
    let timeout_ms = config.execution_timeout_ms.map(|ms| {
        ceilings
            .max_workflow_execution_timeout
            .map_or(ms, |ceiling| ms.min(duration_to_millis_ceil(ceiling)))
    });
    let chain = autumn_harvest::timeout_rules::effective_chain_timeout(
        config
            .chain_execution_timeout_ms
            .map(jiff::SignedDuration::from_millis),
        ceilings
            .max_workflow_chain_timeout
            .and_then(autumn_harvest::time::from_std_bounded),
    );
    let chain_ms = chain
        .and_then(|d| std::time::Duration::try_from(d).ok())
        .map(duration_to_millis_ceil);
    (timeout_ms, chain_ms)
}

/// A workflow retry that a failed run starts (issue #2029).
pub(super) struct RetryPlan {
    /// The attempt number of the successor.
    attempt: u32,
    /// The epoch-millisecond start of the successor, after its backoff.
    start_at: i64,
}

/// The failed run that a retry plan reads: its stored values, its type and
/// its id.
pub(super) struct FailedRun<'a> {
    /// The stored values of the run, with its frozen retry policy.
    pub(super) config: &'a store::RunConfig,
    /// The workflow type of the run. Its run-default override applies.
    pub(super) workflow_name: &'a str,
    /// The failed run. Its id seeds the jitter.
    pub(super) exec: ExecutionId,
}

/// The retry of a run that failed with `failure`, if its policy allows one
/// (issue #2029).
///
/// The rules are the Postgres ones. The retry fields of the operator
/// override apply over the stored policy, unless a schedule chose it. The
/// fleet `ceiling` clamps the attempts of the override. A stored policy
/// that does not decode starts no retry. A run retries while its attempt is
/// below `max_attempts`. A `HandlerPanic` never retries. A typed failure
/// retries unless the policy lists its type. A legacy failure retries
/// unless the policy lists its message. The backoff uses the policy and a
/// seed from the failed exec id. This arm sees only an author failure, so
/// non-determinism, a cap, an unsupported feature and a timeout never
/// retry.
pub(super) fn retry_plan(
    run: &FailedRun<'_>,
    failure: &autumn_harvest::failure::DecodedWorkflowFailure,
    overrides: &RunDefaultsCache,
    ceiling: Option<u32>,
    now: i64,
) -> SqliteResult<Option<RetryPlan>> {
    let FailedRun {
        config,
        workflow_name,
        exec,
    } = *run;
    let Some(json) = &config.retry_policy_json else {
        return Ok(None);
    };
    let stored: Value = serde_json::from_str(json)?;
    let Some((policy, source)) = autumn_harvest::workflow_retry::decode_stored(&stored) else {
        return Ok(None);
    };
    // A retry successor copies the stored policy, never this one. So a clear
    // of the override restores the code value at the next failure.
    let policy = overrides.apply_retry(workflow_name, policy, source, ceiling);
    let error_type = failure.error_type.as_deref();
    if config.attempt >= policy.max_attempts
        || error_type == Some(autumn_harvest::failure::ERROR_TYPE_HANDLER_PANIC)
        // A deep result is the same on every attempt (issue #2224).
        || error_type == Some(PAYLOAD_TOO_DEEP_ERROR_TYPE)
    {
        return Ok(None);
    }
    let non_retryable = error_type.map_or_else(
        || policy.is_non_retryable(None, &failure.message),
        |kind| policy.is_non_retryable(Some(kind), ""),
    );
    if non_retryable {
        return Ok(None);
    }
    // The seed is the one the Postgres worker uses, so the jitter matches.
    let seed = u64::from_le_bytes(exec.as_uuid().as_bytes()[..8].try_into().unwrap_or([0; 8]));
    let delay =
        autumn_harvest::policy::compute_retry_delay_with_seed(&policy, config.attempt, seed);
    Ok(Some(RetryPlan {
        attempt: config.attempt.saturating_add(1),
        start_at: now.saturating_add(duration_to_millis_ceil(delay)),
    }))
}

/// Start the retry of the failed `exec`, inside its failure transaction
/// (issue #2029).
///
/// The successor gets the same input, timeout and policy, and the next
/// attempt. Its `workflow_id` is its own exec id, as on Postgres. Its exec id
/// encodes the slot of the file, as Postgres encodes the current shard. Every
/// signal row of `exec` moves to it, undelivered. The failed run then gets
/// `WorkflowRetryScheduled` after its `WorkflowFailed`.
pub(super) fn start_retry(
    conn: &Connection,
    exec: ExecutionId,
    workflow_name: &str,
    config: store::RunConfig,
    plan: &RetryPlan,
    mint: IdMint<'_>,
    metrics: &dyn autumn_harvest::telemetry::MetricsRecorder,
) -> SqliteResult<()> {
    let successor = mint.exec_id();
    let input = store::execution_input(conn, exec)?;
    // A Postgres retry is a fresh start, so the build policy of its queue
    // picks its build by the new execution id.
    let config = store::RunConfig {
        build: store::RunBuild::Policy,
        ..successor_config(
            config,
            plan.start_at,
            Some(plan.start_at),
            plan.attempt,
            Some(exec),
            ChainMode::Continue,
        )
    };
    insert_run(
        conn,
        successor,
        workflow_name,
        &successor.to_string(),
        input,
        FreshRun {
            config: &config,
            started_at: plan.start_at,
            fields: RunFields::default(),
            input_check: None,
            admission: None,
            frozen_keys: None,
            gated: None,
            shed: None,
            mint,
            superseded: super::completion::Fire::Off,
            metrics,
        },
    )?;
    // A retry is the same logical run. It keeps the memo, the search
    // attributes (issue #2027) and the schedule (issue #2031), as on Postgres.
    store::copy_inherited_fields(conn, exec, successor)?;
    // A retry also keeps the start source and its reference, as on Postgres.
    // It is not a new start of its own.
    store::copy_start_source(conn, exec, successor)?;
    queue::move_all_signals_to_retry(conn, exec, successor)?;
    store::append_event(
        conn,
        exec,
        &WorkflowEvent::WorkflowRetryScheduled {
            retry_exec_id: successor,
            attempt: plan.attempt,
            fire_at: autumn_harvest::time::from_millisecond_clamped(plan.start_at),
        },
    )
}
