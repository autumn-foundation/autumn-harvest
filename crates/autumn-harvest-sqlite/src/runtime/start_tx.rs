//! The start transaction and the start matrix.

use autumn_harvest::types::StartSource;
use autumn_harvest::{
    ExecutionId, WorkflowCommand, WorkflowEvent, WorkflowIdReusePolicy, WorkflowInfo,
};
use rusqlite::Connection;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::shard_identity::IdMint;
use crate::{composition, queue, schedule, store};

use super::admission::AdmissionPolicy;
use super::cancel_seal::CANCELLED_STATE;
use super::checks::check_input_cap;
use super::completion::Fire;
use super::outcome::StartOutcome;
use super::run_rows::{RunFields, insert_fresh_execution};

/// The sealed terminal state a reuse-policy "replace" moves a superseded prior to
/// (issue #1068), mirroring the Postgres core's `replace_execution`. The
/// active-run reuse lookup ([`store::find_active_execution_by_key`]) excludes
/// sealed rows, so the fresh run takes the key.
pub(super) const SEALED_STATE: &str = "CONTINUED_AS_NEW";

/// Cancel-and-seal ONE active prior for a `TerminateIfRunning` replace (issue
/// #1068, PR #1080), inside the caller's start transaction.
///
/// If the prior is still `RUNNING`, append a `WorkflowCancelled` event recording
/// the forced cancellation. Clean up its PENDING task rows and unfired timers, so
/// no orphan can be claimed or fire against a run that is never driven again.
/// An already-terminal prior (`COMPLETED`, `FAILED` or `CANCELLED`) is sealed
/// WITHOUT a cancellation event. It has no PENDING tasks or unfired timers left
/// to clean up.
///
/// Every prior being sealed, RUNNING or already-terminal, also has its unkeyed
/// undelivered staged signals deleted. A keyed row stays (issue #2028). A signal
/// can be staged while the prior is RUNNING. It can then outlive the prior even
/// if the prior reaches COMPLETED/FAILED on its own (the workflow never awaited
/// that signal name). The row is then just as unreachable, regardless of which
/// state sealed it. Retention removes it only with the whole run, once the run
/// ages out (issue #2031). So the row would otherwise survive. Then seal to
/// [`SEALED_STATE`] so the prior leaves the active set.
///
/// Byte-identical to the pre-#1080 single-prior inline path. It is extracted so
/// the `TerminateIfRunning` arm can loop it over EVERY active row for the key
/// ([`store::find_active_executions_by_key`]). That reconciles a pre-#1068
/// database that already holds multiple RUNNING duplicates.
///
/// `now` is the epoch-millisecond time of the start. A live prior closes at
/// that time, so an injected clock or an as-of drive applies.
fn cancel_and_seal_prior(
    conn: &Connection,
    prior_exec: ExecutionId,
    prior_state: &str,
    reason: &str,
    now: i64,
) -> SqliteResult<()> {
    let cancelled = crate::pause::is_live(prior_state).then(|| WorkflowEvent::WorkflowCancelled {
        reason: reason.to_string(),
    });
    if let Some(event) = &cancelled {
        // The runtime counts the end of the prior after the commit, as the
        // Postgres start counts its cancelled prior.
        super::superseded_runs::record_replaced(conn, prior_exec)?;
        store::append_event(conn, prior_exec, event)?;
        crate::remote_task::close_running(conn, prior_exec)?;
        queue::delete_pending_tasks_for_execution(conn, prior_exec)?;
        queue::delete_unfired_timers_for_execution(conn, prior_exec)?;
    }
    // Unconditional (not inside the `if` above): an undelivered signal can outlive
    // a prior that reached COMPLETED/FAILED on its own, not only a cancelled one.
    queue::delete_undelivered_signals_for_execution(conn, prior_exec)?;
    store::seal_execution(conn, prior_exec, SEALED_STATE)?;
    // A live prior closes here, so settle its parent and its detached
    // children (issue #2026). A terminal prior settled them when it ended.
    // The new run replaces the prior, so no completion trigger fires, as in
    // the Postgres replace.
    if let Some(event) = &cancelled {
        composition::close_execution(conn, prior_exec, event, now, super::completion::Fire::Off)?;
    }
    Ok(())
}

/// Which start matrix applies (issue #2028).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StartMatrix {
    /// A plain start returns a terminal prior under `AllowDuplicate` and
    /// `AllowDuplicateFailedOnly`.
    Plain,
    /// Signal-with-start replaces a terminal prior instead, so the signal can
    /// land.
    SignalWithStart,
    /// Update-with-start replaces a terminal prior too, so the update can
    /// land. A replace cancels with the reason of a plain start, as the
    /// Postgres update-with-start does.
    UpdateWithStart,
}

impl StartMatrix {
    /// The `WorkflowCancelled` reason of a `RUNNING` prior that a replace
    /// cancels. Signal-with-start uses the Postgres text.
    const fn cancel_reason(self) -> &'static str {
        match self {
            Self::Plain | Self::UpdateWithStart => {
                "superseded by a TerminateIfRunning start (#1068)"
            }
            Self::SignalWithStart => "terminated by signal-with-start",
        }
    }

    /// Insert a fresh run of the key. A with-start call checks the input cap
    /// here, because an attach ignores the input. A plain start checks it
    /// before its transaction.
    fn insert_fresh(
        self,
        conn: &Connection,
        workflow_name: &str,
        workflow_id: Option<&str>,
        input: Value,
        fresh: FreshRun<'_>,
    ) -> SqliteResult<StartOutcome> {
        // An attach returns before this point, so only a new run meets the
        // gate and the shedder. A replace meets it after the seal of its prior. The caller
        // then drops the transaction, so the prior stays live. The gate
        // matches the queue that the run stores.
        if let Some(gates) = fresh.gated {
            let run = super::admission::gate::NewRun {
                workflow_name,
                queue: fresh.config.queue(),
                owner: fresh.admission.and_then(|policy| policy.owner),
            };
            super::admission::gate::check(conn, gates, fresh.metrics, run)?;
        }
        super::admission::gate::shed(fresh.shed, fresh.metrics, fresh.config.queue())?;
        if self != Self::Plain {
            let cap = fresh.admission.map_or_else(
                || AdmissionPolicy::default().input_cap(),
                AdmissionPolicy::input_cap,
            );
            check_input_cap(&input, cap)?;
        }
        if let Some(info) = fresh.input_check
            && let Err(violations) = info.validate_input(&input)
        {
            return Err(SqliteError::WorkflowInputInvalid {
                workflow: workflow_name.to_string(),
                violations,
            });
        }
        insert_fresh_execution(conn, workflow_name, workflow_id, input, fresh)
    }
}

/// The mutex keys that `commands` acquire (issue #2029).
pub(super) fn acquired_keys(commands: &[WorkflowCommand]) -> Vec<&str> {
    commands
        .iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::AcquireMutex { key, .. } => Some(key.as_str()),
            _ => None,
        })
        .collect()
}

/// The settings of a run that a start creates (issue #2029).
#[derive(Clone, Copy)]
pub(super) struct FreshRun<'a> {
    /// The timeout and retry policy, frozen at start.
    pub(super) config: &'a store::RunConfig,
    /// The epoch-millisecond start that `WorkflowStarted` carries.
    pub(super) started_at: i64,
    /// The memo and the search attributes (issue #2027).
    pub(super) fields: RunFields<'a>,
    /// The definition whose `input_schema` the input of a created run must
    /// meet (issue #2467). Only a signal-with-start sets it: the start route
    /// checks before its own attach decision, as on Postgres.
    pub(super) input_check: Option<&'a WorkflowInfo>,
    /// The admission options of the type. The new run gets its keys, its
    /// quota check and its input cap from them.
    pub(super) admission: Option<&'a AdmissionPolicy>,
    /// The keys that a remote verdict resolved for the run. They win over
    /// the keys that `admission` resolves, see `frozen_or`. A frozen policy
    /// holds no key expression, so it cannot resolve its own keys.
    pub(super) frozen_keys: Option<&'a super::admission::RunKeys>,
    /// Where the start reads the admission gates that can refuse the run. A
    /// producer that checks the gate itself, or that relays a start
    /// admitted before, sets `None`.
    pub(super) gated: Option<super::admission::gate::GateSource<'a>>,
    /// The load shedder that the new run meets after the gates. Only a
    /// caller that can act on `Retry-After` sets it, as the Postgres
    /// `GateMode::Check` callers do. `None` sheds nothing.
    pub(super) shed: Option<&'a autumn_harvest::load_shed::LoadShedder>,
    /// How the start mints the exec id, and the workflow id of a start with
    /// no business id.
    pub(super) mint: IdMint<'a>,
    /// How a `cancel_running` limit fires the completion triggers of a
    /// paused run that the start cancels. A successor never supersedes, so
    /// it passes `Fire::Off`.
    pub(super) superseded: Fire<'a>,
    /// The recorder of a quota refusal of the run.
    pub(super) metrics: &'a dyn autumn_harvest::telemetry::MetricsRecorder,
}

/// The run of one schedule slot.
pub(super) struct SlotStart {
    /// The new run, or the run that the slot already has.
    pub(super) exec_id: autumn_harvest::ExecutionId,
    /// The state of that run.
    pub(super) state: String,
    /// `true` when the call created the run.
    pub(super) created: bool,
}

/// Start the run of the slot `slot` of the schedule `workflow_name` inside
/// the caller's fire transaction (issue #2031).
///
/// A slot that already has its run creates no second one. The call then
/// returns that run with `created` false. `fresh` carries the run config,
/// the start time, the throttle policy and the id mint of the fire.
pub(super) fn start_slot(
    conn: &Connection,
    workflow_name: &str,
    slot: i64,
    input: &Value,
    fresh: FreshRun<'_>,
) -> SqliteResult<SlotStart> {
    let key = schedule::schedule_key(workflow_name, fresh.mint.schedule_slot());
    let workflow_id = schedule::slot_workflow_id(&key, slot);
    let mint = fresh.mint;
    match start_in_tx(
        conn,
        workflow_name,
        Some(&workflow_id),
        input.clone(),
        WorkflowIdReusePolicy::RejectDuplicate,
        StartMatrix::Plain,
        fresh,
    ) {
        Ok(outcome) => {
            store::set_schedule_run(
                conn,
                outcome.exec_id,
                workflow_name,
                schedule::ORIGIN_SCHEDULED,
                Some(slot.saturating_mul(1000)),
            )?;
            stamp_schedule_source(
                conn,
                outcome.exec_id,
                workflow_name,
                schedule::ORIGIN_SCHEDULED,
                mint,
            )?;
            Ok(SlotStart {
                exec_id: outcome.exec_id,
                state: "RUNNING".to_string(),
                created: true,
            })
        }
        Err(SqliteError::AlreadyExists {
            existing_exec_id,
            existing_state,
        }) => Ok(SlotStart {
            exec_id: existing_exec_id,
            state: existing_state,
            created: false,
        }),
        Err(err) => Err(err),
    }
}

/// Record the start source of `exec`, a run of the schedule of
/// `workflow_name` with the dispatch origin `origin`.
///
/// A backfill records the `backfill` source. A tick and a manual trigger
/// record the `schedule` source. The reference is the schedule id, as the
/// Postgres fire records it. The id names the schedule row of the slot of
/// `mint`.
pub(super) fn stamp_schedule_source(
    conn: &Connection,
    exec: autumn_harvest::ExecutionId,
    workflow_name: &str,
    origin: &str,
    mint: IdMint<'_>,
) -> SqliteResult<()> {
    let source = if origin == crate::schedule_backfill::ORIGIN_BACKFILL {
        StartSource::Backfill
    } else {
        StartSource::Schedule
    };
    let schedule_id = schedule::schedule_id_on(workflow_name, mint.schedule_slot()).to_string();
    store::stamp_start_source(conn, exec, source.as_str(), Some(&schedule_id))
}

/// Apply the `(workflow_name, workflow_id)` reuse matrix inside the caller's
/// transaction (issues #1068 and #2028). The callers document the two
/// matrices.
pub(super) fn start_in_tx(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: Option<&str>,
    input: Value,
    policy: WorkflowIdReusePolicy,
    matrix: StartMatrix,
    fresh: FreshRun<'_>,
) -> SqliteResult<StartOutcome> {
    // A non-blank id is the reuse key. A blank or `None` id has no reuse key.
    // It defaults to the fresh exec-id string, so each call creates a new run.
    let Some(id) = workflow_id.filter(|id| !id.trim().is_empty()) else {
        // `ctx.info().workflow_id` is then never empty and is distinct per run
        // (issue #698).
        return matrix.insert_fresh(conn, workflow_name, None, input, fresh);
    };
    // Issue #1977: a start with a tenant must not attach to, cancel, replace
    // or seal a run of another tenant. The check runs before any write. A
    // start with no tenant is trusted code, so it passes.
    if let Some(tenant) = fresh.config.tenant.as_deref()
        && store::other_tenant_holds_key(conn, workflow_name, id, tenant)?
    {
        return Err(SqliteError::TenantConflict {
            workflow_name: workflow_name.to_string(),
            workflow_id: id.to_string(),
        });
    }
    let Some((prior_exec, prior_state)) =
        store::find_active_execution_by_key(conn, workflow_name, id)?
    else {
        // No active prior → create fresh under every policy.
        return matrix.insert_fresh(conn, workflow_name, Some(id), input, fresh);
    };
    let existing = StartOutcome {
        exec_id: prior_exec,
        created: false,
        deduplicated: false,
    };
    // Signal-with-start cannot usefully signal a terminal prior, so it
    // replaces it. A RUNNING prior with a pending cooperative cancel counts as
    // terminal too (issue #2021). The next drive ends it CANCELLED, so the
    // signal would never act. Postgres sets CANCELLED at once, so its matrix
    // replaces such a run.
    let replace_terminal = matrix != StartMatrix::Plain
        && (autumn_harvest::erase::is_terminal_state(&prior_state)
            || store::cancel_request(conn, prior_exec)?.is_some());
    match policy {
        WorkflowIdReusePolicy::AllowDuplicate if !replace_terminal => Ok(existing),
        // Refuse the duplicate — drop the (uncommitted) transaction so no
        // fresh row is written, and surface the collision.
        WorkflowIdReusePolicy::RejectDuplicate => Err(SqliteError::AlreadyExists {
            existing_exec_id: prior_exec,
            existing_state: prior_state,
        }),
        // Replace a FAILED or CANCELLED prior, as on Postgres. Otherwise return
        // the existing run.
        WorkflowIdReusePolicy::AllowDuplicateFailedOnly
            if !replace_terminal && prior_state != "FAILED" && prior_state != CANCELLED_STATE =>
        {
            Ok(existing)
        }
        // A plain start replaces only the newest prior. It never cancels an
        // older RUNNING duplicate that a FAILED-only replace leaves alone.
        WorkflowIdReusePolicy::AllowDuplicate | WorkflowIdReusePolicy::AllowDuplicateFailedOnly
            if !replace_terminal =>
        {
            cancel_and_seal_prior(
                conn,
                prior_exec,
                &prior_state,
                matrix.cancel_reason(),
                fresh.started_at,
            )?;
            matrix.insert_fresh(conn, workflow_name, Some(id), input, fresh)
        }
        // Cancel and seal EVERY active prior for the key, then start fresh.
        // A pre-#1068 database can hold MULTIPLE RUNNING rows for one key,
        // from the old always-fresh start. A seal of only the newest row
        // leaves the older rows active. `run_until_idle` then still drives
        // them, which breaks the terminate-and-restart guarantee (issue
        // #1080). So read the FULL active set and reconcile every row. A
        // RUNNING prior records `WorkflowCancelled` and loses its PENDING tasks
        // and unfired timers. The call seals a terminal prior with no cancel
        // event. One start transaction does all of it. The result is exactly
        // one active row, the fresh run.
        //
        // A signal-with-start replace does the same, as Postgres upgrades it
        // to `TerminateIfRunning`.
        WorkflowIdReusePolicy::AllowDuplicate
        | WorkflowIdReusePolicy::AllowDuplicateFailedOnly
        | WorkflowIdReusePolicy::TerminateIfRunning => {
            for (prior_exec, prior_state) in
                store::find_active_executions_by_key(conn, workflow_name, id)?
            {
                cancel_and_seal_prior(
                    conn,
                    prior_exec,
                    &prior_state,
                    matrix.cancel_reason(),
                    fresh.started_at,
                )?;
            }
            matrix.insert_fresh(conn, workflow_name, Some(id), input, fresh)
        }
    }
}
