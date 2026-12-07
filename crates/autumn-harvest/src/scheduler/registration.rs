//! Schedule registration: the reconcile pass that upserts the code-declared schedule rows.

use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

use crate::error::{HarvestError, HarvestResult};
use crate::models::HarvestSchedule;
use crate::policy::WorkflowSchedule;
use crate::shard::ShardRouter;
use crate::types::ShardId;

use super::dag_schedule::upsert_schedule;
use super::registration_backoff::REGISTRATION_LOCK_KEY;
use super::registration_backoff::ScheduleRegistrationBackoff;
use super::registration_backoff::registration_lock_stmt;
use super::routing::pool_peer_owns;
use super::routing::schedule_targets_shard;
use super::runtime::DagCatalog;
use super::runtime::RegisteredDag;
#[cfg(not(feature = "unified-dag-execution"))]
use super::runtime::reject_classic_dags_without_unified_execution;
use super::schedule_rows::dag_schedule_row_is_converged;
use super::schedule_rows::stored_schedule_input_matches;
use super::schedule_rows::upsert_workflow_schedule;
use super::schedule_rows::workflow_schedule_row_is_converged_with;
use super::stale_dag::collect_stale_dag_workflow_schedule;

/// Upsert the durable schedule rows for the provided DAG catalog.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the schedule rows cannot be read or
/// written.
pub async fn register_schedules(
    conn: &mut AsyncPgConnection,
    dags: &DagCatalog,
) -> HarvestResult<()> {
    #[cfg(not(feature = "unified-dag-execution"))]
    reject_classic_dags_without_unified_execution(dags)?;
    for dag in dags.values() {
        if let Some(schedule) = &dag.schedule {
            crate::policy::validate_schedule(schedule)
                .map_err(crate::error::HarvestError::Config)?;
        }
        upsert_schedule(conn, dag).await?;
    }
    Ok(())
}

/// Try to take the fleet-wide schedule-registration advisory lock on `conn`
/// (issue #1157, defect 4).
///
/// Every process running with `scheduler_enabled` reconciles. N processes
/// against one database issued N× the registration writes and could race on
/// the same rows. This transaction-scoped `try_` lock lets exactly one process
/// reconcile a shard at a time. A process that does not get it skips, because
/// its peer does the work, and retries on the next tick.
///
/// Must be called inside a transaction — a `pg_*_advisory_xact_lock` taken in
/// autocommit mode is released the instant the statement ends.
async fn try_take_registration_lock(conn: &mut AsyncPgConnection) -> HarvestResult<bool> {
    #[derive(diesel::QueryableByName)]
    struct AcquiredRow {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        acquired: bool,
    }

    let row: AcquiredRow = diesel::sql_query(registration_lock_stmt())
        .bind::<diesel::sql_types::Text, _>(REGISTRATION_LOCK_KEY)
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(row.acquired)
}

/// Whether the overrides still match the snapshot of this pass (issue #2386).
///
/// Call it after [`try_take_registration_lock`]. An override write takes the
/// same lock before it commits, so no write lands between this check and the
/// upsert. `None` is a caller with no snapshot, and always passes.
async fn overrides_unchanged(
    conn: &mut AsyncPgConnection,
    fence: Option<&str>,
) -> HarvestResult<bool> {
    let Some(fence) = fence else {
        return Ok(true);
    };
    Ok(crate::schedule_override::override_fingerprint(conn).await? == fence)
}

/// Take the registration lock and wait for it (issue #2386).
///
/// An override write calls this inside its transaction. A scheduler pass that
/// holds the lock then finishes its write first. A pass that starts later
/// sees a new fingerprint and skips its write.
pub async fn wait_for_registration_lock(conn: &mut AsyncPgConnection) -> HarvestResult<()> {
    diesel::sql_query("SELECT pg_advisory_xact_lock(hashtext($1)::int8)")
        .bind::<diesel::sql_types::Text, _>(REGISTRATION_LOCK_KEY)
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(())
}

/// Log a per-schedule registration failure once, naming the schedule.
///
/// Issue #1157, defect 2: the pre-fix reconciler propagated the first error
/// with `?`. A tick raised exactly one error however many schedules were
/// broken, and re-issued the identical failing write every second. Each failing
/// schedule now gets its own WARN, emitted only on an attempt the backoff
/// permitted.
fn warn_registration_failure(kind: &str, name: &str, shard: ShardId, error: &HarvestError) {
    tracing::warn!(
        error = %error,
        schedule_kind = kind,
        schedule_name = name,
        shard_id = shard.as_i32(),
        "harvest: schedule registration failed; backing off this schedule \
         (other schedules are unaffected)"
    );
}

pub(super) async fn register_schedules_for_shard(
    conn: &mut AsyncPgConnection,
    dags: &DagCatalog,
    router: &ShardRouter,
    shard: ShardId,
    backoff: &ScheduleRegistrationBackoff,
    fence: Option<&str>,
) -> HarvestResult<()> {
    #[cfg(not(feature = "unified-dag-execution"))]
    reject_classic_dags_without_unified_execution(dags)?;
    let now = Timestamp::now();
    for dag in dags.values() {
        if router.pick_for_dag(&dag.name) != shard {
            continue;
        }
        let key = registration_backoff_key("dag", &dag.name, shard);
        if !backoff.should_attempt(&key, now) {
            continue;
        }
        // Collect rather than `?`: one unconvergeable DAG must not prevent
        // every DAG after it in the iteration order from being registered.
        let outcome = register_one_dag_schedule(conn, dag, fence).await;
        record_registration_outcome(backoff, &key, "dag", &dag.name, shard, outcome, now);
    }
    Ok(())
}

/// The backoff key for one schedule on one shard.
///
/// Not part of the stable public API. The format is an internal detail,
/// exposed only so a cross-crate test can look up a schedule in its own
/// registry. `kind` is `"dag"` or `"workflow"`.
#[doc(hidden)]
#[must_use]
pub fn registration_backoff_key(kind: &str, name: &str, shard: ShardId) -> String {
    format!("{}:{kind}:{name}", shard.as_i32())
}

/// What one schedule's registration attempt actually did.
///
/// The `Skipped` case is why this is not a bare `Result`. A process that loses
/// the fleet-wide registration lock did **not** reconcile anything. Treating
/// it as a success calls [`ScheduleRegistrationBackoff::record_success`] and
/// *clears* the schedule's accumulated penalty. The lock exists for a
/// multi-process fleet. There, a permanently-broken schedule then alternates
/// lose-lock (penalty reset) and win-lock (fail, penalty = 1). It never
/// escalates past the first backoff step. The write storm then persists at
/// roughly full rate, spread across processes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RegistrationOutcome {
    /// The row was reconciled, or was already converged. Clears any penalty.
    Settled,
    /// A peer held the registration lock. Leaves any penalty untouched.
    Skipped,
}

/// Fold one attempt's outcome into the backoff registry.
pub(super) fn record_registration_outcome(
    backoff: &ScheduleRegistrationBackoff,
    key: &str,
    kind: &str,
    name: &str,
    shard: ShardId,
    outcome: HarvestResult<RegistrationOutcome>,
    now: Timestamp,
) {
    match outcome {
        Ok(RegistrationOutcome::Settled) => backoff.record_success(key),
        // Deliberately neither success nor failure: nothing was attempted.
        Ok(RegistrationOutcome::Skipped) => {}
        Err(error) => {
            warn_registration_failure(kind, name, shard, &error);
            backoff.record_failure(key, now);
        }
    }
}

/// Validate + upsert a single classic DAG schedule row on the tick path.
///
/// Issue #1157 (defects 3 + 4): a converged row short-circuits before any
/// transaction or lock. A row that *does* need a write is written under the
/// fleet-wide registration lock. N scheduler processes then perform 1× the
/// write volume rather than N×.
async fn register_one_dag_schedule(
    conn: &mut AsyncPgConnection,
    dag: &RegisteredDag,
    fence: Option<&str>,
) -> HarvestResult<RegistrationOutcome> {
    if let Some(schedule) = &dag.schedule {
        crate::policy::validate_schedule(schedule).map_err(crate::error::HarvestError::Config)?;
    }
    if dag_registration_is_converged(conn, dag).await? {
        return Ok(RegistrationOutcome::Settled);
    }
    // READ COMMITTED is pinned rather than inherited, as in `queue.rs`'s claim
    // transaction. An operator can set REPEATABLE READ on the database or role
    // through `default_transaction_isolation`. Every concurrent row touch (the
    // fire-claim UPDATE, the PATCH route) then becomes a 40001 serialization
    // abort. This path misreads that as a registration failure and backs the
    // healthy schedule off for up to five minutes.
    let mut tx = conn.build_transaction().read_committed();
    Box::pin(tx.run(async |c| {
        if !try_take_registration_lock(c).await? {
            // A peer scheduler process is reconciling right now. Skipping is
            // not a failure -- and, critically, not a success either: see
            // `RegistrationOutcome::Skipped`.
            return Ok(RegistrationOutcome::Skipped);
        }
        // A PATCH replaced the overrides of this pass. The next pass applies them.
        if !overrides_unchanged(c, fence).await? {
            return Ok(RegistrationOutcome::Skipped);
        }
        upsert_schedule(c, dag).await?;
        Ok(RegistrationOutcome::Settled)
    }))
    .await
}

/// Validate + upsert a single workflow schedule row on the tick path.
///
/// See [`register_one_dag_schedule`] for the converged-fast-path / advisory-lock
/// contract (issue #1157).
async fn register_one_workflow_schedule_locked(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
    fence: Option<&str>,
    rows: &mut RegisteredRows<'_>,
) -> HarvestResult<RegistrationOutcome> {
    crate::policy::validate_schedule(&ws.schedule).map_err(crate::error::HarvestError::Config)?;
    if workflow_registration_is_converged(conn, ws, codecs, rows).await? {
        return Ok(RegistrationOutcome::Settled);
    }
    // The write path below can change any row of the pass.
    rows.invalidate();
    // See `register_one_dag_schedule` for why the isolation level is pinned.
    let mut tx = conn.build_transaction().read_committed();
    Box::pin(tx.run(async |c| {
        if !try_take_registration_lock(c).await? || !overrides_unchanged(c, fence).await? {
            return Ok(RegistrationOutcome::Skipped);
        }
        upsert_workflow_schedule(c, ws, codecs).await?;
        Ok(RegistrationOutcome::Settled)
    }))
    .await
}

/// Read-only probe: is this DAG's schedule row already exactly what
/// registration would write? (issue #1157, defect 3.)
///
/// Deliberately conservative. Any shape that is not plain and fully converged
/// returns `false`: a missing row, a foreign holder of the name, any drifted
/// column. That shape falls through to the full reconciling path, so skipping
/// a write never costs self-healing.
async fn dag_registration_is_converged(
    conn: &mut AsyncPgConnection,
    dag: &RegisteredDag,
) -> HarvestResult<bool> {
    use crate::schema::harvest_schedules::dsl;

    let existing = dsl::harvest_schedules
        .filter(dsl::dag_name.eq(&dag.name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    let Some(existing) = existing else {
        return Ok(false);
    };

    // A legacy workflow-only row for the same name still needs merging.
    let legacy_holder: Option<uuid::Uuid> = dsl::harvest_schedules
        .filter(dsl::workflow_name.eq(&dag.name))
        .filter(dsl::dag_name.is_null())
        .select(dsl::id)
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    if legacy_holder.is_some() {
        return Ok(false);
    }

    Ok(dag_schedule_row_is_converged(
        &existing,
        dag,
        Timestamp::now(),
    ))
}

/// Read-only probe: is this workflow schedule's row already exactly what
/// registration would write? (issue #1157, defect 3.)
///
/// Conservative in the same way as [`dag_registration_is_converged`].
async fn workflow_registration_is_converged(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
    rows: &mut RegisteredRows<'_>,
) -> HarvestResult<bool> {
    let rows = rows.get(conn, ws).await?;
    Ok(converged_workflow_row(rows, ws, codecs, Timestamp::now()).is_some())
}

/// The row registration would land on, when it is already converged
/// (issue #2043).
///
/// The read needs no encode. A caller that finds the row can skip the write
/// and the encode, so an encoder that is down fails no idempotent request.
pub(super) async fn find_converged_workflow_schedule(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<HarvestSchedule>> {
    let rows = load_registered_rows(conn, &[ws]).await?;
    Ok(converged_workflow_row(&rows, ws, codecs, Timestamp::now()).cloned())
}

/// Read the stored rows that a registration check of `schedules` needs.
///
/// The result holds each row whose `workflow_name` or `dag_name` names one of
/// `schedules`. Each lookup of [`converged_workflow_row`] is keyed by one of
/// those names, so a row outside the result cannot change its answer. One
/// statement serves any number of schedules.
async fn load_registered_rows(
    conn: &mut AsyncPgConnection,
    schedules: &[&WorkflowSchedule],
) -> HarvestResult<Vec<HarvestSchedule>> {
    use crate::schema::harvest_schedules::dsl;

    let workflow_names: Vec<&str> = schedules
        .iter()
        .map(|ws| ws.workflow_name.as_str())
        .collect();
    let dag_names: Vec<&str> = schedules
        .iter()
        .filter_map(|ws| ws.dag_name.as_deref())
        .collect();
    dsl::harvest_schedules
        .filter(
            dsl::workflow_name
                .eq_any(workflow_names)
                .or(dsl::dag_name.eq_any(dag_names)),
        )
        .select(HarvestSchedule::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

/// The row of `rows` that registration of `ws` would land on, when that row
/// is already converged (issue #2043).
///
/// The target row is the row of the DAG of `ws`, or else the row of its
/// workflow name. Any other row that holds the workflow name is a legacy
/// workflow-only row or an issue #1157 squatter. That is reconciliation
/// work, not convergence. `dag_name` and `workflow_name` are each unique, so
/// each lookup finds one row at most.
fn converged_workflow_row<'r>(
    rows: &'r [HarvestSchedule],
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
    now: Timestamp,
) -> Option<&'r HarvestSchedule> {
    let holds_name =
        |row: &&HarvestSchedule| row.workflow_name.as_deref() == Some(ws.workflow_name.as_str());
    let existing = ws.dag_name.as_deref().map_or_else(
        || rows.iter().find(holds_name),
        |dag_name| {
            rows.iter()
                .find(|row| row.dag_name.as_deref() == Some(dag_name))
        },
    )?;
    if rows.iter().find(holds_name).map(|row| row.id) != Some(existing.id) {
        return None;
    }
    workflow_schedule_row_is_converged_with(existing, ws, now, |stored| {
        stored_schedule_input_matches(stored, existing.id, &ws.input, codecs)
    })
    .then_some(existing)
}

/// The stored rows of the schedules of one registration pass.
///
/// A converged pass reads them with one statement, not two for each
/// schedule. A write in the pass drops the snapshot for the rest of the
/// pass. Each later check then reads the rows of its own schedule only, so
/// it sees each earlier write. A pass with many writes thus reads each row a
/// bounded number of times, not once for each write.
struct RegisteredRows<'a> {
    schedules: Vec<&'a WorkflowSchedule>,
    snapshot: Snapshot,
}

/// The state of a [`RegisteredRows`].
enum Snapshot {
    /// Nothing is read yet.
    Unread,
    /// The rows of every schedule of the pass, read with one statement.
    Batch(Vec<HarvestSchedule>),
    /// A write happened. Each check reads the rows of its own schedule.
    PerSchedule(Vec<HarvestSchedule>),
}

impl<'a> RegisteredRows<'a> {
    const fn new(schedules: Vec<&'a WorkflowSchedule>) -> Self {
        Self {
            schedules,
            snapshot: Snapshot::Unread,
        }
    }

    /// The rows that the check of `ws` needs.
    async fn get(
        &mut self,
        conn: &mut AsyncPgConnection,
        ws: &WorkflowSchedule,
    ) -> HarvestResult<&[HarvestSchedule]> {
        match self.snapshot {
            Snapshot::Unread => {
                self.snapshot = Snapshot::Batch(load_registered_rows(conn, &self.schedules).await?);
            }
            Snapshot::PerSchedule(_) => {
                self.snapshot = Snapshot::PerSchedule(load_registered_rows(conn, &[ws]).await?);
            }
            Snapshot::Batch(_) => {}
        }
        match &self.snapshot {
            Snapshot::Batch(rows) | Snapshot::PerSchedule(rows) => Ok(rows),
            Snapshot::Unread => Ok(&[]),
        }
    }

    fn invalidate(&mut self) {
        self.snapshot = Snapshot::PerSchedule(Vec::new());
    }
}

/// Upsert the durable schedule rows for the provided workflow schedules.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the schedule rows cannot be read or
/// written.
pub async fn register_workflow_schedules(
    conn: &mut AsyncPgConnection,
    schedules: &[WorkflowSchedule],
) -> HarvestResult<()> {
    register_workflow_schedules_with_codecs(conn, schedules, &crate::store::DEFAULT_PAYLOAD_CODECS)
        .await
}

/// [`register_workflow_schedules`], storing each schedule input through
/// `codecs` (issue #2043).
///
/// # Errors
///
/// As [`register_workflow_schedules`]. Also fails when the input does not
/// encode.
pub async fn register_workflow_schedules_with_codecs(
    conn: &mut AsyncPgConnection,
    schedules: &[WorkflowSchedule],
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    for ws in schedules {
        crate::policy::validate_schedule(&ws.schedule)
            .map_err(crate::error::HarvestError::Config)?;
        upsert_workflow_schedule(conn, ws, codecs).await?;
    }
    Ok(())
}

/// Whether a shard may fire schedules after its registration pass.
///
/// Issue #1157: both firing passes, `tick_workflow_schedules` and
/// `drain_buffered_schedule_runs`, select due rows with *no* target-shard
/// predicate. Each fires whatever is in its own shard's database. That is
/// sound only when the registration pass has collected every row that a
/// routing change stranded on a non-owning shard. If a stale row survives the
/// pass, this shard and the row's new owner both hold a due copy and both fire
/// it. That is the duplicate-run storm this issue reports.
///
/// Not part of the stable public API — exposed only so the integration suite can
/// assert the decision a registration pass reaches.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardFiringDecision {
    /// No uncollected stale rows remain; firing is sound.
    Allowed,
    /// At least one stale row could not be collected. Firing is suppressed for
    /// this shard's tick only — every other shard is unaffected, and the row's
    /// owning shard still fires it exactly once.
    SuppressedUncollectedStaleRows,
}

/// Reconcile this shard's workflow-schedule rows and report whether firing is
/// sound afterwards.
///
/// Not part of the stable public API — exposed only so the integration suite can
/// drive one registration pass directly.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the shard's rows cannot be read.
/// Per-schedule failures are collected rather than propagated; see the body.
#[doc(hidden)]
pub async fn register_workflow_schedules_for_shard(
    conn: &mut AsyncPgConnection,
    schedules: &[WorkflowSchedule],
    router: &ShardRouter,
    shard: ShardId,
    backoff: &ScheduleRegistrationBackoff,
) -> HarvestResult<ShardFiringDecision> {
    register_workflow_schedules_for_shard_with_codecs(
        conn,
        schedules,
        router,
        shard,
        backoff,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`register_workflow_schedules_for_shard`], storing each input through
/// `codecs` (issue #2043).
///
/// # Errors
///
/// As [`register_workflow_schedules_for_shard`].
#[doc(hidden)]
pub async fn register_workflow_schedules_for_shard_with_codecs(
    conn: &mut AsyncPgConnection,
    schedules: &[WorkflowSchedule],
    router: &ShardRouter,
    shard: ShardId,
    backoff: &ScheduleRegistrationBackoff,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<ShardFiringDecision> {
    register_workflow_schedules_fenced(conn, schedules, router, shard, &[], backoff, codecs, None)
        .await
}

/// [`register_workflow_schedules_for_shard_with_codecs`] under the override
/// fence of one scheduler pass (issue #2386).
///
/// `pool_peers` are the other shards on the pool of `shard` (issue #2405).
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one input of the pass"
)]
pub(super) async fn register_workflow_schedules_fenced(
    conn: &mut AsyncPgConnection,
    schedules: &[WorkflowSchedule],
    router: &ShardRouter,
    shard: ShardId,
    pool_peers: &[ShardId],
    backoff: &ScheduleRegistrationBackoff,
    codecs: &crate::payload_codec::PayloadCodecs,
    fence: Option<&str>,
) -> HarvestResult<ShardFiringDecision> {
    let now = Timestamp::now();
    let mut decision = ShardFiringDecision::Allowed;
    let mut rows = RegisteredRows::new(
        schedules
            .iter()
            .filter(|ws| schedule_targets_shard(ws, router, shard))
            .collect(),
    );
    for ws in schedules {
        if schedule_targets_shard(ws, router, shard) {
            let key = registration_backoff_key("workflow", &ws.workflow_name, shard);
            if !backoff.should_attempt(&key, now) {
                continue;
            }
            // Collect rather than `?`. Pre-#1157 the first failing schedule
            // aborted the whole pass. A tick raised exactly one error however
            // many schedules were broken. No schedule after it in iteration
            // order was registered at all. A failed *upsert* costs a missed fire
            // on the owning shard, never a duplicate. The row's previous owner
            // still collects its stale copy. So the upsert is backed off and
            // the pass keeps going.
            let outcome =
                register_one_workflow_schedule_locked(conn, ws, codecs, fence, &mut rows).await;
            record_registration_outcome(
                backoff,
                &key,
                "workflow",
                &ws.workflow_name,
                shard,
                outcome,
                now,
            );
        } else if ws.dag_name.is_some() && !pool_peer_owns(ws, router, pool_peers) {
            // Deliberately *not* backoff-gated, unlike the upsert above, and
            // not collected into one either. A failed collection leaves a due
            // row on a shard that no longer owns it. Unlike a failed upsert, it
            // costs a duplicate run rather than a missed one. Firing must stand
            // down until it succeeds.
            //
            // Backing it off defeats that. A skipped attempt never fails, so
            // the shard reads as clean and resumes firing the stale row for the
            // whole backoff window. The probe inside makes the converged case a
            // single cheap indexed read. Re-attempting every tick costs nothing
            // until something is wrong.
            // The collection can delete a row, so a later check reads again.
            rows.invalidate();
            if let Err(error) = collect_stale_dag_workflow_schedule(conn, ws).await {
                warn_registration_failure("workflow-cleanup", &ws.workflow_name, shard, &error);
                decision = ShardFiringDecision::SuppressedUncollectedStaleRows;
            }
        }
    }
    Ok(decision)
}
