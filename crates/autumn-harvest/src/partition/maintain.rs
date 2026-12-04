//! Engine-automated partition maintenance.

#[cfg(feature = "db")]
use super::catalog::TextRow;
#[cfg(feature = "db")]
use super::catalog::detect_layout;
#[cfg(feature = "db")]
use super::config::SweepOptions;
use super::config::SweepOutcome;
#[cfg(feature = "db")]
use super::constants::DEFAULT_PARTITION;
#[cfg(feature = "db")]
use super::create::ensure_partitions_inner;
#[cfg(feature = "db")]
use super::drain::DRAIN_MAX_ROWS;
#[cfg(feature = "db")]
use super::drain::drain_default_bounded_inner;
#[cfg(feature = "db")]
use super::sweep::sweep_inner;
#[cfg(feature = "db")]
use crate::error::HarvestError;
#[cfg(feature = "db")]
use crate::error::HarvestResult;
#[cfg(feature = "db")]
use crate::error::database_error;
#[cfg(feature = "db")]
use diesel_async::AsyncPgConnection;
#[cfg(feature = "db")]
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

/// The owner of `harvest_events` when the connected role cannot act as it.
///
/// Every partition operation is DDL on that table: `CREATE TABLE ... PARTITION
/// OF` to extend the write window, `DETACH`/`ATTACH` to drain the `DEFAULT`
/// partition, and `DROP TABLE` to reclaim. Postgres checks **ownership** for
/// all of it. No lesser privilege grants it.
///
/// This engine supports a split-role deployment, and its preflight probes for
/// one. Migrations and `harvest partition enable` run as an owning role. The
/// engine connects as a separately granted role that needs only
/// `SELECT`/`INSERT` on `harvest_events`. Automatic maintenance runs on the
/// engine's pool, so on that topology every pass fails. The lookahead window
/// stops growing, appends pile into the `DEFAULT` partition, and nothing is
/// ever reclaimed.
///
/// Postgres checks ownership by role *membership*, not identity. So
/// `GRANT <owner> TO <engine role>` is the fix, and no second connection pool
/// is needed. Returning the owner's name lets [`maintain`] say that. Otherwise
/// it relays a `permission denied for table harvest_events_p_default` that
/// names neither the role nor the grant.
///
/// `None` when the connected role can act as owner. That is the single-role
/// default, where this costs one catalog probe per tick.
///
/// # Errors
///
/// [`HarvestError::Database`] on a catalog failure.
#[cfg(feature = "db")]
async fn maintenance_owner_gap(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<Option<(String, String)>> {
    let rows = diesel::sql_query(
        "SELECT pg_get_userbyid(c.relowner) || ' ' || current_user AS v
           FROM pg_class c
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE c.relname = 'harvest_events'
            AND n.nspname = current_schema()
            AND NOT pg_has_role(current_user, c.relowner, 'USAGE')",
    )
    .load::<TextRow>(conn)
    .await
    .map_err(database_error)?;
    Ok(rows.into_iter().next().and_then(|r| {
        r.v.split_once(' ')
            .map(|(owner, me)| (owner.to_string(), me.to_string()))
    }))
}

/// One full maintenance pass: extend the lookahead window, drain the `DEFAULT`
/// partition, then sweep.
///
/// This is what AC8's "no operator cron required" means in practice — the
/// retention runtime calls it every tick and at startup. A no-op on an
/// unpartitioned shard, so it is safe to call unconditionally.
///
/// Ordered deliberately:
///
/// 1. Drain, because rows parked in `DEFAULT` block creation of the partitions
///    that would cover them.
/// 2. Create, so a tick that drops a backlog still leaves the write window
///    covered.
/// 3. Sweep, so a cohort freed earlier in the same tick is reclaimed now, not
///    next time.
///
/// `resume_after` and `catch_up_target` are threaded straight through to the
/// sweep step. See [`SweepOutcome::next_resume`] and
/// [`SweepOutcome::catch_up_target`] for what they do and who should persist
/// them across calls.
///
/// # Cancellation
///
/// With no transaction open on `conn`, an applying pass holds a session
/// advisory lock (issue #2009). If you cancel the pass, close the connection
/// too. A pooled connection that keeps the lock makes other sweeps on the
/// shard report [`EXPORT_BUSY_REASON`](super::EXPORT_BUSY_REASON) until its session ends. Inside a
/// Diesel transaction, the pass holds a transaction lock only, and your
/// commit or rollback releases it.
///
/// # Errors
///
/// [`HarvestError::Database`] on a catalog or DDL failure.
#[cfg(feature = "db")]
pub async fn maintain(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    lookahead_cohorts: u32,
    sweep_opts: &SweepOptions,
    resume_after: Option<Timestamp>,
    catch_up_target: Option<Timestamp>,
) -> HarvestResult<MaintenanceOutcome> {
    let mut progress: Option<&mut (dyn FnMut() + Send)> = None;
    maintain_inner(
        conn,
        now,
        lookahead_cohorts,
        sweep_opts,
        resume_after,
        catch_up_target,
        None,
        &mut progress,
    )
    .await
}

/// Same as [`maintain`], but calls `progress` once per partition the sweep
/// step attempts.
///
/// A tick recorded once before a shard's whole maintenance
/// pass is not bounded progress. A single shard can spend
/// `max_attempts × exact_scan_timeout` evaluating blocked partitions, long
/// enough to cross the liveness scanner's own staleness threshold before
/// this call returns anything. The retention runtime uses this entry point
/// instead of [`maintain`] for that reason. A caller that reports liveness
/// can then space its proofs of life by one partition attempt, not one
/// whole pass.
///
/// # Cancellation
///
/// With no transaction open on `conn`, an applying pass holds a session
/// advisory lock (issue #2009). If you cancel the pass, close the connection
/// too. A pooled connection that keeps the lock makes other sweeps on the
/// shard report [`EXPORT_BUSY_REASON`](super::EXPORT_BUSY_REASON) until its session ends. Inside a
/// Diesel transaction, the pass holds a transaction lock only, and your
/// commit or rollback releases it.
///
/// # Errors
///
/// [`HarvestError::Database`] on a catalog or DDL failure.
#[cfg(feature = "db")]
pub async fn maintain_with_progress(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    lookahead_cohorts: u32,
    sweep_opts: &SweepOptions,
    resume_after: Option<Timestamp>,
    catch_up_target: Option<Timestamp>,
    progress: &mut (dyn FnMut() + Send),
) -> HarvestResult<MaintenanceOutcome> {
    let mut progress: Option<&mut (dyn FnMut() + Send)> = Some(progress);
    maintain_inner(
        conn,
        now,
        lookahead_cohorts,
        sweep_opts,
        resume_after,
        catch_up_target,
        None,
        &mut progress,
    )
    .await
}

/// The same as [`maintain_with_progress`], but the sweep step exports each
/// partition before it drops it (issue #2009).
///
/// `export` `None` is the same as [`maintain_with_progress`].
///
/// # Cancellation
///
/// With no transaction open on `conn`, an applying pass holds a session
/// advisory lock (issue #2009). If you cancel the pass, close the connection
/// too. A pooled connection that keeps the lock makes other sweeps on the
/// shard report [`EXPORT_BUSY_REASON`](super::EXPORT_BUSY_REASON) until its session ends. Inside a
/// Diesel transaction, the pass holds a transaction lock only, and your
/// commit or rollback releases it.
///
/// # Errors
///
/// [`HarvestError::Database`] on a catalog or DDL failure. An export failure
/// is not an error. It goes into [`SweepOutcome::blocked`].
#[cfg(feature = "db")]
#[allow(clippy::too_many_arguments)]
pub async fn maintain_exporting(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    lookahead_cohorts: u32,
    sweep_opts: &SweepOptions,
    resume_after: Option<Timestamp>,
    catch_up_target: Option<Timestamp>,
    export: Option<&crate::partition_archive::PartitionExport>,
    progress: &mut (dyn FnMut() + Send),
) -> HarvestResult<MaintenanceOutcome> {
    let mut progress: Option<&mut (dyn FnMut() + Send)> = Some(progress);
    maintain_inner(
        conn,
        now,
        lookahead_cohorts,
        sweep_opts,
        resume_after,
        catch_up_target,
        export,
        &mut progress,
    )
    .await
}

/// `progress` is `&mut Option<...>`, not `Option<&mut ...>`. Both
/// [`drain_default_bounded_inner`] and [`sweep_inner`] below need their own
/// reborrow of the same callback. Reborrowing an `&mut Option` twice in
/// sequence is a short, independent borrow each time. Moving the `Option`
/// itself into the first call would leave nothing for the second.
///
/// `&mut Option<&mut dyn Trait>` is invariant over the inner reference's
/// lifetime, so `Option::as_deref_mut` cannot shorten it. Two sequential
/// calls through it then conflict, even though neither outlives the
/// other. A plain match reborrows explicitly instead, which does not hit
/// that invariance.
#[cfg(feature = "db")]
// `Option::map`/`map_or` unify the outer and inner lifetimes, which brings
// back the exact invariance conflict this function exists to avoid. The
// plain match keeps them independent.
#[allow(clippy::option_if_let_else)]
pub(super) fn reborrow_progress<'a>(
    progress: &'a mut Option<&mut (dyn FnMut() + Send)>,
) -> Option<&'a mut (dyn FnMut() + Send)> {
    match progress {
        Some(cb) => Some(&mut **cb),
        None => None,
    }
}

#[cfg(feature = "db")]
#[allow(clippy::too_many_arguments)]
async fn maintain_inner(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    lookahead_cohorts: u32,
    sweep_opts: &SweepOptions,
    resume_after: Option<Timestamp>,
    catch_up_target: Option<Timestamp>,
    export: Option<&crate::partition_archive::PartitionExport>,
    progress: &mut Option<&mut (dyn FnMut() + Send)>,
) -> HarvestResult<MaintenanceOutcome> {
    if !detect_layout(conn).await?.is_partitioned() {
        // Still stamped: a caller polling for "maintenance has run" must not
        // hang forever on an unpartitioned shard, where there is nothing to do.
        return Ok(MaintenanceOutcome {
            at: Some(Timestamp::now()),
            partitioned: Some(false),
            ..MaintenanceOutcome::default()
        });
    }
    // Before any DDL, because the failure is otherwise unreadable. The first
    // partition operation to run fails first. Its `permission denied for table
    // harvest_events_p_default` names neither the role nor the grant.
    if let Some((owner, me)) = maintenance_owner_gap(conn).await? {
        return Err(HarvestError::Config(format!(
            "partition maintenance requires ownership of harvest_events, and the connected \
             role ({me}) does not have it. Every partition operation is DDL — CREATE TABLE \
             ... PARTITION OF to extend the write window, DETACH/ATTACH to drain the \
             DEFAULT partition, DROP TABLE to reclaim — and Postgres checks ownership for \
             all of it. harvest_events is owned by {owner}. Postgres checks ownership by \
             role membership, so `GRANT {owner} TO {me};` is enough; alternatively point \
             the engine at a role that owns the table. Until then the write window stops \
             being extended, appends land in the DEFAULT partition, and no cohort is \
             reclaimed."
        )));
    }

    // Drain first. Rows parked in the DEFAULT partition BLOCK creation of the
    // cohort partitions that would cover them. An ensure before a drain would
    // fail on exactly the deployment that needs it most.
    //
    // Best-effort, deliberately. The drain is the heaviest step, because it
    // holds ACCESS EXCLUSIVE while it moves rows. It is also the most likely
    // to lose a lock race. Propagating its failure would take
    // `ensure_partitions` down with it. Extending the write window must never
    // stop, because an uncovered cohort is what fills the DEFAULT partition.
    // A failed drain is recorded and retried next tick.
    let (drained, drain_error) = match drain_default_bounded_inner(
        conn,
        DRAIN_MAX_ROWS,
        reborrow_progress(progress),
    )
    .await
    {
        Ok(n) => (n, None),
        Err(e) => (0, Some(e.to_string())),
    };
    let (created, lookahead_blocked) = ensure_partitions_inner(
        conn,
        now,
        lookahead_cohorts,
        sweep_opts.lock_timeout,
        reborrow_progress(progress),
    )
    .await?;
    let sweep = sweep_inner(
        conn,
        now,
        sweep_opts,
        true,
        resume_after,
        catch_up_target,
        export,
        reborrow_progress(progress),
    )
    .await?;
    // A partial catch-up must not report as a healthy, empty-`last_error`
    // pass. `ensure_partitions` keeps creating the rest of the window when
    // one cohort is blocked (deliberately — see its doc). So `created` can
    // be non-empty even though the write window is still not fully covered.
    // This never overwrites `drain_error`. Both are real, independent
    // failures this tick, and neither may hide the other.
    let last_error = if lookahead_blocked.is_empty() {
        drain_error
    } else {
        let msg = format!(
            "the lookahead window is not fully covered: {} of {} cohort(s) blocked ({}); \
             appends for those cohorts land in {DEFAULT_PARTITION} until a later pass succeeds",
            lookahead_blocked.len(),
            lookahead_cohorts + 1,
            lookahead_blocked.join(", ")
        );
        Some(drain_error.map_or_else(|| msg.clone(), |prev| format!("{prev}; {msg}")))
    };
    Ok(MaintenanceOutcome {
        at: Some(Timestamp::now()),
        partitioned: Some(true),
        created,
        lookahead_blocked,
        drained,
        sweep,
        last_error,
    })
}

/// What one [`maintain`] pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct MaintenanceOutcome {
    /// When this pass finished.
    ///
    /// `None` only on the zero value. The retention tick publishes its
    /// history-retention counters *before* maintenance runs. A cohort is only
    /// droppable once the candidate loop has collected its executions. So "the
    /// tick ran" and "maintenance ran" are different instants. An operator
    /// who asks "why is space not coming back?" needs to know which one this is.
    pub at: Option<Timestamp>,
    /// Whether the shard was on the partitioned layout, per this pass's own
    /// probe -- the same probe that gates every step below.
    ///
    /// A caller that probes the layout separately before
    /// calling [`maintain`] or [`maintain_with_progress`] can race a
    /// concurrent `enable`/`disable_partitioning`. That race lands
    /// between the caller's own probe and this call's internal one.
    /// Basing a report on that earlier, separate probe can then
    /// disagree with what this pass actually observed and acted on.
    /// This field lets a caller derive its report from the exact probe
    /// that gated the work, so the two can never disagree. `Some(true)`
    /// only on the return after the probe below finds the shard
    /// partitioned; `Some(false)` on the unpartitioned early return.
    ///
    /// The owner-gap check, `ensure_partitions`, and
    /// `sweep` below can all still fail AFTER this probe already found
    /// the shard partitioned. A caller that turns the resulting `Err`
    /// into a [`Self::failed`] has no way to recover which layout this
    /// pass saw. The error carries no memory of it. `None` on
    /// [`Self::failed`] represents that honestly, as an unknown layout.
    /// The alternative, falsely claiming `Some(false)` (unpartitioned),
    /// would misreport a shard this very pass had already confirmed
    /// partitioned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitioned: Option<bool>,
    /// Cohort partitions created to extend the lookahead window.
    pub created: Vec<String>,
    /// Cohorts in the lookahead window that could NOT be created this pass.
    /// Causes include a generated name colliding with an unrelated relation,
    /// or a bounded lock attempt that ran out of time.
    ///
    /// Non-empty here means the write window is not fully covered, even
    /// though `created` may also be non-empty. `ensure_partitions` keeps
    /// creating the rest of the window when one cohort is blocked. A partial
    /// catch-up must not be mistaken for a healthy pass. Retried
    /// automatically next tick.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lookahead_blocked: Vec<String>,
    /// Rows moved out of the `DEFAULT` partition.
    pub drained: usize,
    /// The sweep result.
    pub sweep: SweepOutcome,
    /// Why this pass did not complete, when it did not.
    ///
    /// Maintenance is best-effort. It must never fail a retention tick, since
    /// history retention and reclamation are independent. But "best effort"
    /// must not mean "invisible". Without this, a permanently-failing shard
    /// reports exactly what a shard that never opted in reports. The operator
    /// could not tell them apart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

impl MaintenanceOutcome {
    /// A pass that could not run, carrying the reason.
    #[must_use]
    pub fn failed(error: String) -> Self {
        Self {
            at: Some(Timestamp::now()),
            last_error: Some(error),
            ..Self::default()
        }
    }
}
