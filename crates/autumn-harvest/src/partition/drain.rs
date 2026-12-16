//! Draining the `DEFAULT` partition into cohort partitions.

use super::catalog::CohortCountRow;
use super::catalog::TextRow;
use super::catalog::detect_layout;
use super::cohort::cohort_start;
use super::config::EventLayout;
use super::constants::DEFAULT_PARTITION;
use super::constants::EXEC_FK_TRIGGER;
use super::create::ensure_cohort_with_width;
use super::create::ts_literal;
use super::sql::exec;
use super::sql::quote_ident;
use super::sql::scalar_bool;
use super::sql::with_session_limits_off;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// Rows one `drain_default` pass may move.
///
/// The drain runs inside the transaction that `DETACH PARTITION` opened. That
/// transaction holds `ACCESS EXCLUSIVE` on the parent. So the whole shard
/// waits for every row it copies. `lock_timeout` bounds *acquiring* that lock,
/// never holding it. An unbounded drain of a large backlog is then an outage,
/// on the automatic retention tick that should repair things.
///
/// A pass therefore moves whole cohorts up to this budget and re-attaches. The
/// next tick continues. Whole cohorts, not whole rows: a cohort's partition
/// cannot exist while `DEFAULT` still holds rows in its range. The re-`ATTACH`
/// would fail its constraint check. The budget is a floor, not a ceiling. One
/// oversized cohort is irreducible and moves in a single pass.
#[cfg(feature = "db")]
pub(super) const DRAIN_MAX_ROWS: usize = 50_000;

/// Cohorts one `drain_default` pass may take.
///
/// The row budget does not bound the pass on its own. Each cohort taken needs
/// its partition created, one `CREATE TABLE ... PARTITION OF` apiece. That DDL
/// cannot run before the `DETACH`. A cohort's partition may not be created
/// while `DEFAULT` still holds rows in its range. So it runs under the
/// parent's `ACCESS EXCLUSIVE` by necessity. A maintenance gap that spans
/// hundreds of closed cohorts parks few rows in each. The row budget then
/// never binds, and one pass stopped the shard for hundreds of DDL statements.
///
/// Bounding the cohort count bounds that DDL directly. Like the row budget, it
/// is a floor, not a ceiling. A pass always takes at least one cohort, so a
/// backlog always converges.
#[cfg(feature = "db")]
#[doc(hidden)]
pub const DRAIN_MAX_COHORTS: usize = 32;

/// How often the drain's single-statement steps tick liveness while they
/// run: the oversized-cohort census and the oversized-cohort move.
///
/// Each is one SQL statement, so nothing can tick between its rows.
/// Racing it against a repeating timer, instead, ticks liveness on the
/// clock without touching the statement itself. Well under
/// [`crate::scanner_health::MIN_SCANNER_STALENESS_THRESHOLD`], so this
/// alone cannot make an active step look stale.
#[cfg(feature = "db")]
pub(super) const DRAIN_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

/// How long [`await_with_heartbeat`] keeps granting liveness credit to a
/// step it has no other way to measure progress on.
///
/// An unconditional timer-driven tick has no notion of
/// progress at all. A step that hangs -- stuck on something the absent
/// `statement_timeout` cannot catch, for instance -- would then tick
/// forever. The scanner could never age into `Stale` or `Wedged`. Ten
/// minutes is generous enough for a legitimately huge cohort or
/// backlog. Past it, [`await_with_heartbeat`] stops ticking and simply
/// waits. A step still running normally finishes on its own. A step
/// truly stuck starts aging normally again, exactly as it did before
/// this whole heartbeat existed.
#[cfg(feature = "db")]
pub(super) const DRAIN_HEARTBEAT_GRACE: Duration = Duration::from_secs(600);

/// Awaits `query`, ticking `progress` on [`DRAIN_HEARTBEAT_INTERVAL`]
/// while it runs, for up to [`DRAIN_HEARTBEAT_GRACE`] total.
///
/// Never touches the connection the query itself is using. It only
/// races a timer against the caller's own future, so the statement
/// this awaits stays exactly one round trip.
#[cfg(feature = "db")]
pub(super) async fn await_with_heartbeat<F: Future>(
    mut query: Pin<&mut F>,
    progress: &mut Option<&mut (dyn FnMut() + Send)>,
) -> F::Output {
    let deadline = tokio::time::Instant::now() + DRAIN_HEARTBEAT_GRACE;
    loop {
        tokio::select! {
            result = &mut query => return result,
            () = tokio::time::sleep(DRAIN_HEARTBEAT_INTERVAL) => {
                if tokio::time::Instant::now() <= deadline
                    && let Some(cb) = progress
                {
                    cb();
                }
            }
        }
    }
}

// A `statement_timeout` inside the drain's window is DELIBERATELY absent, and
// this is the second thing to know about the pass after the budgets.
//
// It looks like the obvious bound, and it is a trap. Every statement in the
// transaction scans `DEFAULT` in proportion to the backlog. `cohort` carries
// no index, so the move's `DELETE` scans it. The mandatory re-`ATTACH ...
// DEFAULT` scans it too, because Postgres must prove that no remaining row
// belongs to an existing partition. Measured: ~160ms per 3M rows on PG16.
// That scan is cancellable, so the timeout really does fire.
//
// So a timeout small relative to the backlog does not bound the work. It
// discards it. The transaction rolls back, and the rows just moved go back.
// The next tick retries against an identical table and times out at the same
// point. The backlog never shrinks, and its partitions are never reclaimed.
// That is a permanent livelock on the deployment the drain exists for, and it
// gets worse every tick.
//
// The row and cohort budgets bound the work instead. They never throw away a
// pass that succeeded. The per-pass scan of whatever is still parked stays
// unbounded, and that is irreducible. The re-`ATTACH` cannot be skipped, and
// it always scans.

/// Move rows out of the `DEFAULT` partition into real cohort partitions.
///
/// The `DEFAULT` partition exists so an append can never fail with `no
/// partition of relation found` — a maintenance gap or a clock-skewed execution
/// must not stall a workflow. But rows sitting there block creation of the very
/// partitions that would cover them, so maintenance drains it.
///
/// Runs as one transaction. It detaches the default partition and creates the
/// missing cohorts. It re-inserts the rows with the cohort trigger disabled.
/// They already carry correct cohorts, and re-stamping would reject rows whose
/// execution was since collected. Then it reattaches the emptied default.
/// Normally a no-op that returns `0`. The drain path exists for the rare
/// case.
///
/// # Errors
///
/// [`HarvestError::Database`] if any step fails; the whole drain is one
/// transaction, so a failure leaves every row where it was.
#[cfg(feature = "db")]
pub async fn drain_default(conn: &mut AsyncPgConnection) -> HarvestResult<usize> {
    drain_default_bounded_inner(conn, DRAIN_MAX_ROWS, None).await
}

/// [`drain_default`] with an explicit per-pass row budget.
///
/// Exposed for tests, which need a budget small enough to force the multi-pass
/// path without seeding tens of thousands of rows.
///
/// # Errors
///
/// [`HarvestError::Database`] if any step fails; the pass is one transaction,
/// so a failure leaves every row where it was.
#[cfg(feature = "db")]
#[doc(hidden)]
pub async fn drain_default_bounded(
    conn: &mut AsyncPgConnection,
    max_rows: usize,
) -> HarvestResult<usize> {
    drain_default_bounded_inner(conn, max_rows, None).await
}

/// Same as [`drain_default_bounded`], but calls `progress` at each point
/// this otherwise-unbounded pass can plausibly run long. That means
/// before the census, once per cohort prepared, and before the final
/// move. See [`maintain_with_progress`] for why a caller needs this.
///
/// # Errors
///
/// [`HarvestError::Database`] if any step fails; the pass is one transaction,
/// so a failure leaves every row where it was.
// A census, then one transaction whose steps must be read in order — detach,
// create, move, re-enable, re-attach. Splitting it to satisfy a line budget
// would scatter that sequence across helpers that each call the next once.
// The order is the whole correctness argument.
#[allow(clippy::too_many_lines)]
#[cfg(feature = "db")]
pub(super) async fn drain_default_bounded_inner(
    conn: &mut AsyncPgConnection,
    max_rows: usize,
    mut progress: Option<&mut (dyn FnMut() + Send)>,
) -> HarvestResult<usize> {
    // The reads before the lock run in their own transaction, so `SET LOCAL`
    // can switch off the session statement and transaction limits (issue
    // #1788). The census
    // scans the whole DEFAULT partition. On a large backlog it can need longer
    // than a role default, and a timeout would then stop every pass.
    let census = Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
        with_session_limits_off(conn, async |conn| {
            let width = match detect_layout(conn).await? {
                EventLayout::Unpartitioned => return Ok(None),
                EventLayout::Partitioned { cohort_width_secs } => cohort_width_secs,
            };
            let has_rows = scalar_bool(
                conn,
                &format!("SELECT EXISTS (SELECT 1 FROM {DEFAULT_PARTITION}) AS v"),
            )
            .await?;
            if !has_rows {
                return Ok(None);
            }

            // The census below has no statement timeout. It is a full scan of
            // the DEFAULT partition, exactly the expensive case this whole
            // function exists for. Nothing can tick between its rows, so a
            // single tick before it starts is not enough for a large backlog.
            // Race it against a repeating timer, as the oversized-cohort move
            // below does.
            //
            // Census BEFORE the lock. This `GROUP BY` scans every row in the
            // DEFAULT partition, and `cohort` carries no index. A maintenance
            // gap leaves a large backlog, the case this budget exists for. There
            // the census is the most expensive thing the pass does. After the
            // `DETACH`, it was unbounded work under the parent's ACCESS
            // EXCLUSIVE. The row budget then bounded only what was MOVED, while
            // the shard stayed stopped for the whole scan. Here it takes ACCESS
            // SHARE and costs bystanders nothing.
            let census = {
                let query = diesel::sql_query(format!(
                    "SELECT cohort AS v, count(*)::bigint AS n
                   FROM {DEFAULT_PARTITION} GROUP BY 1 ORDER BY 1"
                ))
                .load::<CohortCountRow>(&mut *conn);
                tokio::pin!(query);
                await_with_heartbeat(query, &mut progress)
                    .await
                    .map_err(database_error)?
            };
            Ok::<_, HarvestError>(Some((width, census)))
        })
        .await
    }))
    .await?;
    let Some((width, census)) = census else {
        return Ok(0);
    };

    // Take whole cohorts, oldest first, up to BOTH budgets. Always take at
    // least one. So a cohort larger than the row budget still makes progress,
    // and the drain does not spin forever on a backlog it refuses to touch.
    //
    // Whole cohorts is not a simplification, it is required. A cohort's
    // partition cannot exist while `DEFAULT` still holds rows in its range. A
    // half-moved cohort would make the re-`ATTACH` below fail its constraint
    // check and roll the whole pass back.
    let mut work: Vec<Timestamp> = Vec::new();
    let mut cutoff = None;
    let mut budget = 0usize;
    for c in &census {
        let Some(cohort) = c.v else { continue };
        let n = usize::try_from(c.n).unwrap_or(usize::MAX);
        if cutoff.is_some()
            && (budget.saturating_add(n) > max_rows.max(1) || work.len() >= DRAIN_MAX_COHORTS)
        {
            break;
        }
        budget = budget.saturating_add(n);
        cutoff = Some(cohort);
        work.push(cohort);
    }

    Box::pin(conn.transaction::<usize, HarvestError, _>(async |conn| {
        // No `statement_timeout` here — see the note above the budgets. It
        // would discard a completed pass rather than bound one. An engine
        // pool or `ALTER ROLE` can set a session default (issue #1788), so
        // switch it and `transaction_timeout` off for this transaction only.
        with_session_limits_off(conn, async |conn| {
            exec(conn, "SET LOCAL lock_timeout = '5s'").await?;
            exec(
                conn,
                &format!("ALTER TABLE harvest_events DETACH PARTITION {DEFAULT_PARTITION}"),
            )
            .await?;

            for cohort in &work {
                if let Some(cb) = &mut progress {
                    cb();
                }
                ensure_cohort_with_width(conn, *cohort, width, Duration::from_secs(2)).await?;
            }
            // The work list was read before the lock, so a row could have landed in
            // `DEFAULT` between the census and the `DETACH`. Only ONE cohort can
            // have. An append's cohort is `clock_timestamp()` floored. So a late
            // arrival carries the currently-open cohort. It carries the next one
            // if the boundary rolled while the `DETACH` waited for its lock.
            // Covering both makes the pre-lock list valid without a re-scan. Both
            // are no-ops when a partition already exists.
            //
            // Without this the move could meet a row with no partition and fail
            // with `no partition of relation found`, rolling the pass back. Not
            // data loss, but a drain that never converges on a shard whose write
            // window is uncovered, which is the shard that needs it.
            if let Some(cutoff) = cutoff {
                let now = Timestamp::now();
                for ts in [now, now + jiff::SignedDuration::from_secs(width)] {
                    if cohort_start(ts, width) <= cutoff {
                        ensure_cohort_with_width(conn, ts, width, Duration::from_secs(2)).await?;
                    }
                }
            }
            let Some(cutoff) = cutoff else {
                // Nothing with a usable cohort: re-attach and report no progress
                // rather than leaving `DEFAULT` detached. Heartbeat-guarded
                // the same way as the main path's re-`ATTACH` below. This one
                // scans a `DEFAULT` no rows were moved out of. It is at least
                // as large a scan.
                let query = diesel::sql_query(format!(
                    "ALTER TABLE harvest_events ATTACH PARTITION {DEFAULT_PARTITION} DEFAULT"
                ))
                .execute(conn);
                tokio::pin!(query);
                await_with_heartbeat(query, &mut progress)
                    .await
                    .map_err(database_error)?;
                return Ok(0);
            };

            // `INSERT … SELECT *` supplies `cohort` explicitly, so the DEFAULT does
            // not re-fire and every row keeps the cohort it was written with. The
            // move disables the integrity trigger. A parked row whose execution
            // was since collected is exactly the orphan the sweeper reclaims
            // later. Re-validating it here would turn a maintenance drain into
            // data loss.
            //
            // Disabled on EACH PARTITION, not just the parent: `ALTER TABLE …
            // DISABLE TRIGGER` on a partitioned parent only recurses to its
            // partitions from Postgres 14. On 12/13 the parent-only form is a
            // silent no-op, the cloned trigger fires for every moved row, and the
            // first orphan aborts the drain permanently. The ACCESS EXCLUSIVE lock
            // held by the DETACH above makes this safe for the transaction.
            let targets = diesel::sql_query(
                "SELECT c.relname AS v
               FROM pg_inherits i
               JOIN pg_class p ON p.oid = i.inhparent
               JOIN pg_class c ON c.oid = i.inhrelid
               JOIN pg_namespace n ON n.oid = p.relnamespace
              WHERE p.relname = 'harvest_events' AND n.nspname = current_schema()",
            )
            .load::<TextRow>(conn)
            .await
            .map_err(database_error)?;
            exec(
                conn,
                &format!("ALTER TABLE harvest_events DISABLE TRIGGER {EXEC_FK_TRIGGER}"),
            )
            .await?;
            for t in &targets {
                exec(
                    conn,
                    &format!(
                        "ALTER TABLE {} DISABLE TRIGGER {EXEC_FK_TRIGGER}",
                        quote_ident(&t.v)
                    ),
                )
                .await
                .ok();
            }

            // An oversized single cohort can still make this move run long. The
            // row budget bounds the pass overall. But "always at least one"
            // above means a cohort larger than `max_rows` is still taken whole.
            //
            // One statement, so the rows leave `DEFAULT` exactly as they arrive
            // in their cohort partitions. No row ever exists in both. No
            // `TRUNCATE` can discard a row this pass did not move. Nothing can
            // tick between rows of one statement. So a tick right before it
            // starts is not enough on its own for an oversized cohort. Race it
            // against a repeating timer instead. The timer ticks liveness on
            // the clock without ever touching `conn`. The statement stays
            // exactly one round trip.
            let moved = {
                let query = diesel::sql_query(format!(
                    "WITH moved AS (
                     DELETE FROM {DEFAULT_PARTITION} WHERE cohort <= {} RETURNING *
                 )
                 INSERT INTO harvest_events SELECT * FROM moved",
                    ts_literal(cutoff)
                ))
                .execute(conn);
                tokio::pin!(query);
                await_with_heartbeat(query, &mut progress)
                    .await
                    .map_err(database_error)?
            };

            for t in &targets {
                exec(
                    conn,
                    &format!(
                        "ALTER TABLE {} ENABLE TRIGGER {EXEC_FK_TRIGGER}",
                        quote_ident(&t.v)
                    ),
                )
                .await
                .ok();
            }
            exec(
                conn,
                &format!("ALTER TABLE harvest_events ENABLE TRIGGER {EXEC_FK_TRIGGER}"),
            )
            .await?;
            // No TRUNCATE: the move above already removed exactly the rows it
            // copied, and anything still here belongs to a cohort this pass did not
            // take. Truncating would destroy it.
            //
            // This re-`ATTACH` makes Postgres prove no
            // remaining row belongs to an existing partition. That is a full
            // scan of whatever is left in `DEFAULT`, exactly as unbounded as
            // the move above it. Left as a plain `exec`, nothing ticks
            // `progress` while it runs. A large enough remainder ages the
            // scanner past its staleness threshold. This statement is still
            // the one holding the lock and making real progress.
            // Heartbeat-guarded the same way the move is.
            let query = diesel::sql_query(format!(
                "ALTER TABLE harvest_events ATTACH PARTITION {DEFAULT_PARTITION} DEFAULT"
            ))
            .execute(conn);
            tokio::pin!(query);
            await_with_heartbeat(query, &mut progress)
                .await
                .map_err(database_error)?;
            Ok::<_, HarvestError>(moved)
        })
        .await
    }))
    .await
}
