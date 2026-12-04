//! Creation of cohort partitions, and the Postgres error classifiers.

#[cfg(feature = "db")]
use super::catalog::detect_layout;
#[cfg(feature = "db")]
use super::catalog::list_partitions;
#[cfg(feature = "db")]
use super::cohort::cohort_start;
#[cfg(feature = "db")]
use super::cohort::partition_name;
#[cfg(feature = "db")]
use super::config::EventLayout;
#[cfg(feature = "db")]
use super::constants::DEFAULT_PARTITION;
#[cfg(feature = "db")]
use super::sql::exec;
#[cfg(feature = "db")]
use crate::error::HarvestError;
#[cfg(feature = "db")]
use crate::error::HarvestResult;
#[cfg(feature = "db")]
use diesel_async::AsyncConnection;
#[cfg(feature = "db")]
use diesel_async::AsyncPgConnection;
use jiff::Timestamp;
#[cfg(feature = "db")]
use std::time::Duration;

/// Format a timestamp as a SQL literal.
///
/// The only value interpolated into partition DDL. RFC 3339 output from
/// [`crate::time::rfc3339`] cannot contain a quote, so this is not an injection vector. The
/// value still goes through one audited helper, not ad hoc at each call site.
pub(super) fn ts_literal(ts: Timestamp) -> String {
    format!("'{}'", crate::time::rfc3339(ts))
}

/// Create the partition covering `ts`'s cohort if it does not already exist.
///
/// Idempotent and safe to race: a concurrent creator that wins is treated as
/// success. Returns the partition name, and whether this call created it.
///
/// # Errors
///
/// [`HarvestError::Database`] on any failure other than a benign
/// already-exists/overlap race.
#[cfg(feature = "db")]
#[doc(hidden)]
pub async fn ensure_cohort(
    conn: &mut AsyncPgConnection,
    ts: Timestamp,
) -> HarvestResult<(String, bool)> {
    let width = match detect_layout(conn).await? {
        EventLayout::Unpartitioned => return Ok((String::new(), false)),
        EventLayout::Partitioned { cohort_width_secs } => cohort_width_secs,
    };
    ensure_cohort_with_width(conn, ts, width, Duration::from_secs(2)).await
}

#[cfg(feature = "db")]
pub(super) async fn ensure_cohort_with_width(
    conn: &mut AsyncPgConnection,
    ts: Timestamp,
    width: i64,
    lock_timeout: Duration,
) -> HarvestResult<(String, bool)> {
    let lower = cohort_start(ts, width);
    let Some(upper) = lower
        .checked_add(jiff::SignedDuration::from_secs(width))
        .ok()
    else {
        return Err(HarvestError::Database(format!(
            "cohort starting at {} overflows when advanced by {width}s",
            crate::time::utc_display(lower)
        )));
    };
    let name = partition_name(lower);
    // Probed first, so `was_created` means what it says. `CREATE TABLE IF NOT
    // EXISTS … PARTITION OF` is a successful NO-OP when a relation of that name
    // already exists. A bare `Ok` arm would report every covered cohort as
    // newly created on every maintenance tick. It would also report a
    // colliding unrelated table as coverage while appends pile into the
    // DEFAULT partition.
    if cohort_partition_is_attached(conn, &name, lower, upper).await? {
        return Ok((name, false));
    }
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {name} PARTITION OF harvest_events \
         FOR VALUES FROM ({}) TO ({})",
        ts_literal(lower),
        ts_literal(upper)
    );
    // Bounded, and in its own transaction so the bound is scoped to it.
    //
    // `CREATE TABLE ... PARTITION OF` takes ACCESS EXCLUSIVE on the parent.
    // Postgres queues later conflicting requests behind a WAITER, not only
    // behind held locks. So behind one long history query that holds ACCESS
    // SHARE, this statement waits. Every append that arrives after it queues
    // behind this statement. Unbounded, a routine maintenance tick becomes a
    // shard-wide write outage that ends when the reader does.
    //
    // A cohort that cannot be carved out in time is reported blocked and
    // retried next tick. `ensure_partitions` does the same with every other
    // per-cohort failure.
    let ms = u64::try_from(lock_timeout.as_millis())
        .unwrap_or(u64::MAX)
        .max(1);
    let create = Box::pin(conn.transaction::<(), HarvestError, _>(async |conn| {
        exec(conn, &format!("SET LOCAL lock_timeout = '{ms}ms'")).await?;
        exec(conn, &sql).await
    }))
    .await;
    match create {
        // Verified rather than assumed, for the same reason: the statement can
        // succeed without having created the partition we asked for.
        Ok(()) => {
            if cohort_partition_is_attached(conn, &name, lower, upper).await? {
                Ok((name, true))
            } else {
                Err(HarvestError::Database(format!(
                    "cohort {lower} is not covered: creating `{name}` reported success but it \
                     is not attached to harvest_events with the expected bounds (a relation of \
                     that name already exists). Appends for this cohort will land in \
                     {DEFAULT_PARTITION}."
                )))
            }
        }
        // A race is only benign if the partition that now exists is the
        // wanted one. `CREATE TABLE IF NOT EXISTS <name> PARTITION OF …` is a
        // silent no-op when `<name>` exists as an unrelated relation. The
        // overlap arm can fire on a genuine bounds mismatch, for example after
        // a cohort width change under a live grid. Either case would report
        // the cohort as covered when it is not. The next append would then
        // land in the DEFAULT partition with nothing said.
        Err(e) if is_benign_partition_race(&e.to_string()) => {
            if cohort_partition_is_attached(conn, &name, lower, upper).await? {
                Ok((name, false))
            } else {
                Err(HarvestError::Database(format!(
                    "cohort {lower} is not covered: `{name}` exists but is not attached to \
                     harvest_events with the expected bounds. underlying error: {e}"
                )))
            }
        }
        // The DEFAULT partition already holds rows for this range, so Postgres
        // refuses to carve it out. The raw message ("updated partition
        // constraint for default partition ... would be violated by some row")
        // tells an operator nothing about the remedy. The remedy is a drain,
        // and `maintain` runs one automatically before it gets here.
        Err(e) if is_default_partition_conflict(&e.to_string()) => {
            Err(HarvestError::Database(format!(
                "cannot create {name}: the DEFAULT partition holds rows for its range; \
             drain it first (partition::drain_default, or `harvest partition maintain`). \
             underlying error: {e}"
            )))
        }
        Err(e) => Err(e),
    }
}

/// Classifying the Postgres errors this module's fail-safe paths depend on.
///
/// Three behaviours hinge on recognising a specific error:
///
/// - "a concurrent maintainer won the race";
/// - "the exact scan blew its budget, retain";
/// - "the lock was not available, retry next tick".
///
/// A wrong match turns a benign path into a hard error. That error
/// disappears into a best-effort warning while reclamation quietly stops.
///
/// Diesel's [`DatabaseErrorKind`](diesel::result::DatabaseErrorKind) is used
/// wherever it distinguishes the case, because it is locale-independent. It
/// does not cover `duplicate_table`, `lock_not_available` or `query_canceled`.
/// Those fall back to matching Postgres's message, the same idiom `error.rs`
/// uses for constraint names. That fallback IS locale-sensitive. With a
/// non-English `lc_messages`, these degrade to "treat as a hard error". That
/// is the safe direction, because the pass fails loudly and retries, but it
/// is noisier. `lc_messages` is a superuser-only GUC, so this code cannot pin
/// it per transaction.
///
/// A concurrent maintainer created the same partition first. Benign either
/// way: the partition this call wanted now exists. The caller verifies the
/// bounds before believing it.
#[cfg(feature = "db")]
fn is_benign_partition_race(msg: &str) -> bool {
    msg.contains("already exists")
        || msg.contains("would overlap")
        || msg.contains("overlaps with existing")
        || msg.contains("42P07")
        || msg.contains("23P01")
}

/// The `DEFAULT` partition already holds rows for the range being carved out.
///
/// Postgres reports the default partition's updated partition constraint as a
/// check violation, which Diesel does classify.
#[cfg(feature = "db")]
fn is_default_partition_conflict(msg: &str) -> bool {
    // Matched on the message, not on `DatabaseErrorKind`. The DDL runs inside
    // a transaction helper that reports failures as `HarvestError::Database`,
    // so the typed variant is not in hand. The message carries the SQLSTATE.
    msg.contains("default partition") || msg.contains("23514")
}

/// `lock_timeout` fired (SQLSTATE `55P03`).
#[must_use]
pub fn is_lock_timeout(msg: &str) -> bool {
    msg.contains("55P03") || msg.contains("lock timeout")
}

/// `statement_timeout` fired (SQLSTATE `57014`).
#[must_use]
pub fn is_statement_timeout(msg: &str) -> bool {
    msg.contains("57014") || msg.contains("statement timeout")
}

/// Postgres broke a lock cycle by aborting this transaction (SQLSTATE `40P01`).
///
/// Retryable by construction: the work the loser was doing is still there to be
/// done, and the winner has moved on.
#[must_use]
pub fn is_deadlock(msg: &str) -> bool {
    msg.contains("40P01") || msg.contains("deadlock detected")
}

/// Is `name` attached to `harvest_events` with exactly these bounds?
#[cfg(feature = "db")]
async fn cohort_partition_is_attached(
    conn: &mut AsyncPgConnection,
    name: &str,
    lower: Timestamp,
    upper: Timestamp,
) -> HarvestResult<bool> {
    Ok(list_partitions(conn)
        .await?
        .into_iter()
        .any(|p| p.name == name && p.lower == Some(lower) && p.upper == Some(upper)))
}

/// Ensure every cohort from now through the lookahead window exists.
///
/// This is what makes AC8's "no operator cron required" true: the retention
/// runtime calls it every tick and at startup.
///
/// Returns `(created, blocked)`. `blocked` names each cohort in the window
/// that could not be carved out this pass. Causes include a generated name
/// colliding with an unrelated relation, or a bounded lock attempt that ran
/// out of time. This can happen even when the rest of the window was
/// created successfully. A caller that only looks at `created` cannot tell
/// "the window is fully covered" from "part of it is not". That is exactly
/// the distinction an uncovered write range needs reported.
///
/// # Errors
///
/// [`HarvestError::Database`] on a catalog or DDL failure, or when NONE of the
/// window could be covered (every step blocked).
#[cfg(feature = "db")]
pub async fn ensure_partitions(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    lookahead_cohorts: u32,
    lock_timeout: Duration,
) -> HarvestResult<(Vec<String>, Vec<String>)> {
    ensure_partitions_inner(conn, now, lookahead_cohorts, lock_timeout, None).await
}

/// Same as [`ensure_partitions`], but calls `progress` once per cohort this
/// loop attempts.
///
/// With `lookahead_cohorts` configured high and a long
/// reader blocking every attempt, this loop can spend
/// `lookahead_cohorts × lock_timeout` sequentially. That is long enough on
/// its own to cross the liveness scanner's staleness threshold.
/// `maintain_inner` uses this entry point, alongside the same pattern
/// already used by [`drain_default_bounded_inner`] and [`sweep_inner`]. No
/// phase of a maintenance pass then runs unbounded stretches with zero
/// proof of life.
#[cfg(feature = "db")]
pub(super) async fn ensure_partitions_inner(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    lookahead_cohorts: u32,
    lock_timeout: Duration,
    mut progress: Option<&mut (dyn FnMut() + Send)>,
) -> HarvestResult<(Vec<String>, Vec<String>)> {
    let width = match detect_layout(conn).await? {
        EventLayout::Unpartitioned => return Ok((Vec::new(), Vec::new())),
        EventLayout::Partitioned { cohort_width_secs } => cohort_width_secs,
    };
    let mut created = Vec::new();
    let mut blocked: Vec<String> = Vec::new();
    let mut attempted = 0usize;
    for step in 0..=i64::from(lookahead_cohorts) {
        let Some(at) = now
            .checked_add(jiff::SignedDuration::from_secs(width * step))
            .ok()
        else {
            break;
        };
        attempted += 1;
        if let Some(cb) = &mut progress {
            cb();
        }
        match ensure_cohort_with_width(conn, at, width, lock_timeout).await {
            Ok((name, true)) => created.push(name),
            Ok((_, false)) => {}
            // One cohort that cannot be carved out must not stop the REST of
            // the window from being created.
            //
            // The case that matters: a `drain_default` that lost its bounded
            // lock attempt leaves current-cohort rows in the DEFAULT partition.
            // Postgres then rejects creating THAT cohort, because the updated
            // default constraint would be violated. Aborting the loop there
            // would stop coverage extension during the maintenance-gap
            // recovery it protects. Every later cohort would pile into DEFAULT
            // until a drain succeeded, so the gap would perpetuate itself.
            //
            // Later cohorts are almost never represented in DEFAULT. So they
            // are created normally, and the write window is restored. The
            // blocked one is retried next tick, after the drain.
            Err(e) => {
                tracing::warn!(
                    cohort = %cohort_start(at, width),
                    error = %e,
                    "harvest could not create a cohort partition; continuing with the rest \
                     of the lookahead window"
                );
                blocked.push(crate::time::rfc3339(cohort_start(at, width)));
            }
        }
    }
    if attempted > 0 && blocked.len() == attempted {
        // EVERY cohort in this window was blocked. Not merely
        // `created.is_empty()`. A prior pass's already-attached cohorts
        // (`Ok((_, false))`) are tracked in neither `created` nor
        // `blocked`. `created` can stay empty even when the window is
        // nearly fully covered and only the newest cohort is blocked.
        // That is a partial success, not the total failure this error
        // reports.
        return Err(HarvestError::Database(format!(
            "no cohort partition could be created; appends will land in \
             {DEFAULT_PARTITION}. blocked cohorts: {}",
            blocked.join(", ")
        )));
    }
    Ok((created, blocked))
}
