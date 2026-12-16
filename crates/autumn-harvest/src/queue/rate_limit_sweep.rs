//! The sweep of idle rate-limit buckets.

use super::rate_limit::effective_available_tokens_expr;
use super::rate_limit::effective_burst_expr;
use crate::error::HarvestResult;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

/// Rate-limit bucket key prefixes whose cardinality is **caller/tenant-driven**
/// and therefore unbounded (issue #1127).
///
/// `dyn-rate:{expr}:{resolved}` (issue #699) resolves one bucket per tenant
/// value of a per-key activity limit; `start-throttle:{workflow}:{key}` (issue
/// #607) does the same for workflow-start throttles. Everything else — a bare
/// activity name, an author-supplied static `rate_limit_key` — is bounded by
/// the registry: one bucket per declared activity, forever.
///
/// This one list drives **both** cardinality decisions of the subsystem.
/// They are one judgement seen from two sides. These families never become a
/// metric label ([`RATE_LIMIT_GAUGE_SAMPLER_FILTER`]), which would add one
/// series per tenant. They are also the only families the idle-bucket GC
/// collects, since each adds one row per tenant. A bounded static key is NOT
/// collectable. Only worker startup re-registers it, so collecting it stalls
/// the next enqueue behind the fail-closed claim gate until a restart. Both
/// families here re-register in the transaction of the work that needs them.
/// So both prefixes are *reserved* against static `rate_limit_key` squatting
/// ([`crate::builder::validate_activity_rate_limits`]). A static key in one of
/// these namespaces is collectable but not re-registerable.
///
/// The entries are [`DYNAMIC_RATE_PREFIX`] and
/// [`crate::throttle::THROTTLE_BUCKET_PREFIX`] with their separator. The key
/// builders format with those constants.
/// `unbounded_prefixes_track_the_real_key_builders` pins the link, so a
/// rename fails a test instead of making this sweep match nothing.
pub const UNBOUNDED_RATE_LIMIT_KEY_PREFIXES: [&str; 2] = ["dyn-rate:", "start-throttle:"];

/// Classify a bucket key into its unbounded family, or `None` when the key is
/// a bounded static one (issue #1127).
///
/// The returned name is the prefix without its `:` separator
/// (`"dyn-rate"` / `"start-throttle"`). It is bounded by construction, so it
/// is safe as a metric label, unlike the key itself.
#[must_use]
pub fn unbounded_rate_limit_key_family(key: &str) -> Option<&'static str> {
    UNBOUNDED_RATE_LIMIT_KEY_PREFIXES
        .into_iter()
        .find(|prefix| key.starts_with(prefix))
        .map(|prefix| prefix.trim_end_matches(':'))
}

/// Maximum `DELETE` batches the idle-bucket sweep issues per shard per tick
/// (issue #1127).
///
/// A bounded budget per tick, like
/// [`crate::partition::SweepOptions::max_drops`]. The first sweep of a table
/// that grew for months must not hold a pooled connection in an open-ended
/// delete loop. Successive ticks converge. At the stock `batch_size` of 1000
/// this is 50k buckets per shard per tick.
pub const MAX_RATE_LIMIT_SWEEP_BATCHES_PER_TICK: usize = 50;

/// The shared candidate predicates behind the idle-bucket sweep and its
/// dry-run preview (issue #1127), against the bucket table aliased `b`.
///
/// Every safety guard lives here. Each runs inside the statement of the sweep,
/// not in an earlier `SELECT`, because a bucket can be debited concurrently.
/// A predicate from a separate statement is stale by the time the delete runs.
///
/// - **Family scope** — only the unbounded families
///   ([`UNBOUNDED_RATE_LIMIT_KEY_PREFIXES`]). A bounded static key is not
///   collectable, and both prefixes are reserved against static-key squatting
///   so that stays true.
/// - **Idleness** — `GREATEST(last_refilled_at, updated_at, created_at,
///   last_registered_at)` past the caller's cutoff. `last_refilled_at` moves on
///   every debit/refund, `updated_at` on every operator/config write,
///   `last_registered_at` on every (throttled) re-registration
///   ([`RATE_LIMIT_BUCKET_TOUCH_INTERVAL_SECS`]), and `created_at` covers a
///   bucket registered but never used. `GREATEST` ignores NULLs, so a
///   pre-#1127 row with no `last_registered_at` simply ages out on the others.
/// - **No operator baseline** — an operator baseline written through
///   `POST /admin/rate-limits/{key}` (issue #332) sets `baseline_set_at`.
///   Such a bucket is exempt. Collecting it reverts a deliberate clamp to the
///   code-declared rate on the next use of the key.
/// - **Fullness** — effective available tokens at or above the effective
///   burst. The debit path uses the *same* [`effective_available_tokens_expr`]
///   and [`effective_burst_expr`], so the test cannot drift from that math.
///   Deleting a partially drained bucket would hand out free capacity,
///   because re-registration resets `tokens = burst`. With this, delete +
///   re-register is token-neutral by construction.
/// - **No live override** — a TTL'd operator override (issue #945) would be
///   silently destroyed by a delete.
/// - **No live dependent** — a non-terminal `harvest_task_queue` row or any
///   `harvest_start_throttle` deferred start would be stranded forever behind
///   the fail-closed gate. The task-state test is written as `NOT IN
///   ('COMPLETED', 'FAILED', 'CANCELLED')` so a future non-terminal state fails
///   safe toward *retaining*.
#[must_use]
pub(super) fn idle_rate_limit_bucket_predicates() -> String {
    let effective_tokens = effective_available_tokens_expr("b");
    let effective_burst = effective_burst_expr("b");
    let families = UNBOUNDED_RATE_LIMIT_KEY_PREFIXES
        .iter()
        .map(|prefix| format!("b.key LIKE '{prefix}%'"))
        .collect::<Vec<_>>()
        .join(" OR ");
    format!(
        "({families}) \
           AND GREATEST(b.last_refilled_at, b.updated_at, b.created_at, b.last_registered_at) < $1 \
           AND b.baseline_set_at IS NULL \
           AND (b.override_expires_at IS NULL OR b.override_expires_at <= NOW()) \
           AND {effective_tokens} >= {effective_burst} \
           AND NOT EXISTS ( \
               SELECT 1 FROM harvest_task_queue q \
                WHERE q.rate_limit_key = b.key \
                  AND q.state NOT IN ('COMPLETED', 'FAILED', 'CANCELLED') \
           ) \
           AND NOT EXISTS ( \
               SELECT 1 FROM harvest_start_throttle s \
                WHERE s.bucket_key = b.key \
           )"
    )
}

/// The batched `DELETE` behind [`sweep_idle_rate_limit_buckets`] (issue #1127).
///
/// [`idle_rate_limit_bucket_predicates`] decides *what* is collectable; this
/// adds the two concurrency properties:
///
/// - **`FOR UPDATE SKIP LOCKED`** — never block a concurrent claim's debit, and
///   never collect a bucket an in-flight enqueue has touched (the interlock
///   described on [`RATE_LIMIT_BUCKET_TOUCH_INTERVAL_SECS`]). Postgres
///   re-evaluates the row-local predicates against a version committed between
///   the scan and the lock. So a bucket debited in that window leaves the batch.
/// - **`DELETE ... USING victims`** rather than `WHERE key IN (SELECT ...)`.
///   The `LIMIT` blocks sublink pull-up. With the `IN` form, the planner
///   hashes the subplan and scans the whole bucket table. That measured ~60% of
///   a batch's cost on a 200k-row table, and was unstable across sizes. The
///   `USING` join is one primary-key lookup per victim. It also shortens how
///   long the batch holds row locks that a concurrent debit waits on.
///
/// Takes a keyset cursor (`$3`, an exclusive lower bound on `key`) for the same
/// reason the preview does, though not for the same failure.
///
/// Deleting what it counted does let the sweep make progress without one, but
/// only past the rows it *removed*. Rows the predicates RETAIN stay where they
/// are. So every batch re-walks the whole retained prefix ahead of its victims.
/// It re-evaluates the fullness arithmetic and both anti-joins over it, up to
/// [`MAX_RATE_LIMIT_SWEEP_BATCHES_PER_TICK`] times a tick (issue #1127).
/// The test had 200k retained buckets sorting ahead of 50k collectable ones.
/// For the same 50,000 deletions, a 50-batch tick took 6,737 ms without the
/// cursor and 2,622 ms with it. The gap widens with the retained prefix, on exactly
/// the large tables this pass exists to serve.
///
/// The cost: a row that `SKIP LOCKED` skips below the cursor waits for the
/// next tick, not the next batch. That is the right trade for a periodic
/// best-effort pass.
///
/// A CTE wraps the deletion so the statement can end in
/// `SELECT ... ORDER BY key`. A `DELETE ... RETURNING` has no defined row
/// order, and the caller needs the boundary key of the page to advance the
/// cursor. Taking it in SQL rather than in Rust also makes the
/// boundary obey the DATABASE's collation. Rust's `str` comparison is bytewise;
/// a database in a locale-aware collation orders differently. Under
/// `en-US-x-icu`, `dyn-rate:t:a` sorts BEFORE `dyn-rate:t:B`, the reverse of
/// their bytes. So a Rust-side `max()` could sit below the true boundary and
/// hand the next page rows that this one already returned (issue #1127).
#[must_use]
pub(super) fn idle_rate_limit_bucket_sweep_sql() -> String {
    let predicates = idle_rate_limit_bucket_predicates();
    format!(
        "WITH victims AS ( \
             SELECT b.key FROM harvest_rate_limit_buckets b \
              WHERE {predicates} \
                AND b.key > $3 \
              ORDER BY b.key \
              LIMIT $2 \
              FOR UPDATE SKIP LOCKED \
         ), deleted AS ( \
             DELETE FROM harvest_rate_limit_buckets d \
              USING victims v \
              WHERE d.key = v.key \
             RETURNING d.key \
         ) \
         SELECT key FROM deleted ORDER BY key"
    )
}

/// The read-only twin of [`idle_rate_limit_bucket_sweep_sql`], used under
/// `dry_run` (issue #1127).
///
/// Both render [`idle_rate_limit_bucket_predicates`], so the predicates are
/// the same by construction. With no `FOR UPDATE` and no `DELETE`, an
/// operator can preview what the pass would collect. That matters more here
/// than for the sibling passes: this one is on by default and only destroys.
///
/// Takes a keyset cursor (`$3`, an exclusive lower bound on `key`) that the
/// sweep does not need. A real pass pages by *deleting* what it counted. A
/// preview removes nothing. Without a cursor it would re-read the same first
/// batch forever and could only forecast `batch_size`. It would under-report
/// by up to [`MAX_RATE_LIMIT_SWEEP_BATCHES_PER_TICK`]× against the pass it is
/// supposed to predict (issue #1127).
#[must_use]
pub(super) fn idle_rate_limit_bucket_preview_sql() -> String {
    let predicates = idle_rate_limit_bucket_predicates();
    format!(
        "SELECT b.key FROM harvest_rate_limit_buckets b \
          WHERE {predicates} \
            AND b.key > $3 \
          ORDER BY b.key \
          LIMIT $2"
    )
}

/// Collect inert per-tenant rate-limit buckets on one shard (issue #1127).
///
/// Deletes buckets in the unbounded key families that are idle since `cutoff`
/// and provably safe to remove. [`idle_rate_limit_bucket_predicates`] lists
/// each guard and its reason. Returns the count per family (`"dyn-rate"` /
/// `"start-throttle"`). Those names are bounded, so they are safe as a label.
///
/// With `preview` set, nothing is deleted. The same predicates run as a
/// read-only `SELECT`, paged by a keyset cursor over `key`. The counts give
/// what a real pass *would* collect under the same per-tick budget.
/// `dry_run` uses this.
///
/// Shard-local by construction: it takes one shard's connection and every
/// dependent it consults (`harvest_task_queue`, `harvest_start_throttle`) lives
/// on that same shard, exactly like the buckets themselves.
///
/// Drains in `batch_size` batches up to
/// [`MAX_RATE_LIMIT_SWEEP_BATCHES_PER_TICK`], then leaves the remainder for the
/// next tick. A preview pages over the same budget so its forecast matches what
/// a real tick would do.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn sweep_idle_rate_limit_buckets(
    conn: &mut AsyncPgConnection,
    cutoff: Timestamp,
    batch_size: usize,
    preview: bool,
) -> HarvestResult<std::collections::BTreeMap<String, u64>> {
    #[derive(diesel::QueryableByName)]
    struct SweptKey {
        #[diesel(sql_type = diesel::sql_types::Text)]
        key: String,
    }

    // Clamp exactly as the sibling retention passes do: a `batch_size` of 0
    // would otherwise make `LIMIT 0` collect nothing forever.
    let batch = i64::try_from(batch_size).unwrap_or(i64::MAX).max(1);
    let sql = if preview {
        idle_rate_limit_bucket_preview_sql()
    } else {
        idle_rate_limit_bucket_sweep_sql()
    };
    let mut counts: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
    // Both shapes use the cursor. Without it, the preview re-reads its first
    // batch forever. The sweep re-walks the retained prefix once per batch.
    let mut cursor = String::new();

    for _ in 0..MAX_RATE_LIMIT_SWEEP_BATCHES_PER_TICK {
        let rows: Vec<SweptKey> = diesel::sql_query(&sql)
            .bind::<diesel::sql_types::Timestamptz, _>(cutoff.to_diesel())
            .bind::<diesel::sql_types::BigInt, _>(batch)
            .bind::<diesel::sql_types::Text, _>(cursor.clone())
            .load(conn)
            .await
            .map_err(crate::error::database_error)?;
        let swept = rows.len();
        // The LAST row: both statements end in `ORDER BY key`, so the page
        // comes in the collation order of the database. `rows.iter().max()`
        // compares bytewise, which differs under a locale-aware collation.
        // A boundary below the true end of the page re-serves rows.
        if let Some(last) = rows.last() {
            cursor.clone_from(&last.key);
        }
        for row in rows {
            // The SQL filters on the same prefix list, so every key classifies.
            // A synthesised label for a key that does not is worse than no count.
            if let Some(family) = unbounded_rate_limit_key_family(&row.key) {
                *counts.entry(family.to_string()).or_insert(0) += 1;
            }
        }
        // A short batch means the eligible set is exhausted. Compare against
        // the EFFECTIVE limit, not the raw `batch_size`, or a clamped 0 would
        // never terminate.
        if swept == 0 || i64::try_from(swept).unwrap_or(i64::MAX) < batch {
            break;
        }
    }
    Ok(counts)
}
