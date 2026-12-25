//! The operator writes and reads of the token buckets, as on Postgres.

use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, params};

use crate::dispatch::millis;
use crate::error::SqliteResult;

/// One token bucket, as `GET /admin/rate-limits` lists it.
#[derive(Debug, Clone, PartialEq)]
pub struct RateLimitBucketRow {
    /// The bucket key.
    pub key: String,
    /// The declared refill rate, in tokens per second.
    pub refill_rate: f64,
    /// The declared burst.
    pub burst: f64,
    /// The stored balance at `last_refilled_at`.
    pub tokens: f64,
    /// The time of the stored balance.
    pub last_refilled_at: Timestamp,
    /// The time that the bucket was created.
    pub created_at: Timestamp,
    /// The time of the last operator or config write.
    pub updated_at: Timestamp,
    /// The refill rate of the operator override, if one was set.
    pub override_refill_rate: Option<f64>,
    /// The burst of the operator override, if one was set.
    pub override_burst: Option<f64>,
    /// The end of the operator override.
    pub override_expires_at: Option<Timestamp>,
    /// The time of the last permanent operator baseline.
    pub baseline_set_at: Option<Timestamp>,
    /// The time that a registration last touched the bucket.
    pub last_registered_at: Option<Timestamp>,
}

/// An operator override of the pacing of one bucket.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RatePacing {
    /// The refill rate in tokens per second. `None` keeps the declared rate.
    pub refill_rate: Option<f64>,
    /// The burst. `None` keeps the declared burst.
    pub burst: Option<f64>,
    /// The end of the override.
    pub expires_at: Timestamp,
}

/// The table of the bucket `key`. A start throttle key names the throttle
/// table. Postgres keeps both kinds in one table, so the permanent route
/// reaches both.
fn table_of(key: &str) -> &'static str {
    let prefix = autumn_harvest::throttle::THROTTLE_BUCKET_PREFIX;
    if key
        .strip_prefix(prefix)
        .is_some_and(|rest| rest.starts_with(':'))
    {
        "harvest_start_throttle_buckets"
    } else {
        "harvest_rate_limit_buckets"
    }
}

/// The columns of a listed bucket. An old row has no create or update time,
/// so it reports its refill time.
const LIST_COLUMNS: &str = "bucket_key, refill_rate, burst, tokens, last_refilled_at, \
     COALESCE(created_at, last_refilled_at), COALESCE(updated_at, last_refilled_at), \
     override_refill_rate, override_burst, override_expires_at, baseline_set_at, \
     last_registered_at";

/// Each bucket of both tables, sorted by key.
pub fn list_buckets(conn: &Connection) -> SqliteResult<Vec<RateLimitBucketRow>> {
    conn.prepare_cached(&format!(
        "SELECT {LIST_COLUMNS} FROM harvest_rate_limit_buckets \
         UNION ALL SELECT {LIST_COLUMNS} FROM harvest_start_throttle_buckets \
         ORDER BY 1"
    ))?
    .query_map([], |row| {
        Ok(RateLimitBucketRow {
            key: row.get(0)?,
            refill_rate: row.get(1)?,
            burst: row.get(2)?,
            tokens: row.get(3)?,
            last_refilled_at: millis(row.get(4)?),
            created_at: millis(row.get(5)?),
            updated_at: millis(row.get(6)?),
            override_refill_rate: row.get(7)?,
            override_burst: row.get(8)?,
            override_expires_at: row.get::<_, Option<i64>>(9)?.map(millis),
            baseline_set_at: row.get::<_, Option<i64>>(10)?.map(millis),
            last_registered_at: row.get::<_, Option<i64>>(11)?.map(millis),
        })
    })?
    .collect::<Result<_, _>>()
    .map_err(Into::into)
}

/// The rate limit of an activity that the task rows of a file froze.
///
/// A remote verdict froze the bucket key of the deciding process on each
/// row, and the schedule added the bucket at the frozen rate. So the
/// bucket holds the declared rate, also when no process of this build
/// registers the activity.
#[derive(Debug, Clone, PartialEq)]
pub struct FrozenRateLimit {
    /// The bucket key of the latest row.
    pub key: String,
    /// The declared refill rate of the bucket, in tokens per second.
    pub refill_rate: f64,
    /// The declared burst of the bucket.
    pub burst: f64,
    /// The bucket key again when it is a dynamic per-key bucket. A pacing
    /// override cannot target it.
    pub key_expr: Option<String>,
}

/// The frozen rate limit of the activity `name`: the bucket of its latest
/// task row with a bucket key. `None` when no row has a bucket.
pub fn frozen_rate_limit(conn: &Connection, name: &str) -> SqliteResult<Option<FrozenRateLimit>> {
    let found = conn
        .prepare_cached(
            "SELECT t.rate_limit_key, b.refill_rate, b.burst FROM harvest_tasks t \
             JOIN harvest_rate_limit_buckets b ON b.bucket_key = t.rate_limit_key \
             WHERE t.name = ?1 ORDER BY t.seq DESC LIMIT 1",
        )?
        .query_row(params![name], |row| {
            Ok((row.get::<_, String>(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()?;
    Ok(found.map(|(key, refill_rate, burst)| {
        let prefix = autumn_harvest::rate_bucket_key::DYNAMIC_RATE_PREFIX;
        let dynamic = key
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with(':'));
        FrozenRateLimit {
            key_expr: dynamic.then(|| key.clone()),
            key,
            refill_rate,
            burst,
        }
    }))
}

/// Set the permanent baseline of the bucket `key` at `now`.
///
/// It is the SQL of the Postgres `set_rate_limit` route. A new bucket starts
/// full. The balance of a bucket that exists is capped at the new burst.
/// `baseline_set_at` marks the operator baseline, so a registration keeps it.
pub fn set_baseline(
    conn: &Connection,
    key: &str,
    (refill_rate, burst): (f64, f64),
    now: i64,
) -> SqliteResult<()> {
    let table = table_of(key);
    conn.prepare_cached(&format!(
        "INSERT INTO {table} (bucket_key, refill_rate, burst, tokens, last_refilled_at, \
           created_at, updated_at, baseline_set_at) \
         VALUES (?1, ?2, ?3, ?3, ?4, ?4, ?4, ?4) \
         ON CONFLICT (bucket_key) DO UPDATE SET refill_rate = excluded.refill_rate, \
           burst = excluded.burst, tokens = MIN(excluded.burst, {table}.tokens), \
           last_refilled_at = ?4, updated_at = ?4, baseline_set_at = ?4"
    ))?
    .execute(params![key, refill_rate, burst, now])?;
    Ok(())
}

/// Set the operator override of the activity bucket `key` at `now`.
///
/// It settles the balance at the rate in effect before the write, and caps
/// it at the burst in effect after it, as on Postgres. A new bucket starts
/// at `declared`, full at the burst in effect. Returns the stored baseline.
pub fn set_override(
    conn: &Connection,
    key: &str,
    declared: (f64, f64),
    pacing: &RatePacing,
    now: i64,
) -> SqliteResult<(f64, f64)> {
    let tokens = crate::dispatch::stored_bucket(conn, key)?.map_or_else(
        || pacing.burst.unwrap_or(declared.1),
        |bucket| bucket.available(now),
    );
    Ok(conn
        .prepare_cached(
            "INSERT INTO harvest_rate_limit_buckets (bucket_key, refill_rate, burst, tokens, \
               last_refilled_at, created_at, updated_at, override_refill_rate, override_burst, \
               override_expires_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?5, ?6, ?7, ?8) \
             ON CONFLICT (bucket_key) DO UPDATE SET \
               override_refill_rate = excluded.override_refill_rate, \
               override_burst = excluded.override_burst, \
               override_expires_at = excluded.override_expires_at, \
               tokens = MIN(COALESCE(?7, harvest_rate_limit_buckets.burst), ?4), \
               last_refilled_at = ?5, updated_at = ?5 \
             RETURNING refill_rate, burst",
        )?
        .query_row(
            params![
                key,
                declared.0,
                declared.1,
                tokens,
                now,
                pacing.refill_rate,
                pacing.burst,
                pacing.expires_at.as_millisecond()
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?)
}

/// Clear the operator override of the activity bucket `key` at `now`.
///
/// It settles the balance at the rate in effect before the write, and caps
/// it at the declared burst, as on Postgres. Returns the stored baseline, or
/// `None` when the bucket does not exist.
pub fn clear_override(conn: &Connection, key: &str, now: i64) -> SqliteResult<Option<(f64, f64)>> {
    let Some(bucket) = crate::dispatch::stored_bucket(conn, key)? else {
        return Ok(None);
    };
    conn.prepare_cached(
        "UPDATE harvest_rate_limit_buckets SET override_refill_rate = NULL, \
           override_burst = NULL, override_expires_at = NULL, tokens = MIN(burst, ?2), \
           last_refilled_at = ?3, updated_at = ?3 \
         WHERE bucket_key = ?1",
    )?
    .execute(params![key, bucket.available(now), now])?;
    Ok(Some((bucket.pacing.refill_rate, bucket.pacing.burst)))
}

/// Move each task of the bucket `key` that waits for a token to `now`.
///
/// A claim moves a task with no token to its next token, and marks it
/// `rate_deferred`. A pacing change moves that time, and Postgres claims at
/// its next poll. So each such task gates again at once, a retry too.
///
/// A task that waits out a retry backoff, a start delay or a breaker
/// cooldown has no mark. It keeps its time, as its Postgres due time does.
pub fn wake_waiting(conn: &Connection, key: &str, now: i64) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_tasks SET run_at = ?2 \
             WHERE state = 'PENDING' AND rate_limit_key = ?1 AND run_at > ?2 \
               AND rate_deferred = 1",
        )?
        .execute(params![key, now])?)
}

#[cfg(test)]
mod tests {
    use rusqlite::{Connection, params};

    use super::wake_waiting;
    use crate::{queue, schema};

    const NOW: i64 = 1_000_000;
    const LATER: i64 = NOW + 3_600_000;

    fn open() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        schema::migrate(&conn).unwrap();
        conn
    }

    /// Add a `PENDING` row of the bucket `key` at `LATER`.
    fn waiting(conn: &Connection, task_id: &str, key: &str, attempt: i64) {
        conn.execute(
            "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, queue, \
             state, attempt, run_at, seq, scheduled_at, rate_limit_key) \
             VALUES (?1, 'e', 'a', 'act', 'null', 'default', 'PENDING', ?2, ?3, 0, 0, ?4)",
            params![task_id, attempt, LATER, key],
        )
        .unwrap();
    }

    fn run_at(conn: &Connection, task_id: &str) -> i64 {
        conn.query_row(
            "SELECT run_at FROM harvest_tasks WHERE task_id = ?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap()
    }

    fn mark(conn: &Connection, task_id: &str) -> i64 {
        conn.query_row(
            "SELECT rate_deferred FROM harvest_tasks WHERE task_id = ?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap()
    }

    // A pacing change wakes each row that the rate gate moved, a retry too.
    // A row that waits out a backoff or a start delay keeps its time.
    #[test]
    fn a_pacing_change_wakes_only_the_rows_the_rate_gate_moved() {
        let conn = open();
        waiting(&conn, "gated_retry", "k", 1);
        waiting(&conn, "gated_first", "k", 0);
        waiting(&conn, "backoff", "k", 1);
        waiting(&conn, "delayed_first", "k", 0);
        waiting(&conn, "other_key", "other", 1);
        for task_id in ["gated_retry", "gated_first", "other_key"] {
            queue::postpone_task(&conn, task_id, LATER).unwrap();
        }

        assert_eq!(wake_waiting(&conn, "k", NOW).unwrap(), 2);

        assert_eq!(run_at(&conn, "gated_retry"), NOW);
        assert_eq!(run_at(&conn, "gated_first"), NOW);
        assert_eq!(run_at(&conn, "backoff"), LATER);
        assert_eq!(run_at(&conn, "delayed_first"), LATER);
        assert_eq!(run_at(&conn, "other_key"), LATER);
    }

    // A claim clears the mark, and so does a retry schedule. So a retry that
    // the gate once moved waits out its backoff after a pacing change.
    #[test]
    fn a_claim_and_a_retry_clear_the_mark() {
        let conn = open();
        waiting(&conn, "t", "k", 0);
        queue::postpone_task(&conn, "t", LATER).unwrap();
        assert_eq!(mark(&conn, "t"), 1);

        queue::mark_running(&conn, "t").unwrap();
        assert_eq!(mark(&conn, "t"), 0);

        queue::postpone_task(&conn, "t", LATER).unwrap();
        queue::requeue_task(&conn, "t", 1, LATER, None, "failed").unwrap();
        assert_eq!(mark(&conn, "t"), 0);
        assert_eq!(wake_waiting(&conn, "k", NOW).unwrap(), 0);
        assert_eq!(run_at(&conn, "t"), LATER);

        queue::postpone_task(&conn, "t", LATER).unwrap();
        queue::defer_task(&conn, "t", LATER).unwrap();
        assert_eq!(mark(&conn, "t"), 0, "a session wait clears it");

        queue::postpone_task(&conn, "t", LATER).unwrap();
        queue::defer_task_to_new_start(&conn, "t", LATER, None).unwrap();
        assert_eq!(mark(&conn, "t"), 0, "a breaker cooldown clears it");
    }
}
