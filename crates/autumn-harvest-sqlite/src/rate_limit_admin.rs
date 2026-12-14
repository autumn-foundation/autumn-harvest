//! The operator writes and reads of the token buckets, as on Postgres.

use jiff::Timestamp;
use rusqlite::{Connection, params};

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

/// Move each waiting first attempt of the bucket `key` to `now`.
///
/// A claim moves a task with no token to its next token. A pacing change
/// moves that time, and Postgres claims at its next poll. So each waiting
/// task gates again at once. A task past its first attempt can wait on a
/// retry delay instead, so it keeps its time.
pub fn wake_waiting(conn: &Connection, key: &str, now: i64) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_tasks SET run_at = ?2 \
             WHERE state = 'PENDING' AND rate_limit_key = ?1 AND run_at > ?2 AND attempt = 0",
        )?
        .execute(params![key, now])?)
}

/// The timestamp of the epoch millisecond `ms`. An out-of-range value
/// saturates.
fn millis(ms: i64) -> Timestamp {
    Timestamp::from_millisecond(ms).unwrap_or(if ms < 0 {
        Timestamp::MIN
    } else {
        Timestamp::MAX
    })
}
