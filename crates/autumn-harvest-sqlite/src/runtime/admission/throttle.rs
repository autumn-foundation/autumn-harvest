//! The token buckets and the held rows of the start throttle.
//!
//! A bucket stores its balance at `last_refilled_at`. A read adds the refill
//! since then, up to `burst`. A start takes one token. A start that finds a
//! run already there gives its token back.

use autumn_harvest::throttle::ThrottlePolicy;
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::error::SqliteResult;

use super::ThrottleAdmission;
use super::deferred::{StoredOptions, millis};

/// The most rows of one bucket that one fire pass starts.
const FIRE_PER_KEY_CAP: i64 = autumn_harvest::throttle::THROTTLE_FIRE_PER_KEY_CAP;

/// The most rows that one fire pass starts.
const FIRE_BATCH_SIZE: i64 = autumn_harvest::throttle::THROTTLE_FIRE_BATCH_SIZE;

/// Create the bucket of `bucket` with a full balance, or take the declared
/// rate and burst of `policy` for a bucket that exists.
///
/// A bucket with a permanent operator baseline keeps its rate and burst.
/// Each call stamps `last_registered_at`.
pub(super) fn ensure_bucket(
    conn: &Connection,
    bucket: &str,
    policy: &ThrottlePolicy,
    now: i64,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO harvest_start_throttle_buckets \
           (bucket_key, tokens, refill_rate, burst, last_refilled_at, created_at, updated_at, \
            last_registered_at) \
         VALUES (?1, ?3, ?2, ?3, ?4, ?4, ?4, ?4) \
         ON CONFLICT (bucket_key) DO UPDATE SET \
           refill_rate = CASE WHEN baseline_set_at IS NULL THEN excluded.refill_rate \
                              ELSE refill_rate END, \
           burst = CASE WHEN baseline_set_at IS NULL THEN excluded.burst ELSE burst END, \
           last_registered_at = excluded.last_registered_at",
    )?
    .execute(params![bucket, policy.refill_per_sec, policy.burst, now])?;
    Ok(())
}

/// The stored state of one throttle bucket.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ThrottleBucket {
    /// The declared refill rate, in tokens per second.
    pub refill_rate: f64,
    /// The declared burst.
    pub burst: f64,
    /// The refill rate of the operator override, if one was set.
    pub override_refill_rate: Option<f64>,
    /// The burst of the operator override, if one was set.
    pub override_burst: Option<f64>,
    /// The end of the operator override. `None` when there is none.
    pub override_expires_at: Option<Timestamp>,
}

impl ThrottleBucket {
    /// Whether the override is in effect at `now`. An override that ends at
    /// `now` is not, as on Postgres.
    #[must_use]
    pub fn override_active(&self, now: Timestamp) -> bool {
        self.override_expires_at.is_some_and(|end| end > now)
    }

    /// The refill rate in effect at `now`.
    #[must_use]
    pub fn effective_refill_rate(&self, now: Timestamp) -> f64 {
        match self.override_refill_rate {
            Some(rate) if self.override_active(now) => rate,
            _ => self.refill_rate,
        }
    }

    /// The burst in effect at `now`.
    #[must_use]
    pub fn effective_burst(&self, now: Timestamp) -> f64 {
        match self.override_burst {
            Some(burst) if self.override_active(now) => burst,
            _ => self.burst,
        }
    }
}

/// The columns of a bucket row that [`bucket_of`] reads.
pub const BUCKET_COLUMNS: &str = "refill_rate, burst, override_refill_rate, \
     override_burst, override_expires_at";

/// The bucket of a row that selects [`BUCKET_COLUMNS`] from index `at`.
pub fn bucket_of(row: &rusqlite::Row<'_>, at: usize) -> rusqlite::Result<ThrottleBucket> {
    Ok(ThrottleBucket {
        refill_rate: row.get(at)?,
        burst: row.get(at + 1)?,
        override_refill_rate: row.get(at + 2)?,
        override_burst: row.get(at + 3)?,
        override_expires_at: row.get::<_, Option<i64>>(at + 4)?.map(millis),
    })
}

/// The balance of `bucket` at `now` and its effective burst. `None` when the
/// bucket does not exist. The refill since `last_refilled_at` takes the rate
/// in effect at `now`, as on Postgres.
fn balance(conn: &Connection, bucket: &str, now: i64) -> SqliteResult<Option<(f64, f64)>> {
    let row: Option<(f64, i64, ThrottleBucket)> = conn
        .prepare_cached(&format!(
            "SELECT tokens, last_refilled_at, {BUCKET_COLUMNS} \
               FROM harvest_start_throttle_buckets WHERE bucket_key = ?1"
        ))?
        .query_row(params![bucket], |row| {
            Ok((row.get(0)?, row.get(1)?, bucket_of(row, 2)?))
        })
        .optional()?;
    Ok(row.map(|(tokens, last, state)| {
        let at = millis(now);
        let burst = state.effective_burst(at);
        #[allow(clippy::cast_precision_loss)] // a span of milliseconds
        let elapsed = now.saturating_sub(last).max(0) as f64 / 1_000.0;
        let refilled = elapsed.mul_add(state.effective_refill_rate(at), tokens);
        (burst.min(refilled), burst)
    }))
}

/// Set the operator override of `bucket` at `now`, until `expires_at`.
///
/// A bucket that does not exist starts full, at the burst in effect. The
/// balance of a bucket that exists is capped at the burst in effect. The
/// declared rate and burst do not change. Returns the bucket after the write.
pub fn set_override(
    conn: &Connection,
    bucket: &str,
    policy: &ThrottlePolicy,
    (refill_rate, burst): (Option<f64>, Option<f64>),
    expires_at: Timestamp,
    now: i64,
) -> SqliteResult<ThrottleBucket> {
    let tokens = balance(conn, bucket, now)?.map(|(tokens, _)| tokens);
    let declared = conn
        .prepare_cached("SELECT burst FROM harvest_start_throttle_buckets WHERE bucket_key = ?1")?
        .query_row(params![bucket], |row| row.get::<_, f64>(0))
        .optional()?
        .unwrap_or(policy.burst);
    let cap = burst.unwrap_or(declared);
    let tokens = tokens.map_or(cap, |tokens| tokens.min(cap));
    conn.prepare_cached(
        "INSERT INTO harvest_start_throttle_buckets (bucket_key, tokens, refill_rate, burst, \
           last_refilled_at, override_refill_rate, override_burst, override_expires_at, \
           created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?5, ?5) \
         ON CONFLICT (bucket_key) DO UPDATE SET tokens = excluded.tokens, \
           last_refilled_at = excluded.last_refilled_at, updated_at = excluded.updated_at, \
           override_refill_rate = excluded.override_refill_rate, \
           override_burst = excluded.override_burst, \
           override_expires_at = excluded.override_expires_at",
    )?
    .execute(params![
        bucket,
        tokens,
        policy.refill_per_sec,
        policy.burst,
        now,
        refill_rate,
        burst,
        expires_at.as_millisecond()
    ])?;
    stored_bucket(conn, bucket)?.ok_or_else(|| {
        crate::error::SqliteError::Corrupt(format!("the throttle bucket {bucket} is missing"))
    })
}

/// Clear the operator override of `bucket` at `now`. The balance is capped
/// at the declared burst. Returns the bucket after the write, or `None` when
/// the bucket does not exist.
pub fn clear_override(
    conn: &Connection,
    bucket: &str,
    now: i64,
) -> SqliteResult<Option<ThrottleBucket>> {
    let Some((tokens, _)) = balance(conn, bucket, now)? else {
        return Ok(None);
    };
    conn.prepare_cached(
        "UPDATE harvest_start_throttle_buckets SET tokens = MIN(burst, ?2), \
           last_refilled_at = ?3, updated_at = ?3, override_refill_rate = NULL, \
           override_burst = NULL, override_expires_at = NULL \
         WHERE bucket_key = ?1",
    )?
    .execute(params![bucket, tokens, now])?;
    stored_bucket(conn, bucket)
}

/// The stored state of `bucket`, or `None` when it does not exist.
pub fn stored_bucket(conn: &Connection, bucket: &str) -> SqliteResult<Option<ThrottleBucket>> {
    conn.prepare_cached(&format!(
        "SELECT {BUCKET_COLUMNS} FROM harvest_start_throttle_buckets WHERE bucket_key = ?1"
    ))?
    .query_row(params![bucket], |row| bucket_of(row, 0))
    .optional()
    .map_err(Into::into)
}

/// Store the balance `tokens` of `bucket` at `now`.
fn set_balance(conn: &Connection, bucket: &str, tokens: f64, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_start_throttle_buckets SET tokens = ?2, last_refilled_at = ?3 \
         WHERE bucket_key = ?1",
    )?
    .execute(params![bucket, tokens, now])?;
    Ok(())
}

/// The float error that a token check forgives. The wake rounds the time
/// of the next token to a whole millisecond. The balance at that time can
/// then be one ulp under a token, and the fire must still take it.
const TOKEN_EPSILON: f64 = 1e-9;

/// Take one token from `bucket` at `now`. Returns `false` and writes nothing
/// when the balance is below one token.
pub(super) fn try_take(conn: &Connection, bucket: &str, now: i64) -> SqliteResult<bool> {
    match balance(conn, bucket, now)? {
        Some((tokens, _)) if tokens >= 1.0 - TOKEN_EPSILON => {
            set_balance(conn, bucket, (tokens - 1.0).max(0.0), now)?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Give one token back to `bucket` at `now`, up to its burst.
pub(super) fn give_back(conn: &Connection, bucket: &str, now: i64) -> SqliteResult<()> {
    if let Some((tokens, burst)) = balance(conn, bucket, now)? {
        set_balance(conn, bucket, burst.min(tokens + 1.0), now)?;
    }
    Ok(())
}

/// The held row of `(workflow_name, workflow_id)` that has not expired at
/// `now`, if any.
pub(super) fn held_row(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: &str,
    now: i64,
) -> SqliteResult<Option<ThrottleAdmission>> {
    conn.prepare_cached(
        "SELECT throttle_key, deferred_at, expires_at FROM harvest_start_throttle \
          WHERE workflow_name = ?1 AND workflow_id = ?2 \
            AND (expires_at IS NULL OR expires_at > ?3) \
          ORDER BY id LIMIT 1",
    )?
    .query_row(params![workflow_name, workflow_id, now], |row| {
        Ok(ThrottleAdmission {
            workflow_id: workflow_id.to_string(),
            throttle_key: row.get(0)?,
            deferred_at: millis(row.get(1)?),
            expires_at: row.get::<_, Option<i64>>(2)?.map(millis),
            fresh: false,
        })
    })
    .optional()
    .map_err(Into::into)
}

/// Whether `bucket` holds a row that has not expired at `now`. A new start
/// then waits behind it, so the bucket starts its rows in order.
pub(super) fn has_held_rows(conn: &Connection, bucket: &str, now: i64) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM harvest_start_throttle \
              WHERE bucket_key = ?1 AND (expires_at IS NULL OR expires_at > ?2))",
        )?
        .query_row(params![bucket, now], |row| row.get(0))?)
}

/// A start to hold in the throttle.
pub(super) struct HeldStart<'a> {
    pub(super) workflow_name: &'a str,
    pub(super) throttle_key: &'a str,
    pub(super) bucket: &'a str,
    pub(super) workflow_id: &'a str,
    pub(super) input: &'a Value,
    pub(super) options: &'a StoredOptions,
}

/// Hold `start` at `now`, until a token is free or `expires_at`. The row
/// stores the input and the payload options in the column form.
pub(super) fn hold(
    conn: &Connection,
    start: &HeldStart<'_>,
    now: i64,
    expires_at: Option<Timestamp>,
) -> SqliteResult<ThrottleAdmission> {
    conn.prepare_cached(
        "INSERT INTO harvest_start_throttle (workflow_name, throttle_key, bucket_key, \
           workflow_id, input, start_options, deferred_at, expires_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )?
    .execute(params![
        start.workflow_name,
        start.throttle_key,
        start.bucket,
        start.workflow_id,
        crate::codec::encode_value(conn, start.input)?.to_string(),
        super::deferred::seal_options(conn, start.options)?,
        now,
        expires_at.map(Timestamp::as_millisecond),
    ])?;
    Ok(ThrottleAdmission {
        workflow_id: start.workflow_id.to_string(),
        throttle_key: start.throttle_key.to_string(),
        deferred_at: millis(now),
        expires_at,
        fresh: true,
    })
}

/// See [`drop_expired`]. `idx_harvest_start_throttle_expires` serves it.
const DROP_EXPIRED_SQL: &str = "DELETE FROM harvest_start_throttle WHERE expires_at <= ?1";

/// Delete each held row that expired at `now`. Returns how many it deleted.
pub(super) fn drop_expired(conn: &Connection, now: i64) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(DROP_EXPIRED_SQL)?
        .execute(params![now])?)
}

/// One held row that a fire pass can start.
pub(super) struct DueRow {
    pub(super) id: i64,
    pub(super) workflow_name: String,
    pub(super) bucket: String,
    pub(super) workflow_id: String,
    pub(super) input: String,
    pub(super) options: String,
}

/// The held rows that a fire pass at `now` tries. A row of a bucket with no
/// token is left out before the limit, as on Postgres. Otherwise exhausted
/// buckets with old rows fill each scan, and a ready bucket never fires.
///
/// One bucket gives at most [`FIRE_PER_KEY_CAP`] rows, in FIFO order, and a
/// scan takes at most [`FIRE_BATCH_SIZE`]. The rank in the bucket comes
/// first, so ready buckets share the scan. A row that a quota put back waits
/// until its `deferred_at`. `?4` is a JSON array of the registered types,
/// as in the debounce and batch scan. A row with no bucket is left out,
/// because its take always fails. The balance takes the rate and the burst
/// in effect at `?1`, so an operator override counts.
///
/// The token balance lives on the bucket, so the read starts there (issue
/// #2835). `held` steps through the distinct bucket keys of the held rows,
/// with one index seek for each key. It does not start at the bucket table,
/// because that table also keeps each idle bucket. The read then takes the
/// head rows of each ready bucket through
/// `idx_harvest_start_throttle_bucket`. A pass that fires nothing thus reads
/// no held row. `CROSS JOIN` keeps that order.
const DUE_ROWS_SQL: &str = "\
WITH RECURSIVE held(bucket_key) AS ( \
    SELECT MIN(bucket_key) FROM harvest_start_throttle \
    UNION ALL \
    SELECT (SELECT MIN(n.bucket_key) FROM harvest_start_throttle n \
             WHERE n.bucket_key > held.bucket_key) \
      FROM held WHERE held.bucket_key IS NOT NULL \
) \
SELECT id, workflow_name, bucket_key, workflow_id, input, start_options FROM ( \
    SELECT s.id, s.workflow_name, s.bucket_key, s.workflow_id, s.input, s.start_options, \
           s.deferred_at, \
           ROW_NUMBER() OVER (PARTITION BY s.bucket_key ORDER BY s.deferred_at, s.id) AS n \
      FROM held \
      CROSS JOIN harvest_start_throttle_buckets b ON b.bucket_key = held.bucket_key \
      CROSS JOIN harvest_start_throttle s ON s.id IN ( \
           SELECT h.id FROM harvest_start_throttle h \
            WHERE h.bucket_key = b.bucket_key AND h.deferred_at <= ?1 \
              AND h.workflow_name IN (SELECT value FROM json_each(?4)) \
            ORDER BY h.deferred_at, h.id LIMIT ?2) \
     WHERE MIN(CASE WHEN b.override_expires_at > ?1 \
                    THEN COALESCE(b.override_burst, b.burst) ELSE b.burst END, \
               b.tokens + MAX(0, ?1 - b.last_refilled_at) / 1000.0 \
                 * CASE WHEN b.override_expires_at > ?1 \
                        THEN COALESCE(b.override_refill_rate, b.refill_rate) \
                        ELSE b.refill_rate END) \
           >= ?5 \
) ORDER BY n, deferred_at, id LIMIT ?3";

/// See [`DUE_ROWS_SQL`].
pub(super) fn due_rows(conn: &Connection, now: i64, registered: &str) -> SqliteResult<Vec<DueRow>> {
    conn.prepare_cached(DUE_ROWS_SQL)?
        .query_map(
            params![
                now,
                FIRE_PER_KEY_CAP,
                FIRE_BATCH_SIZE,
                registered,
                1.0 - TOKEN_EPSILON
            ],
            |row| {
                Ok(DueRow {
                    id: row.get(0)?,
                    workflow_name: row.get(1)?,
                    bucket: row.get(2)?,
                    workflow_id: row.get(3)?,
                    input: row.get(4)?,
                    options: row.get(5)?,
                })
            },
        )?
        .collect::<Result<_, _>>()
        .map_err(Into::into)
}

/// Delete the held row `id`.
pub(super) fn delete_row(conn: &Connection, id: i64) -> SqliteResult<()> {
    conn.prepare_cached("DELETE FROM harvest_start_throttle WHERE id = ?1")?
        .execute(params![id])?;
    Ok(())
}

/// Hold the row `id` again until `at`.
pub(super) fn hold_until(conn: &Connection, id: i64, at: i64) -> SqliteResult<()> {
    conn.prepare_cached("UPDATE harvest_start_throttle SET deferred_at = ?2 WHERE id = ?1")?
        .execute(params![id, at])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use rusqlite::{Connection, StatementStatus, params};

    use super::{
        DROP_EXPIRED_SQL, DUE_ROWS_SQL, FIRE_BATCH_SIZE, FIRE_PER_KEY_CAP, TOKEN_EPSILON,
        drop_expired, due_rows,
    };

    const NOW: i64 = 1_000_000_000;

    /// The due read before issue #2835, as the reference of the comparison.
    /// Its `LEFT JOIN` is a `JOIN` here. A row with no bucket was a candidate
    /// before, and its take always failed.
    const REFERENCE_SQL: &str = "\
        SELECT id FROM ( \
            SELECT s.id, s.deferred_at, \
                   ROW_NUMBER() OVER (PARTITION BY s.bucket_key ORDER BY s.deferred_at, s.id) AS n \
              FROM harvest_start_throttle s \
              JOIN harvest_start_throttle_buckets b ON b.bucket_key = s.bucket_key \
             WHERE s.deferred_at <= ?1 AND s.workflow_name IN (SELECT value FROM json_each(?4)) \
               AND MIN(CASE WHEN b.override_expires_at > ?1 \
                            THEN COALESCE(b.override_burst, b.burst) ELSE b.burst END, \
                       b.tokens + MAX(0, ?1 - b.last_refilled_at) / 1000.0 \
                         * CASE WHEN b.override_expires_at > ?1 \
                                THEN COALESCE(b.override_refill_rate, b.refill_rate) \
                                ELSE b.refill_rate END) \
                   >= ?5 \
        ) WHERE n <= ?2 ORDER BY n, deferred_at, id LIMIT ?3";

    fn store() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        conn
    }

    /// Seed `keys` keys that cycle through eight bucket states. They are the
    /// states of the Postgres twin, also named
    /// `the_due_read_picks_the_rows_of_the_old_read`:
    ///
    /// - 0: tokens in the bucket.
    /// - 1: an empty bucket.
    /// - 2: an empty bucket that a live override refills.
    /// - 3: a full bucket that a live override caps below one token.
    /// - 4: an empty bucket with an override that ended.
    /// - 5: no bucket at all.
    /// - 6: an empty bucket that refilled since its last write.
    /// - 7: a full bucket with no held row.
    ///
    /// Some rows wait for a later `deferred_at`. Some have a type that is not
    /// registered.
    fn seed_states(conn: &Connection, keys: i64) {
        for n in 1..=keys {
            let bucket = format!("start-throttle:wf:{n}");
            let state = n % 8;
            if state != 5 {
                conn.execute(
                    "INSERT INTO harvest_start_throttle_buckets (bucket_key, tokens, \
                       refill_rate, burst, last_refilled_at, override_refill_rate, \
                       override_burst, override_expires_at) \
                     VALUES (?1, ?2, ?3, 5, ?4, ?5, ?6, ?7)",
                    params![
                        bucket,
                        if matches!(state, 0 | 3 | 7) { 5.0 } else { 0.0 },
                        if state == 6 { 1.0 } else { 0.0 },
                        NOW - 60_000,
                        (state == 2).then_some(10.0),
                        (state == 3).then_some(0.5),
                        match state {
                            2 | 3 => Some(NOW + 3_600_000),
                            4 => Some(NOW - 30_000),
                            _ => None,
                        },
                    ],
                )
                .unwrap();
            }
            for g in 0..=(n % 25) {
                if state == 7 {
                    break;
                }
                conn.execute(
                    "INSERT INTO harvest_start_throttle (workflow_name, throttle_key, \
                       bucket_key, workflow_id, input, start_options, deferred_at) \
                     VALUES (?1, ?2, ?3, ?4, 'null', '{}', ?5)",
                    params![
                        if n % 11 == 0 { "other" } else { "wf" },
                        n.to_string(),
                        bucket,
                        format!("{n}-{g}"),
                        NOW + 5_000 - (g * 7_919 + n) % 50_000,
                    ],
                )
                .unwrap();
            }
        }
    }

    #[test]
    fn the_due_read_picks_the_rows_of_the_old_read() {
        for keys in [5, 40, 2_000] {
            let conn = store();
            seed_states(&conn, keys);
            let want: Vec<i64> = conn
                .prepare(REFERENCE_SQL)
                .unwrap()
                .query_map(
                    params![
                        NOW,
                        FIRE_PER_KEY_CAP,
                        FIRE_BATCH_SIZE,
                        "[\"wf\"]",
                        1.0 - TOKEN_EPSILON
                    ],
                    |row| row.get(0),
                )
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            let got: Vec<i64> = due_rows(&conn, NOW, "[\"wf\"]")
                .unwrap()
                .iter()
                .map(|row| row.id)
                .collect();
            assert!(!want.is_empty(), "{keys} keys must give due rows");
            assert_eq!(got, want, "{keys} keys");
        }
    }

    #[test]
    fn a_store_with_no_held_row_gives_no_due_row() {
        assert!(due_rows(&store(), NOW, "[\"wf\"]").unwrap().is_empty());
    }

    /// The steps that SQLite runs for `sql` over `held` rows of one empty
    /// bucket, half of them with a later deadline.
    fn steps(sql: &str, held: i64) -> i32 {
        let conn = store();
        conn.execute_batch(&format!(
            "INSERT INTO harvest_start_throttle_buckets \
               (bucket_key, tokens, refill_rate, burst, last_refilled_at) \
             VALUES ('b', 0, 0, 5, 0); \
             WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < {held}) \
             INSERT INTO harvest_start_throttle (workflow_name, throttle_key, bucket_key, \
               workflow_id, input, start_options, deferred_at, expires_at) \
             SELECT 'wf', '', 'b', n, 'null', '{{}}', n, \
                    CASE n % 2 WHEN 0 THEN {NOW} + 1 END FROM g;"
        ))
        .unwrap();
        let mut stmt = conn.prepare(sql).unwrap();
        let all = params![
            NOW,
            FIRE_PER_KEY_CAP,
            FIRE_BATCH_SIZE,
            "[\"wf\"]",
            1.0 - TOKEN_EPSILON
        ];
        let mut rows = stmt.query(&all[..stmt.parameter_count()]).unwrap();
        assert!(rows.next().unwrap().is_none(), "nothing is due");
        drop(rows);
        stmt.get_status(StatementStatus::VmStep)
    }

    /// The cost of a pass that fires nothing does not grow with the held
    /// rows. Postgres twin: `a_waiting_tick_reads_no_backlog_row`.
    #[test]
    fn a_waiting_pass_reads_no_held_row() {
        let old = (steps(REFERENCE_SQL, 100), steps(REFERENCE_SQL, 5_000));
        assert!(old.1 > 10 * old.0, "the old read grows: {old:?}");
        for sql in [DUE_ROWS_SQL, DROP_EXPIRED_SQL] {
            let (few, many) = (steps(sql, 100), steps(sql, 5_000));
            assert_eq!(few, many, "{sql}");
        }
    }

    #[test]
    fn a_drop_deletes_only_the_expired_rows() {
        let conn = store();
        for (id, expires_at) in [("none", None), ("due", Some(NOW)), ("later", Some(NOW + 1))] {
            conn.execute(
                "INSERT INTO harvest_start_throttle (workflow_name, throttle_key, bucket_key, \
                   workflow_id, input, start_options, deferred_at, expires_at) \
                 VALUES ('wf', '', 'b', ?1, 'null', '{}', 0, ?2)",
                params![id, expires_at],
            )
            .unwrap();
        }
        assert_eq!(drop_expired(&conn, NOW).unwrap(), 1);
        let left: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM harvest_start_throttle WHERE workflow_id <> 'due'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(left, 2);
    }
}
