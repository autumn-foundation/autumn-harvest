//! The operator reads of the admission options.
//!
//! Each read returns the stored rows. The management API maps them to the
//! Postgres wire shapes.

use jiff::Timestamp;
use rusqlite::{Connection, params};

use crate::error::SqliteResult;

use super::deferred::millis;
use super::throttle::{BUCKET_COLUMNS, ThrottleBucket, bucket_of};

/// A start that a debounce holds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HeldDebounce {
    /// The workflow type.
    pub workflow_name: String,
    /// The resolved debounce key.
    pub debounce_key: String,
    /// The workflow id of the run that the fire starts.
    pub workflow_id: String,
    /// The task queue of the start. A row held before the queue was stored
    /// names `default`, the queue that its fire uses.
    pub queue: String,
    /// When the start fires.
    pub effective_fire_at: Timestamp,
    /// The latest fire that `max_wait` allows.
    pub max_fire_at: Timestamp,
    /// The admissions that the row holds.
    pub pending_count: i64,
    /// The first admission.
    pub created_at: Timestamp,
    /// The last admission.
    pub updated_at: Timestamp,
}

/// An open event batch.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HeldBatch {
    /// The workflow type.
    pub workflow_name: String,
    /// The resolved batch key.
    pub batch_key: String,
    /// The workflow id of the run that the fire starts.
    pub workflow_id: String,
    /// The task queue of the start. A row held before the queue was stored
    /// names `default`, the queue that its fire uses.
    pub queue: String,
    /// The payloads in the batch.
    pub current_size: i64,
    /// The size that flushes the batch.
    pub max_size: i64,
    /// When the batch fires.
    pub fire_at: Timestamp,
    /// The first admission.
    pub created_at: Timestamp,
    /// The last admission.
    pub updated_at: Timestamp,
}

/// The held starts of one throttle key.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ThrottleBacklog {
    /// The workflow type.
    pub workflow_name: String,
    /// The resolved throttle key.
    pub throttle_key: String,
    /// The held starts of the key.
    pub deferred_count: i64,
    /// The hold of the oldest start.
    pub oldest_deferred_at: Timestamp,
    /// The token bucket of the key. `None` when it does not exist.
    pub bucket: Option<ThrottleBucket>,
}

/// The open runs of one concurrency key of one workflow type.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ConcurrencyUsage {
    /// The workflow type.
    pub workflow_name: String,
    /// The resolved concurrency key.
    pub concurrency_key: String,
    /// The open runs that the limit counts.
    pub open_runs: i64,
}

/// The stock of one quota key of one workflow type.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct QuotaUsage {
    /// The workflow type.
    pub workflow_name: String,
    /// The resolved quota key.
    pub quota_key: String,
    /// The open runs that the quota counts.
    pub active_executions: i64,
    /// The history bytes of those runs.
    pub history_bytes: i64,
    /// The stored dead letters of the key.
    pub dead_letters: i64,
}

/// Each held debounce start, by type and key.
pub fn held_debounces(conn: &Connection) -> SqliteResult<Vec<HeldDebounce>> {
    conn.prepare_cached(
        "SELECT workflow_name, debounce_key, workflow_id, effective_fire_at, max_fire_at, \
                pending_count, created_at, updated_at, \
                COALESCE(json_extract(start_options, '$.queue'), 'default') \
           FROM harvest_debounce ORDER BY workflow_name, debounce_key",
    )?
    .query_map([], |row| {
        Ok(HeldDebounce {
            workflow_name: row.get(0)?,
            debounce_key: row.get(1)?,
            workflow_id: row.get(2)?,
            queue: row.get(8)?,
            effective_fire_at: millis(row.get(3)?),
            max_fire_at: millis(row.get(4)?),
            pending_count: row.get(5)?,
            created_at: millis(row.get(6)?),
            updated_at: millis(row.get(7)?),
        })
    })?
    .collect::<Result<_, _>>()
    .map_err(Into::into)
}

/// Each open event batch, by type and key.
pub fn held_batches(conn: &Connection) -> SqliteResult<Vec<HeldBatch>> {
    conn.prepare_cached(
        "SELECT workflow_name, batch_key, workflow_id, json_array_length(buffered_payloads), \
                max_size, fire_at, created_at, updated_at, \
                COALESCE(json_extract(start_options, '$.queue'), 'default') \
           FROM harvest_event_batches ORDER BY workflow_name, batch_key",
    )?
    .query_map([], |row| {
        Ok(HeldBatch {
            workflow_name: row.get(0)?,
            batch_key: row.get(1)?,
            workflow_id: row.get(2)?,
            queue: row.get(8)?,
            current_size: row.get(3)?,
            max_size: row.get(4)?,
            fire_at: millis(row.get(5)?),
            created_at: millis(row.get(6)?),
            updated_at: millis(row.get(7)?),
        })
    })?
    .collect::<Result<_, _>>()
    .map_err(Into::into)
}

/// The held throttle starts of each key at `now`, the largest backlog first.
/// A row that expired at `now` is left out: the next drive deletes it.
pub fn throttle_backlog(conn: &Connection, now: i64) -> SqliteResult<Vec<ThrottleBacklog>> {
    conn.prepare_cached(&format!(
        "SELECT s.workflow_name, s.throttle_key, COUNT(*), MIN(s.deferred_at), \
                b.bucket_key IS NOT NULL, {BUCKET_COLUMNS} \
           FROM harvest_start_throttle s \
           LEFT JOIN harvest_start_throttle_buckets b ON b.bucket_key = s.bucket_key \
          WHERE s.expires_at IS NULL OR s.expires_at > ?1 \
          GROUP BY s.workflow_name, s.throttle_key \
          ORDER BY COUNT(*) DESC, s.workflow_name, s.throttle_key"
    ))?
    .query_map(params![now], |row| {
        let found: bool = row.get(4)?;
        Ok(ThrottleBacklog {
            workflow_name: row.get(0)?,
            throttle_key: row.get(1)?,
            deferred_count: row.get(2)?,
            oldest_deferred_at: millis(row.get(3)?),
            bucket: if found {
                Some(bucket_of(row, 5)?)
            } else {
                None
            },
        })
    })?
    .collect::<Result<_, _>>()
    .map_err(Into::into)
}

/// The open runs of each concurrency key. The filter is the one that a
/// supersede counts.
pub fn concurrency_usage(conn: &Connection) -> SqliteResult<Vec<ConcurrencyUsage>> {
    conn.prepare_cached(
        "SELECT workflow_name, concurrency_key, COUNT(*) FROM harvest_executions \
          WHERE concurrency_key IS NOT NULL AND state IN ('RUNNING', 'PAUSED') \
            AND cancel_reason IS NULL \
          GROUP BY workflow_name, concurrency_key \
          ORDER BY concurrency_key, workflow_name",
    )?
    .query_map([], |row| {
        Ok(ConcurrencyUsage {
            workflow_name: row.get(0)?,
            concurrency_key: row.get(1)?,
            open_runs: row.get(2)?,
        })
    })?
    .collect::<Result<_, _>>()
    .map_err(Into::into)
}

/// The stock of each quota key. The filter is the one that a quota check
/// counts.
pub fn quota_usage(conn: &Connection) -> SqliteResult<Vec<QuotaUsage>> {
    conn.prepare_cached(concat!(
        "WITH active AS ( \
             SELECT exec_id, workflow_name, quota_key FROM harvest_executions \
              WHERE quota_key IS NOT NULL AND state IN ('RUNNING', 'PAUSED') \
                AND cancel_reason IS NULL \
         ), \
         used AS ( \
             SELECT a.workflow_name, a.quota_key, COUNT(DISTINCT a.exec_id) AS runs, \
                    COALESCE(SUM(",
        crate::store::stored_bytes_sql!("e"),
        "), 0) AS bytes \
               FROM active a LEFT JOIN harvest_events e ON e.exec_id = a.exec_id \
              GROUP BY a.workflow_name, a.quota_key \
         ), \
         dl AS ( \
             SELECT workflow_name, quota_key, COUNT(*) AS rows_held \
               FROM harvest_dead_letters \
              WHERE quota_key IS NOT NULL AND workflow_name IS NOT NULL \
              GROUP BY workflow_name, quota_key \
         ), \
         keys AS ( \
             SELECT workflow_name, quota_key FROM used \
             UNION SELECT workflow_name, quota_key FROM dl \
         ) \
         SELECT k.workflow_name, k.quota_key, COALESCE(u.runs, 0), \
                COALESCE(u.bytes, 0), COALESCE(d.rows_held, 0) \
           FROM keys k \
           LEFT JOIN used u ON u.workflow_name = k.workflow_name \
                           AND u.quota_key = k.quota_key \
           LEFT JOIN dl d ON d.workflow_name = k.workflow_name AND d.quota_key = k.quota_key \
          ORDER BY k.workflow_name, k.quota_key",
    ))?
    .query_map([], |row| {
        Ok(QuotaUsage {
            workflow_name: row.get(0)?,
            quota_key: row.get(1)?,
            active_executions: row.get(2)?,
            history_bytes: row.get(3)?,
            dead_letters: row.get(4)?,
        })
    })?
    .collect::<Result<_, _>>()
    .map_err(Into::into)
}

/// The stored bucket of `bucket_key`, or `None` when it does not exist.
pub fn throttle_bucket(
    conn: &Connection,
    bucket_key: &str,
) -> SqliteResult<Option<ThrottleBucket>> {
    super::throttle::stored_bucket(conn, bucket_key)
}

/// The longest operator override, as on Postgres: one day.
pub const MAX_THROTTLE_OVERRIDE_TTL: std::time::Duration = std::time::Duration::from_hours(24);

/// The pacing of an operator override of a start throttle.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ThrottleOverride {
    /// The refill rate in tokens per second. `None` keeps the declared rate.
    pub refill_per_sec: Option<f64>,
    /// The burst. `None` keeps the declared burst.
    pub burst: Option<f64>,
    /// How long the override lasts.
    pub ttl: std::time::Duration,
}

impl ThrottleOverride {
    /// The first rule that this override breaks, as Postgres words it.
    /// `None` when it breaks none.
    #[must_use]
    pub fn refusal(&self) -> Option<String> {
        if self
            .refill_per_sec
            .is_some_and(|rate| !rate.is_finite() || rate <= 0.0)
        {
            return Some("refill_per_sec must be a finite number greater than zero".into());
        }
        if self
            .burst
            .is_some_and(|burst| !burst.is_finite() || burst < 1.0)
        {
            return Some("burst must be a finite number, at least 1.0".into());
        }
        if self.refill_per_sec.is_none() && self.burst.is_none() {
            return Some("must override at least one of refill_per_sec or burst".into());
        }
        if self.ttl.is_zero() {
            return Some("ttl_secs must be greater than zero".into());
        }
        if self.ttl > MAX_THROTTLE_OVERRIDE_TTL {
            return Some(format!(
                "ttl_secs must not exceed the server cap of {} seconds",
                MAX_THROTTLE_OVERRIDE_TTL.as_secs()
            ));
        }
        None
    }
}

impl crate::SqliteRuntime {
    /// The start throttle of `workflow_name` that an override can target.
    ///
    /// An override targets one static bucket. So a type with a key
    /// expression has no such throttle.
    fn static_throttle(
        &self,
        workflow_name: &str,
    ) -> SqliteResult<autumn_harvest::throttle::ThrottlePolicy> {
        let Some(policy) = self.workflow_policies.get(workflow_name) else {
            return Err(crate::SqliteError::UnknownWorkflow(
                workflow_name.to_string(),
            ));
        };
        let Some(throttle) = policy.admission().throttle else {
            return Err(crate::SqliteError::InvalidAdmission(format!(
                "workflow '{workflow_name}' has no declared start throttle"
            )));
        };
        if let Some(expr) = throttle.key_expr {
            return Err(crate::SqliteError::InvalidAdmission(format!(
                "workflow '{workflow_name}' uses a dynamic per-key start throttle \
                 (key expression '{expr}'); a pacing override targets a single static bucket"
            )));
        }
        Ok(throttle)
    }

    /// Set an operator override on the start throttle of `workflow_name`.
    ///
    /// The override replaces the declared rate or burst until its TTL ends.
    /// A start, a fire pass and the wake read all use it. The balance is
    /// capped at the burst in effect. Returns the bucket after the write.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::UnknownWorkflow`](crate::SqliteError::UnknownWorkflow)
    ///   when the type is not registered.
    /// - [`SqliteError::InvalidAdmission`](crate::SqliteError::InvalidAdmission)
    ///   when the type has no static throttle, or the override breaks a rule.
    /// - [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the write fails.
    pub fn set_throttle_override(
        &mut self,
        workflow_name: &str,
        pacing: ThrottleOverride,
    ) -> SqliteResult<ThrottleBucket> {
        if let Some(reason) = pacing.refusal() {
            return Err(crate::SqliteError::InvalidAdmission(reason));
        }
        let policy = self.static_throttle(workflow_name)?;
        let now = (self.now_fn)();
        let ttl = jiff::SignedDuration::try_from(pacing.ttl)
            .map_err(|error| crate::SqliteError::InvalidAdmission(error.to_string()))?;
        let expires_at = now.checked_add(ttl).unwrap_or(Timestamp::MAX);
        let bucket = autumn_harvest::throttle::bucket_key(workflow_name, "");
        let tx = self.conn.transaction()?;
        let stored = super::throttle::set_override(
            &tx,
            &bucket,
            &policy,
            (pacing.refill_per_sec, pacing.burst),
            expires_at,
            now.as_millisecond(),
        )?;
        tx.commit()?;
        Ok(stored)
    }

    /// Clear the operator override of the start throttle of `workflow_name`.
    ///
    /// The balance is capped at the declared burst. Returns the bucket after
    /// the write, or `None` when no start or override made one.
    ///
    /// # Errors
    ///
    /// As [`set_throttle_override`](Self::set_throttle_override), with no
    /// rule to break.
    pub fn clear_throttle_override(
        &mut self,
        workflow_name: &str,
    ) -> SqliteResult<Option<ThrottleBucket>> {
        self.static_throttle(workflow_name)?;
        let now = (self.now_fn)().as_millisecond();
        let bucket = autumn_harvest::throttle::bucket_key(workflow_name, "");
        let tx = self.conn.transaction()?;
        let stored = super::throttle::clear_override(&tx, &bucket, now)?;
        tx.commit()?;
        Ok(stored)
    }
}
