//! The dispatch options of an activity, as on Postgres.
//!
//! The options are the heartbeat timeout, the start timeout, the
//! concurrency cap, the rate limit, the worker requirements and the result
//! cap. Registration checks them, as the Postgres worker checks them at
//! start. A schedule resolves them onto the task row. A claim reads them back
//! and gates the row with [`gate`].
//!
//! # Claim gates
//!
//! A claim reads the ready rows of a run in `seq` order. It takes the first
//! row that passes each gate, in this order:
//!
//! 1. A row at or past its start or close deadline passes at once. The drain
//!    then times it out. So no gate holds a row past a deadline.
//! 2. The labels of the worker must meet `required_capabilities`. Else the
//!    claim parks the row. A parked row spends no attempt and is no wake.
//! 3. A cost hold must not cover the activity type while its signal is
//!    high (autumn#1720). Else the claim skips the row. The row stays ready
//!    and spends no attempt.
//! 4. The `RUNNING` rows of the concurrency key must be under its cap. Else
//!    the claim skips the row, and the row stays ready.
//! 5. The bucket of the rate limit key must hold one token. Else the claim
//!    moves the row to its next token, but never past a deadline.
//!
//! The claim takes the token in its own transaction. So a claim that rolls
//! back takes no token.
//!
//! The worker applies the circuit breaker. A breaker activity takes its token
//! only after the breaker allows the call. The executor applies the input cap.

use std::collections::HashMap;
use std::time::Duration;

use autumn_harvest::ActivityInfo;
use autumn_harvest::eligibility::{matches_requirements, parse_requirements};
use autumn_harvest::rate_pacing::BucketPacing;
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::SqliteResult;
use crate::queue::ClaimedTask;
use crate::runtime::duration_to_millis_saturating;

/// The declared dispatch options of one registered activity.
#[derive(Debug, Clone, Default)]
pub struct DispatchSpec {
    /// `#[activity(heartbeat_timeout = ..)]`.
    pub heartbeat_timeout: Option<Duration>,
    /// `#[activity(schedule_to_start = ..)]`.
    pub schedule_to_start: Option<Duration>,
    /// The effective concurrency key and its cap. The key is the activity
    /// name when the activity declares only `max_concurrent`.
    pub concurrency: Option<(String, u32)>,
    /// The rate limit of the activity.
    pub rate_limit: Option<RateLimit>,
    /// `#[activity(requires = ..)]`, as written.
    pub requires: Option<String>,
    /// `#[activity(max_result_bytes = ..)]`.
    pub max_result_bytes: Option<u64>,
    /// Whether the activity runs locally. A local activity stores no task
    /// row, so it shares no concurrency key with another activity.
    pub local: bool,
}

/// The rate limit of one activity.
#[derive(Debug, Clone)]
pub struct RateLimit {
    /// The bucket key, or the expression that makes it.
    pub key: RateKey,
    /// The refill rate, in tokens per second.
    pub rps: f64,
    /// The size of the bucket. It is `rps` when the activity declares none.
    pub burst: f64,
}

/// The refill rate and the size of one token bucket.
///
/// A schedule adds the bucket of a key with them. A remote verdict carries
/// them, so a driver adds the bucket of an activity that only the deciding
/// process registers.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BucketRate {
    /// The refill rate, in tokens per second.
    pub rps: f64,
    /// The size of the bucket.
    pub burst: f64,
}

impl RateLimit {
    /// The refill rate and the size of the bucket of this limit.
    #[must_use]
    pub const fn bucket(&self) -> BucketRate {
        BucketRate {
            rps: self.rps,
            burst: self.burst,
        }
    }
}

/// The source of a bucket key.
#[derive(Debug, Clone)]
pub enum RateKey {
    /// One bucket for each task of the activity.
    Static(String),
    /// One bucket for each value of a field of the workflow input.
    Dynamic(&'static str),
}

impl RateKey {
    /// The key that two activities share a bucket by. A dynamic key starts
    /// with `dyn-rate:`, so it never equals a static key.
    fn shared_key(&self) -> String {
        match self {
            Self::Static(key) => key.clone(),
            Self::Dynamic(expr) => format!(
                "{}:{}",
                autumn_harvest::rate_bucket_key::DYNAMIC_RATE_PREFIX,
                expr.strip_prefix("input.").unwrap_or(expr)
            ),
        }
    }

    /// The key as the author wrote it, for an error message.
    fn written(&self) -> &str {
        match self {
            Self::Static(key) => key,
            Self::Dynamic(expr) => expr,
        }
    }
}

impl DispatchSpec {
    /// The dispatch options of `info`.
    ///
    /// # Errors
    ///
    /// Returns the message of each option that the Postgres worker refuses
    /// at start. That is a bad rate limit, a cap of zero, a `concurrency_key`
    /// with no `max_concurrent`, or a `requires` that does not parse.
    pub fn of(info: &ActivityInfo) -> Result<Self, String> {
        autumn_harvest::builder::validate_activity_rate_limits(std::iter::once(info))
            .map_err(|error| error.to_string())?;
        if info.max_concurrent == Some(0) {
            return Err(format!(
                "activity '{}' has max_concurrent = 0. Use max_concurrent >= 1, or omit it.",
                info.name
            ));
        }
        // A key with no cap would bypass the cap. The Postgres builder
        // refuses it too.
        if let (Some(key), None) = (info.concurrency_key, info.max_concurrent) {
            return Err(format!(
                "activity '{}' declares concurrency_key '{key}' without max_concurrent",
                info.name
            ));
        }
        if let Some(raw) = info.requires {
            parse_requirements(raw).map_err(|error| {
                format!(
                    "activity '{}' has requires = \"{raw}\", which does not parse: {error}",
                    info.name
                )
            })?;
        }
        let concurrency = info
            .max_concurrent
            .map(|cap| (info.concurrency_key.unwrap_or(info.name).to_owned(), cap));
        let rate_limit = info.rate_limit_rps.map(|rps| RateLimit {
            key: info.rate_limit_key_expr.map_or_else(
                || RateKey::Static(info.rate_limit_key.unwrap_or(info.name).to_owned()),
                RateKey::Dynamic,
            ),
            rps,
            burst: info.rate_limit_burst.unwrap_or(rps),
        });
        Ok(Self {
            heartbeat_timeout: info.default_heartbeat_timeout,
            schedule_to_start: info.default_schedule_to_start,
            concurrency,
            rate_limit,
            requires: info.requires.map(str::to_owned),
            max_result_bytes: info.max_result_bytes,
            local: info.is_local,
        })
    }

    /// The concurrency key that the task rows of this activity store.
    ///
    /// A local activity stores no task row, so it has no such key, as
    /// [`concurrency_key`](autumn_harvest::activity_defaults::concurrency_key)
    /// gives it on Postgres.
    #[must_use]
    pub fn task_key(&self) -> Option<&str> {
        self.concurrency
            .as_ref()
            .filter(|_| !self.local)
            .map(|(key, _)| key.as_str())
    }

    /// Check `self`, the options of `name`, against the options of each other
    /// registered activity.
    ///
    /// Two activities that share a concurrency key must declare the same
    /// cap. Two that share a bucket must declare the same rate and burst.
    /// Else the first schedule would set the bucket, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns a message that names the shared key and both activities.
    pub fn check_shared<'a>(
        &self,
        name: &str,
        others: impl IntoIterator<Item = (&'a str, &'a Self)>,
    ) -> Result<(), String> {
        for (other_name, other) in others {
            if other_name == name {
                continue;
            }
            if let (Some((key, cap)), Some((other_key, other_cap))) =
                (&self.concurrency, &other.concurrency)
                && key == other_key
                && cap != other_cap
            {
                return Err(format!(
                    "concurrency_key '{key}' has two max_concurrent values: \
                     '{other_name}' declares {other_cap} and '{name}' declares {cap}"
                ));
            }
            if let (Some(rate), Some(other_rate)) = (&self.rate_limit, &other.rate_limit)
                && rate.key.shared_key() == other_rate.key.shared_key()
                && ((rate.rps - other_rate.rps).abs() > 1e-9
                    || (rate.burst - other_rate.burst).abs() > 1e-9)
            {
                return Err(format!(
                    "rate_limit_key '{}' has two rate limits: '{other_name}' declares \
                     {} rps and burst {}, and '{name}' declares {} rps and burst {}",
                    rate.key.written(),
                    other_rate.rps,
                    other_rate.burst,
                    rate.rps,
                    rate.burst
                ));
            }
        }
        Ok(())
    }
}

/// The dispatch fields of one task row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskDispatch {
    /// The heartbeat timeout, in milliseconds.
    pub heartbeat_timeout_ms: Option<i64>,
    /// The start budget, in milliseconds. A requeue for a retry sets the
    /// start deadline again from it.
    pub schedule_to_start_ms: Option<i64>,
    /// The concurrency key.
    pub concurrency_key: Option<String>,
    /// The cap of the concurrency key.
    pub concurrency_cap: Option<u32>,
    /// The bucket key of the rate limit.
    pub rate_limit_key: Option<String>,
    /// The `requires` string of the activity.
    pub required_capabilities: Option<String>,
    /// The declared result cap. The schedule stores the cap that it
    /// resolved. A finalize prefers the registry of the process that ran
    /// the body, as the Postgres worker reads its registry when the result
    /// comes back. See [`with_result_cap_of`](Self::with_result_cap_of) and
    /// [`with_remote_cap`](Self::with_remote_cap).
    pub max_result_bytes: Option<u64>,
}

impl TaskDispatch {
    /// These fields with the heartbeat timeout, the start budget and the
    /// concurrency cap of `defaults`.
    ///
    /// `defaults` holds the declared values with the operator override
    /// applied. So the two budgets and the cap of the row follow the
    /// override, as on the Postgres task row. A row with no key takes no
    /// cap.
    #[must_use]
    pub fn with_defaults_of(
        self,
        defaults: &autumn_harvest::activity_defaults::ActivityDefaults,
    ) -> Self {
        Self {
            heartbeat_timeout_ms: defaults
                .heartbeat_timeout
                .map(duration_to_millis_saturating),
            schedule_to_start_ms: defaults
                .schedule_to_start
                .map(duration_to_millis_saturating),
            concurrency_cap: defaults
                .max_concurrent
                .filter(|_| self.concurrency_key.is_some()),
            ..self
        }
    }

    /// The fields of a task of `spec`.
    ///
    /// `input` reads the workflow input. Only a dynamic bucket key calls it.
    ///
    /// # Errors
    ///
    /// Returns the error of `input`.
    pub fn resolve(
        spec: &DispatchSpec,
        input: impl FnOnce() -> SqliteResult<Value>,
    ) -> SqliteResult<Self> {
        let rate_limit_key = match spec.rate_limit.as_ref().map(|r| &r.key) {
            None => None,
            Some(RateKey::Static(key)) => Some(key.clone()),
            Some(RateKey::Dynamic(expr)) => {
                let resolved =
                    autumn_harvest::concurrency::resolve_concurrency_key(expr, &input()?);
                Some(autumn_harvest::rate_bucket_key::dynamic_rate_bucket_key(
                    expr,
                    resolved.as_deref(),
                ))
            }
        };
        Ok(Self {
            heartbeat_timeout_ms: spec.heartbeat_timeout.map(duration_to_millis_saturating),
            schedule_to_start_ms: spec.schedule_to_start.map(duration_to_millis_saturating),
            concurrency_key: spec.concurrency.as_ref().map(|(key, _)| key.clone()),
            concurrency_cap: spec.concurrency.as_ref().map(|(_, cap)| *cap),
            rate_limit_key,
            required_capabilities: spec.requires.clone(),
            max_result_bytes: spec.max_result_bytes,
        })
    }

    /// True when the row stores no dispatch field.
    #[must_use]
    pub const fn stores_nothing(&self) -> bool {
        self.heartbeat_timeout_ms.is_none()
            && self.schedule_to_start_ms.is_none()
            && self.concurrency_key.is_none()
            && self.rate_limit_key.is_none()
            && self.required_capabilities.is_none()
            && self.max_result_bytes.is_none()
    }

    /// These fields with the result cap that the finalize of an inline
    /// claim applies.
    ///
    /// A registered activity gives its declared cap, as the Postgres worker
    /// reads its registry. The worker that runs the body registers it. Else
    /// the cap of the row applies.
    #[must_use]
    pub fn with_result_cap_of(self, spec: Option<&DispatchSpec>) -> Self {
        Self {
            max_result_bytes: spec.map_or(self.max_result_bytes, |spec| spec.max_result_bytes),
            ..self
        }
    }

    /// These fields with the result cap that the finalize of a remote
    /// result applies.
    ///
    /// The rule of [`with_result_cap_of`](Self::with_result_cap_of) holds:
    /// the process that ran the body gives the cap. That is the serving
    /// process, and `served` is the cap that its result carries. A result
    /// of an older serving process carries none. The cap of the row then
    /// applies, and `local` fills only a row with no cap, see `frozen_or`.
    #[must_use]
    pub fn with_remote_cap(
        self,
        served: Option<crate::remote_task::ServedResultCap>,
        local: Option<&DispatchSpec>,
    ) -> Self {
        let max_result_bytes = match served {
            Some(served) => served.max_result_bytes,
            None => crate::frozen::frozen_or(self.max_result_bytes, || {
                local.and_then(|spec| spec.max_result_bytes)
            }),
        };
        Self {
            max_result_bytes,
            ..self
        }
    }

    /// The heartbeat timeout as a duration. A value under 1 ms is no
    /// timeout.
    #[must_use]
    pub fn heartbeat_timeout(&self) -> Option<Duration> {
        self.heartbeat_timeout_ms
            .and_then(|ms| u64::try_from(ms).ok())
            .filter(|ms| *ms > 0)
            .map(Duration::from_millis)
    }

    /// The new start deadline of a requeued task, counted from `anchor`.
    /// `None` when the task has no start budget.
    #[must_use]
    pub const fn restarted_start(&self, anchor: i64) -> Option<i64> {
        match self.schedule_to_start_ms {
            Some(ms) => Some(anchor.saturating_add(ms)),
            None => None,
        }
    }
}

/// Add the bucket of `key` with a full balance, if it is absent.
///
/// The first schedule of a key adds it, as on Postgres. A later schedule
/// keeps the balance, the rates and any operator override. It only stamps
/// `last_registered_at`. Postgres stamps it at most once in five minutes, so
/// that the hot path takes no row lock. One writer holds the SQLite file, so
/// each schedule stamps it.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
/// write fails.
pub fn ensure_bucket(conn: &Connection, key: &str, rate: BucketRate, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO harvest_rate_limit_buckets \
         (bucket_key, tokens, refill_rate, burst, last_refilled_at, created_at, updated_at, \
          last_registered_at) \
         VALUES (?1, ?2, ?3, ?2, ?4, ?4, ?4, ?4) \
         ON CONFLICT (bucket_key) DO UPDATE SET last_registered_at = excluded.last_registered_at",
    )?
    .execute(params![key, rate.burst, rate.rps, now])?;
    Ok(())
}

/// The outcome of one token request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Token {
    /// The bucket gave one token.
    Taken,
    /// The bucket is empty. It holds one token at the epoch millisecond.
    NextAt(i64),
}

/// The float error that a token check forgives. A wait rounds the time of
/// the next token up to a whole millisecond. The balance at that time can
/// then be one ulp under a token, and the claim must still take it.
const TOKEN_EPSILON: f64 = 1e-9;

/// Whether a balance of `available` covers one token. A claim and a
/// diagnosis decide it by this one rule.
fn holds_token(available: f64) -> bool {
    available >= 1.0 - TOKEN_EPSILON
}

/// The stored state of one bucket, as [`BUCKET_COLUMNS`] reads it.
#[derive(Debug, Clone, Copy)]
pub struct StoredBucket {
    /// The balance at `last_refilled_at`.
    pub tokens: f64,
    /// The epoch millisecond of the balance.
    pub last_refilled_at: i64,
    /// The declared pacing and the operator override.
    pub pacing: BucketPacing,
}

/// The columns of a bucket row that [`stored_bucket_of`] reads.
pub const BUCKET_COLUMNS: &str = "tokens, last_refilled_at, refill_rate, burst, \
     override_refill_rate, override_burst, override_expires_at";

/// The bucket of a row that selects [`BUCKET_COLUMNS`] from index 0.
pub fn stored_bucket_of(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredBucket> {
    Ok(StoredBucket {
        tokens: row.get(0)?,
        last_refilled_at: row.get(1)?,
        pacing: BucketPacing {
            refill_rate: row.get(2)?,
            burst: row.get(3)?,
            override_refill_rate: row.get(4)?,
            override_burst: row.get(5)?,
            override_expires_at: row.get::<_, Option<i64>>(6)?.map(millis),
        },
    })
}

impl StoredBucket {
    /// The balance at `now`. The accrual splits at the end of an override,
    /// as on Postgres.
    pub fn available(&self, now: i64) -> f64 {
        self.pacing
            .available(self.tokens, millis(self.last_refilled_at), millis(now))
    }

    /// Whether the bucket holds one token at `now`, as a claim decides it.
    pub fn has_token(&self, now: i64) -> bool {
        holds_token(self.available(now))
    }

    /// The epoch millisecond at which a balance of `available` at `now`
    /// holds one token.
    ///
    /// A live override refills at its own rate until it ends. The declared
    /// rate refills after that.
    fn next_token_at(&self, available: f64, now: i64) -> i64 {
        let need = 1.0 - available;
        let rate = self.pacing.refill_rate;
        let wait_ms = match self
            .pacing
            .override_expires_at
            .map(Timestamp::as_millisecond)
        {
            Some(end) if end > now => {
                let fast = self.pacing.override_refill_rate.unwrap_or(rate);
                #[allow(clippy::cast_precision_loss)] // a span of milliseconds
                let span_ms = (end - now) as f64;
                let gained = fast * span_ms / 1000.0;
                if gained >= need {
                    need * 1000.0 / fast
                } else {
                    span_ms + (need - gained) * 1000.0 / rate
                }
            }
            _ => need * 1000.0 / rate,
        };
        // Round up, so the next claim finds a whole token.
        let wait_ms = wait_ms.ceil();
        #[allow(clippy::cast_possible_truncation)]
        let wait_ms = if wait_ms.is_finite() && wait_ms < 9.0e15 {
            wait_ms as i64
        } else {
            i64::MAX
        };
        now.saturating_add(wait_ms.max(1))
    }
}

/// The stored bucket of `key`, or `None` when it does not exist.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
/// read fails.
pub fn stored_bucket(conn: &Connection, key: &str) -> SqliteResult<Option<StoredBucket>> {
    conn.prepare_cached(&format!(
        "SELECT {BUCKET_COLUMNS} FROM harvest_rate_limit_buckets WHERE bucket_key = ?1"
    ))?
    .query_row(params![key], stored_bucket_of)
    .optional()
    .map_err(Into::into)
}

/// Each bucket that the rate-limit gauges sample, with its key.
///
/// A `dyn-rate:` key holds caller input, so a label from it has no bound
/// on its cardinality. The read skips it, as the Postgres sampler does. A
/// start throttle bucket lives in its own table, so the second rule only
/// keeps the two filters the same.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
/// read fails.
pub fn gauge_buckets(conn: &Connection) -> SqliteResult<Vec<(String, StoredBucket)>> {
    conn.prepare_cached(
        "SELECT tokens, last_refilled_at, refill_rate, burst, override_refill_rate, \
         override_burst, override_expires_at, bucket_key FROM harvest_rate_limit_buckets \
         WHERE bucket_key NOT LIKE 'dyn-rate:%' AND bucket_key NOT LIKE 'start-throttle:%'",
    )?
    .query_map([], |row| Ok((row.get(7)?, stored_bucket_of(row)?)))?
    .collect::<Result<_, _>>()
    .map_err(Into::into)
}

/// The activity names of the due `PENDING` tasks whose bucket holds no
/// token at `now`, each name once.
///
/// It is the rule of the Postgres `queue::check_throttled_keys`. `served`
/// is the served queue list as a JSON array, and `None` reads each queue.
/// A task with no bucket row is no throttle, as the Postgres join decides.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
/// read fails.
pub fn throttled_activities(
    conn: &Connection,
    now: i64,
    served: Option<&str>,
) -> SqliteResult<Vec<String>> {
    let rows = conn
        .prepare_cached(
            "SELECT DISTINCT b.tokens, b.last_refilled_at, b.refill_rate, b.burst, \
             b.override_refill_rate, b.override_burst, b.override_expires_at, t.name \
             FROM harvest_tasks t \
             JOIN harvest_rate_limit_buckets b ON b.bucket_key = t.rate_limit_key \
             WHERE t.state = 'PENDING' AND t.run_at <= ?1 \
             AND (?2 IS NULL OR t.queue IN (SELECT value FROM json_each(?2)))",
        )?
        .query_map(params![now, served], |row| {
            Ok((row.get::<_, String>(7)?, stored_bucket_of(row)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut names: Vec<String> = rows
        .into_iter()
        .filter(|(_, bucket)| !bucket.has_token(now))
        .map(|(name, _)| name)
        .collect();
    names.sort();
    names.dedup();
    Ok(names)
}

/// The wait of a task whose bucket is missing and whose rate is unknown.
/// A claim checks the bucket again after it.
pub const MISSING_BUCKET_RECHECK_MS: i64 = 1_000;

/// Take one token from the bucket of `key` at `now`.
///
/// The balance refills at the rate in effect, up to the burst in effect. An
/// operator override changes both until it ends. A missing bucket comes
/// back full from `rate`, the declared limit, as a new schedule adds it.
///
/// A missing bucket with no declared limit fails closed, as the Postgres
/// claim gate does. The task takes no token and waits
/// [`MISSING_BUCKET_RECHECK_MS`]. A `rate_limit_key` comes only with a
/// limit, so the bucket of a frozen row is its frozen limit. A verdict of
/// an older decider froze the key but no limit.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a read or
/// a write fails.
pub fn take_token(
    conn: &Connection,
    key: &str,
    rate: Option<&RateLimit>,
    now: i64,
) -> SqliteResult<Token> {
    let Some(bucket) = stored_bucket(conn, key)? else {
        return match rate {
            Some(declared) => {
                ensure_bucket(conn, key, declared.bucket(), now)?;
                take_token(conn, key, None, now)
            }
            None => Ok(Token::NextAt(now.saturating_add(MISSING_BUCKET_RECHECK_MS))),
        };
    };
    let available = bucket.available(now);
    if holds_token(available) {
        conn.prepare_cached(
            "UPDATE harvest_rate_limit_buckets SET tokens = ?2, last_refilled_at = ?3 \
             WHERE bucket_key = ?1",
        )?
        .execute(params![key, (available - 1.0).max(0.0), now])?;
        return Ok(Token::Taken);
    }
    Ok(Token::NextAt(bucket.next_token_at(available, now)))
}

/// Give one token back to the bucket of `key` at `now`.
///
/// A call that took a token and then did not start returns it here. The
/// effective burst at `now` caps the balance, as on Postgres. A missing
/// bucket stays missing.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a read or
/// a write fails.
pub fn refund_token(conn: &Connection, key: &str, now: i64) -> SqliteResult<()> {
    let Some(bucket) = stored_bucket(conn, key)? else {
        return Ok(());
    };
    let burst = bucket.pacing.effective(millis(now)).burst;
    let tokens = (bucket.available(now) + 1.0).min(burst);
    conn.prepare_cached(
        "UPDATE harvest_rate_limit_buckets SET tokens = ?2, last_refilled_at = ?3 \
         WHERE bucket_key = ?1",
    )?
    .execute(params![key, tokens, now])?;
    Ok(())
}

/// The timestamp of the epoch millisecond `ms`. An out-of-range value
/// saturates.
pub fn millis(ms: i64) -> Timestamp {
    Timestamp::from_millisecond(ms).unwrap_or(if ms < 0 {
        Timestamp::MIN
    } else {
        Timestamp::MAX
    })
}

/// Whether a worker with `labels` meets the `requires` expression `raw` of
/// a task. A task with no expression fits each worker.
///
/// The inline claim and the claim of a serving process share this rule.
/// Registration refuses a string that does not parse. So a parse error
/// comes from a damaged row, and no worker can serve it.
#[must_use]
pub fn labels_meet<S: std::hash::BuildHasher>(
    raw: Option<&str>,
    labels: &HashMap<String, String, S>,
) -> bool {
    raw.is_none_or(|raw| {
        parse_requirements(raw).is_ok_and(|reqs| matches_requirements(&reqs, labels))
    })
}

/// Whether the cost hold `hold` of a worker holds the activity `name` now.
/// A held activity stays in its queue, and another worker can take it.
///
/// The inline claim and the claim of a serving process share this rule.
#[must_use]
pub fn cost_holds(hold: Option<&autumn_harvest::cost_hold::CostHold>, name: &str) -> bool {
    hold.is_some_and(|hold| hold.is_deferrable(name) && hold.holds())
}

/// The count of `RUNNING` rows of the concurrency key, across all runs.
///
/// A remote task counts from the admission of its start, not from its
/// publish. Postgres counts only the claimed rows of a key. So a published
/// task that no process claims holds no slot. The admission counts the key
/// again in the transaction that records the start.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the read
/// fails.
pub fn running_with_key(conn: &Connection, key: &str) -> SqliteResult<i64> {
    Ok(conn
        .prepare_cached(
            "SELECT COUNT(*) FROM harvest_tasks \
             WHERE state = 'RUNNING' AND concurrency_key = ?1 \
             AND (remote_at IS NULL OR remote_started_at IS NOT NULL)",
        )?
        .query_row(params![key], |row| row.get(0))?)
}

/// The claim shape of a task that the publish gates on its concurrency key.
///
/// A serving process that can take one task of a shape can take each task
/// of that shape. Its queue, its activity name, its `requires` and its
/// eligible builds decide the claim. The build of the run decides the
/// eligible builds.
#[derive(Debug, Clone, Copy)]
pub struct KeyShape<'a> {
    /// The queue of the task.
    pub queue: &'a str,
    /// The activity name of the task.
    pub name: &'a str,
    /// The frozen `requires` expression of the task.
    pub requires: Option<&'a str>,
    /// The run of the task. Its assigned build sets the eligible builds.
    pub exec: autumn_harvest::ExecutionId,
}

/// The publish load of the concurrency key for a task of `shape` at `now`.
///
/// The count holds the inline attempts and the admitted remote starts of
/// the key. It adds each published task of the key that waits for an
/// admission, if its shape is `shape`. It also adds each such task of
/// another shape whose publish is younger than
/// [`REMOTE_PUBLISH_HOLD_MS`](crate::remote_task::REMOTE_PUBLISH_HOLD_MS).
///
/// The publish gates the key on this count. A process that can take the
/// candidate can also take each publication of its shape. So such a
/// publication waits because its processes are busy or absent. One more
/// task of that shape then only waits too. So the market holds at most the
/// cap of a key for each shape, also while each process is busy.
///
/// A young publication of another shape also counts. So a freed slot
/// publishes one task, not one task for each queue with a backlog. An old
/// publication of another shape stops counting. No process can take it,
/// or its processes are busy, and the publish cannot tell which. So a task
/// that no process can take never blocks a task of its key that a process
/// can take.
///
/// The inline claim and the admission use [`running_with_key`], so a task
/// in the market blocks no start. The admission binds the cap across all
/// shapes.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the read
/// fails.
pub fn publish_load_of_key(
    conn: &Connection,
    key: &str,
    shape: &KeyShape<'_>,
    now: i64,
) -> SqliteResult<i64> {
    let fresh_after = now.saturating_sub(crate::remote_task::REMOTE_PUBLISH_HOLD_MS);
    Ok(conn
        .prepare_cached(
            "SELECT COUNT(*) FROM harvest_tasks t \
             WHERE t.state = 'RUNNING' AND t.concurrency_key = ?1 \
             AND (t.remote_at IS NULL OR t.remote_started_at IS NOT NULL \
                  OR t.remote_at > ?2 \
                  OR (t.queue = ?3 AND t.name = ?4 AND t.required_capabilities IS ?5 \
                      AND (SELECT e.assigned_build_id FROM harvest_executions e \
                           WHERE e.exec_id = t.exec_id) \
                       IS (SELECT e.assigned_build_id FROM harvest_executions e \
                           WHERE e.exec_id = ?6)))",
        )?
        .query_row(
            params![
                key,
                fresh_after,
                shape.queue,
                shape.name,
                shape.requires,
                shape.exec.to_string()
            ],
            |row| row.get(0),
        )?)
}

/// What a claim does with one ready row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Take the row.
    Take,
    /// Park the row until the labels change or a deadline passes.
    Park,
    /// Leave the row ready, and read the next one.
    Skip,
    /// As [`Self::Skip`], because the concurrency key of the row is full.
    KeyFull,
    /// Move the row to the epoch millisecond, and read the next one.
    Defer(i64),
}

/// Gate one ready row at `now`. See the module docs for the order.
///
/// A [`Verdict::Take`] of a rate-limited row takes its token in the caller's
/// transaction.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a read or
/// a write fails.
pub fn gate<S: std::hash::BuildHasher>(
    conn: &Connection,
    task: &ClaimedTask,
    gates: &Gates<'_, S>,
    now: i64,
) -> SqliteResult<Verdict> {
    let labels = gates.labels;
    let start_by = task.schedule_to_start_at.filter(|at| *at > 0);
    let close_by = task.schedule_to_close_at.filter(|at| *at > 0);
    if start_by.is_some_and(|at| now >= at) || close_by.is_some_and(|at| now >= at) {
        return Ok(Verdict::Take);
    }
    let dispatch = &task.dispatch;
    if !labels_meet(dispatch.required_capabilities.as_deref(), labels) {
        return Ok(Verdict::Park);
    }
    if gates.cost_held {
        return Ok(Verdict::Skip);
    }
    if let (Some(key), Some(cap)) = (&dispatch.concurrency_key, dispatch.concurrency_cap)
        && running_with_key(conn, key)? >= i64::from(cap)
    {
        return Ok(Verdict::KeyFull);
    }
    if let Some(key) = &dispatch.rate_limit_key {
        if gates.take_token
            && let Token::NextAt(at) = take_token(conn, key, gates.rate, now)?
        {
            return Ok(Verdict::Defer(capped_by_deadlines(task, at)));
        }
        // A later step takes the token. A task that it would refuse for a
        // missing bucket waits here, so it never churns through the steps.
        if !gates.take_token && gates.rate.is_none() && stored_bucket(conn, key)?.is_none() {
            let at = now.saturating_add(MISSING_BUCKET_RECHECK_MS);
            return Ok(Verdict::Defer(capped_by_deadlines(task, at)));
        }
    }
    Ok(Verdict::Take)
}

/// `at`, or the earlier start or total deadline of `task`. A wait never
/// passes a deadline.
#[must_use]
pub fn capped_by_deadlines(task: &ClaimedTask, at: i64) -> i64 {
    [
        Some(at),
        task.schedule_to_start_at.filter(|at| *at > 0),
        task.schedule_to_close_at.filter(|at| *at > 0),
    ]
    .into_iter()
    .flatten()
    .min()
    .unwrap_or(at)
}

/// What a claim gates a task with, beside the task row.
pub struct Gates<'a, S> {
    /// The capability labels of this worker.
    pub labels: &'a HashMap<String, String, S>,
    /// The declared rate limit of the activity. A missing bucket comes back
    /// from it. With no limit, a missing bucket fails closed.
    pub rate: Option<&'a RateLimit>,
    /// `false` leaves the token to the breaker admission. Postgres takes the
    /// token of an activity with a breaker only after the breaker allows the
    /// call.
    pub take_token: bool,
    /// `true` when a cost hold covers the activity type of the row and its
    /// signal is high. The claim then skips the row.
    pub cost_held: bool,
}

/// The defer of a short-circuited task under a `Defer` breaker, as on
/// Postgres.
///
/// It is the time to the next probe, or the cooldown, at least 5 s, when no
/// probe time is known. The delay is at least 100 ms and at most 30 s. Postgres adds a
/// jitter. One writer has no herd to spread, so this backend adds none.
#[must_use]
pub fn circuit_defer(retry_after: Option<Duration>, cooldown: Duration) -> Duration {
    retry_after
        .unwrap_or_else(|| cooldown.max(Duration::from_secs(5)))
        .clamp(Duration::from_millis(100), Duration::from_secs(30))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bucket_conn(tokens: f64, rate: f64, burst: f64, last: i64) -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        conn.execute(
            "INSERT INTO harvest_rate_limit_buckets \
             (bucket_key, tokens, refill_rate, burst, last_refilled_at) \
             VALUES ('k', ?1, ?2, ?3, ?4)",
            params![tokens, rate, burst, last],
        )
        .unwrap();
        conn
    }

    #[test]
    fn an_empty_bucket_names_the_time_of_its_next_token() {
        let conn = bucket_conn(0.0, 4.0, 4.0, 1_000);
        assert_eq!(
            take_token(&conn, "k", None, 1_000).unwrap(),
            Token::NextAt(1_250)
        );
        assert_eq!(
            take_token(&conn, "k", None, 1_100).unwrap(),
            Token::NextAt(1_250)
        );
        assert_eq!(take_token(&conn, "k", None, 1_250).unwrap(), Token::Taken);
        assert_eq!(
            take_token(&conn, "k", None, 1_250).unwrap(),
            Token::NextAt(1_500)
        );
    }

    #[test]
    fn a_bucket_refills_only_up_to_its_burst() {
        let conn = bucket_conn(0.0, 10.0, 2.0, 0);
        for _ in 0..2 {
            assert_eq!(take_token(&conn, "k", None, 60_000).unwrap(), Token::Taken);
        }
        assert_eq!(
            take_token(&conn, "k", None, 60_000).unwrap(),
            Token::NextAt(60_100)
        );
    }

    // A refund adds the token back. The burst caps the balance, and a
    // missing bucket stays missing.
    #[test]
    fn a_refund_gives_one_token_back_up_to_the_burst() {
        let conn = bucket_conn(0.0, 4.0, 2.0, 1_000);
        refund_token(&conn, "k", 1_000).unwrap();
        assert_eq!(take_token(&conn, "k", None, 1_000).unwrap(), Token::Taken);
        assert_eq!(
            take_token(&conn, "k", None, 1_000).unwrap(),
            Token::NextAt(1_250)
        );

        let full = bucket_conn(2.0, 4.0, 2.0, 1_000);
        refund_token(&full, "k", 1_000).unwrap();
        let tokens = stored_bucket(&full, "k").unwrap().unwrap().available(1_000);
        assert!((tokens - 2.0).abs() < 1e-9, "{tokens}");

        refund_token(&conn, "absent", 1_000).unwrap();
        assert!(stored_bucket(&conn, "absent").unwrap().is_none());
    }

    #[test]
    fn a_missing_bucket_comes_back_from_the_declared_limit() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        assert_eq!(
            take_token(&conn, "absent", None, 0).unwrap(),
            Token::NextAt(MISSING_BUCKET_RECHECK_MS),
            "with no bucket and no declared limit the task fails closed"
        );
        assert!(
            stored_bucket(&conn, "absent").unwrap().is_none(),
            "a refused take adds no bucket"
        );
        let rate = RateLimit {
            key: RateKey::Static("lost".to_owned()),
            rps: 1.0,
            burst: 1.0,
        };
        assert_eq!(
            take_token(&conn, "lost", Some(&rate), 0).unwrap(),
            Token::Taken
        );
        assert_eq!(
            take_token(&conn, "lost", Some(&rate), 0).unwrap(),
            Token::NextAt(1_000),
            "the new bucket holds the declared burst"
        );
    }

    /// A ready task with the given snapshot and deadlines.
    fn ready(dispatch: TaskDispatch, start_by: Option<i64>, close_by: Option<i64>) -> ClaimedTask {
        ClaimedTask {
            task_id: "t".to_owned(),
            activity_id: autumn_harvest::ActivityExecId::new(),
            name: "act".to_owned(),
            input: serde_json::Value::Null,
            attempt: 0,
            max_attempts: Some(1),
            retry_policy: None,
            start_to_close_ms: None,
            scheduled_at: 0,
            schedule_to_close_at: close_by,
            defaults_frozen: true,
            queue: "default".to_owned(),
            heartbeat_details: None,
            last_error: None,
            session_id: None,
            session_worker_id: None,
            schedule_to_start_at: start_by,
            reclaims: 0,
            start_credit_ms: 0,
            close_credit_ms: 0,
            dispatch,
            held: false,
            result_writer: false,
        }
    }

    /// The gates of a worker with `labels` that takes its tokens at the claim.
    fn gates(labels: &HashMap<String, String>) -> Gates<'_, std::hash::RandomState> {
        Gates {
            labels,
            rate: None,
            take_token: true,
            cost_held: false,
        }
    }

    #[test]
    fn the_gate_parks_an_unmet_or_damaged_requirement() {
        let conn = bucket_conn(0.0, 1.0, 1.0, 0);
        let none = HashMap::new();
        for raw in ["gpu = true", "not ( a parse"] {
            let task = ready(
                TaskDispatch {
                    required_capabilities: Some(raw.to_owned()),
                    ..TaskDispatch::default()
                },
                None,
                None,
            );
            assert_eq!(
                gate(&conn, &task, &gates(&none), 0).unwrap(),
                Verdict::Park,
                "{raw}"
            );
        }
    }

    #[test]
    fn the_gate_skips_a_full_key() {
        let conn = bucket_conn(0.0, 1.0, 1.0, 0);
        conn.execute(
            "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, queue, \
             state, attempt, run_at, seq, scheduled_at, concurrency_key) \
             VALUES ('busy', 'e', 'a', 'act', 'null', 'default', 'RUNNING', 0, 0, 0, 0, 'k')",
            [],
        )
        .unwrap();
        let task = ready(
            TaskDispatch {
                concurrency_key: Some("k".to_owned()),
                concurrency_cap: Some(1),
                ..TaskDispatch::default()
            },
            None,
            None,
        );
        let none = HashMap::new();
        assert_eq!(
            gate(&conn, &task, &gates(&none), 0).unwrap(),
            Verdict::KeyFull
        );
    }

    #[test]
    fn the_gate_defers_to_the_next_token_but_never_past_a_deadline() {
        let conn = bucket_conn(0.0, 1.0, 1.0, 0);
        let limited = TaskDispatch {
            rate_limit_key: Some("k".to_owned()),
            ..TaskDispatch::default()
        };
        let none = HashMap::new();
        let task = ready(limited.clone(), None, None);
        assert_eq!(
            gate(&conn, &task, &gates(&none), 0).unwrap(),
            Verdict::Defer(1_000)
        );
        let task = ready(limited.clone(), Some(400), Some(700));
        assert_eq!(
            gate(&conn, &task, &gates(&none), 0).unwrap(),
            Verdict::Defer(400)
        );
        let task = ready(limited, None, Some(700));
        assert_eq!(
            gate(&conn, &task, &gates(&none), 0).unwrap(),
            Verdict::Defer(700)
        );
    }

    #[test]
    fn the_gate_leaves_the_token_of_a_breaker_activity() {
        let conn = bucket_conn(0.0, 1.0, 1.0, 0);
        let task = ready(
            TaskDispatch {
                rate_limit_key: Some("k".to_owned()),
                ..TaskDispatch::default()
            },
            None,
            None,
        );
        let none = HashMap::new();
        let breaker = Gates {
            labels: &none,
            rate: None,
            take_token: false,
            cost_held: false,
        };
        assert_eq!(gate(&conn, &task, &breaker, 0).unwrap(), Verdict::Take);
    }

    #[test]
    fn a_passed_deadline_takes_the_task_past_every_gate() {
        let conn = bucket_conn(0.0, 1.0, 1.0, 0);
        let blocked = TaskDispatch {
            required_capabilities: Some("gpu = true".to_owned()),
            rate_limit_key: Some("k".to_owned()),
            ..TaskDispatch::default()
        };
        let none = HashMap::new();
        for (start_by, close_by) in [(Some(100), None), (None, Some(100))] {
            let task = ready(blocked.clone(), start_by, close_by);
            assert_eq!(
                gate(&conn, &task, &gates(&none), 100).unwrap(),
                Verdict::Take
            );
        }
    }

    #[test]
    fn a_second_schedule_keeps_the_balance() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        let rate = RateLimit {
            key: RateKey::Static("k".to_owned()),
            rps: 1.0,
            burst: 3.0,
        };
        ensure_bucket(&conn, "k", rate.bucket(), 0).unwrap();
        assert_eq!(take_token(&conn, "k", None, 0).unwrap(), Token::Taken);
        ensure_bucket(&conn, "k", rate.bucket(), 0).unwrap();
        let tokens: f64 = conn
            .query_row("SELECT tokens FROM harvest_rate_limit_buckets", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert!((tokens - 2.0).abs() < 1e-9, "{tokens}");
    }

    #[test]
    fn the_circuit_defer_stays_in_its_bounds() {
        let cooldown = Duration::from_secs(1);
        assert_eq!(
            circuit_defer(Some(Duration::from_millis(1)), cooldown),
            Duration::from_millis(100)
        );
        assert_eq!(
            circuit_defer(Some(Duration::from_secs(60)), cooldown),
            Duration::from_secs(30)
        );
        assert_eq!(circuit_defer(None, cooldown), Duration::from_secs(5));
        assert_eq!(
            circuit_defer(None, Duration::from_secs(12)),
            Duration::from_secs(12)
        );
    }

    #[test]
    fn a_dynamic_key_shares_a_bucket_with_and_without_the_input_prefix() {
        let a = RateKey::Dynamic("input.tenant_id");
        let b = RateKey::Dynamic("tenant_id");
        let fixed = RateKey::Static("tenant_id".to_owned());
        assert_eq!(a.shared_key(), b.shared_key());
        assert_ne!(a.shared_key(), fixed.shared_key());
    }
}
