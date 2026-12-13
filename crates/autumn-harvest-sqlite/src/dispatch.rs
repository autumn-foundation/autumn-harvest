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
//! 3. The `RUNNING` rows of the concurrency key must be under its cap. Else
//!    the claim skips the row, and the row stays ready.
//! 4. The bucket of the rate limit key must hold one token. Else the claim
//!    moves the row to its next token, but never past a deadline.
//!
//! The claim takes the token in its own transaction. So a claim that rolls
//! back takes no token.

use std::collections::HashMap;
use std::time::Duration;

use autumn_harvest::ActivityInfo;
use autumn_harvest::eligibility::{matches_requirements, parse_requirements};
use rusqlite::{Connection, OptionalExtension, params};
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
    /// at start. That is a bad rate limit, a cap of zero or a `requires` that
    /// does not parse. A lone `concurrency_key` is inert here.
    pub fn of(info: &ActivityInfo) -> Result<Self, String> {
        autumn_harvest::builder::validate_activity_rate_limits(std::iter::once(info))
            .map_err(|error| error.to_string())?;
        if info.max_concurrent == Some(0) {
            return Err(format!(
                "activity '{}' has max_concurrent = 0. Use max_concurrent >= 1, or omit it.",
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
        })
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
    /// The declared result cap. The row does not store it. The claim reads
    /// it from the registered spec, as the Postgres worker reads its
    /// registry when the result comes back.
    pub max_result_bytes: Option<u64>,
}

impl TaskDispatch {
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
}

/// Add the bucket of `key` with a full balance, if it is absent.
///
/// The first schedule of a key adds it, as on Postgres. A later schedule
/// keeps the balance.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
/// write fails.
pub fn ensure_bucket(conn: &Connection, key: &str, rate: &RateLimit, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO harvest_rate_limit_buckets \
         (bucket_key, tokens, refill_rate, burst, last_refilled_at) \
         VALUES (?1, ?2, ?3, ?2, ?4) ON CONFLICT (bucket_key) DO NOTHING",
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

/// Take one token from the bucket of `key` at `now`.
///
/// The balance refills at `refill_rate` tokens per second, up to `burst`.
/// A bucket that does not exist gives a token, so a row from a file with no
/// bucket still runs.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a read or
/// a write fails.
pub fn take_token(conn: &Connection, key: &str, now: i64) -> SqliteResult<Token> {
    let bucket: Option<(f64, f64, f64, i64)> = conn
        .prepare_cached(
            "SELECT tokens, refill_rate, burst, last_refilled_at \
             FROM harvest_rate_limit_buckets WHERE bucket_key = ?1",
        )?
        .query_row(params![key], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .optional()?;
    let Some((tokens, rate, burst, last)) = bucket else {
        return Ok(Token::Taken);
    };
    #[allow(clippy::cast_precision_loss)]
    let elapsed_secs = (now.saturating_sub(last)).max(0) as f64 / 1000.0;
    let available = elapsed_secs.mul_add(rate, tokens).min(burst);
    if available >= 1.0 {
        conn.prepare_cached(
            "UPDATE harvest_rate_limit_buckets SET tokens = ?2, last_refilled_at = ?3 \
             WHERE bucket_key = ?1",
        )?
        .execute(params![key, available - 1.0, now])?;
        return Ok(Token::Taken);
    }
    // Round up, so the next claim finds a whole token.
    let wait_ms = ((1.0 - available) * 1000.0 / rate).ceil();
    #[allow(clippy::cast_possible_truncation)]
    let wait_ms = if wait_ms.is_finite() && wait_ms < 9.0e15 {
        wait_ms as i64
    } else {
        i64::MAX
    };
    Ok(Token::NextAt(now.saturating_add(wait_ms.max(1))))
}

/// The count of `RUNNING` rows of the concurrency key, across all runs.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the read
/// fails.
pub fn running_with_key(conn: &Connection, key: &str) -> SqliteResult<i64> {
    Ok(conn
        .prepare_cached(
            "SELECT COUNT(*) FROM harvest_tasks \
             WHERE state = 'RUNNING' AND concurrency_key = ?1",
        )?
        .query_row(params![key], |row| row.get(0))?)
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
    labels: &HashMap<String, String, S>,
    now: i64,
) -> SqliteResult<Verdict> {
    let start_by = task.schedule_to_start_at.filter(|at| *at > 0);
    let close_by = task.schedule_to_close_at.filter(|at| *at > 0);
    if start_by.is_some_and(|at| now >= at) || close_by.is_some_and(|at| now >= at) {
        return Ok(Verdict::Take);
    }
    let dispatch = &task.dispatch;
    if let Some(raw) = &dispatch.required_capabilities {
        // Registration refuses a string that does not parse. So a parse
        // error here comes from a damaged row, and no worker can serve it.
        let met = parse_requirements(raw).is_ok_and(|reqs| matches_requirements(&reqs, labels));
        if !met {
            return Ok(Verdict::Park);
        }
    }
    if let (Some(key), Some(cap)) = (&dispatch.concurrency_key, dispatch.concurrency_cap)
        && running_with_key(conn, key)? >= i64::from(cap)
    {
        return Ok(Verdict::Skip);
    }
    if let Some(key) = &dispatch.rate_limit_key
        && let Token::NextAt(at) = take_token(conn, key, now)?
    {
        let at = [Some(at), start_by, close_by]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or(at);
        return Ok(Verdict::Defer(at));
    }
    Ok(Verdict::Take)
}

/// The defer of a short-circuited task under a `Defer` breaker, as on
/// Postgres.
///
/// It is the time to the next probe, or the cooldown when no probe time is
/// known. The delay is at least 100 ms and at most 30 s. Postgres adds a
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
            "INSERT INTO harvest_rate_limit_buckets VALUES ('k', ?1, ?2, ?3, ?4)",
            params![tokens, rate, burst, last],
        )
        .unwrap();
        conn
    }

    #[test]
    fn an_empty_bucket_names_the_time_of_its_next_token() {
        let conn = bucket_conn(0.0, 4.0, 4.0, 1_000);
        assert_eq!(take_token(&conn, "k", 1_000).unwrap(), Token::NextAt(1_250));
        assert_eq!(take_token(&conn, "k", 1_100).unwrap(), Token::NextAt(1_250));
        assert_eq!(take_token(&conn, "k", 1_250).unwrap(), Token::Taken);
        assert_eq!(take_token(&conn, "k", 1_250).unwrap(), Token::NextAt(1_500));
    }

    #[test]
    fn a_bucket_refills_only_up_to_its_burst() {
        let conn = bucket_conn(0.0, 10.0, 2.0, 0);
        for _ in 0..2 {
            assert_eq!(take_token(&conn, "k", 60_000).unwrap(), Token::Taken);
        }
        assert_eq!(
            take_token(&conn, "k", 60_000).unwrap(),
            Token::NextAt(60_100)
        );
    }

    #[test]
    fn a_missing_bucket_gives_a_token() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        assert_eq!(take_token(&conn, "absent", 0).unwrap(), Token::Taken);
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
        ensure_bucket(&conn, "k", &rate, 0).unwrap();
        assert_eq!(take_token(&conn, "k", 0).unwrap(), Token::Taken);
        ensure_bucket(&conn, "k", &rate, 0).unwrap();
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
