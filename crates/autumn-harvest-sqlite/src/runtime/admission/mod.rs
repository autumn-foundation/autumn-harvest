//! The workflow admission options: concurrency, debounce, batch, throttle,
//! quota and a raised input cap.
//!
//! A start that writes a run applies concurrency and quota in its own
//! transaction. Debounce, batch and throttle can defer a start. A deferred
//! start waits in its own table. A drive pass fires it when it is due.
//!
//! This backend has one writer. So the admission reads and the writes that
//! follow them see one state, with no lock.

mod admit;
mod deferred;
mod fleet_gates;
pub(super) mod gate;
mod quota;
pub mod status;
mod throttle;

use autumn_harvest::WorkflowInfo;
use autumn_harvest::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES;
use autumn_harvest::concurrency::ConcurrencyPolicy;
use autumn_harvest::debounce::DebouncePolicy;
use autumn_harvest::event_batch::BatchPolicy;
use autumn_harvest::quota::QuotaPolicy;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest::throttle::ThrottlePolicy;
use autumn_harvest::{ExecutionId, concurrency};
use jiff::Timestamp;
use rusqlite::{Connection, params};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::remote_decision::FrozenKeyRefusal;

use super::completion::Fire;
use super::outcome::StartOutcome;

pub(in crate::runtime) use admit::{
    SlotGate, SlotRun, gate_slot, give_back_slot, is_throttled, slot_is_held,
};
pub use fleet_gates::{FLEET_GATES_DDL, FleetGateStore};
pub use gate::{FileGateStore, GateStore, UNREAD_GATE_REASON, producer_contract};
pub(in crate::runtime) use quota::enforce_history_bytes;
pub use quota::llm_budget;
pub use status::{
    ConcurrencyUsage, HeldBatch, HeldDebounce, MAX_THROTTLE_OVERRIDE_TTL, QuotaUsage,
    ThrottleBacklog, ThrottleOverride,
};
pub use throttle::ThrottleBucket;

use super::spec::WorkflowPolicy;

/// The admission options of one workflow type.
#[derive(Debug, Clone, Default)]
pub(super) struct AdmissionPolicy {
    /// The per-key concurrency limit.
    pub(super) concurrency: Option<ConcurrencyPolicy>,
    /// The per-key quota.
    pub(super) quota: Option<QuotaPolicy>,
    /// The declared input cap. It raises the global cap. It never lowers it.
    pub(super) max_input_bytes: Option<u64>,
    /// The debounce of a start.
    pub(super) debounce: Option<DebouncePolicy>,
    /// The event batch of a start.
    pub(super) batch: Option<BatchPolicy>,
    /// The start throttle.
    pub(super) throttle: Option<ThrottlePolicy>,
    /// The team owner of the type. An `owner` admission gate matches it.
    pub(super) owner: Option<&'static str>,
}

impl AdmissionPolicy {
    /// The admission options that `info` declares.
    pub(super) fn of(info: &WorkflowInfo) -> Self {
        Self {
            concurrency: info.concurrency,
            quota: info.quota,
            max_input_bytes: info.max_input_bytes,
            debounce: info.debounce,
            batch: info.batch.clone(),
            throttle: info.throttle,
            owner: info.owner,
        }
    }

    /// The input cap of the type: the larger of the declared cap and the
    /// global cap.
    pub(super) fn input_cap(&self) -> u64 {
        self.max_input_bytes
            .map_or(DEFAULT_MAX_WORKFLOW_INPUT_BYTES, |cap| {
                cap.max(DEFAULT_MAX_WORKFLOW_INPUT_BYTES)
            })
    }

    /// The first policy that can defer a plain start of `input`. The order
    /// is debounce, throttle, batch, as in the core typed client. Only the
    /// error name depends on this order.
    pub(super) fn deferring_feature(&self, input: &Value) -> Option<&'static str> {
        if self.debounce_key(input).is_some() {
            return Some("debounce");
        }
        if self.throttle_key(input).is_some() {
            return Some("throttle");
        }
        if self.batch_key(input).is_some() {
            return Some("batch");
        }
        None
    }

    /// Whether a debounce of the type applies to `input`.
    pub(super) fn resolves_debounce(&self, input: &Value) -> bool {
        self.debounce_key(input).is_some()
    }

    /// Whether a start throttle of the type applies to `input`.
    pub(super) fn resolves_throttle(&self, input: &Value) -> bool {
        self.throttle_key(input).is_some()
    }

    /// The debounce key of `input`, if the type debounces it.
    fn debounce_key(&self, input: &Value) -> Option<String> {
        self.debounce
            .and_then(|p| autumn_harvest::debounce::resolve_debounce_key(p.key_expr, input))
    }

    /// The batch key of `input`, if the type batches it.
    fn batch_key(&self, input: &Value) -> Option<String> {
        self.batch
            .as_ref()
            .and_then(|p| concurrency::resolve_concurrency_key(&p.key_expr, input))
    }

    /// The throttle key of `input`, if the type throttles it. An unkeyed
    /// throttle gives the empty key. A key that does not resolve gives no
    /// throttle.
    fn throttle_key(&self, input: &Value) -> Option<String> {
        let policy = self.throttle?;
        policy.key_expr.map_or_else(
            || Some(String::new()),
            |expr| autumn_harvest::throttle::resolve_throttle_key(expr, input),
        )
    }

    /// This frozen policy with the key expressions of `registry`.
    ///
    /// A frozen policy holds no key expression. The decider resolved its
    /// keys for the input that it planned. Another input needs a key
    /// expression, and only the registry of this process holds one. So
    /// the caps and the limits stay frozen, and only the key expressions
    /// come from `registry`. `None` when `registry` has no key expression
    /// for a keyed policy of this one.
    pub(super) fn rekeyed(&self, registry: Option<&Self>) -> Option<Self> {
        let mut policy = self.clone();
        if let Some(frozen) = policy.concurrency.as_mut() {
            frozen.key_expr = registry?.concurrency.as_ref()?.key_expr;
        }
        if let Some(frozen) = policy
            .quota
            .as_mut()
            .filter(|quota| autumn_harvest::quota::QuotaPolicy::uses_key(quota))
        {
            frozen.key_expr = registry?.quota.as_ref()?.key_expr;
        }
        policy.batch = registry.and_then(|registry| registry.batch.clone());
        Some(policy)
    }

    /// The key expressions of this policy.
    pub(super) fn key_exprs(&self) -> KeyExprs<'static> {
        KeyExprs {
            concurrency: self.concurrency.map(|p| (p.key_expr, p.limit)),
            // A policy with run LLM caps only does not use the key, so its
            // key cannot refuse a start. The Postgres start skips it the
            // same way.
            quota: self
                .quota
                .filter(autumn_harvest::quota::QuotaPolicy::uses_key)
                .map(|p| p.key_expr),
            batch: self.batch.is_some(),
        }
    }

    /// The concurrency and quota keys of a run with `input`, see
    /// [`KeyExprs::run_keys`].
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::PayloadTooLarge`] for a quota key over
    /// [`MAX_QUOTA_KEY_BYTES`](autumn_harvest::quota::MAX_QUOTA_KEY_BYTES).
    pub(super) fn run_keys(&self, input: &Value) -> SqliteResult<RunKeys> {
        self.key_exprs().run_keys(input)
    }

    /// The keys of a run with `input`, or the refusal of its quota key, see
    /// [`KeyExprs::frozen_keys`].
    ///
    /// # Errors
    ///
    /// Returns any error of [`run_keys`](Self::run_keys) other than the
    /// refusal of the quota key.
    pub(super) fn frozen_keys(
        &self,
        input: &Value,
    ) -> SqliteResult<(RunKeys, Option<FrozenKeyRefusal>)> {
        self.key_exprs().frozen_keys(input)
    }
}

/// The key expressions of a policy. A registered policy and the frozen
/// policy of a target type resolve their keys with the same rule.
#[derive(Debug, Clone, Copy, Default)]
pub(in crate::runtime) struct KeyExprs<'a> {
    /// The concurrency key expression and the limit of the type.
    pub(in crate::runtime) concurrency: Option<(&'a str, u32)>,
    /// The quota key expression of a quota that uses its key.
    pub(in crate::runtime) quota: Option<&'a str>,
    /// Whether the type batches its starts.
    pub(in crate::runtime) batch: bool,
}

impl KeyExprs<'_> {
    /// The concurrency and quota keys of a run with `input`.
    ///
    /// A type with a batch policy takes a JSON array of payloads. Its keys
    /// resolve against the first payload. On Postgres the first admission
    /// of a batch also fixes the keys of its run.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::PayloadTooLarge`] for a quota key over
    /// [`MAX_QUOTA_KEY_BYTES`](autumn_harvest::quota::MAX_QUOTA_KEY_BYTES).
    pub(in crate::runtime) fn run_keys(self, input: &Value) -> SqliteResult<RunKeys> {
        let input = match input {
            Value::Array(payloads) if self.batch => payloads.first().unwrap_or(&Value::Null),
            _ => input,
        };
        let concurrency = self
            .concurrency
            .and_then(|(expr, _)| concurrency::resolve_concurrency_key(expr, input));
        let quota = self
            .quota
            .and_then(|expr| autumn_harvest::quota::resolve_quota_key(expr, input));
        if let Some(key) = &quota
            && let Some(observed) = autumn_harvest::quota::quota_key_over_cap(key)
        {
            return Err(quota_key_refusal(FrozenKeyRefusal {
                observed_bytes: observed,
                cap_bytes: autumn_harvest::quota::MAX_QUOTA_KEY_BYTES,
            }));
        }
        let concurrency_limit = self
            .concurrency
            .filter(|_| concurrency.is_some())
            .map(|(_, limit)| limit);
        Ok(RunKeys {
            concurrency,
            concurrency_limit,
            quota,
        })
    }

    /// The keys of a run with `input`, or the refusal of its quota key, for
    /// the frozen type of a remote verdict.
    ///
    /// A refused key gives no keys. The start of the driver then fails with
    /// the refusal, as an inline start fails.
    ///
    /// # Errors
    ///
    /// Returns any error of [`run_keys`](Self::run_keys) other than the
    /// refusal of the quota key.
    pub(in crate::runtime) fn frozen_keys(
        self,
        input: &Value,
    ) -> SqliteResult<(RunKeys, Option<FrozenKeyRefusal>)> {
        match self.run_keys(input) {
            Ok(keys) => Ok((keys, None)),
            Err(SqliteError::PayloadTooLarge {
                kind: QUOTA_KEY_KIND,
                observed_bytes,
                cap_bytes,
            }) => Ok((
                RunKeys::default(),
                Some(FrozenKeyRefusal {
                    observed_bytes,
                    cap_bytes,
                }),
            )),
            Err(error) => Err(error),
        }
    }
}

/// The payload kind of a quota key over its cap.
const QUOTA_KEY_KIND: &str = "quota_key";

/// Whether `error` refuses the quota key of a run that a cycle starts.
pub(in crate::runtime) const fn is_quota_key_refusal(error: &SqliteError) -> bool {
    matches!(error, SqliteError::QuotaKeyRefused { .. })
}

/// `error`, as the refusal of the quota key of a new `workflow_name` run.
///
/// A cycle that starts the run fails with this error. Its text is the
/// Postgres text, which names the type. Any other error stays as it is.
pub(in crate::runtime) fn named_refusal(error: SqliteError, workflow_name: &str) -> SqliteError {
    match error {
        SqliteError::PayloadTooLarge {
            kind: QUOTA_KEY_KIND,
            observed_bytes,
            cap_bytes,
        } => SqliteError::QuotaKeyRefused {
            workflow_type: workflow_name.to_owned(),
            observed_bytes,
            cap_bytes,
        },
        other => other,
    }
}

/// Refuse the new child run `workflow_name` when its quota key is over its
/// cap.
///
/// The parent cycle calls it before it writes the child, in this file or in
/// another slot file. The Postgres worker refuses the key on the parent
/// shard in both cases. A child of a remote verdict passes the type that
/// the decider froze as `frozen`, so the refusal of the decider applies.
///
/// # Errors
///
/// Returns [`SqliteError::QuotaKeyRefused`] for a key over its cap.
pub fn refuse_child_quota_key(
    policy: Option<&WorkflowPolicy>,
    frozen: Option<&crate::remote_decision::FrozenAdmission>,
    workflow_name: &str,
    input: &Value,
) -> SqliteResult<()> {
    let Some(policy) = policy.map(crate::runtime::WorkflowPolicy::admission) else {
        return Ok(());
    };
    child_keys(policy, frozen, workflow_name, input).map(drop)
}

/// The keys of the new child run `workflow_name`: the frozen keys of a
/// remote verdict, else the keys that `policy` resolves from `input`.
///
/// # Errors
///
/// Returns [`SqliteError::QuotaKeyRefused`] for a quota key over its cap.
fn child_keys(
    policy: &AdmissionPolicy,
    frozen: Option<&crate::remote_decision::FrozenAdmission>,
    workflow_name: &str,
    input: &Value,
) -> SqliteResult<RunKeys> {
    frozen
        .map_or_else(|| policy.run_keys(input), RunKeys::frozen)
        .map_err(|error| named_refusal(error, workflow_name))
}

/// The error of a start whose quota key is over its cap. An inline start
/// and the start of a frozen type both return it, so they fail alike.
const fn quota_key_refusal(refusal: FrozenKeyRefusal) -> SqliteError {
    SqliteError::PayloadTooLarge {
        kind: QUOTA_KEY_KIND,
        observed_bytes: refusal.observed_bytes,
        cap_bytes: refusal.cap_bytes,
    }
}

/// The reason that the admission options of `info` can never admit a
/// start, or `None`. The Postgres build refuses the same shapes.
///
/// A zero concurrency limit holds every start. A throttle needs a burst of
/// at least one token and a finite refill rate over zero. The throttle
/// macro checks this, but a struct literal does not.
pub(in crate::runtime) fn invalid_policy(info: &WorkflowInfo) -> Option<String> {
    if info.concurrency.is_some_and(|p| p.limit == 0) {
        return Some("the concurrency limit must be at least 1".to_string());
    }
    let throttle = info.throttle?;
    if !throttle.burst.is_finite() || throttle.burst < 1.0 {
        return Some(format!(
            "the throttle burst must be a finite number >= 1.0, got {}",
            throttle.burst
        ));
    }
    if !throttle.refill_per_sec.is_finite() || throttle.refill_per_sec <= 0.0 {
        return Some(format!(
            "the throttle refill_per_sec must be a finite number > 0, got {}",
            throttle.refill_per_sec
        ));
    }
    None
}

/// The resolved admission keys of one run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct RunKeys {
    /// The concurrency key. `None` when the type has no limit or the input
    /// does not resolve it.
    pub(super) concurrency: Option<String>,
    /// The limit of the type for the concurrency key, with its override.
    /// `None` with no key.
    pub(super) concurrency_limit: Option<u32>,
    /// The quota key, with the same rule.
    pub(super) quota: Option<String>,
}

impl RunKeys {
    /// The keys that a remote verdict resolved for a new run.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::PayloadTooLarge`] when the verdict refused the
    /// quota key. An inline start returns the same error.
    pub(super) fn frozen(
        admission: &crate::remote_decision::FrozenAdmission,
    ) -> SqliteResult<Self> {
        if let Some(refusal) = admission.quota_key_refusal {
            return Err(quota_key_refusal(refusal));
        }
        Ok(Self {
            concurrency: admission.concurrency_key.clone(),
            concurrency_limit: admission
                .concurrency
                .filter(|_| admission.concurrency_key.is_some())
                .map(|concurrency| concurrency.limit),
            quota: admission.quota_key.clone(),
        })
    }
}

/// Apply the concurrency and quota options to the new run `exec`, after
/// its insert and in the same transaction.
///
/// The call stores the keys of `exec`. A start under a `cancel_running`
/// limit then asks the oldest runs of the key to cancel. The quota check
/// comes last, so it does not count the runs that the start supersedes, as
/// on Postgres. It counts every other open run of the key except `exec`.
/// A refused run rolls back with the transaction, and so do its cancels.
///
/// A child, a successor and an attach never supersede. Only a start that
/// creates a run passes `supersede`. It says how a cancel of a paused run
/// fires the completion triggers of that run. It also gives the
/// epoch-millisecond time of the start. The cancel closes the run at that
/// time, so an injected clock or an as-of drive applies.
///
/// A quota refusal counts on `metrics`. The count stays after the rollback,
/// as on Postgres.
///
/// # Errors
///
/// Returns [`SqliteError::QuotaExceeded`] when a cap is reached, or a
/// persistence error.
pub(super) fn admit_run(
    conn: &Connection,
    metrics: &dyn MetricsRecorder,
    exec: ExecutionId,
    workflow_name: &str,
    policy: &AdmissionPolicy,
    keys: &RunKeys,
    supersede: Option<(Fire<'_>, i64)>,
) -> SqliteResult<()> {
    if keys.concurrency.is_none() && keys.quota.is_none() {
        return Ok(());
    }
    record_keys(conn, exec, keys)?;
    if let (Some(limit), Some(key), Some((fire, now))) =
        (policy.concurrency, &keys.concurrency, supersede)
        && limit.on_conflict.is_cancel_running()
    {
        supersede_oldest(conn, (exec, workflow_name), key, limit.limit, (fire, now))?;
    }
    if let (Some(quota), Some(key)) = (&policy.quota, &keys.quota)
        && quota.has_any_cap()
    {
        quota::enforce(conn, metrics, exec, workflow_name, key, quota)?;
    }
    Ok(())
}

/// Store `keys` on the run `exec`, with no admission check.
///
/// The run keeps the concurrency limit with its key. A remote decision of
/// the run then counts against it, also on a driver that does not register
/// the type.
///
/// A cross-type continue-as-new uses it. Its successor counts toward the
/// keys of its type, but it is exempt from the quota, as on Postgres.
pub(super) fn record_keys(
    conn: &Connection,
    exec: ExecutionId,
    keys: &RunKeys,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET concurrency_key = ?2, quota_key = ?3, \
         concurrency_limit = ?4 WHERE exec_id = ?1",
    )?
    .execute(params![
        exec.to_string(),
        keys.concurrency.as_deref(),
        keys.quota.as_deref(),
        keys.concurrency_limit
    ])?;
    Ok(())
}

/// Apply the concurrency and quota options of `policy` to the new child
/// run `exec`, inside the cycle transaction of its parent.
///
/// A child counts toward the quota and the concurrency limit of its key. It
/// never supersedes a run. A quota refusal counts on `metrics`.
///
/// A child of a remote verdict passes the type that the deciding process
/// froze as `frozen`. Its resolved keys then apply, and `policy` holds the
/// frozen caps, see `frozen_or`.
///
/// # Errors
///
/// Returns [`SqliteError::QuotaExceeded`] or
/// [`SqliteError::QuotaKeyRefused`] for a refused child, or a persistence
/// error. The caller then drops the cycle transaction.
pub fn admit_child(
    conn: &Connection,
    metrics: &dyn MetricsRecorder,
    policy: Option<&WorkflowPolicy>,
    frozen: Option<&crate::remote_decision::FrozenAdmission>,
    exec: ExecutionId,
    workflow_name: &str,
    input: &Value,
) -> SqliteResult<()> {
    let Some(policy) = policy.map(crate::runtime::WorkflowPolicy::admission) else {
        return Ok(());
    };
    let keys = child_keys(policy, frozen, workflow_name, input)?;
    admit_run(conn, metrics, exec, workflow_name, policy, &keys, None)
}

/// The open runs of a key, oldest first, with their states. A run with a
/// pending cancel is no longer counted: its next drive ends it. A `PAUSED`
/// run counts, as on Postgres.
const OPEN_RUNS_OF_KEY_SQL: &str = "\
SELECT exec_id, state FROM harvest_executions \
 WHERE workflow_name = ?1 AND concurrency_key = ?2 AND exec_id <> ?3 \
   AND state IN ('RUNNING', 'PAUSED') AND cancel_reason IS NULL \
 ORDER BY started_at, rowid";

/// Ask the oldest open runs of `key` to cancel, so that the new run `exec`
/// and at most `limit - 1` others stay open.
///
/// The cancel is cooperative. The next drive of each run ends it with
/// [`SUPERSEDE_CANCEL_REASON`](concurrency::SUPERSEDE_CANCEL_REASON). A
/// paused run runs no cycle, so it ends `CANCELLED` at once instead, as a
/// Postgres cancel of a paused run does. One
/// start sheds at most
/// [`SUPERSEDE_SCAN_LIMIT`](concurrency::SUPERSEDE_SCAN_LIMIT) runs.
///
/// Each shed run gets a row in the superseded table of the connection. The
/// runtime counts the row after the commit, so a rollback counts nothing.
///
/// `now` is the epoch-millisecond time of the start. A paused run closes at
/// that time.
fn supersede_oldest(
    conn: &Connection,
    (exec, workflow_name): (ExecutionId, &str),
    key: &str,
    limit: u32,
    (fire, now): (Fire<'_>, i64),
) -> SqliteResult<()> {
    let others: Vec<(String, String)> = conn
        .prepare_cached(OPEN_RUNS_OF_KEY_SQL)?
        .query_map(params![workflow_name, key, exec.to_string()], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .collect::<Result<_, _>>()?;
    let plan = concurrency::supersede_plan(others.len(), 0, limit);
    for (id, state) in others.iter().take(plan.shed) {
        let id: ExecutionId = id.parse().map_err(|_| SqliteError::corrupt("exec_id"))?;
        let ended = state == crate::pause::PAUSED_STATE;
        if ended {
            crate::composition::cancel_execution(
                conn,
                id,
                concurrency::SUPERSEDE_CANCEL_REASON,
                now,
                fire,
            )?;
        } else {
            crate::store::request_cancel(conn, id, concurrency::SUPERSEDE_CANCEL_REASON)?;
        }
        super::superseded_runs::record(conn, id, ended)?;
    }
    Ok(())
}

/// What [`SqliteRuntime::admit_start`](crate::SqliteRuntime::admit_start)
/// did with a start.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub enum Admission {
    /// The start ran now. It created a run or returned an existing one.
    Started(StartOutcome),
    /// A debounce holds the start.
    Debounced(DebounceAdmission),
    /// An event batch holds the start, or the start flushed the batch.
    Batched(BatchAdmission),
    /// A start throttle holds the start until a token is free.
    Throttled(ThrottleAdmission),
}

/// A start that a debounce holds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct DebounceAdmission {
    /// The workflow id of the run that the fire starts. The first admission
    /// of the key sets it.
    pub workflow_id: String,
    /// The resolved debounce key.
    pub debounce_key: String,
    /// The time of the fire. Each admission moves it, up to the `max_wait` cap.
    pub fire_at: Timestamp,
    /// The admissions that the row holds, this one included.
    pub pending_count: u64,
}

/// A start that an event batch holds or flushes.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct BatchAdmission {
    /// The workflow id of the run of the batch. The first admission sets it.
    pub workflow_id: String,
    /// The resolved batch key.
    pub batch_key: String,
    /// The time of the fire. The first admission sets it.
    pub fire_at: Timestamp,
    /// The payloads in the batch, this one included.
    pub pending_count: u64,
    /// The declared size that flushes the batch.
    pub max_size: usize,
    /// The run that this admission started, when it filled the batch.
    pub flushed: Option<ExecutionId>,
}

/// A start that a start throttle holds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct ThrottleAdmission {
    /// The workflow id of the run that the fire starts.
    pub workflow_id: String,
    /// The resolved throttle key. An unkeyed throttle gives `""`.
    pub throttle_key: String,
    /// The time at which the start was first held.
    pub deferred_at: Timestamp,
    /// The time after which the fire drops the start. `None` = no limit.
    pub expires_at: Option<Timestamp>,
    /// `true` when this admission wrote the row. `false` when a held start
    /// with the same workflow id was already there.
    pub fresh: bool,
}

/// The kind of a held start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PendingKind {
    /// A debounce row.
    Debounce,
    /// An event batch row.
    Batch,
    /// A start throttle row.
    Throttle,
}

/// One held start, as
/// [`SqliteRuntime::pending_starts`](crate::SqliteRuntime::pending_starts)
/// lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PendingStart {
    /// The kind of the row.
    pub kind: PendingKind,
    /// The workflow type.
    pub workflow_name: String,
    /// The resolved debounce, batch or throttle key.
    pub key: String,
    /// The workflow id of the run that the fire starts.
    pub workflow_id: String,
    /// The admissions that the row holds. A throttle row holds one.
    pub pending_count: u64,
    /// The time of the fire. `None` for a throttle row: a free token fires
    /// it.
    pub fire_at: Option<Timestamp>,
    /// The time after which the fire drops a throttle row. `None` for the
    /// other kinds, and for a throttle with no `schedule_to_start`.
    pub expires_at: Option<Timestamp>,
}
