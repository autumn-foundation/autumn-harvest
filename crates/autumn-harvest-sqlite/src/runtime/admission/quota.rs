//! The stock of a quota key and the LLM spend of a run.

use autumn_harvest::ExecutionId;
use autumn_harvest::llm_budget::{LlmBudgetSnapshot, LlmSpend};
use autumn_harvest::quota::{QuotaPolicy, QuotaUsage, check_quota};
use autumn_harvest::telemetry::MetricsRecorder;
use rusqlite::{Connection, OptionalExtension, params};

use crate::error::{SqliteError, SqliteResult};

/// The open runs of a quota key and the bytes of their histories.
///
/// A `PAUSED` run is open, as on Postgres. A run with a pending cancel is
/// no longer open: its next drive ends it.
/// Postgres ends such a run at once. The dead letters of the key count by
/// their copied type and key, so a purged run leaves no stale count.
const QUOTA_USAGE_SQL: &str = concat!(
    "WITH active AS ( \
         SELECT exec_id FROM harvest_executions \
          WHERE workflow_name = ?1 AND quota_key = ?2 AND exec_id <> ?3 \
            AND state IN ('RUNNING', 'PAUSED') AND cancel_reason IS NULL \
     ) \
     SELECT (SELECT COUNT(*) FROM active), \
            COALESCE((SELECT SUM(",
    crate::store::stored_bytes_sql!("e"),
    ") FROM harvest_events e WHERE e.exec_id IN (SELECT exec_id FROM active)), 0), \
     (SELECT COUNT(*) FROM harvest_dead_letters WHERE workflow_name = ?1 AND quota_key = ?2)"
);

/// The usage of the quota key `key` of `workflow_name`, without the run
/// `exec`.
fn usage(
    conn: &Connection,
    exec: ExecutionId,
    workflow_name: &str,
    key: &str,
) -> SqliteResult<QuotaUsage> {
    let (active_executions, history_bytes, dead_letters) = conn
        .prepare_cached(QUOTA_USAGE_SQL)?
        .query_row(params![workflow_name, key, exec.to_string()], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
    Ok(QuotaUsage {
        active_executions,
        history_bytes,
        dead_letters,
    })
}

/// Refuse the new run `exec` of `key` when the usage of the other runs
/// reaches a cap of `policy`.
///
/// Each refusal counts once on `harvest.quota.rejected`, as the Postgres
/// `enforce_quota_admission` counts it. The labels are the type and the
/// resource. The key is no label, because its cardinality has no bound.
pub(super) fn enforce(
    conn: &Connection,
    metrics: &dyn MetricsRecorder,
    exec: ExecutionId,
    workflow_name: &str,
    key: &str,
    policy: &QuotaPolicy,
) -> SqliteResult<()> {
    let Some(violation) = check_quota(&usage(conn, exec, workflow_name, key)?, policy) else {
        return Ok(());
    };
    metrics.record_quota_rejected(workflow_name, violation.resource.as_str());
    Err(SqliteError::QuotaExceeded {
        workflow_name: workflow_name.to_string(),
        key: key.to_string(),
        resource: violation.resource,
        limit: violation.limit,
        current: violation.current,
    })
}

/// Refuse the new run `exec` of `key` when the history of the other runs
/// of the key and its own `bytes` pass `limit`.
///
/// A fork starts with a copied history, so its own bytes count, as in the
/// Postgres `check_stored_history`. The reported usage is the usage of the
/// other runs.
pub(in crate::runtime) fn enforce_history_bytes(
    conn: &Connection,
    exec: ExecutionId,
    workflow_name: &str,
    key: &str,
    limit: u64,
    bytes: u64,
) -> SqliteResult<()> {
    let usage = usage(conn, exec, workflow_name, key)?;
    let current = u64::try_from(usage.history_bytes).unwrap_or(0);
    if current.saturating_add(bytes) <= limit {
        return Ok(());
    }
    Err(SqliteError::QuotaExceeded {
        workflow_name: workflow_name.to_string(),
        key: key.to_string(),
        resource: autumn_harvest::quota::QuotaResource::HistoryBytes,
        limit,
        current,
    })
}

/// The LLM spend of a run and of its quota key.
///
/// The key spend sums the calls of every run of the same type and key that
/// the ledger recorded in the window. A run with no key has no key spend.
/// `TOTAL` sums as a float, so no sum overflows. Each sum then saturates at
/// `i64::MAX`, as on Postgres.
const LLM_SPEND_SQL: &str = "\
WITH run AS ( \
    SELECT workflow_name, quota_key FROM harvest_executions WHERE exec_id = ?1 \
) \
SELECT \
    (SELECT TOTAL(input_tokens + output_tokens) \
       FROM harvest_llm_ledger WHERE exec_id = ?1), \
    (SELECT TOTAL(cost_usd_micros) FROM harvest_llm_ledger WHERE exec_id = ?1), \
    (SELECT TOTAL(l.input_tokens + l.output_tokens) \
       FROM run r JOIN harvest_executions w \
         ON w.workflow_name = r.workflow_name AND w.quota_key = r.quota_key \
       JOIN harvest_llm_ledger l ON l.exec_id = w.exec_id \
      WHERE l.recorded_at >= ?2), \
    (SELECT TOTAL(l.cost_usd_micros) \
       FROM run r JOIN harvest_executions w \
         ON w.workflow_name = r.workflow_name AND w.quota_key = r.quota_key \
       JOIN harvest_llm_ledger l ON l.exec_id = w.exec_id \
      WHERE l.recorded_at >= ?2)";

/// The LLM budget of the run `exec` under `policy`, read at `now` in epoch
/// milliseconds. `None` when the policy has no LLM cap.
///
/// The ledger writes a call when its attempt completes. So the spend that
/// one attempt reads does not change during that attempt.
///
/// # Errors
///
/// Returns a persistence error.
pub fn llm_budget(
    conn: &Connection,
    exec: ExecutionId,
    policy: Option<&QuotaPolicy>,
    now: i64,
) -> SqliteResult<Option<LlmBudgetSnapshot>> {
    let Some(policy) = policy.filter(|p| p.has_llm_budget()) else {
        return Ok(None);
    };
    let window_ms = i64::from(policy.tenant_llm_window_secs).saturating_mul(1_000);
    let since = now.saturating_sub(window_ms);
    let spend = conn
        .prepare_cached(LLM_SPEND_SQL)?
        .query_row(params![exec.to_string(), since], |row| {
            let get = |i: usize| -> rusqlite::Result<i64> { Ok(saturate(row.get::<_, f64>(i)?)) };
            Ok(LlmSpend {
                run_tokens: get(0)?,
                run_cost_usd_micros: get(1)?,
                tenant_tokens: get(2)?,
                tenant_cost_usd_micros: get(3)?,
            })
        })
        .optional()?
        .unwrap_or_default();
    Ok(Some(LlmBudgetSnapshot {
        policy: *policy,
        spend,
    }))
}

/// Clamp a non-negative float sum to the `i64` range.
#[allow(clippy::cast_possible_truncation)] // the value is clamped first
fn saturate(sum: f64) -> i64 {
    if sum >= 9.223_372_036_854_775e18 {
        i64::MAX
    } else if sum <= 0.0 {
        0
    } else {
        sum as i64
    }
}
