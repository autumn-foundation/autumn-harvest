//! The rules of a run-default override, apart from its backend.
//!
//! An operator stores an override in `harvest_run_default_overrides`.
//! Postgres keeps the table on the default shard, and SQLite keeps it in the
//! control file. Both stores call these rules. So the two backends refuse the
//! same change, merge a patch the same way and decode a row the same way.
//!
//! A store only reads, locks and writes. [`check_patch`] refuses a change
//! before the store reads. [`plan_change`] decides what the change stores,
//! and [`RunDefaultColumns`] maps the fields to the columns.

use std::time::Duration;

use jiff::Timestamp;

use crate::error::{HarvestError, HarvestResult};
use crate::quota::{QuotaLimits, QuotaLimitsPatch};
use crate::run_defaults::{
    MAX_CONCURRENCY_LIMIT, MAX_QUOTA_HISTORY_BYTES, MAX_RETRY_ATTEMPTS, MAX_RETRY_INTERVAL,
    MAX_RUN_DEFAULT, RunDefaultFields, RunDefaultOverride, RunDefaultPatch,
};
use crate::workflow_retry::{RetryLimits, RetryLimitsPatch};

/// One change to the override of a type.
#[derive(Debug, Clone, Copy)]
pub struct RunDefaultChange<'a> {
    /// The workflow type name.
    pub workflow_name: &'a str,
    /// The fields to change.
    pub patch: RunDefaultPatch,
    /// Delete the stored override before `patch` merges.
    pub clear: bool,
    /// The actor that makes the change.
    pub actor: &'a str,
    /// The operator's stated reason, if any.
    pub reason: Option<&'a str>,
}

/// Refuse a value that no start can use.
///
/// A zero duration is refused, because a zero SLA breaches at once and a
/// zero timeout ends the run or the chain at once. A zero concurrency
/// limit or quota cap is refused, because no start can then run.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] that names the refused field.
pub fn check_patch(patch: &RunDefaultPatch) -> HarvestResult<()> {
    for (field, value) in [
        ("execution_timeout", patch.execution_timeout),
        ("sla", patch.sla),
        ("chain_execution_timeout", patch.chain_execution_timeout),
    ] {
        if value.flatten().is_some_and(|d| d.as_secs() == 0) {
            return Err(HarvestError::Config(format!(
                "{field} must be at least one second"
            )));
        }
        if value.flatten().is_some_and(|d| d > MAX_RUN_DEFAULT) {
            return Err(HarvestError::Config(format!(
                "{field} must be at most {} seconds (100 years)",
                MAX_RUN_DEFAULT.as_secs()
            )));
        }
    }
    match patch.concurrency_limit.flatten() {
        Some(0) => {
            return Err(HarvestError::Config(
                "concurrency_limit must be at least 1".to_string(),
            ));
        }
        Some(limit) if limit > MAX_CONCURRENCY_LIMIT => {
            return Err(HarvestError::Config(format!(
                "concurrency_limit must be at most {MAX_CONCURRENCY_LIMIT}"
            )));
        }
        _ => {}
    }
    check_quota_patch(&patch.quota)?;
    check_retry_patch(&patch.retry)
}

/// Refuse a retry value that no failure can use (issue #2409).
///
/// The first attempt has already run when the override applies, so zero
/// attempts has no meaning. Use `1` to stop the retries. The write refuses
/// a zero delay, as it refuses every other zero duration. The column holds
/// whole milliseconds, so the write also refuses a delay under 1 ms. A
/// delay above [`MAX_RETRY_INTERVAL`] would make the retry start fail.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] that names the refused field.
pub fn check_retry_patch(retry: &RetryLimitsPatch) -> HarvestResult<()> {
    match retry.max_attempts.flatten() {
        Some(0) => {
            return Err(HarvestError::Config(
                "retry_max_attempts must be at least 1".to_string(),
            ));
        }
        Some(n) if n > MAX_RETRY_ATTEMPTS => {
            return Err(HarvestError::Config(format!(
                "retry_max_attempts must be at most {MAX_RETRY_ATTEMPTS}"
            )));
        }
        _ => {}
    }
    for (field, value) in [
        ("retry_initial_interval_ms", retry.initial_interval),
        ("retry_max_interval_ms", retry.max_interval),
    ] {
        if value.flatten().is_some_and(|d| d.as_millis() == 0) {
            return Err(HarvestError::Config(format!("{field} must be at least 1")));
        }
        if value.flatten().is_some_and(|d| d > MAX_RETRY_INTERVAL) {
            return Err(HarvestError::Config(format!(
                "{field} must be at most {} (365 days)",
                MAX_RETRY_INTERVAL.as_millis()
            )));
        }
    }
    Ok(())
}

/// Refuse merged retry limits whose cap is below the first delay (issue
/// #2409).
///
/// `max_interval` caps each delay, so such a cap hides the first delay.
/// The check runs on the merged row, because a patch can set one field
/// and keep the stored value of the other.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the cap is below the first delay.
pub fn check_retry_limits(retry: RetryLimits) -> HarvestResult<()> {
    if let (Some(initial), Some(max)) = (retry.initial_interval, retry.max_interval)
        && max < initial
    {
        return Err(HarvestError::Config(
            "retry_max_interval_ms must be at least retry_initial_interval_ms".to_string(),
        ));
    }
    Ok(())
}

/// Refuse a quota cap of zero, or one past its column (issue #2408).
///
/// A zero cap refuses every admission of the type. A pause does that
/// already, so the write refuses it, as for the concurrency limit.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] that names the refused field.
pub fn check_quota_patch(quota: &QuotaLimitsPatch) -> HarvestResult<()> {
    for (field, value) in [
        (
            "quota_max_active_executions",
            quota.max_active_executions.flatten().map(u64::from),
        ),
        ("quota_max_history_bytes", quota.max_history_bytes.flatten()),
        (
            "quota_max_dead_letters",
            quota.max_dead_letters.flatten().map(u64::from),
        ),
    ] {
        if value == Some(0) {
            return Err(HarvestError::Config(format!("{field} must be at least 1")));
        }
    }
    if quota
        .max_history_bytes
        .flatten()
        .is_some_and(|n| n > MAX_QUOTA_HISTORY_BYTES)
    {
        return Err(HarvestError::Config(format!(
            "quota_max_history_bytes must be at most {MAX_QUOTA_HISTORY_BYTES}"
        )));
    }
    Ok(())
}

/// Plan one change over the stored fields of its type.
///
/// A clear drops `stored` before the patch merges. A merge that sets no
/// field deletes the row. The retry check runs on the merged fields, because
/// a patch can set one retry field and keep the stored value of the other.
/// The store calls [`check_patch`] first, before it reads `stored`.
///
/// Returns the fields to store, or `None` to delete the row.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the merged retry cap is below the
/// merged first delay.
pub fn plan_change(
    stored: Option<RunDefaultFields>,
    change: &RunDefaultChange<'_>,
) -> HarvestResult<Option<RunDefaultFields>> {
    let base = if change.clear {
        RunDefaultFields::default()
    } else {
        stored.unwrap_or_default()
    };
    let merged = change.patch.merge(base);
    if merged.is_empty() {
        return Ok(None);
    }
    check_retry_limits(merged.retry)?;
    Ok(Some(merged))
}

/// The value columns of one stored override.
///
/// Each column is a signed 64-bit integer, the widest column type of both
/// backends. `None` is a SQL `NULL`: the field inherits the code value.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunDefaultColumns {
    /// `sla_secs`.
    pub sla_secs: Option<i64>,
    /// `execution_timeout_secs`.
    pub execution_timeout_secs: Option<i64>,
    /// `chain_execution_timeout_secs`.
    pub chain_execution_timeout_secs: Option<i64>,
    /// `concurrency_limit`.
    pub concurrency_limit: Option<i64>,
    /// `quota_max_active_executions`.
    pub quota_max_active_executions: Option<i64>,
    /// `quota_max_history_bytes`.
    pub quota_max_history_bytes: Option<i64>,
    /// `quota_max_dead_letters`.
    pub quota_max_dead_letters: Option<i64>,
    /// `retry_max_attempts`.
    pub retry_max_attempts: Option<i64>,
    /// `retry_initial_interval_ms`.
    pub retry_initial_interval_ms: Option<i64>,
    /// `retry_max_interval_ms`.
    pub retry_max_interval_ms: Option<i64>,
}

impl RunDefaultColumns {
    /// The columns that store `fields`.
    ///
    /// A value past its column saturates, as the Postgres write did. The
    /// write calls [`check_patch`] first, so no stored value saturates.
    #[must_use]
    pub fn encode(fields: RunDefaultFields) -> Self {
        let secs =
            |value: Option<Duration>| value.map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
        let millis = |value: Option<Duration>| {
            value.map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        };
        Self {
            sla_secs: secs(fields.sla),
            execution_timeout_secs: secs(fields.execution_timeout),
            chain_execution_timeout_secs: secs(fields.chain_execution_timeout),
            concurrency_limit: fields
                .concurrency_limit
                .map(|n| i64::from(n.min(MAX_CONCURRENCY_LIMIT))),
            quota_max_active_executions: fields.quota.max_active_executions.map(i64::from),
            quota_max_history_bytes: fields
                .quota
                .max_history_bytes
                .map(|n| i64::try_from(n).unwrap_or(i64::MAX)),
            quota_max_dead_letters: fields.quota.max_dead_letters.map(i64::from),
            retry_max_attempts: fields
                .retry
                .max_attempts
                .map(|n| i64::from(n.min(MAX_RETRY_ATTEMPTS))),
            retry_initial_interval_ms: millis(fields.retry.initial_interval),
            retry_max_interval_ms: millis(fields.retry.max_interval),
        }
    }

    /// The fields that the columns of `workflow_name` hold.
    ///
    /// A negative value is an error, not an inherit. A count must be at
    /// least one and fit its engine type. A retry delay must be at least
    /// 1 ms and at most [`MAX_RETRY_INTERVAL`]. These are the bounds of the
    /// table checks of both backends.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] that names the first unreadable
    /// column.
    pub fn decode(self, workflow_name: &str) -> HarvestResult<RunDefaultFields> {
        let unreadable = |field: &str, n: i64| {
            HarvestError::Config(format!(
                "run-default override for '{workflow_name}' holds an unreadable {field} ({n})"
            ))
        };
        let secs = |field: &str, value: Option<i64>| -> HarvestResult<Option<Duration>> {
            value
                .map(|n| {
                    u64::try_from(n)
                        .map(Duration::from_secs)
                        .map_err(|_| unreadable(field, n))
                })
                .transpose()
        };
        let count = |field: &str, value: Option<i64>, max: u32| -> HarvestResult<Option<u32>> {
            value
                .map(|n| {
                    u32::try_from(n)
                        .ok()
                        .filter(|n| (1..=max).contains(n))
                        .ok_or_else(|| unreadable(field, n))
                })
                .transpose()
        };
        let millis = |field: &str, value: Option<i64>| -> HarvestResult<Option<Duration>> {
            value
                .map(|n| {
                    u64::try_from(n)
                        .ok()
                        .map(Duration::from_millis)
                        .filter(|d| !d.is_zero() && *d <= MAX_RETRY_INTERVAL)
                        .ok_or_else(|| unreadable(field, n))
                })
                .transpose()
        };
        let quota = QuotaLimits {
            max_active_executions: count(
                "quota_max_active_executions",
                self.quota_max_active_executions,
                u32::MAX,
            )?,
            max_history_bytes: self
                .quota_max_history_bytes
                .map(|n| {
                    u64::try_from(n)
                        .ok()
                        .filter(|n| *n > 0)
                        .ok_or_else(|| unreadable("quota_max_history_bytes", n))
                })
                .transpose()?,
            max_dead_letters: count(
                "quota_max_dead_letters",
                self.quota_max_dead_letters,
                u32::MAX,
            )?,
        };
        Ok(RunDefaultFields {
            execution_timeout: secs("execution_timeout_secs", self.execution_timeout_secs)?,
            sla: secs("sla_secs", self.sla_secs)?,
            chain_execution_timeout: secs(
                "chain_execution_timeout_secs",
                self.chain_execution_timeout_secs,
            )?,
            concurrency_limit: count(
                "concurrency_limit",
                self.concurrency_limit,
                MAX_CONCURRENCY_LIMIT,
            )?,
            quota,
            retry: RetryLimits {
                max_attempts: count(
                    "retry_max_attempts",
                    self.retry_max_attempts,
                    MAX_RETRY_ATTEMPTS,
                )?,
                initial_interval: millis(
                    "retry_initial_interval_ms",
                    self.retry_initial_interval_ms,
                )?,
                max_interval: millis("retry_max_interval_ms", self.retry_max_interval_ms)?,
            },
        })
    }
}

/// One stored row, apart from its backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunDefaultRow {
    /// The workflow type name.
    pub workflow_name: String,
    /// The value columns.
    pub columns: RunDefaultColumns,
    /// The operator's stated reason, if any.
    pub reason: Option<String>,
    /// The actor of the last change.
    pub updated_by: String,
    /// When the override was first stored.
    pub created_at: Timestamp,
    /// When the override last changed.
    pub updated_at: Timestamp,
}

impl RunDefaultRow {
    /// Decode the row.
    ///
    /// # Errors
    ///
    /// As [`RunDefaultColumns::decode`].
    pub fn decode(self) -> HarvestResult<RunDefaultOverride> {
        let fields = self.columns.decode(&self.workflow_name)?;
        Ok(RunDefaultOverride {
            workflow_name: self.workflow_name,
            fields,
            reason: self.reason,
            updated_by: self.updated_by,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(patch: RunDefaultPatch, clear: bool) -> RunDefaultChange<'static> {
        RunDefaultChange {
            workflow_name: "etl",
            patch,
            clear,
            actor: "ops",
            reason: None,
        }
    }

    fn sla(secs: u64) -> RunDefaultFields {
        RunDefaultFields {
            sla: Some(Duration::from_secs(secs)),
            ..RunDefaultFields::default()
        }
    }

    #[test]
    fn a_first_patch_stores_its_fields() {
        let patch = RunDefaultPatch {
            sla: Some(Some(Duration::from_secs(300))),
            ..RunDefaultPatch::default()
        };
        assert_eq!(
            plan_change(None, &change(patch, false)).expect("plan"),
            Some(sla(300))
        );
    }

    #[test]
    fn a_patch_merges_over_the_stored_fields() {
        let patch = RunDefaultPatch {
            execution_timeout: Some(Some(Duration::from_secs(600))),
            ..RunDefaultPatch::default()
        };
        let planned = plan_change(Some(sla(300)), &change(patch, false))
            .expect("plan")
            .expect("a row");
        assert_eq!(planned.sla, Some(Duration::from_secs(300)));
        assert_eq!(planned.execution_timeout, Some(Duration::from_secs(600)));
    }

    #[test]
    fn a_merge_that_sets_no_field_deletes_the_row() {
        let patch = RunDefaultPatch {
            sla: Some(None),
            ..RunDefaultPatch::default()
        };
        assert_eq!(
            plan_change(Some(sla(300)), &change(patch, false)).expect("plan"),
            None
        );
    }

    #[test]
    fn a_clear_drops_the_stored_fields_before_the_merge() {
        let patch = RunDefaultPatch {
            concurrency_limit: Some(Some(2)),
            ..RunDefaultPatch::default()
        };
        let planned = plan_change(Some(sla(300)), &change(patch, true)).expect("plan");
        assert_eq!(
            planned,
            Some(RunDefaultFields {
                concurrency_limit: Some(2),
                ..RunDefaultFields::default()
            })
        );
        assert_eq!(
            plan_change(Some(sla(300)), &change(RunDefaultPatch::default(), true)).expect("plan"),
            None,
            "a bare clear deletes the row"
        );
    }

    #[test]
    fn a_merged_cap_below_the_first_delay_is_refused() {
        let stored = RunDefaultFields {
            retry: RetryLimits {
                max_interval: Some(Duration::from_secs(10)),
                ..RetryLimits::default()
            },
            ..RunDefaultFields::default()
        };
        let patch = RunDefaultPatch {
            retry: RetryLimitsPatch {
                initial_interval: Some(Some(Duration::from_secs(60))),
                ..RetryLimitsPatch::default()
            },
            ..RunDefaultPatch::default()
        };
        let refused = plan_change(Some(stored), &change(patch, false));
        assert!(
            matches!(&refused, Err(HarvestError::Config(text))
                if text == "retry_max_interval_ms must be at least retry_initial_interval_ms"),
            "{refused:?}"
        );
    }

    fn every_field() -> RunDefaultFields {
        RunDefaultFields {
            execution_timeout: Some(Duration::from_secs(600)),
            sla: Some(Duration::from_secs(300)),
            chain_execution_timeout: Some(Duration::from_hours(2)),
            concurrency_limit: Some(MAX_CONCURRENCY_LIMIT),
            quota: QuotaLimits {
                max_active_executions: Some(u32::MAX),
                max_history_bytes: Some(MAX_QUOTA_HISTORY_BYTES),
                max_dead_letters: Some(1),
            },
            retry: RetryLimits {
                max_attempts: Some(MAX_RETRY_ATTEMPTS),
                initial_interval: Some(Duration::from_millis(1)),
                max_interval: Some(MAX_RETRY_INTERVAL),
            },
        }
    }

    #[test]
    fn the_codec_round_trips_every_field_at_its_bound() {
        let fields = every_field();
        let columns = RunDefaultColumns::encode(fields);
        assert_eq!(
            columns,
            RunDefaultColumns {
                sla_secs: Some(300),
                execution_timeout_secs: Some(600),
                chain_execution_timeout_secs: Some(7_200),
                concurrency_limit: Some(i64::from(i32::MAX)),
                quota_max_active_executions: Some(i64::from(u32::MAX)),
                quota_max_history_bytes: Some(i64::MAX),
                quota_max_dead_letters: Some(1),
                retry_max_attempts: Some(i64::from(i32::MAX)),
                retry_initial_interval_ms: Some(1),
                retry_max_interval_ms: Some(31_536_000_000),
            }
        );
        assert_eq!(columns.decode("etl").expect("decode"), fields);
        assert_eq!(
            RunDefaultColumns::default().decode("etl").expect("decode"),
            RunDefaultFields::default()
        );
    }

    /// Columns that set `column` to `value` alone.
    fn one(column: &str, value: i64) -> RunDefaultColumns {
        let mut columns = RunDefaultColumns::default();
        let slot = match column {
            "sla_secs" => &mut columns.sla_secs,
            "execution_timeout_secs" => &mut columns.execution_timeout_secs,
            "chain_execution_timeout_secs" => &mut columns.chain_execution_timeout_secs,
            "concurrency_limit" => &mut columns.concurrency_limit,
            "quota_max_active_executions" => &mut columns.quota_max_active_executions,
            "quota_max_history_bytes" => &mut columns.quota_max_history_bytes,
            "quota_max_dead_letters" => &mut columns.quota_max_dead_letters,
            "retry_max_attempts" => &mut columns.retry_max_attempts,
            "retry_initial_interval_ms" => &mut columns.retry_initial_interval_ms,
            "retry_max_interval_ms" => &mut columns.retry_max_interval_ms,
            other => panic!("unknown column {other}"),
        };
        *slot = Some(value);
        columns
    }

    #[test]
    fn the_codec_refuses_each_value_past_its_bound() {
        let past = i64::try_from(MAX_RETRY_INTERVAL.as_millis()).expect("fits") + 1;
        let past_count = i64::from(u32::MAX) + 1;
        let past_integer = i64::from(i32::MAX) + 1;
        for (column, value) in [
            ("sla_secs", -1),
            ("execution_timeout_secs", -1),
            ("chain_execution_timeout_secs", -1),
            ("concurrency_limit", 0),
            ("concurrency_limit", past_integer),
            ("quota_max_active_executions", 0),
            ("quota_max_active_executions", past_count),
            ("quota_max_history_bytes", 0),
            ("quota_max_dead_letters", -5),
            ("quota_max_dead_letters", past_count),
            ("retry_max_attempts", 0),
            ("retry_max_attempts", past_integer),
            ("retry_initial_interval_ms", 0),
            ("retry_initial_interval_ms", -1),
            ("retry_max_interval_ms", past),
        ] {
            let refused = one(column, value).decode("etl");
            let expected =
                format!("run-default override for 'etl' holds an unreadable {column} ({value})");
            assert!(
                matches!(&refused, Err(HarvestError::Config(text)) if *text == expected),
                "{column} = {value}: {refused:?}"
            );
        }
    }

    #[test]
    fn the_row_decode_keeps_the_row_metadata() {
        let now = Timestamp::now();
        let row = RunDefaultRow {
            workflow_name: "etl".to_owned(),
            columns: RunDefaultColumns::encode(sla(300)),
            reason: Some("INC-1".to_owned()),
            updated_by: "ops".to_owned(),
            created_at: now,
            updated_at: now,
        };
        let decoded = row.decode().expect("decode");
        assert_eq!(decoded.workflow_name, "etl");
        assert_eq!(decoded.fields, sla(300));
        assert_eq!(decoded.reason.as_deref(), Some("INC-1"));
        assert_eq!(decoded.updated_by, "ops");
        assert_eq!(decoded.created_at, now);
    }

    #[test]
    fn the_quota_patch_check_is_shared() {
        let refused = check_patch(&RunDefaultPatch {
            quota: QuotaLimitsPatch {
                max_active_executions: Some(Some(0)),
                ..QuotaLimitsPatch::default()
            },
            ..RunDefaultPatch::default()
        });
        assert!(
            matches!(&refused, Err(HarvestError::Config(text))
                if text == "quota_max_active_executions must be at least 1"),
            "{refused:?}"
        );
    }
}
