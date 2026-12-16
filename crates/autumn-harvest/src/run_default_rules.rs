//! The rules of a run-default override, apart from its backend.
//!
//! An operator stores an override in `harvest_run_default_overrides`.
//! Postgres keeps the table on the default shard, and SQLite keeps it in the
//! control file. Both stores call these rules. So the two backends refuse the
//! same change, merge a patch the same way and decode a row the same way.
//!
//! A store only reads, locks and writes. [`plan_change`] decides what a
//! change stores, and [`RunDefaultColumns`] maps the fields to the columns.

use jiff::Timestamp;

use crate::error::{HarvestError, HarvestResult};
use crate::run_defaults::{RunDefaultFields, RunDefaultOverride, RunDefaultPatch};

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
/// # Errors
///
/// Returns [`HarvestError::Config`] that names the refused field.
pub const fn check_patch(_patch: &RunDefaultPatch) -> HarvestResult<()> {
    Ok(())
}

/// Plan one change over the stored fields of its type.
///
/// Returns the fields to store, or `None` to delete the row.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] for a refused change.
pub fn plan_change(
    _stored: Option<RunDefaultFields>,
    _change: &RunDefaultChange<'_>,
) -> HarvestResult<Option<RunDefaultFields>> {
    Err(HarvestError::Config("plan_change is not built".to_owned()))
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
    #[must_use]
    pub fn encode(_fields: RunDefaultFields) -> Self {
        Self::default()
    }

    /// The fields that the columns of `workflow_name` hold.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] for a value that the engine cannot
    /// read.
    pub fn decode(self, _workflow_name: &str) -> HarvestResult<RunDefaultFields> {
        Err(HarvestError::Config("decode is not built".to_owned()))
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
    use std::time::Duration;

    use super::*;
    use crate::quota::{QuotaLimits, QuotaLimitsPatch};
    use crate::run_defaults::{
        MAX_CONCURRENCY_LIMIT, MAX_QUOTA_HISTORY_BYTES, MAX_RETRY_ATTEMPTS, MAX_RETRY_INTERVAL,
    };
    use crate::workflow_retry::{RetryLimits, RetryLimitsPatch};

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

    #[test]
    fn the_codec_refuses_each_value_past_its_bound() {
        let past = i64::try_from(MAX_RETRY_INTERVAL.as_millis()).expect("fits") + 1;
        let cases: [(&str, RunDefaultColumns); 14] = [
            (
                "sla_secs",
                RunDefaultColumns {
                    sla_secs: Some(-1),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "execution_timeout_secs",
                RunDefaultColumns {
                    execution_timeout_secs: Some(-1),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "chain_execution_timeout_secs",
                RunDefaultColumns {
                    chain_execution_timeout_secs: Some(-1),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "concurrency_limit",
                RunDefaultColumns {
                    concurrency_limit: Some(0),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "concurrency_limit",
                RunDefaultColumns {
                    concurrency_limit: Some(i64::from(i32::MAX) + 1),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "quota_max_active_executions",
                RunDefaultColumns {
                    quota_max_active_executions: Some(0),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "quota_max_active_executions",
                RunDefaultColumns {
                    quota_max_active_executions: Some(i64::from(u32::MAX) + 1),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "quota_max_history_bytes",
                RunDefaultColumns {
                    quota_max_history_bytes: Some(0),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "quota_max_dead_letters",
                RunDefaultColumns {
                    quota_max_dead_letters: Some(-5),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "retry_max_attempts",
                RunDefaultColumns {
                    retry_max_attempts: Some(0),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "retry_max_attempts",
                RunDefaultColumns {
                    retry_max_attempts: Some(i64::from(i32::MAX) + 1),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "retry_initial_interval_ms",
                RunDefaultColumns {
                    retry_initial_interval_ms: Some(0),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "retry_max_interval_ms",
                RunDefaultColumns {
                    retry_max_interval_ms: Some(past),
                    ..RunDefaultColumns::default()
                },
            ),
            (
                "retry_initial_interval_ms",
                RunDefaultColumns {
                    retry_initial_interval_ms: Some(-1),
                    ..RunDefaultColumns::default()
                },
            ),
        ];
        for (column, columns) in cases {
            let refused = columns.decode("etl");
            assert!(
                matches!(&refused, Err(HarvestError::Config(text))
                    if text.starts_with("run-default override for 'etl' holds an unreadable")
                        && text.contains(column)),
                "{column}: {refused:?}"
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
