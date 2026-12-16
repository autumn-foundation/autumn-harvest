//! Time-based retention janitor for completed workflow history.
//!
//! A background loop deletes terminal runs past their retention age. It
//! honors legal holds, archives a history before the delete, and demotes a
//! run to a summary row when summary retention is on. The same loop collects
//! stale audit records, summaries, inert rate-limit buckets, terminal task
//! rows and orphaned payload blobs, and maintains partitions.

mod archiver;
#[cfg(feature = "db")]
mod audit;
#[cfg(feature = "db")]
mod candidate;
mod config;
mod legal_hold;
mod monitor;
#[cfg(feature = "db")]
mod passes;
#[cfg(feature = "db")]
mod runtime;
#[cfg(feature = "db")]
mod scan;
#[cfg(feature = "db")]
mod skip;
mod summaries;
mod summary;
#[cfg(test)]
mod tests;
#[cfg(feature = "db")]
mod tick;

pub use archiver::ArchiveFetchError;
pub use archiver::ArchiveFetchFuture;
pub use archiver::ArchiverFuture;
pub use archiver::HistoryArchiver;
#[cfg(feature = "db")]
pub use candidate::candidate_scan_sql;
pub use config::DEFAULT_RATE_LIMIT_BUCKET_RETENTION_SECS;
pub use config::DEFAULT_TERMINAL_TASK_RETENTION_SECS;
pub(crate) use config::MAX_MAX_AGE;
pub use config::MIN_PAYLOAD_ORPHAN_GRACE;
pub use config::MIN_RATE_LIMIT_BUCKET_RETENTION;
pub use config::MIN_TERMINAL_TASK_RETENTION;
pub use config::PartitionMaintenanceConfig;
pub use config::RetentionConfig;
pub use legal_hold::LegalHoldOutcome;
pub use legal_hold::legal_hold_active;
#[cfg(feature = "db")]
pub use legal_hold::{release_legal_hold, set_legal_hold};
pub use monitor::RateLimitBucketGcOutcome;
pub use monitor::RetentionMonitor;
pub use monitor::RetentionStatus;
pub use monitor::RetentionTickResult;
pub use monitor::TerminalTaskGcOutcome;
#[cfg(feature = "db")]
pub use runtime::PreparedRetention;
#[cfg(feature = "db")]
pub use runtime::RetentionHooks;
#[cfg(feature = "db")]
pub use runtime::RetentionRuntime;
#[cfg(feature = "db")]
pub use scan::release_retention_leases;
pub use summaries::SummaryQuery;
#[cfg(feature = "db")]
pub use summaries::list_execution_summaries;
pub use summary::DEFAULT_SUMMARY_PAYLOAD_CAP;
pub use summary::OMITTED_MARKER_KEY;
pub use summary::SummaryPolicy;
pub use summary::SummaryRetention;
pub use summary::cap_error_text;
pub use summary::cap_result_payload;
pub use summary::omitted_marker;
