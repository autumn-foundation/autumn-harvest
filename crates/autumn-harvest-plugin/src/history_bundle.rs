//! The batch history export of `GET /admin/history/exports`, shared by both
//! backends.
//!
//! Each backend reads its candidate runs and loads each history. This module
//! holds the rest: the global order, the limit, the document of each run, the
//! failures, the shard coverage and the response.

#![cfg_attr(
    not(test),
    expect(dead_code, reason = "the export route reads these items")
)]

use autumn_harvest::WorkflowEvent;

/// The reason of a candidate whose run row vanished before its export.
///
/// Retention collects a run and its events in one transaction. A history in
/// hand then describes a run that no longer exists.
pub const VANISHED_REASON: &str =
    "execution row disappeared between its history load and deadline refresh";

/// The history of one candidate, as its backend loads it.
#[derive(Debug)]
pub enum CandidateHistory {
    /// The stored history, and the deadline fields read after it.
    Loaded {
        /// The stored history. A codec envelope stays an envelope.
        events: Vec<WorkflowEvent>,
        /// The declared execution timeout of the run.
        execution_timeout: Option<jiff::SignedDuration>,
        /// The live deadline of the run.
        deadline_at: Option<jiff::Timestamp>,
    },
    /// The candidate cannot be exported soundly any more, for this reason.
    Dropped(String),
    /// A read failed, for this reason.
    Failed(String),
}
