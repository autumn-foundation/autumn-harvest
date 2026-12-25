//! The #1804 history caps on this backend (issue #2023).
//!
//! A run that reaches a cap fails with a [`HistoryCapReason`]. A run that
//! continues as new is exempt, because its successor starts a new history.

use autumn_harvest::{ExecutionId, WorkflowHistoryPolicy};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::error::SqliteResult;
use crate::store::{self, StoredMark};

/// Why a run failed at a history cap.
///
/// The JSON form is byte-identical to the Postgres `DeadLetterReason` of the
/// same name. A test on each side pins the same literal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum HistoryCapReason {
    /// The durable event count reached the event cap.
    HistoryCapExceeded {
        /// The event count that reached the cap.
        count: u64,
        /// The configured event cap.
        cap: u64,
        /// The workflow type of the run.
        workflow_type: String,
    },
    /// The stored history bytes reached the byte cap.
    ///
    /// `bytes` is the sum of the stored event lengths. Each stored event
    /// holds the encoded payloads, so a payload codec changes the count.
    /// Postgres measures `pg_column_size(event_data)` instead, so the two
    /// counts can differ.
    HistoryBytesCapExceeded {
        /// The stored bytes that reached the cap.
        bytes: u64,
        /// The configured byte cap.
        cap: u64,
        /// The workflow type of the run.
        workflow_type: String,
    },
}

impl HistoryCapReason {
    /// The serde `type` tag, such as `HistoryCapExceeded`.
    #[must_use]
    pub const fn type_tag(&self) -> &'static str {
        match self {
            Self::HistoryCapExceeded { .. } => "HistoryCapExceeded",
            Self::HistoryBytesCapExceeded { .. } => "HistoryBytesCapExceeded",
        }
    }
}

impl std::fmt::Display for HistoryCapReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match serde_json::to_string(self) {
            Ok(json) => f.write_str(&json),
            Err(_) => f.write_str(self.type_tag()),
        }
    }
}

/// What one write checks against the caps.
///
/// The check reads the stored rows inside the transaction of the write,
/// after its appends. The codec function encodes each row on insert. So the
/// byte count is the stored, encoded size, as on Postgres, where the worker
/// sums `pg_column_size(event_data)` of the stored rows.
///
/// `base` is the stored history before the write. Each constructor sets
/// which rows after `base` count toward the byte cap. The event cap always
/// counts every stored row.
#[derive(Clone, Copy)]
pub struct CapCheck<'a> {
    policy: WorkflowHistoryPolicy,
    base: StoredMark,
    /// The rows in `base.next_seq..counted_below` add their stored bytes.
    counted_below: i64,
    workflow_type: &'a str,
}

impl<'a> CapCheck<'a> {
    /// The check of a decision cycle that ingested `ingested` events.
    ///
    /// The byte cap counts the ingested rows, but not the events of the
    /// decision. The Postgres worker measures in the same way: it sums the
    /// stored rows when the decision starts, after its signal ingest.
    ///
    /// Each transaction that persists the cycle must append the ingest
    /// first. The ingest rows then sit directly after `base`.
    #[must_use]
    pub fn decision(
        policy: WorkflowHistoryPolicy,
        base: StoredMark,
        ingested: usize,
        workflow_type: &'a str,
    ) -> Self {
        let ingested = i64::try_from(ingested).unwrap_or(i64::MAX);
        Self {
            policy,
            base,
            counted_below: base.next_seq.saturating_add(ingested),
            workflow_type,
        }
    }

    /// The check of a write that appends its own events outside a decision.
    ///
    /// The byte cap counts each row after `base`. An update and an external
    /// result use it, so the stored rows that they append count in full.
    #[must_use]
    pub const fn appending(
        policy: WorkflowHistoryPolicy,
        base: StoredMark,
        workflow_type: &'a str,
    ) -> Self {
        Self {
            policy,
            base,
            counted_below: i64::MAX,
            workflow_type,
        }
    }

    /// The check of a write whose new rows do not count toward the byte cap.
    ///
    /// The byte cap reads `base` alone. A cancel seal with no cycle batch
    /// uses it. The event cap still counts the new rows.
    #[must_use]
    pub const fn stored(
        policy: WorkflowHistoryPolicy,
        base: StoredMark,
        workflow_type: &'a str,
    ) -> Self {
        Self {
            policy,
            base,
            counted_below: base.next_seq,
            workflow_type,
        }
    }

    /// This check with the caps of `policy`.
    #[must_use]
    pub const fn with_policy(self, policy: WorkflowHistoryPolicy) -> Self {
        Self { policy, ..self }
    }

    /// The cap reached once the events of this write are in `conn`, if any.
    ///
    /// Call it inside the transaction of the write, after its appends and
    /// before its terminal event. The count and the bytes are then exact.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the stored rows cannot be read.
    pub fn reached(
        &self,
        conn: &Connection,
        exec: ExecutionId,
    ) -> SqliteResult<Option<HistoryCapReason>> {
        self.reached_with(conn, exec, 0)
    }

    /// As [`reached`](Self::reached), with `extra` events that the decision
    /// writes after its terminal event. The parent-close cascade writes such
    /// events. Postgres counts them in the same check.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the stored rows cannot be read.
    pub fn reached_with(
        &self,
        conn: &Connection,
        exec: ExecutionId,
        extra: u64,
    ) -> SqliteResult<Option<HistoryCapReason>> {
        Ok(self
            .room(conn, exec)?
            .reached_after(extra, self.workflow_type))
    }

    /// The count and the bytes that this check reads in `conn` now, with
    /// its caps.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the stored rows cannot be read.
    pub fn room(&self, conn: &Connection, exec: ExecutionId) -> SqliteResult<CapRoom> {
        let (next_seq, added) =
            store::stored_tail(conn, exec, self.base.next_seq, self.counted_below)?;
        Ok(CapRoom {
            event_cap: self.policy.event_hard_cap(),
            byte_cap: self.policy.byte_hard_cap(),
            count: u64::try_from(next_seq).unwrap_or(0),
            bytes: self.base.bytes.saturating_add(added),
        })
    }
}

/// What one [`CapCheck`] reads: its caps, the stored event count and the
/// stored bytes that count toward the byte cap.
///
/// The driver of a remote decision freezes it into the admission of a
/// local body. Another writer can append to the history after the freeze,
/// so the room can shrink. A decider of this build therefore runs one
/// attempt for each decision, and the settle checks the stored history. A
/// decider of an older build stops at the attempt that reaches this room,
/// with [`Self::reached_after`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapRoom {
    /// The event cap. `None` is unlimited.
    pub event_cap: Option<u64>,
    /// The byte cap. `None` is unlimited.
    pub byte_cap: Option<u64>,
    /// The stored event count.
    pub count: u64,
    /// The stored bytes that count toward the byte cap.
    pub bytes: u64,
}

impl CapRoom {
    /// The cap reached once `extra` more events are stored, if any. An
    /// event of a decision adds no counted bytes, so `extra` adds only to
    /// the count.
    #[must_use]
    pub fn reached_after(&self, extra: u64, workflow_type: &str) -> Option<HistoryCapReason> {
        breach_of(
            (self.event_cap, self.byte_cap),
            self.count.saturating_add(extra),
            self.bytes,
            workflow_type,
        )
    }
}

/// The cap that `count` events or `bytes` stored bytes reach, if any.
///
/// The event cap is checked first, as on Postgres. A cap of `None` is
/// unlimited.
#[must_use]
pub fn breach(
    policy: WorkflowHistoryPolicy,
    count: u64,
    bytes: u64,
    workflow_type: &str,
) -> Option<HistoryCapReason> {
    breach_of(
        (policy.event_hard_cap(), policy.byte_hard_cap()),
        count,
        bytes,
        workflow_type,
    )
}

/// The cap of `(event_cap, byte_cap)` that `count` events or `bytes` stored
/// bytes reach, if any. See [`breach`].
fn breach_of(
    (event_cap, byte_cap): (Option<u64>, Option<u64>),
    count: u64,
    bytes: u64,
    workflow_type: &str,
) -> Option<HistoryCapReason> {
    if let Some(cap) = event_cap
        && count >= cap
    {
        return Some(HistoryCapReason::HistoryCapExceeded {
            count,
            cap,
            workflow_type: workflow_type.to_string(),
        });
    }
    if let Some(cap) = byte_cap
        && bytes >= cap
    {
        return Some(HistoryCapReason::HistoryBytesCapExceeded {
            bytes,
            cap,
            workflow_type: workflow_type.to_string(),
        });
    }
    None
}

#[cfg(test)]
mod tests {
    use autumn_harvest::WorkflowHistoryPolicy;

    use super::{HistoryCapReason, breach};

    fn policy(events: u64, bytes: u64) -> WorkflowHistoryPolicy {
        WorkflowHistoryPolicy::default()
            .with_event_hard_cap(events)
            .with_byte_hard_cap(bytes)
    }

    #[test]
    fn a_count_below_both_caps_is_no_breach() {
        assert_eq!(breach(policy(10, 100), 9, 99, "wf"), None);
    }

    #[test]
    fn a_count_at_the_event_cap_is_a_breach() {
        assert_eq!(
            breach(policy(10, 100), 10, 0, "wf"),
            Some(HistoryCapReason::HistoryCapExceeded {
                count: 10,
                cap: 10,
                workflow_type: "wf".into(),
            })
        );
    }

    #[test]
    fn bytes_at_the_byte_cap_are_a_breach() {
        assert_eq!(
            breach(policy(10, 100), 0, 100, "wf"),
            Some(HistoryCapReason::HistoryBytesCapExceeded {
                bytes: 100,
                cap: 100,
                workflow_type: "wf".into(),
            })
        );
    }

    #[test]
    fn the_event_cap_wins_when_both_are_reached() {
        let reason = breach(policy(10, 100), 10, 100, "wf").unwrap();
        assert_eq!(reason.type_tag(), "HistoryCapExceeded");
    }

    #[test]
    fn an_unlimited_cap_is_never_reached() {
        let unlimited = WorkflowHistoryPolicy::default()
            .without_event_hard_cap()
            .without_byte_hard_cap();
        assert_eq!(breach(unlimited, u64::MAX, u64::MAX, "wf"), None);
    }
}
