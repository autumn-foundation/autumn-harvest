//! The copied relations and the history fingerprints.

use crate::replay::HistoryMatcher;
use sha2::{Digest, Sha256};

/// Relations copied verbatim to the target shard, in insert order.
///
/// Parents first. `harvest_events` is copied separately because its `id` is a
/// shard-local `BIGSERIAL` that must **not** be carried across.
///
/// Named here, not inline, so the schema-parity guard and the copy walk the
/// same list. A relation added to one and not the other is then impossible
/// at compile time, not a silent data loss.
///
/// `harvest_workflow_log_counts` is not in the list. Triggers derive it from
/// the copied log lines on the target, so a copy would count them twice.
pub const COPIED_RELATIONS: &[&str] = &[
    "harvest_workflow_executions",
    "harvest_timers",
    "harvest_signals",
    "harvest_payload_refs",
    "harvest_workflow_logs",
    "harvest_llm_ledger",
    "harvest_stream_chunks",
];

/// Relations whose schemas must match between source and target before a
/// migration may start.
///
/// A superset of [`COPIED_RELATIONS`]. It also carries `harvest_events`
/// (copied with an explicit column list) and `harvest_task_queue`. The parked
/// task row is restored on the target **at activation**. That is *past* the
/// cutover, where there is nothing left to abort. A column mismatch found
/// there would leave the run `RUNNING` on the target with no task row on
/// either shard. So `harvest_task_queue` is checked here, before the seal,
/// although it is not part of the staged copy.
pub const SCHEMA_PARITY_RELATIONS: &[&str] = &[
    "harvest_workflow_executions",
    "harvest_events",
    "harvest_timers",
    "harvest_signals",
    "harvest_payload_refs",
    "harvest_workflow_logs",
    "harvest_llm_ledger",
    "harvest_stream_chunks",
    "harvest_task_queue",
];

/// The columns copied out of `harvest_events`.
///
/// Deliberately *not* `SELECT *`. `id` is a shard-local `BIGSERIAL`. `cohort`
/// (issue #958 partitioning) is the row's append instant on *this* shard. So
/// the target's own defaults re-derive both. Everything that is part of the
/// history's meaning is carried byte-for-byte: `event_id`, `event_type`,
/// `event_data`, `timestamp`.
pub const COPIED_EVENT_COLUMNS: &[&str] = &[
    "workflow_exec_id",
    "event_id",
    "event_type",
    "event_data",
    "timestamp",
];

/// A `WorkflowReplayer`-grade fingerprint of the state a history replays to.
///
/// Two histories with the same fingerprint agree on every decoded event.
/// They *also* agree on the next-command state the replay cursor reaches
/// after it consumes them. That state has four parts:
///
/// - the terminal-failure frontier;
/// - whether unconsumed non-lifecycle history remains;
/// - which signals are still unconsumed, and at what multiplicity;
/// - which update handlers are still unfinished.
///
/// That state decides the next command of the workflow. It is what "replays
/// to the identical next-command state" means.
///
/// Hashed, not compared structurally, so the migration row can store it and
/// an operator can see it. Verification says *that* it passed, and also
/// *what* it agreed on.
#[must_use]
pub fn history_fingerprint(events: &[crate::event::WorkflowEvent]) -> String {
    let mut hasher = Sha256::new();

    // 1. The decoded events themselves, in order. `canonical` is one buffer,
    // reused across every event. `serde_json::to_writer` emits the same
    // bytes as `serde_json::to_string`, so the hash is unchanged. The reuse
    // only saves one allocation per event of the history.
    let mut canonical = Vec::new();
    for event in events {
        canonical.clear();
        if let Err(e) = serde_json::to_writer(&mut canonical, event) {
            canonical.clear();
            canonical.extend_from_slice(format!("<unserializable event: {e}>").as_bytes());
        }
        hasher.update(&canonical);
        hasher.update([0u8]);
    }

    // 2. The replay cursor's own reading of that history — the state that
    //    decides what command the workflow issues next. Every accessor here
    //    is end-anchored or whole-history, so nothing depends on how far a
    //    cursor happened to be driven.
    let matcher = HistoryMatcher::new(events.to_vec());
    hasher.update(b"|cursor|");
    hasher.update(matcher.event_count().to_be_bytes());
    hasher.update(
        HistoryMatcher::terminal_failure_tail_start(events)
            .map_or(u64::MAX, |index| u64::try_from(index).unwrap_or(u64::MAX))
            .to_be_bytes(),
    );
    hasher.update([u8::from(matcher.has_non_lifecycle_unconsumed())]);
    let mut unfinished = matcher.unfinished_update_handlers_at_end();
    hasher.update([u8::from(unfinished.is_empty())]);
    for (name, count) in matcher.unconsumed_signals_by_name() {
        hasher.update(name.as_bytes());
        hasher.update(b"=");
        hasher.update(count.to_be_bytes());
        hasher.update([0u8]);
    }
    // Independent replay cursors can enumerate the same HashSet in different orders.
    unfinished.sort_unstable_by_key(crate::types::UpdateId::as_uuid);
    for update_id in unfinished {
        hasher.update(update_id.to_string().as_bytes());
        hasher.update([0u8]);
    }

    lower_hex(&hasher.finalize())
}

/// Render a digest as lowercase hex, two digits per byte.
fn lower_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Hash the raw, still-encoded `harvest_events` rows a copy verified
/// byte-identical (issue #1317), for the deployments
/// [`verify_target_copy`](crate::shard_rebalance::verify_target_copy) cannot
/// decode.
///
/// Weaker than [`history_fingerprint`]: it says the two stored copies are
/// the same bytes, not that they replay to the same next-command state. It
/// is what remains provable without the application's own codec.
#[must_use]
pub fn raw_history_fingerprint(raw: &serde_json::Value) -> String {
    let mut hasher = Sha256::new();
    let mut canonical = Vec::new();
    if serde_json::to_writer(&mut canonical, raw).is_err() {
        canonical.clear();
        canonical.extend_from_slice(raw.to_string().as_bytes());
    }
    hasher.update(&canonical);
    lower_hex(&hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::history_fingerprint;
    use crate::event::WorkflowEvent;
    use crate::types::UpdateId;

    #[test]
    fn identical_histories_with_unfinished_updates_agree() {
        let events: Vec<_> = (1..=16)
            .rev()
            .map(|id| WorkflowEvent::UpdateAdmitted {
                update_id: UpdateId::from_uuid(uuid::Uuid::from_u128(id)),
                name: "pending".into(),
                input: serde_json::Value::Null,
                timestamp: Default::default(),
            })
            .collect();
        let copy = events.clone();
        assert_eq!(history_fingerprint(&events), history_fingerprint(&copy));
    }
}
