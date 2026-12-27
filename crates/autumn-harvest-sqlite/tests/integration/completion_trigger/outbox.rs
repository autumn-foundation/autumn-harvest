//! The quota outbox of a trigger start, and its relay.
//!
//! These tests mirror the outbox tests of `quota_enforcement_tests.rs` and
//! `run_defaults_start_paths_tests.rs` of the core crate.
//!
//! One writer holds the file, so two tests have no twin here. Each target
//! is on this file, so no row targets a shard with no pool. No peer
//! claims a row, so no backoff stamp meets a concurrent claim.

use std::sync::Arc;

use autumn_harvest::admission_gate::GateScope;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs, is_codec_envelope};
use rusqlite::{OptionalExtension as _, params};

use super::*;

/// The relay batch, as on Postgres.
const CLAIM_BATCH_LIMIT: usize = 50;

/// The backoff of a refused relay, in milliseconds, as on Postgres.
const BACKOFF_MS: i64 = 5_000;

/// One outbox row that the tests write.
struct Row {
    id: String,
    source: ExecutionId,
    trigger: Uuid,
    workflow_id: String,
}

impl Fixture {
    /// Write one outbox row for `target`, as a deferred start writes it.
    fn insert_outbox(&self, target: &str, input: &Value, created_at_us: i64) -> Row {
        let row = Row {
            id: Uuid::new_v4().to_string(),
            source: ExecutionId::new(),
            trigger: Uuid::new_v4(),
            workflow_id: format!("target-{}", Uuid::new_v4().simple()),
        };
        self.raw()
            .execute(
                "INSERT INTO harvest_completion_trigger_outbox (id, source_exec_id, trigger_id, \
                   target_shard, target_workflow_name, target_workflow_id, target_input, \
                   priority, max_workflow_input_bytes, created_at_us) \
                 VALUES (?1, ?2, ?3, 0, ?4, ?5, ?6, '\"normal\"', 1000000, ?7)",
                params![
                    row.id,
                    row.source.to_string(),
                    row.trigger.to_string(),
                    target,
                    row.workflow_id,
                    input.to_string(),
                    created_at_us
                ],
            )
            .unwrap();
        row
    }

    /// Write the fires row of a deferred start, as its evaluation does.
    fn insert_pending_fire(&self, row: &Row, target: &str) {
        self.raw()
            .execute(
                "INSERT INTO harvest_completion_trigger_fires (source_exec_id, trigger_id, \
                   fired_at_us, target_shard, target_workflow_name) VALUES (?1, ?2, 0, 0, ?3)",
                params![row.source.to_string(), row.trigger.to_string(), target],
            )
            .unwrap();
    }

    /// Set the backoff of an outbox row, in epoch milliseconds.
    fn set_next_attempt_at(&self, id: &str, at: i64) {
        self.raw()
            .execute(
                "UPDATE harvest_completion_trigger_outbox SET next_attempt_at = ?2 WHERE id = ?1",
                params![id, at],
            )
            .unwrap();
    }

    /// The backoff of the stored outbox row `id`.
    fn next_attempt_at(&self, id: &str) -> Option<i64> {
        self.raw()
            .query_row(
                "SELECT next_attempt_at FROM harvest_completion_trigger_outbox WHERE id = ?1",
                [id],
                |r| r.get(0),
            )
            .unwrap()
    }

    fn outbox_exists(&self, id: &str) -> bool {
        self.raw()
            .query_row(
                "SELECT COUNT(*) FROM harvest_completion_trigger_outbox WHERE id = ?1",
                [id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
            > 0
    }

    /// The outbox rows of `source`, as `(target_input, tenant)`.
    fn outbox_of(&self, source: ExecutionId) -> Vec<(String, Option<String>)> {
        let conn = self.raw();
        let mut stmt = conn
            .prepare(
                "SELECT target_input, tenant FROM harvest_completion_trigger_outbox \
                 WHERE source_exec_id = ?1",
            )
            .unwrap();
        stmt.query_map([source.to_string()], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// The run of the workflow id `id`, if one started.
    fn run_of(&self, id: &str) -> Option<ExecutionId> {
        self.raw()
            .query_row(
                "SELECT exec_id FROM harvest_executions WHERE workflow_id = ?1",
                [id],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .unwrap()
            .map(|exec| exec.parse().unwrap())
    }

    /// A running `ct_quota_target` of the tenant `acme`, so its one slot
    /// is full.
    async fn blocker(&mut self) -> ExecutionId {
        self.run("ct_quota_target", json!({ "tenant": "acme" }))
            .await
            .0
    }

    async fn pass(&mut self) {
        self.rt.poll_once().await.unwrap();
    }
}

/// The epoch microseconds of `T0` minus one hour, plus `secs` seconds.
fn created(secs: usize) -> i64 {
    (T0 - 3_600_000) * 1000 + i64::try_from(secs).unwrap() * 1_000_000
}

/// A codec that flips each byte, so a stored value is not its plaintext.
#[derive(Debug)]
struct XorCodec;

impl PayloadCodec for XorCodec {
    fn codec_id(&self) -> &'static str {
        "xor"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(raw.iter().map(|b| b ^ 0x5a).collect())
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(encoded.iter().map(|b| b ^ 0x5a).collect())
    }
}

fn column_codecs() -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    codecs.register_key("k1", Arc::new(XorCodec)).unwrap();
    codecs.set_active_key("k1").unwrap();
    codecs.set_column_encoding(true);
    codecs
}

/// Mirrors `completion_trigger_defers_to_outbox_when_target_quota_exceeded`.
///
/// The quota of the target is full. The source still ends, and its start
/// waits in the outbox with the encoded input and the source tenant. A
/// later pass starts the target once the quota frees.
#[tokio::test]
async fn a_full_target_quota_defers_the_start_to_the_outbox() {
    let mut f = Fixture::new();
    f.rt.set_payload_codecs(column_codecs()).unwrap();
    let trigger = f.trigger(
        "ct_source",
        "ct_quota_target",
        COMPLETED,
        InputMapping::Static(json!({ "tenant": "acme" })),
    );
    let blocker = f.blocker().await;

    let source =
        f.rt.start_workflow_with_options(
            "ct_source",
            json!({}),
            StartOptions {
                tenant: Some("t1".to_string()),
                ..StartOptions::new()
            },
        )
        .unwrap()
        .exec_id;
    let state = f.rt.run_until_blocked(source).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let rows = f.outbox_of(source);
    assert_eq!(rows.len(), 1, "the start waits in the outbox");
    assert_ne!(
        serde_json::from_str::<Value>(&rows[0].0).unwrap(),
        json!({ "tenant": "acme" }),
        "the row holds the encoded input"
    );
    assert_eq!(rows[0].1.as_deref(), Some("t1"), "the row keeps the tenant");
    assert_eq!(f.runs_of("ct_quota_target"), 1, "only the blocker runs");
    assert_eq!(
        f.fire(trigger, source),
        Some((None, Some("ct_quota_target".to_string())))
    );
    assert_eq!(
        f.metrics.take_fires(),
        vec![(trigger.to_string(), "started".to_string())]
    );

    f.rt.cancel(blocker, "free the slot").unwrap();
    f.rt.run_until_blocked(blocker).await.unwrap();
    f.pass().await;

    let target = f.target(trigger, source).expect("the relay starts it");
    // Column encoding is on, so the target input holds an envelope, as on
    // Postgres. It decodes to the mapped input.
    assert!(is_codec_envelope(&target.input), "{}", target.input);
    assert_eq!(
        column_codecs().decode_column(&target.input).unwrap(),
        json!({ "tenant": "acme" })
    );
    assert_eq!(target.tenant.as_deref(), Some("t1"));
    assert_eq!(target.start_source.as_deref(), Some("completion_trigger"));
    assert_eq!(target.start_source_ref, Some(source.to_string()));
    let quota_key: Option<String> = f
        .raw()
        .query_row(
            "SELECT quota_key FROM harvest_executions WHERE exec_id = ?1",
            [target.exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(quota_key.as_deref(), Some("acme"));
    assert!(f.outbox_of(source).is_empty(), "the relay consumes the row");
    assert_eq!(
        f.metrics.take_bypassed(),
        vec!["completion_trigger_outbox".to_string()]
    );
    f.rt.send_signal(target.exec, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(target.exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    f.assert_replays(source).await;
    f.assert_replays(target.exec).await;
    f.assert_replays(blocker).await;
}

/// Mirrors `quota_blocked_outbox_row_gets_backoff_and_does_not_starve_a_sibling_row`.
#[tokio::test]
async fn a_quota_blocked_row_backs_off_and_does_not_starve_a_sibling() {
    let mut f = Fixture::new();
    let blocker = f.blocker().await;
    let held: Vec<Row> = (0..CLAIM_BATCH_LIMIT + 10)
        .map(|i| f.insert_outbox("ct_quota_target", &json!({ "tenant": "acme" }), created(i)))
        .collect();
    let free = f.insert_outbox(
        "ct_other_target",
        &json!({}),
        created(CLAIM_BATCH_LIMIT + 10),
    );

    f.pass().await;
    assert!(
        f.outbox_exists(&free.id),
        "the first batch misses the free row"
    );
    let first = f.next_attempt_at(&held[0].id);
    assert_eq!(first, Some(T0 + BACKOFF_MS), "a block stamps the backoff");

    f.pass().await;
    assert!(!f.outbox_exists(&free.id), "the second pass reaches it");
    assert!(f.run_of(&free.workflow_id).is_some());
    assert_eq!(
        f.next_attempt_at(&held[0].id),
        first,
        "a row in its backoff is not claimed again"
    );

    f.rt.cancel(blocker, "free the slot").unwrap();
    f.rt.run_until_blocked(blocker).await.unwrap();
    f.set_next_attempt_at(&held[0].id, T0 - 1_000);
    f.pass().await;
    assert!(!f.outbox_exists(&held[0].id), "a due row is delivered");
    assert!(f.run_of(&held[0].workflow_id).is_some());
}

/// A refused trigger start counts once on `harvest.quota.rejected`, under
/// the target type. Each refused relay counts once more, as each Postgres
/// relay start does. The delivered relay counts nothing.
#[tokio::test]
async fn a_refused_trigger_start_counts_on_the_quota_metric() {
    let mut f = Fixture::new();
    f.trigger(
        "ct_source",
        "ct_quota_target",
        COMPLETED,
        InputMapping::Static(json!({ "tenant": "acme" })),
    );
    let blocker = f.blocker().await;
    assert_eq!(f.metrics.take_rejected(), Vec::new());

    let (source, _) = f.run("ct_source", json!({})).await;
    let target_rejected = vec![(
        "ct_quota_target".to_string(),
        "active_executions".to_string(),
    )];
    assert_eq!(
        f.outbox_of(source).len(),
        1,
        "the start waits in the outbox"
    );
    assert_eq!(f.metrics.take_rejected(), target_rejected);

    f.clock.store(T0 + BACKOFF_MS, Ordering::SeqCst);
    f.pass().await;
    assert_eq!(f.outbox_of(source).len(), 1, "the relay is refused too");
    assert_eq!(f.metrics.take_rejected(), target_rejected);

    f.rt.cancel(blocker, "free the slot").unwrap();
    f.rt.run_until_blocked(blocker).await.unwrap();
    f.clock.store(T0 + 2 * BACKOFF_MS, Ordering::SeqCst);
    f.pass().await;
    assert!(f.outbox_of(source).is_empty(), "the relay starts it");
    assert_eq!(f.metrics.take_rejected(), Vec::new());
}

/// Mirrors `quota_blocked_outbox_backoff_lands_on_the_database_clock`. The
/// backoff counts from the runtime clock, the one clock of the file.
#[tokio::test]
async fn a_quota_blocked_backoff_lands_on_the_runtime_clock() {
    let mut f = Fixture::new();
    f.blocker().await;
    f.clock.store(T0 + 42_000, Ordering::SeqCst);
    let row = f.insert_outbox("ct_quota_target", &json!({ "tenant": "acme" }), created(0));

    f.pass().await;
    assert_eq!(f.next_attempt_at(&row.id), Some(T0 + 42_000 + BACKOFF_MS));
}

/// Mirrors `quota_blocked_outbox_never_attempted_rows_outrank_expired_quota_retries`.
#[tokio::test]
async fn a_never_attempted_row_outranks_expired_retries() {
    let mut f = Fixture::new();
    f.blocker().await;
    let expired = T0 - 1_000;
    let retries: Vec<Row> = (0..CLAIM_BATCH_LIMIT + 10)
        .map(|i| {
            let row = f.insert_outbox(
                "ct_quota_target",
                &json!({ "tenant": "acme" }),
                created(i + 3600),
            );
            f.set_next_attempt_at(&row.id, expired);
            row
        })
        .collect();
    let fresh = f.insert_outbox("ct_other_target", &json!({}), created(0));

    f.pass().await;
    assert!(!f.outbox_exists(&fresh.id), "the fresh row wins a slot");
    for row in retries.iter().take(5) {
        assert!(
            f.next_attempt_at(&row.id).is_some_and(|at| at > expired),
            "a retry in the rest of the batch is stamped again"
        );
    }
}

/// Mirrors `quota_blocked_outbox_retry_row_is_not_starved_by_a_flood_of_fresh_rows`.
#[tokio::test]
async fn a_retry_row_is_not_starved_by_a_flood_of_fresh_rows() {
    let mut f = Fixture::new();
    for i in 0..55 {
        f.insert_outbox("ct_other_target", &json!({}), created(i));
    }
    let retry = f.insert_outbox("ct_other_target", &json!({}), created(100));
    f.set_next_attempt_at(&retry.id, T0 - 1_000);

    f.pass().await;
    assert!(
        !f.outbox_exists(&retry.id),
        "the reserved retry slots take the row"
    );
}

/// Mirrors `quota_blocked_outbox_backfills_unused_retry_capacity_with_fresh_rows`.
#[tokio::test]
async fn unused_retry_slots_go_to_fresh_rows() {
    let mut f = Fixture::new();
    let rows: Vec<Row> = (0..45)
        .map(|i| f.insert_outbox("ct_other_target", &json!({}), created(i)))
        .collect();

    f.pass().await;
    for row in &rows {
        assert!(!f.outbox_exists(&row.id), "one pass delivers all 45 rows");
    }
}

/// A row whose target already runs is a delivery. The relay drops the row
/// and starts nothing, as the Postgres relay does.
#[tokio::test]
async fn a_row_whose_target_exists_is_delivered() {
    let mut f = Fixture::new();
    let row = f.insert_outbox("ct_other_target", &json!({}), created(0));
    let existing =
        f.rt.start_workflow_with_options(
            "ct_other_target",
            json!({}),
            StartOptions::new().workflow_id(row.workflow_id.clone()),
        )
        .unwrap()
        .exec_id;

    f.pass().await;
    assert!(!f.outbox_exists(&row.id));
    assert_eq!(f.runs_of("ct_other_target"), 1);
    assert_eq!(f.run_of(&row.workflow_id), Some(existing));
    assert_eq!(
        f.metrics.take_bypassed(),
        vec!["completion_trigger_outbox".to_string()]
    );
}

/// A gate blocks a relayed start. The relay drops the row and marks the
/// fires row `admission_blocked`, as the Postgres relay does.
#[tokio::test]
async fn a_gate_blocks_a_relayed_start() {
    let mut f = Fixture::new();
    let row = f.insert_outbox("ct_other_target", &json!({}), created(0));
    f.insert_pending_fire(&row, "ct_other_target");
    f.rt.create_admission_gate(&GateScope::Fleet, "relay-incident", None, "ops", None)
        .unwrap();

    f.pass().await;
    assert!(!f.outbox_exists(&row.id));
    assert!(f.run_of(&row.workflow_id).is_none());
    assert_eq!(
        f.fire(row.trigger, row.source),
        Some((
            Some("admission_blocked".to_string()),
            Some("ct_other_target".to_string())
        ))
    );
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("fleet".to_string(), "relay-incident".to_string())]
    );
    assert_eq!(f.metrics.take_bypassed(), Vec::<String>::new());
}

/// A gate store that stops answering keeps the gates of its last read. So
/// a gate of the control file still blocks a relayed start, as the cached
/// gates of a fail-closed Postgres cache block the Postgres relay.
#[tokio::test]
async fn an_unread_gate_store_blocks_a_relayed_start_with_its_last_gates() {
    let mut f = Fixture::new();
    let control_path = f.path.with_file_name("control.db");
    let mut control = SqliteRuntime::open(&control_path).unwrap();
    control
        .create_admission_gate(&GateScope::Fleet, "relay-incident", None, "ops", None)
        .unwrap();
    f.rt.set_gate_store(Some(Arc::new(autumn_harvest_sqlite::FileGateStore::new(
        &control_path,
    ))));
    // The refusal reads the store, so the store keeps the gate.
    assert!(f.rt.start_workflow("ct_other_target", json!({})).is_err());
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("fleet".to_string(), "relay-incident".to_string())]
    );
    let row = f.insert_outbox("ct_other_target", &json!({}), created(0));
    f.insert_pending_fire(&row, "ct_other_target");

    break_gate_store(&control_path);
    f.pass().await;
    assert!(!f.outbox_exists(&row.id));
    assert!(f.run_of(&row.workflow_id).is_none(), "the last read blocks");
    assert_eq!(
        f.fire(row.trigger, row.source),
        Some((
            Some("admission_blocked".to_string()),
            Some("ct_other_target".to_string())
        ))
    );
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("fleet".to_string(), "relay-incident".to_string())]
    );
}

/// Mirrors `immediate_outbox_relay_blocks_on_real_queue_gate`. The row has
/// no queue, so the relay resolves the queue of a schedule of the target
/// type. A gate on that queue blocks the start. The relay drops the row,
/// marks the fires row and counts the block once.
#[tokio::test]
async fn the_relay_blocks_on_a_gate_of_the_real_queue() {
    let mut f = Fixture::new();
    let schedule = WorkflowSchedule::new("ct_other_target", Schedule::Interval(HOUR))
        .with_queue_name("real-q");
    f.rt.upsert_schedule(&schedule).unwrap();
    let row = f.insert_outbox("ct_other_target", &json!({}), created(0));
    f.insert_pending_fire(&row, "ct_other_target");
    f.rt.create_admission_gate(
        &GateScope::Queue("real-q".to_string()),
        "real-q incident",
        None,
        "ops",
        None,
    )
    .unwrap();

    f.pass().await;
    assert!(!f.outbox_exists(&row.id), "the relay drops the row");
    assert!(f.run_of(&row.workflow_id).is_none(), "no target starts");
    assert_eq!(
        f.fire(row.trigger, row.source),
        Some((
            Some("admission_blocked".to_string()),
            Some("ct_other_target".to_string())
        ))
    );
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("queue".to_string(), "real-q incident".to_string())]
    );
    assert_eq!(f.metrics.take_bypassed(), Vec::<String>::new());
}

/// The relay twin of a slot file. The row has no queue, and the schedule
/// of the target type lives in the file of the default slot. The relay
/// reads its queue there, as the Postgres relay reads the default shard. A
/// gate on that queue blocks the start.
#[tokio::test]
async fn the_relay_of_a_slot_file_reads_the_queue_of_the_default_slot() {
    let mut f = Fixture::new();
    let schedule = WorkflowSchedule::new("ct_other_target", Schedule::Interval(HOUR))
        .with_queue_name("real-q");
    f.in_slot_fleet(&schedule);
    let row = f.insert_outbox("ct_other_target", &json!({}), created(0));
    f.insert_pending_fire(&row, "ct_other_target");
    f.rt.create_admission_gate(
        &GateScope::Queue("real-q".to_string()),
        "real-q incident",
        None,
        "ops",
        None,
    )
    .unwrap();

    f.pass().await;
    assert!(!f.outbox_exists(&row.id), "the relay drops the row");
    assert!(f.run_of(&row.workflow_id).is_none(), "no target starts");
    assert_eq!(
        f.fire(row.trigger, row.source),
        Some((
            Some("admission_blocked".to_string()),
            Some("ct_other_target".to_string())
        ))
    );
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("queue".to_string(), "real-q incident".to_string())]
    );
}

/// A deferred start keeps the queue of its trigger. The relay starts the
/// target on that queue, as the Postgres outbox row and relay do.
#[tokio::test]
async fn a_deferred_start_keeps_the_queue_of_its_trigger() {
    let mut f = Fixture::new();
    let mut trigger = CompletionTrigger::new("ct_source", "ct_quota_target");
    trigger.input_mapping = InputMapping::Static(json!({ "tenant": "acme" }));
    trigger.queue_name = Some("billing".to_string());
    let trigger = f.put(&trigger);
    let blocker = f.blocker().await;
    let (source, _) = f.run("ct_source", json!({})).await;
    let queued: Option<String> = f
        .raw()
        .query_row(
            "SELECT queue_name FROM harvest_completion_trigger_outbox WHERE source_exec_id = ?1",
            [source.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        queued.as_deref(),
        Some("billing"),
        "the row keeps the queue"
    );

    f.rt.cancel(blocker, "free the slot").unwrap();
    f.rt.run_until_blocked(blocker).await.unwrap();
    f.pass().await;
    let target = f.target(trigger, source).expect("the relay starts it");
    assert_eq!(f.queue_of(target.exec), "billing");
}

/// An oversized relayed input never fits. The relay drops the row and
/// marks the fires row `payload_too_large`, as the Postgres relay does.
#[tokio::test]
async fn an_oversized_relayed_input_records_payload_too_large() {
    let mut f = Fixture::new();
    let row = f.insert_outbox(
        "ct_other_target",
        &json!({ "pad": "x".repeat(64) }),
        created(0),
    );
    f.insert_pending_fire(&row, "ct_other_target");
    f.raw()
        .execute(
            "UPDATE harvest_completion_trigger_outbox SET max_workflow_input_bytes = 16 \
             WHERE id = ?1",
            [&row.id],
        )
        .unwrap();

    f.pass().await;
    assert!(!f.outbox_exists(&row.id));
    assert!(f.run_of(&row.workflow_id).is_none());
    assert_eq!(
        f.fire(row.trigger, row.source),
        Some((
            Some("payload_too_large".to_string()),
            Some("ct_other_target".to_string())
        ))
    );
}

/// Mirrors `the_outbox_sweep_start_takes_the_overrides_and_the_ceiling`.
#[tokio::test]
async fn the_outbox_relay_start_takes_the_overrides_and_the_ceiling() {
    let mut f = Fixture::with_ceilings(RunCeilings {
        max_workflow_chain_timeout: Some(5 * HOUR),
        ..RunCeilings::default()
    });
    f.set_override(
        "ct_target",
        RunDefaultPatch {
            execution_timeout: Some(Some(3 * HOUR)),
            chain_execution_timeout: Some(Some(20 * HOUR)),
            ..RunDefaultPatch::default()
        },
    );
    let row = f.insert_outbox("ct_target", &json!({}), created(0));

    f.pass().await;
    let exec = f.run_of(&row.workflow_id).expect("the relay starts it");
    let (timeout, chain): (Option<i64>, Option<i64>) = f
        .raw()
        .query_row(
            "SELECT execution_timeout_ms, chain_execution_timeout_ms FROM harvest_executions \
             WHERE exec_id = ?1",
            [exec.to_string()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(timeout, millis(3 * HOUR));
    assert_eq!(
        chain,
        millis(5 * HOUR),
        "the fleet ceiling caps the override"
    );
}

// ── Erasure of the source ───────────────────────────────────────────────────

/// The address that the erasure tests store in a source input.
const PII: &str = "alice@example.com";

impl Fixture {
    /// Store a passthrough trigger to `ct_quota_target`, fill its slot, and
    /// run a source whose output carries [`PII`]. The quota defers the
    /// start, so the output waits in the outbox.
    async fn deferred_pii_start(&mut self) -> (Uuid, ExecutionId, ExecutionId) {
        let trigger = self.trigger(
            "ct_source",
            "ct_quota_target",
            COMPLETED,
            InputMapping::Passthrough,
        );
        let blocker = self.blocker().await;
        let (source, state) = self
            .run("ct_source", json!({ "tenant": "acme", "email": PII }))
            .await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        assert_eq!(self.outbox_of(source).len(), 1, "the start waits");
        (trigger, source, blocker)
    }

    /// The number of outbox rows whose stored input holds [`PII`].
    fn outbox_rows_with_pii(&self) -> i64 {
        self.raw()
            .query_row(
                "SELECT COUNT(*) FROM harvest_completion_trigger_outbox \
                 WHERE target_input LIKE '%' || ?1 || '%'",
                [PII],
                |r| r.get(0),
            )
            .unwrap()
    }

    /// The stored input of the outbox row `id`.
    fn outbox_input(&self, id: &str) -> String {
        self.raw()
            .query_row(
                "SELECT target_input FROM harvest_completion_trigger_outbox WHERE id = ?1",
                [id],
                |r| r.get(0),
            )
            .unwrap()
    }
}

/// The fires row of a start that an erasure dropped.
fn source_erased() -> (Option<String>, Option<String>) {
    (
        Some("source_erased".to_string()),
        Some("ct_quota_target".to_string()),
    )
}

/// Mirrors `erase_drops_the_waiting_trigger_start_of_the_run`.
///
/// A full quota keeps the start of the target in the outbox, with a copy
/// of the source output. An erasure of the source deletes that row and
/// marks the fire `source_erased`. A repeat finds no row.
#[tokio::test]
async fn an_erasure_drops_the_waiting_trigger_start_of_the_source() {
    let mut f = Fixture::new();
    let (trigger, source, _blocker) = f.deferred_pii_start().await;

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(outcome.trigger_outbox_rows_deleted, 1, "{outcome:?}");
    assert!(f.outbox_of(source).is_empty(), "the erasure drops the row");
    assert_eq!(f.outbox_rows_with_pii(), 0, "no outbox row keeps the PII");
    assert_eq!(f.fire(trigger, source), Some(source_erased()));

    let again = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();
    assert_eq!(again.trigger_outbox_rows_deleted, 0, "{again:?}");
    assert_eq!(f.fire(trigger, source), Some(source_erased()));
}

/// Mirrors `the_outbox_sweep_starts_no_target_after_an_erasure`.
///
/// The quota frees after the erasure. The relay then finds no row, so it
/// starts no target with the erased output.
#[tokio::test]
async fn the_relay_starts_no_target_after_the_source_is_erased() {
    let mut f = Fixture::new();
    let (trigger, source, blocker) = f.deferred_pii_start().await;
    f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    f.rt.cancel(blocker, "free the slot").unwrap();
    f.rt.run_until_blocked(blocker).await.unwrap();
    f.pass().await;

    assert!(
        f.target(trigger, source).is_none(),
        "the relay starts no target from the erased output"
    );
    assert_eq!(f.runs_of("ct_quota_target"), 1, "only the blocker ran");
    assert_eq!(f.metrics.take_bypassed(), Vec::<String>::new());
    assert_eq!(f.fire(trigger, source), Some(source_erased()));
}

/// Mirrors `erase_keeps_the_waiting_trigger_start_of_another_run`.
///
/// An erasure deletes only the rows of its own source. The waiting start
/// of another run keeps its stored input and its pending fire.
#[tokio::test]
async fn an_erasure_keeps_the_waiting_trigger_start_of_another_run() {
    let mut f = Fixture::new();
    let other = f.insert_outbox(
        "ct_quota_target",
        &json!({ "tenant": "acme", "email": PII }),
        created(0),
    );
    f.insert_pending_fire(&other, "ct_quota_target");
    let stored = f.outbox_input(&other.id);
    let (source, state) = f.run("ct_source", json!({ "email": PII })).await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(outcome.trigger_outbox_rows_deleted, 0, "{outcome:?}");
    assert!(f.outbox_exists(&other.id), "another run keeps its row");
    assert_eq!(f.outbox_input(&other.id), stored, "its input is unchanged");
    assert_eq!(
        f.fire(other.trigger, other.source),
        Some((None, Some("ct_quota_target".to_string())))
    );
}

/// Mirrors `erase_with_no_waiting_trigger_start_reports_none`.
///
/// The target starts inline, so no start waits. The erasure deletes no
/// row and leaves the fire as it is. The target is still live, so the
/// cascade skips it and the target keeps its input.
#[tokio::test]
async fn an_erasure_with_no_waiting_trigger_start_reports_none() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let (source, state) = f.run("ct_source", json!({ "email": PII })).await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(outcome.trigger_outbox_rows_deleted, 0, "{outcome:?}");
    assert!(outcome.events_scrubbed > 0, "{outcome:?}");
    assert!(outcome.execution_row_scrubbed, "{outcome:?}");
    assert_eq!(outcome.dead_letters_scrubbed, 0, "{outcome:?}");
    assert_eq!(
        f.fire(trigger, source),
        Some((None, Some("ct_target".to_string()))),
        "a delivered fire is not relabelled"
    );
    let target = f
        .target(trigger, source)
        .expect("the target started inline");
    assert_eq!(
        target.input,
        json!({ "email": PII }),
        "a live target is skipped"
    );
    assert_eq!(
        serde_json::to_value(&outcome.skipped_trigger_targets).unwrap(),
        json!([{
            "trigger_id": trigger.to_string(),
            "execution_id": target.exec.to_string(),
            "state": "RUNNING",
        }]),
        "{outcome:?}"
    );
    assert!(
        matches!(
            f.rt.erase_workflow_payloads(ExecutionId::new(), "gdpr"),
            Err(autumn_harvest_sqlite::SqliteError::ExecutionNotFound(_))
        ),
        "an unknown id is still not found"
    );
}

/// Mirrors `a_summary_only_erase_drops_the_waiting_trigger_start`.
///
/// A purge keeps only a summary of the source. It does not delete the
/// outbox row. The erasure takes the summary path and still drops the row.
#[tokio::test]
async fn an_erasure_of_a_purged_source_drops_its_waiting_trigger_start() {
    let mut f = Fixture::new();
    let (trigger, source, _blocker) = f.deferred_pii_start().await;
    let policy = autumn_harvest_sqlite::PurgePolicy::new()
        .max_age(Duration::from_hours(24))
        .summary(autumn_harvest::retention::SummaryPolicy::for_days(30));
    // The close time of a run is on the real clock, as in the retention
    // tests.
    let two_days_on = Timestamp::now() + jiff::SignedDuration::from_hours(48);
    f.rt.purge_with_as_of(two_days_on, &policy).unwrap();
    assert_eq!(
        f.raw()
            .query_row(
                "SELECT COUNT(*) FROM harvest_executions WHERE exec_id = ?1",
                [source.to_string()],
                |r| r.get::<_, i64>(0),
            )
            .unwrap(),
        0,
        "the purge removes the source run"
    );
    assert_eq!(f.outbox_of(source).len(), 1, "the purge keeps the row");

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert!(outcome.summary_scrubbed, "{outcome:?}");
    assert_eq!(outcome.trigger_outbox_rows_deleted, 1, "{outcome:?}");
    assert!(f.outbox_of(source).is_empty(), "the erasure drops the row");
    assert_eq!(f.fire(trigger, source), Some(source_erased()));
}

/// Mirrors `an_erasure_reaches_a_relayed_trigger_target`.
///
/// The quota frees, and the relay starts the target from the outbox row.
/// An erasure of the source after that finds no waiting start. It still
/// reaches the target, which holds a copy of the source output.
#[tokio::test]
async fn an_erasure_reaches_a_relayed_trigger_target() {
    let mut f = Fixture::new();
    let (trigger, source, blocker) = f.deferred_pii_start().await;
    f.rt.cancel(blocker, "free the slot").unwrap();
    f.rt.run_until_blocked(blocker).await.unwrap();
    f.pass().await;
    let target = f
        .target(trigger, source)
        .expect("the relay started the target")
        .exec;
    f.rt.send_signal(target, "go", json!(null)).unwrap();
    let state = f.rt.run_until_blocked(target).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let outcome = f.rt.erase_workflow_payloads(source, "gdpr").unwrap();

    assert_eq!(outcome.trigger_outbox_rows_deleted, 0, "{outcome:?}");
    assert_eq!(
        outcome
            .trigger_targets
            .iter()
            .map(|t| t.outcome.execution_id.clone())
            .collect::<Vec<_>>(),
        vec![target.to_string()],
        "{outcome:?}"
    );
    let input: String = f
        .raw()
        .query_row(
            "SELECT input_json FROM harvest_executions WHERE exec_id = ?1",
            [target.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        !input.contains(PII),
        "the relayed target keeps no PII: {input}"
    );
}

/// A registry with no key: an envelope of [`column_codecs`] does not
/// decode under it.
fn reader_without_the_key() -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    codecs.set_column_encoding(true);
    codecs
}

/// The stored input cell of the run `exec`.
fn input_cell(f: &Fixture, exec: ExecutionId) -> Value {
    let text: String = f
        .raw()
        .query_row(
            "SELECT input_json FROM harvest_executions WHERE exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

/// Mirrors `an_outbox_target_input_is_read_as_plaintext_when_the_relay_starts_the_run`.
/// The relay decodes the stored input once. The run stores it with one
/// envelope layer, and the plaintext is the mapped input.
#[tokio::test]
async fn an_outbox_target_input_is_read_as_plaintext_when_the_relay_starts_the_run() {
    let mut f = Fixture::new();
    let codecs = column_codecs();
    f.rt.set_payload_codecs(codecs.clone()).unwrap();
    let plain = json!({ "ssn": "plain-ssn" });
    let stored = codecs.encode_column(&plain).unwrap();
    let row = f.insert_outbox("ct_other_target", &stored, created(0));

    f.pass().await;
    assert!(!f.outbox_exists(&row.id), "the relay consumes the row");
    let target = f
        .run_of(&row.workflow_id)
        .expect("the relay starts the run");
    let cell = input_cell(&f, target);
    assert!(is_codec_envelope(&cell), "{cell}");
    assert!(!cell.to_string().contains("plain-ssn"), "{cell}");
    assert_eq!(
        codecs.decode_column(&cell).unwrap(),
        plain,
        "one envelope layer over the plaintext"
    );
}

/// Mirrors `an_undecodable_outbox_row_backs_off_and_never_starts_a_run`.
/// A row that does not decode stays and backs off. No run starts on the
/// ciphertext.
#[tokio::test]
async fn an_undecodable_outbox_row_backs_off_and_never_starts_a_run() {
    let mut f = Fixture::new();
    let stored = column_codecs()
        .encode_column(&json!({ "ssn": "plain-ssn" }))
        .unwrap();
    f.rt.set_payload_codecs(reader_without_the_key()).unwrap();
    let row = f.insert_outbox("ct_other_target", &stored, created(0));

    f.pass().await;
    assert!(f.outbox_exists(&row.id), "the row stays");
    assert_eq!(
        f.next_attempt_at(&row.id),
        Some(T0 + BACKOFF_MS),
        "the row backs off on the runtime clock"
    );
    assert_eq!(
        f.run_of(&row.workflow_id),
        None,
        "the target must not start on ciphertext"
    );
    assert_eq!(f.runs_of("ct_other_target"), 0);
}
