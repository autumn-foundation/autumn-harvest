//! The cold load of a workflow task reads the full history once.
//!
//! A cache miss needs the whole history, the stored bytes for the history
//! cap and the next event id for the wake ingest. The ingest needs only the
//! next event id, so a one-row probe gives it. A second full read would
//! double the cost of each cold decision.
//!
//! A counting codec encodes every payload here. A full history load decodes
//! each payload of the run, so the count shows how many full reads ran.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::models::TaskQueueItem;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::queue::{self, EnqueueParams, TaskType};
use autumn_harvest::store;
use autumn_harvest::types::{ActivityExecId, ExecutionId};
use autumn_harvest::worker::load_cold_replay_state_for_test;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use uuid::Uuid;

use crate::integration_e2e::setup_test_database_url_or_env;

const WORKER: &str = "cold-history-read-worker";

/// Completed activities in the seeded run.
const ACTIVITIES: usize = 20;

/// A pass-through codec that counts its decodes.
#[derive(Debug, Default)]
struct CountingCodec(AtomicUsize);

impl PayloadCodec for CountingCodec {
    fn codec_id(&self) -> &'static str {
        "counting"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(raw.to_vec())
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(encoded.to_vec())
    }
}

fn counting_codecs() -> (PayloadCodecs, Arc<CountingCodec>) {
    let codec = Arc::new(CountingCodec::default());
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::clone(&codec) as Arc<dyn PayloadCodec>);
    (codecs, codec)
}

async fn connect() -> (AsyncPgConnection, Option<impl Sized>) {
    let (url, container) = setup_test_database_url_or_env().await;
    let conn = <AsyncPgConnection as AsyncConnection>::establish(&url)
        .await
        .expect("connect");
    (conn, container)
}

/// A running execution with [`ACTIVITIES`] completed activities.
async fn seed_run(conn: &mut AsyncPgConnection, codecs: &PayloadCodecs) -> ExecutionId {
    let exec_id = ExecutionId::new();
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
         (id, workflow_name, workflow_id, shard_id, input, state) \
         VALUES ($1, 'cold_history_read_wf', $2, 0, '{}'::jsonb, 'RUNNING')",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>(format!("wf-cold-read-{}", Uuid::new_v4()))
    .execute(conn)
    .await
    .expect("insert execution");
    let mut events = vec![WorkflowEvent::WorkflowStarted {
        input: serde_json::json!({"order": 7}),
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];
    for step in 0..ACTIVITIES {
        let activity_id = ActivityExecId::new();
        events.push(WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "cold_history_read_activity".to_string(),
            input: serde_json::json!({ "step": step }),
            queue: "cold-history-read".to_string(),
            result_cap: None,
        });
        events.push(WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!({ "done": step }),
        });
    }
    store::append_events_with_codecs(conn, exec_id, &events, 0, codecs)
        .await
        .expect("seed history");
    exec_id
}

/// Claims a workflow task of `exec_id` on a queue of its own.
async fn claim(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> TaskQueueItem {
    let queue_name = format!("cold-history-read-{}", Uuid::new_v4());
    let mut params = EnqueueParams::new(&queue_name, TaskType::Workflow, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id.as_uuid());
    params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue::enqueue(conn, &params).await.expect("enqueue");
    diesel::sql_query(
        "INSERT INTO harvest_workers (worker_id, last_heartbeat_at, max_concurrency, host) \
         VALUES ($1, NOW(), 10, 'localhost') \
         ON CONFLICT (worker_id) DO UPDATE SET last_heartbeat_at = NOW()",
    )
    .bind::<diesel::sql_types::Text, _>(WORKER)
    .execute(conn)
    .await
    .expect("live worker");
    queue::claim_task(
        conn,
        std::slice::from_ref(&queue_name),
        WORKER,
        "",
        None,
        &[],
        &[],
    )
    .await
    .expect("claim")
    .expect("a claimable task")
}

/// The decodes of one full read of the history of `exec_id`.
async fn decodes_of_one_full_read(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    codecs: &PayloadCodecs,
    counter: &CountingCodec,
) -> usize {
    counter.0.store(0, Ordering::SeqCst);
    store::load_history_with_codecs(conn, exec_id, codecs)
        .await
        .expect("history");
    counter.0.load(Ordering::SeqCst)
}

#[tokio::test]
async fn a_cold_load_reads_the_full_history_once() {
    let (mut conn, _container) = connect().await;
    let (codecs, counter) = counting_codecs();
    let exec_id = seed_run(&mut conn, &codecs).await;
    let task = claim(&mut conn, exec_id).await;

    counter.0.store(0, Ordering::SeqCst);
    let (history, bytes) = load_cold_replay_state_for_test(&mut conn, &task, WORKER, &codecs)
        .await
        .expect("cold load")
        .expect("the ingest did not re-pend the task");
    let cold_decodes = counter.0.load(Ordering::SeqCst);

    let one_read = decodes_of_one_full_read(&mut conn, exec_id, &codecs, &counter).await;
    assert!(one_read > 0, "the seeded history has encoded payloads");
    assert_eq!(
        cold_decodes, one_read,
        "the cold load decoded the history more than once"
    );
    assert_eq!(history.events.len(), 1 + 2 * ACTIVITIES);
    assert_eq!(
        history.next_event_id,
        i32::try_from(1 + 2 * ACTIVITIES).expect("fits")
    );
    assert!(bytes > 0, "the cold load sums the stored bytes");
}

/// A due wake still lands at the probed next event id. The final read then
/// returns it as the last event.
#[tokio::test]
async fn a_cold_load_ingests_a_pending_signal_at_the_next_event_id() {
    let (mut conn, _container) = connect().await;
    let (codecs, _counter) = counting_codecs();
    let exec_id = seed_run(&mut conn, &codecs).await;
    autumn_harvest::signal::send_signal(&mut conn, exec_id, "go", serde_json::json!({"n": 1}))
        .await
        .expect("send signal");
    let task = claim(&mut conn, exec_id).await;

    let (history, bytes) = load_cold_replay_state_for_test(&mut conn, &task, WORKER, &codecs)
        .await
        .expect("cold load")
        .expect("the ingest did not re-pend the task");

    assert_eq!(history.events.len(), 2 + 2 * ACTIVITIES);
    assert_eq!(
        history.next_event_id,
        i32::try_from(2 + 2 * ACTIVITIES).expect("fits")
    );
    assert!(
        matches!(
            history.events.last(),
            Some(WorkflowEvent::SignalReceived { signal_name, .. }) if signal_name == "go"
        ),
        "the signal is the last event: {:?}",
        history.events.last()
    );
    // The byte sum covers every stored event, the ingested signal too.
    let stored = store::load_history_undecoded(&mut conn, exec_id)
        .await
        .expect("undecoded history");
    assert_eq!(stored.events.len(), history.events.len());
    assert_eq!(bytes, stored_bytes(&mut conn, exec_id).await);
}

/// The sum of `pg_column_size(event_data)` over every stored event of the run.
async fn stored_bytes(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> u64 {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        bytes: i64,
    }
    let row: Row = diesel::sql_query(
        "SELECT COALESCE(SUM(pg_column_size(event_data)), 0)::bigint AS bytes \
         FROM harvest_events WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .expect("stored bytes");
    u64::try_from(row.bytes).expect("a sum of sizes is not negative")
}
