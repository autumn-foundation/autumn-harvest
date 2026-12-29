//! Activity start and finish read no full history (issue #2784).
//!
//! The start, the completion and the failure of an activity each ask two
//! questions under the execution row lock. Is this activity still pending?
//! What is the next event id? Each one used to load and decode the whole
//! run history to answer them. So a run of `n` sequential activities read
//! about `3n²` rows.
//!
//! A counting codec encodes every payload here. A full history load decodes
//! each payload of the run, so the count shows whether a write read the whole
//! history. The answers must not change: the last tests pin each outcome that
//! the full scan gave.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use autumn_harvest::error::HarvestError;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::models::TaskQueueItem;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::queue::{self, EnqueueParams, TaskType};
use autumn_harvest::store;
use autumn_harvest::types::{ActivityExecId, ExecutionId};
use autumn_harvest::worker::{
    activity_events_sql_for_test, append_activity_started_for_test, finalize_activity_completion,
    finalize_activity_failure,
};
use diesel::QueryableByName;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use jiff::Timestamp;
use uuid::Uuid;

use crate::integration_e2e::setup_test_database_url_or_env;

const ACTIVITY: &str = "history_read_activity";
const WORKER: &str = "history-read-worker";

/// Completed activities ahead of the one under test.
const EARLIER_ACTIVITIES: usize = 20;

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

async fn insert_execution(conn: &mut AsyncPgConnection) -> ExecutionId {
    let exec_id = ExecutionId::new();
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
         (id, workflow_name, workflow_id, shard_id, input, state) \
         VALUES ($1, 'history_read_wf', $2, 0, '{}'::jsonb, 'RUNNING')",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>(format!("wf-history-read-{}", Uuid::new_v4()))
    .execute(conn)
    .await
    .expect("insert execution");
    exec_id
}

fn scheduled(activity_id: ActivityExecId, name: &str) -> WorkflowEvent {
    WorkflowEvent::ActivityScheduled {
        activity_id,
        name: name.to_string(),
        input: serde_json::json!({"step": activity_id.as_uuid().to_string()}),
        queue: "history-read".to_string(),
        result_cap: None,
    }
}

/// A run with [`EARLIER_ACTIVITIES`] completed activities, then `tail`.
async fn seed_run(
    conn: &mut AsyncPgConnection,
    codecs: &PayloadCodecs,
    tail: &[WorkflowEvent],
) -> ExecutionId {
    let exec_id = insert_execution(conn).await;
    let mut events = vec![WorkflowEvent::WorkflowStarted {
        input: serde_json::json!({"order": 7}),
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];
    for _ in 0..EARLIER_ACTIVITIES {
        let id = ActivityExecId::new();
        events.push(scheduled(id, ACTIVITY));
        events.push(WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: serde_json::json!({"done": true}),
        });
    }
    events.extend_from_slice(tail);
    store::append_events_with_codecs(conn, exec_id, &events, 0, codecs)
        .await
        .expect("seed history");
    exec_id
}

/// Enqueue and claim the activity task of `activity_id`.
async fn claim(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    activity_id: Option<ActivityExecId>,
    name: &str,
) -> TaskQueueItem {
    let queue_name = format!("history-read-{}", Uuid::new_v4());
    let mut params = EnqueueParams::new(&queue_name, TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id.as_uuid());
    params.activity_name = Some(name.to_string());
    params.activity_id = activity_id.as_ref().map(ActivityExecId::as_uuid);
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

async fn event_count(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> usize {
    store::load_history_undecoded(conn, exec_id)
        .await
        .expect("history")
        .events
        .len()
}

#[tokio::test]
async fn start_and_completion_decode_no_history() {
    let (mut conn, _container) = connect().await;
    let (codecs, counter) = counting_codecs();
    let activity_id = ActivityExecId::new();
    let exec_id = seed_run(&mut conn, &codecs, &[scheduled(activity_id, ACTIVITY)]).await;
    let task = claim(&mut conn, exec_id, Some(activity_id), ACTIVITY).await;
    let before = event_count(&mut conn, exec_id).await;

    counter.0.store(0, Ordering::SeqCst);
    let started =
        append_activity_started_for_test(&mut conn, &task, exec_id, ACTIVITY, WORKER, &codecs)
            .await
            .expect("start");
    assert_eq!(started, Some(activity_id));
    assert_eq!(
        counter.0.load(Ordering::SeqCst),
        0,
        "the start decoded the history of the run"
    );

    finalize_activity_completion(
        &mut conn,
        &task,
        exec_id,
        activity_id,
        serde_json::json!({"paid": true}),
        None,
        &codecs,
    )
    .await
    .expect("complete");
    assert_eq!(
        counter.0.load(Ordering::SeqCst),
        0,
        "the completion decoded the history of the run"
    );

    // Each write appended one event, at the next event id.
    assert_eq!(event_count(&mut conn, exec_id).await, before + 2);
    let history = store::load_history_with_codecs(&mut conn, exec_id, &codecs)
        .await
        .expect("decoded history");
    assert_eq!(
        history.next_event_id,
        i32::try_from(before + 2).expect("fits")
    );
    assert!(matches!(
        history.events.last(),
        Some(WorkflowEvent::ActivityCompleted { activity_id: id, .. }) if *id == activity_id
    ));
}

#[tokio::test]
async fn failure_decodes_no_history() {
    let (mut conn, _container) = connect().await;
    let (codecs, counter) = counting_codecs();
    let activity_id = ActivityExecId::new();
    let exec_id = seed_run(&mut conn, &codecs, &[scheduled(activity_id, ACTIVITY)]).await;
    let task = claim(&mut conn, exec_id, Some(activity_id), ACTIVITY).await;
    append_activity_started_for_test(&mut conn, &task, exec_id, ACTIVITY, WORKER, &codecs)
        .await
        .expect("start");
    let before = event_count(&mut conn, exec_id).await;

    counter.0.store(0, Ordering::SeqCst);
    finalize_activity_failure(&mut conn, &task, exec_id, activity_id, "boom", &codecs)
        .await
        .expect("fail");
    assert_eq!(
        counter.0.load(Ordering::SeqCst),
        0,
        "the failure decoded the history of the run"
    );
    assert_eq!(event_count(&mut conn, exec_id).await, before + 1);
}

#[tokio::test]
async fn a_terminal_activity_does_not_start_again() {
    let (mut conn, _container) = connect().await;
    let (codecs, _counter) = counting_codecs();
    let activity_id = ActivityExecId::new();
    let exec_id = seed_run(
        &mut conn,
        &codecs,
        &[
            scheduled(activity_id, ACTIVITY),
            WorkflowEvent::ActivityCompleted {
                activity_id,
                output: serde_json::json!({}),
            },
        ],
    )
    .await;
    let task = claim(&mut conn, exec_id, Some(activity_id), ACTIVITY).await;
    let before = event_count(&mut conn, exec_id).await;

    let started =
        append_activity_started_for_test(&mut conn, &task, exec_id, ACTIVITY, WORKER, &codecs)
            .await
            .expect("start");
    assert_eq!(started, None);
    assert_eq!(event_count(&mut conn, exec_id).await, before);
}

#[tokio::test]
async fn a_schedule_under_another_name_is_non_deterministic() {
    let (mut conn, _container) = connect().await;
    let (codecs, _counter) = counting_codecs();
    let activity_id = ActivityExecId::new();
    let exec_id = seed_run(
        &mut conn,
        &codecs,
        &[scheduled(activity_id, "other_activity")],
    )
    .await;
    let task = claim(&mut conn, exec_id, Some(activity_id), ACTIVITY).await;

    let result =
        append_activity_started_for_test(&mut conn, &task, exec_id, ACTIVITY, WORKER, &codecs)
            .await;
    assert!(
        matches!(result, Err(HarvestError::NonDeterministic { .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn an_unscheduled_activity_id_is_not_found() {
    let (mut conn, _container) = connect().await;
    let (codecs, _counter) = counting_codecs();
    let exec_id = seed_run(&mut conn, &codecs, &[]).await;
    let task = claim(&mut conn, exec_id, Some(ActivityExecId::new()), ACTIVITY).await;

    let result =
        append_activity_started_for_test(&mut conn, &task, exec_id, ACTIVITY, WORKER, &codecs)
            .await;
    assert!(
        matches!(result, Err(HarvestError::NotFound(_))),
        "{result:?}"
    );
}

/// A task row without an activity id still matches the pending schedule by
/// name.
#[tokio::test]
async fn a_task_without_an_activity_id_matches_by_name() {
    let (mut conn, _container) = connect().await;
    let (codecs, _counter) = counting_codecs();
    let activity_id = ActivityExecId::new();
    let exec_id = seed_run(
        &mut conn,
        &codecs,
        &[scheduled(activity_id, "by_name_activity")],
    )
    .await;
    let task = claim(&mut conn, exec_id, None, "by_name_activity").await;

    let started = append_activity_started_for_test(
        &mut conn,
        &task,
        exec_id,
        "by_name_activity",
        WORKER,
        &codecs,
    )
    .await
    .expect("start");
    assert_eq!(started, Some(activity_id));
}

/// One line of an `EXPLAIN` result.
#[derive(QueryableByName)]
struct PlanLine {
    #[diesel(sql_type = diesel::sql_types::Text, column_name = "QUERY PLAN")]
    line: String,
}

/// The names of `idx_harvest_events_activity_pending` and of each copy that
/// the partitioned layout made on a partition.
async fn pending_index_names(conn: &mut AsyncPgConnection) -> Vec<String> {
    #[derive(QueryableByName)]
    struct IndexName {
        #[diesel(sql_type = diesel::sql_types::Text)]
        relname: String,
    }
    diesel::sql_query(
        "SELECT c.relname::text AS relname FROM pg_index i \
         JOIN pg_class c ON c.oid = i.indexrelid \
         WHERE pg_get_indexdef(i.indexrelid) LIKE '%(event_data #>> ''{data,activity_id}''::text[])%' \
           AND pg_get_indexdef(i.indexrelid) LIKE '%''ActivityCompleted''%'",
    )
    .load::<IndexName>(conn)
    .await
    .expect("index names")
    .into_iter()
    .map(|row| row.relname)
    .collect()
}

/// The pending read seeks `idx_harvest_events_activity_pending` (issue
/// #2784).
///
/// Without that index, the read visits every event of the run. The check
/// plans the exact statement text of the read, as a generic plan, because
/// the connection caches it as a prepared statement. A sequential scan is
/// off, as in the Ledger census, so the tiny test table cannot hide the
/// choice. The partitioned layout copies the index to each partition, so
/// any copy counts.
#[tokio::test]
async fn the_pending_read_seeks_the_activity_pending_index() {
    let (mut conn, _container) = connect().await;
    let (codecs, _counter) = counting_codecs();
    let activity_id = ActivityExecId::new();
    let exec_id = seed_run(&mut conn, &codecs, &[scheduled(activity_id, ACTIVITY)]).await;

    let names = pending_index_names(&mut conn).await;
    assert!(
        names
            .iter()
            .any(|name| name == "idx_harvest_events_activity_pending"),
        "no idx_harvest_events_activity_pending: {names:?}"
    );

    let sql = activity_events_sql_for_test();
    conn.batch_execute(&format!(
        "SET plan_cache_mode = force_generic_plan; \
         SET enable_seqscan = off; \
         PREPARE activity_events_plan(uuid, text) AS {sql}"
    ))
    .await
    .expect("prepare the pending read");
    let plan: Vec<String> = diesel::sql_query(format!(
        "EXPLAIN EXECUTE activity_events_plan('{}', '{}')",
        exec_id.as_uuid(),
        activity_id.as_uuid()
    ))
    .load::<PlanLine>(&mut conn)
    .await
    .expect("explain the pending read")
    .into_iter()
    .map(|row| row.line)
    .collect();
    conn.batch_execute("DEALLOCATE activity_events_plan; RESET ALL")
        .await
        .expect("reset");

    let plan_text = plan.join("\n");
    let scans: Vec<&String> = plan
        .iter()
        .filter(|line| line.contains(" on harvest_events") || line.contains(" on harvest_events_"))
        .collect();
    assert!(!scans.is_empty(), "no scan of harvest_events:\n{plan_text}");
    for scan in scans {
        assert!(
            scan.contains("Index Scan using ")
                && names
                    .iter()
                    .any(|name| scan.contains(&format!("using {name} "))),
            "the read does not seek the pending index:\n{plan_text}"
        );
    }
}
