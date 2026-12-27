//! Integration tests for the new workflow-list filter knobs on
//! `GET /workflows` (issue #83). Seeds three workflows with distinct
//! `search_attrs` and asserts each filter combination returns exactly the
//! expected subset, including against a sharded deployment. Also verifies the
//! GIN index `idx_harvest_we_search` covers the search-attribute predicate via
//! `EXPLAIN`.

use autumn_harvest::schema::harvest_workflow_executions_ext;
use autumn_harvest::table_split::SetExt;
use jiff_diesel::ToDiesel;
use std::collections::BTreeMap;

use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::shard::ShardedDbPool;
use autumn_harvest::types::{ExecutionId, Priority, ShardId};
use autumn_harvest::worker::DbPool;
use autumn_harvest::{StartWorkflowParams, start_or_load_workflow_execution};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{HarvestApiState, harvest_api_router};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel::QueryableByName;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

#[path = "support/wire_contract.rs"]
mod wire_contract;

/// When `HARVEST_TEST_PG_URL` is set (e.g. in CI without Docker Hub access),
/// we skip container startup and use an already-running Postgres instance.
/// Format: `postgres://user:pass@host:port/postgres` (admin database).
const LOCAL_PG_URL_ENV: &str = "HARVEST_TEST_PG_URL";

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

type HarvestApiApp = axum::Router;

async fn setup_single_database() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(admin_url) = std::env::var(LOCAL_PG_URL_ENV) {
        // Use a fresh uniquely-named database on the already-running Postgres.
        let db_name = format!("harvest_test_{}", uuid::Uuid::new_v4().simple());
        let mut admin_conn = <AsyncPgConnection as AsyncConnection>::establish(&admin_url)
            .await
            .expect("failed to connect to local admin postgres");
        diesel::sql_query(format!("CREATE DATABASE {db_name}"))
            .execute(&mut admin_conn)
            .await
            .expect("failed to create test database");

        let database_url = {
            let base = admin_url.trim_end_matches('/');
            let without_db = base.rsplit_once('/').map_or(base, |(before, _)| before);
            format!("{without_db}/{db_name}")
        };

        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
            .await
            .expect("failed to connect to fresh test database");
        conn.batch_execute(&autumn_harvest::test_init_sql())
            .await
            .expect("failed to apply harvest migrations");

        return (database_url, None);
    }

    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");

    let host = container
        .get_host()
        .await
        .expect("failed to get container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("failed to get container port");
    let database_url = format!("postgres://postgres:postgres@{host}:{port}/postgres");

    (database_url, Some(container))
}

async fn setup_sharded_databases() -> ((String, String), Option<ContainerAsync<Postgres>>) {
    let (admin_url, container) = if let Ok(local_url) = std::env::var(LOCAL_PG_URL_ENV) {
        (local_url, None)
    } else {
        let container = Postgres::default()
            .with_tag("16")
            .start()
            .await
            .expect("failed to start Postgres container");
        let host = container
            .get_host()
            .await
            .expect("failed to get container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("failed to get container port");
        let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
        (url, Some(container))
    };

    let shard0_db = format!("harvest_shard_{}", uuid::Uuid::new_v4().simple());
    let shard1_db = format!("harvest_shard_{}", uuid::Uuid::new_v4().simple());

    let mut admin_conn = <AsyncPgConnection as AsyncConnection>::establish(&admin_url)
        .await
        .expect("failed to connect to admin database");
    diesel::sql_query(format!("CREATE DATABASE {shard0_db}"))
        .execute(&mut admin_conn)
        .await
        .expect("failed to create shard 0 database");
    diesel::sql_query(format!("CREATE DATABASE {shard1_db}"))
        .execute(&mut admin_conn)
        .await
        .expect("failed to create shard 1 database");

    let base_url = {
        let base = admin_url.trim_end_matches('/');
        let without_db = base.rsplit_once('/').map_or(base, |(before, _)| before);
        without_db.to_string()
    };
    let shard0_url = format!("{base_url}/{shard0_db}");
    let shard1_url = format!("{base_url}/{shard1_db}");

    for shard_url in [&shard0_url, &shard1_url] {
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(shard_url)
            .await
            .expect("failed to connect to shard database");
        conn.batch_execute(&autumn_harvest::test_init_sql())
            .await
            .expect("failed to apply harvest migrations to shard database");
    }

    ((shard0_url, shard1_url), container)
}

fn build_pool(database_url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(database_url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("failed to build test pool")
}

fn build_two_shard_pool(shard0_url: &str, shard1_url: &str) -> HarvestDbPool {
    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(shard0_url));
    pools.insert(ShardId::new(1), build_pool(shard1_url));
    HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0)))
}

async fn seed_workflow(
    database_url: &str,
    shard: ShardId,
    workflow_name: &str,
    workflow_id: &str,
    search_attrs: Option<Value>,
) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(shard);
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(database_url)
        .await
        .expect("failed to connect to seed workflow");
    start_or_load_workflow_execution(
        &mut conn,
        StartWorkflowParams {
            workflow_name,
            workflow_id,
            exec_id,
            input: json!({ "workflow_id": workflow_id }).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs,
            reuse_policy: autumn_harvest::WorkflowIdReusePolicy::default(),
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: Priority::default(),
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,

            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,

            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: autumn_harvest::StartSource::Api,
            start_source_ref: None,
            started_by: None,
            fairness_key: None,
            tenant: None,
        },
        None,
    )
    .await
    .expect("seed workflow should succeed");
    exec_id
}

async fn mark_state(database_url: &str, exec_id: ExecutionId, new_state: &str) {
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(database_url)
        .await
        .expect("failed to connect to update state");
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set(harvest_workflow_executions::state.eq(new_state.to_string()))
        .execute(&mut conn)
        .await
        .expect("state update should succeed");
}

async fn get_json(app: &HarvestApiApp, uri: impl Into<String>) -> (StatusCode, Value) {
    let uri = uri.into();
    let response = app
        .clone()
        .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
        .await
        .expect("GET request failed");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("failed to read response body");
    let json: Value = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body).expect("response must be JSON")
    };
    (status, json)
}

fn workflow_ids(value: &Value) -> Vec<String> {
    value
        .as_array()
        .expect("workflow list must be an array")
        .iter()
        .map(|row| {
            row["workflow_id"]
                .as_str()
                .expect("workflow_id must be a string")
                .to_string()
        })
        .collect()
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn workflow_list_filters_match_expected_subsets() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let app = harvest_api_router(api_state);

    let onboarding_acme = seed_workflow(
        &database_url,
        ShardId::new(0),
        "onboarding",
        "wf-onboarding-acme",
        Some(json!({ "tenant": "acme", "customer_id": "42" })),
    )
    .await;
    let onboarding_beta = seed_workflow(
        &database_url,
        ShardId::new(0),
        "onboarding",
        "wf-onboarding-beta",
        Some(json!({ "tenant": "beta", "customer_id": "99" })),
    )
    .await;
    let billing_acme = seed_workflow(
        &database_url,
        ShardId::new(0),
        "billing",
        "wf-billing-acme",
        Some(json!({ "tenant": "acme", "customer_id": "42" })),
    )
    .await;

    // Mark one workflow as FAILED so we can exercise multi-state filters.
    mark_state(&database_url, billing_acme, "FAILED").await;

    // No filters -> all three rows visible (order is created_at desc).
    let (status, json) = get_json(&app, "/workflows").await;
    assert_eq!(status, StatusCode::OK);
    let mut ids = workflow_ids(&json);
    ids.sort();
    assert_eq!(
        ids,
        vec![
            "wf-billing-acme".to_string(),
            "wf-onboarding-acme".to_string(),
            "wf-onboarding-beta".to_string(),
        ]
    );

    // workflow_name only.
    let (_, json) = get_json(&app, "/workflows?workflow_name=onboarding").await;
    let mut ids = workflow_ids(&json);
    ids.sort();
    assert_eq!(
        ids,
        vec![
            "wf-onboarding-acme".to_string(),
            "wf-onboarding-beta".to_string(),
        ]
    );

    // search_attr (single key).
    let (_, json) = get_json(&app, "/workflows?search_attr=tenant:acme").await;
    let mut ids = workflow_ids(&json);
    ids.sort();
    assert_eq!(
        ids,
        vec![
            "wf-billing-acme".to_string(),
            "wf-onboarding-acme".to_string(),
        ]
    );

    // workflow_name + search_attr narrows to a single row.
    let (_, json) = get_json(
        &app,
        "/workflows?workflow_name=onboarding&search_attr=tenant:acme",
    )
    .await;
    assert_eq!(workflow_ids(&json), vec!["wf-onboarding-acme".to_string()]);

    // Multiple search_attr predicates AND together.
    let (_, json) = get_json(
        &app,
        "/workflows?search_attr=tenant:acme&search_attr=customer_id:42",
    )
    .await;
    let mut ids = workflow_ids(&json);
    ids.sort();
    assert_eq!(
        ids,
        vec![
            "wf-billing-acme".to_string(),
            "wf-onboarding-acme".to_string(),
        ]
    );

    // Repeating the same key with a different value narrows to zero rows.
    let (_, json) = get_json(
        &app,
        "/workflows?search_attr=tenant:acme&search_attr=tenant:beta",
    )
    .await;
    assert!(
        json.as_array().expect("array").is_empty(),
        "contradictory predicates should match nothing"
    );

    // state filter -- multiple values via comma-separated form.
    let (_, json) = get_json(&app, "/workflows?state=RUNNING,FAILED").await;
    let mut ids = workflow_ids(&json);
    ids.sort();
    assert_eq!(
        ids,
        vec![
            "wf-billing-acme".to_string(),
            "wf-onboarding-acme".to_string(),
            "wf-onboarding-beta".to_string(),
        ]
    );

    // state filter -- repeated key form is also accepted.
    let (_, json) = get_json(&app, "/workflows?state=FAILED&state=CANCELLED").await;
    assert_eq!(workflow_ids(&json), vec!["wf-billing-acme".to_string()]);

    // Combined: state + workflow_name + search_attr = 1 row.
    let (_, json) = get_json(
        &app,
        "/workflows?state=RUNNING&workflow_name=onboarding&search_attr=tenant:acme",
    )
    .await;
    assert_eq!(workflow_ids(&json), vec!["wf-onboarding-acme".to_string()]);

    // Reference the unused exec ids so dead-code lints stay quiet.
    let _ = (onboarding_acme, onboarding_beta);
}

#[tokio::test]
async fn workflow_list_shows_an_orphaned_staged_migration_and_also_finds_it_explicitly() {
    // Issue #1317: an earlier cut of this fix excluded `MIGRATING` at the
    // query level. This is the same way the default listing already
    // excludes `MIGRATED` (a sealed source, not a workflow). Review found
    // a gap: it hides an execution entirely when the process crashes
    // between `commit_cutover` and `activate_target`. The source is
    // `MIGRATED` (also excluded) and the sole surviving copy is
    // `MIGRATING`.
    //
    // The fix instead lets `MIGRATING` rows through the query. It
    // deduplicates post-merge: a `MIGRATING` row is dropped only when a
    // live row with the SAME id also appears in the page. That is the
    // genuine staging-window duplicate a real cross-shard migration
    // produces. This single-database test cannot construct that pair.
    // Two rows cannot share a primary key in one database. So `staged`
    // here is an ORPHAN copy: its own id, no live counterpart. That is
    // exactly the committed-but-not-activated case the fix restores
    // visibility for. It stays in the default listing, ordered by
    // `created_at desc` same as any other row.
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let app = harvest_api_router(api_state);

    let live = seed_workflow(
        &database_url,
        ShardId::new(0),
        "entity_flow",
        "wf-live",
        None,
    )
    .await;
    let staged = seed_workflow(
        &database_url,
        ShardId::new(0),
        "entity_flow",
        "wf-staged-migration",
        None,
    )
    .await;
    mark_state(&database_url, staged, "MIGRATING").await;

    let (status, json) = get_json(&app, "/workflows").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        workflow_ids(&json),
        vec!["wf-staged-migration".to_string(), "wf-live".to_string()],
        "an orphaned MIGRATING copy with no live counterpart must stay visible"
    );

    let (_, json) = get_json(&app, "/workflows?state=MIGRATING").await;
    assert_eq!(
        workflow_ids(&json),
        vec!["wf-staged-migration".to_string()],
        "the diagnostic escape hatch must still find it explicitly"
    );

    let _ = live;
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn sse_stream_resume_after_migration_uses_the_translated_event_id_cursor() {
    // Issue #1405: the SSE resume cursor must be `event_id`. A shard
    // migration copies it byte-for-byte. The cursor must not be
    // `harvest_events.id`, a shard-local BIGSERIAL a migration deliberately
    // does not copy. A client reconnecting with a pre-migration cursor,
    // after the execution has moved shards, must see exactly the events it
    // missed. It must not see a duplicate replay of history it already saw
    // (a broken translation falling back to "from the start"). It must not
    // see a gap either (a broken translation comparing the old cursor
    // directly against the target's unrelated `id` sequence).
    let ((shard0_url, shard1_url), _container) = setup_sharded_databases().await;
    let pool = build_two_shard_pool(&shard0_url, &shard1_url);
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(pool.clone());
    api_state.set_workflow_result_notification_database_urls([
        (ShardId::new(0), shard0_url.clone()),
        (ShardId::new(1), shard1_url.clone()),
    ]);
    let app = harvest_api_router(api_state);

    let exec_id = seed_workflow(
        &shard0_url,
        ShardId::new(0),
        "entity_flow",
        "sse-migrate-resume",
        None,
    )
    .await;

    // Two more events after `WorkflowStarted` (event_id 0). Event_id 1 is
    // what the client will report as its Last-Event-ID below. Event_id 2 is
    // new history it has not seen yet, still written on the SOURCE shard.
    let mut source = <AsyncPgConnection as AsyncConnection>::establish(&shard0_url)
        .await
        .expect("connect to source");
    autumn_harvest::store::append_single_event(
        &mut source,
        exec_id,
        autumn_harvest::event::WorkflowEvent::TimerStarted {
            timer_id: autumn_harvest::types::TimerId::new("wake"),
            duration_secs: 60,
        },
    )
    .await
    .expect("append event_id 1");
    autumn_harvest::store::append_single_event(
        &mut source,
        exec_id,
        autumn_harvest::event::WorkflowEvent::TimerFired {
            timer_id: autumn_harvest::types::TimerId::new("wake"),
        },
    )
    .await
    .expect("append event_id 2");

    // Re-park the workflow task `seed_workflow`'s start dispatched (issue
    // #964 quiescence). A migration only moves a RUNNING execution with no
    // claimed or due work; a fresh dispatch is neither.
    diesel::sql_query(
        "UPDATE harvest_task_queue SET state = 'PENDING', worker_id = NULL, \
         started_at = NULL, scheduled_at = NOW() + INTERVAL '7 days' \
         WHERE workflow_exec_id = $1 AND task_type = 'workflow'",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("park the workflow task");

    let outcome = autumn_harvest::shard_rebalance::migrate_execution(
        pool.sharded_pool(),
        exec_id,
        ShardId::new(0),
        ShardId::new(1),
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("migration must not error");
    assert!(
        matches!(
            outcome,
            autumn_harvest::shard_rebalance::MigrationOutcome::Migrated { .. }
        ),
        "migration must complete, got {outcome:?}"
    );

    // The terminal event, written on the TARGET shard after cutover --
    // history a pre-migration client has never seen either.
    let mut target = <AsyncPgConnection as AsyncConnection>::establish(&shard1_url)
        .await
        .expect("connect to target");
    autumn_harvest::store::append_single_event(
        &mut target,
        exec_id,
        autumn_harvest::event::WorkflowEvent::WorkflowCompleted {
            output: json!(null),
        },
    )
    .await
    .expect("append completion event (event_id 3)");
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("COMPLETED".to_string()),
            harvest_workflow_executions::completed_at.eq(Some(jiff::Timestamp::now()).to_diesel()),
        ))
        .execute(&mut target)
        .await
        .expect("mark completed");

    // Reconnect with the SOURCE-side cursor (event_id 1) -- the last event
    // the client saw before the execution migrated away underneath it.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/executions/{exec_id}/events/stream"))
                .header("last-event-id", "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("open SSE stream");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("terminal execution's stream must close after backfill")
    .expect("read SSE body");
    let stream_text = String::from_utf8_lossy(&bytes);

    let history_event_ids: Vec<i32> = stream_text
        .split("\n\n")
        .filter(|block| !block.contains("event: stream-end"))
        .filter_map(|block| {
            block
                .lines()
                .find(|l| l.starts_with("id: "))
                .and_then(|l| l.trim_start_matches("id: ").parse::<i32>().ok())
        })
        .collect();
    assert_eq!(
        history_event_ids,
        vec![2, 3],
        "resume from event_id 1 across a migration must backfill exactly the \
         events the client has not seen (event_id 2 and the completion \
         event, event_id 3): {stream_text}"
    );

    let stream_end_block = stream_text
        .split("\n\n")
        .find(|block| block.contains("event: stream-end"))
        .unwrap_or_else(|| panic!("no stream-end block in: {stream_text}"));
    assert_eq!(
        stream_end_block.trim_start().lines().next(),
        Some("id: 3"),
        "stream-end must carry the translated, migration-stable event_id: {stream_end_block}"
    );
    let frames = wire_contract::sse_frames(&stream_text);
    let (end, events) = frames.split_last().expect("frames");
    for frame in events {
        wire_contract::event_frame_shape(frame);
    }
    wire_contract::stream_end_frame_shape(end, &exec_id.to_string());
}

/// The `id:` of each event frame in `frames`, in order. A ping and the
/// `stream-end` frame carry no event and are left out.
fn event_frame_ids(frames: &[String]) -> Vec<i32> {
    frames
        .iter()
        .filter(|frame| !frame.contains("event: stream-end"))
        .filter_map(|frame| {
            frame
                .lines()
                .find_map(|l| l.strip_prefix("id: "))
                .and_then(|id| id.trim().parse::<i32>().ok())
        })
        .collect()
}

/// Read SSE frames from `stream` into `frames` until `done` holds for them,
/// the body ends, or the deadline passes. Returns whether `done` held.
async fn read_sse_frames_until<S>(
    stream: &mut S,
    buf: &mut String,
    frames: &mut Vec<String>,
    deadline: std::time::Duration,
    done: impl Fn(&[String]) -> bool,
) -> bool
where
    S: futures::Stream<Item = Result<axum::body::Bytes, axum::Error>> + Unpin,
{
    use futures::StreamExt as _;
    let sleep = tokio::time::sleep(deadline);
    tokio::pin!(sleep);
    loop {
        if done(frames) {
            return true;
        }
        tokio::select! {
            () = &mut sleep => return false,
            chunk = stream.next() => match chunk {
                Some(Ok(bytes)) => {
                    buf.push_str(&String::from_utf8_lossy(&bytes));
                    while let Some(idx) = buf.find("\n\n") {
                        frames.push(buf[..idx].to_string());
                        buf.drain(..idx + 2);
                    }
                }
                Some(Err(_)) | None => return done(frames),
            }
        }
    }
}

/// Append `count` timer events to `exec_id` through `conn`.
async fn append_timer_events(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    prefix: &str,
    count: usize,
) {
    for n in 0..count {
        autumn_harvest::store::append_single_event(
            conn,
            exec_id,
            autumn_harvest::event::WorkflowEvent::TimerStarted {
                timer_id: autumn_harvest::types::TimerId::new(format!("{prefix}-{n}")),
                duration_secs: 60,
            },
        )
        .await
        .expect("append a timer event");
    }
}

/// The plan of a live stream that a run leaves under it.
struct LiveMovePlan {
    /// The shard of a run with six events. Its rows move the `id` sequence
    /// of that shard ahead of the other.
    filler_shard: usize,
    /// The migrations of the run, in order. The run starts on shard 0.
    moves: &'static [(usize, usize)],
    /// The count of events that the run appends after the moves, before
    /// its completion event.
    appended_after: usize,
}

/// Open a live stream on a run, move the run while the stream waits, and
/// complete the run on its last shard. Returns the frames of the stream,
/// and asserts that it ended.
///
/// The keepalive is 2 seconds. The first rebind is due one keepalive after
/// the open. The first idle read comes after two. So the moves happen
/// before the first live read, and that read reaches the last shard first.
#[allow(clippy::too_many_lines)]
async fn frames_of_a_live_stream_across_moves(plan: LiveMovePlan) -> Vec<String> {
    let ((shard0_url, shard1_url), _container) = setup_sharded_databases().await;
    let urls = [shard0_url.clone(), shard1_url.clone()];
    let pool = build_two_shard_pool(&shard0_url, &shard1_url);
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(pool.clone());
    api_state.set_workflow_result_notification_database_urls([
        (ShardId::new(0), shard0_url.clone()),
        (ShardId::new(1), shard1_url.clone()),
    ]);
    api_state.set_sse_keepalive_interval(std::time::Duration::from_secs(2));
    let app = harvest_api_router(api_state);

    let filler_shard = i32::try_from(plan.filler_shard).expect("a shard index");
    let filler = seed_workflow(
        &urls[plan.filler_shard],
        ShardId::new(filler_shard),
        "entity_flow",
        "sse-live-filler",
        None,
    )
    .await;
    let mut filler_conn =
        <AsyncPgConnection as AsyncConnection>::establish(&urls[plan.filler_shard])
            .await
            .expect("connect to the filler shard");
    append_timer_events(&mut filler_conn, filler, "filler", 6).await;

    let exec_id = seed_workflow(
        &shard0_url,
        ShardId::new(0),
        "entity_flow",
        "sse-live-migrate",
        None,
    )
    .await;
    let mut source = <AsyncPgConnection as AsyncConnection>::establish(&shard0_url)
        .await
        .expect("connect to source");
    append_timer_events(&mut source, exec_id, "wake", 2).await;
    // A migration moves a run with no claimed or due work only.
    diesel::sql_query(
        "UPDATE harvest_task_queue SET state = 'PENDING', worker_id = NULL, \
         started_at = NULL, scheduled_at = NOW() + INTERVAL '7 days' \
         WHERE workflow_exec_id = $1 AND task_type = 'workflow'",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut source)
    .await
    .expect("park the workflow task");

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/executions/{exec_id}/events/stream"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("open SSE stream");
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let (mut buf, mut frames) = (String::new(), Vec::new());
    assert!(
        read_sse_frames_until(
            &mut stream,
            &mut buf,
            &mut frames,
            std::time::Duration::from_secs(10),
            |frames| event_frame_ids(frames).len() >= 3,
        )
        .await,
        "the backfill must send event_id 0 to 2: {frames:?}"
    );

    // The run moves while the stream waits.
    let mut last_shard = 0;
    for &(from, to) in plan.moves {
        let outcome = autumn_harvest::shard_rebalance::migrate_execution(
            pool.sharded_pool(),
            exec_id,
            ShardId::new(i32::try_from(from).expect("a shard index")),
            ShardId::new(i32::try_from(to).expect("a shard index")),
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
        )
        .await
        .expect("migration must not error");
        assert!(
            matches!(
                outcome,
                autumn_harvest::shard_rebalance::MigrationOutcome::Migrated { .. }
            ),
            "migration {from} to {to} must complete, got {outcome:?}"
        );
        last_shard = to;
    }
    let mut live = <AsyncPgConnection as AsyncConnection>::establish(&urls[last_shard])
        .await
        .expect("connect to the last shard");
    append_timer_events(&mut live, exec_id, "after", plan.appended_after).await;
    autumn_harvest::store::append_single_event(
        &mut live,
        exec_id,
        autumn_harvest::event::WorkflowEvent::WorkflowCompleted {
            output: json!(null),
        },
    )
    .await
    .expect("append the completion event");
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("COMPLETED".to_string()),
            harvest_workflow_executions::completed_at.eq(Some(jiff::Timestamp::now()).to_diesel()),
        ))
        .execute(&mut live)
        .await
        .expect("mark completed");

    let ended = read_sse_frames_until(
        &mut stream,
        &mut buf,
        &mut frames,
        std::time::Duration::from_secs(30),
        |frames| frames.iter().any(|f| f.contains("event: stream-end")),
    )
    .await;
    assert!(
        ended,
        "the stream must end after the completion: {frames:?}"
    );
    frames
}

/// The `event_id` of each event of a run with `appended_after` events
/// after its three seeded events, and one completion event.
fn every_event_id(appended_after: usize) -> Vec<i32> {
    let last = i32::try_from(appended_after + 3).expect("an event count");
    (0..=last).collect()
}

/// A live stream reads the run on its new shard after a migration. The
/// shard rebind runs at most once per keepalive, so a read can reach the new
/// shard first. That read must translate the shard-local row cursor before
/// its query. Here the target's `id` sequence is ahead of the source. The
/// old cursor on the target then selects the copied history again.
#[tokio::test]
async fn a_live_sse_stream_translates_its_cursor_when_a_read_reaches_a_new_shard() {
    let frames = frames_of_a_live_stream_across_moves(LiveMovePlan {
        filler_shard: 1,
        moves: &[(0, 1)],
        appended_after: 0,
    })
    .await;
    assert_eq!(
        event_frame_ids(&frames),
        every_event_id(0),
        "a read on the new shard must neither replay nor skip events: {frames:?}"
    );
}

/// Here the source's `id` sequence is ahead of the target. The old cursor on
/// the target then selects only the newest events, and the read moves past
/// the others for good.
#[tokio::test]
async fn a_live_sse_stream_skips_no_event_when_the_new_shard_has_lower_row_ids() {
    let frames = frames_of_a_live_stream_across_moves(LiveMovePlan {
        filler_shard: 0,
        moves: &[(0, 1)],
        appended_after: 8,
    })
    .await;
    assert_eq!(
        event_frame_ids(&frames),
        every_event_id(8),
        "a read on the new shard must skip no event: {frames:?}"
    );
}

/// A run moves to shard 1 and back to shard 0 before the first live read.
/// The cursor still names shard 0, but its row id names the first copy of
/// the run there. The move back wrote the history again with new row ids.
/// The read must find that and translate the cursor. Otherwise it sends the
/// whole history again.
#[tokio::test]
async fn a_live_sse_stream_sends_no_history_again_after_a_move_back() {
    let frames = frames_of_a_live_stream_across_moves(LiveMovePlan {
        filler_shard: 1,
        moves: &[(0, 1), (1, 0)],
        appended_after: 0,
    })
    .await;
    assert_eq!(
        event_frame_ids(&frames),
        every_event_id(0),
        "a read after a move back must send no event again: {frames:?}"
    );
}

#[tokio::test]
async fn workflow_list_invalid_filters_return_400() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool));
    let app = harvest_api_router(api_state);

    let (status, body) = get_json(&app, "/workflows?state=NOT_A_STATE").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.to_string().contains("unknown workflow state"),
        "expected helpful error, got {body}"
    );

    let (status, body) = get_json(&app, "/workflows?search_attr=tenant").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.to_string().contains("invalid search_attr"),
        "expected helpful error, got {body}"
    );

    let (status, body) = get_json(&app, "/workflows?search_attr=:acme").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.to_string().contains("missing a key"),
        "expected helpful error, got {body}"
    );

    let (status, _) = get_json(&app, "/workflows?limit=not-a-number").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn workflow_list_filters_apply_across_shards() {
    let ((shard0_url, shard1_url), _container) = setup_sharded_databases().await;
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(build_two_shard_pool(&shard0_url, &shard1_url));
    let app = harvest_api_router(api_state);

    let _ = seed_workflow(
        &shard0_url,
        ShardId::new(0),
        "onboarding",
        "wf-on-zero-acme",
        Some(json!({ "tenant": "acme" })),
    )
    .await;
    let _ = seed_workflow(
        &shard1_url,
        ShardId::new(1),
        "onboarding",
        "wf-on-one-acme",
        Some(json!({ "tenant": "acme" })),
    )
    .await;
    let _ = seed_workflow(
        &shard1_url,
        ShardId::new(1),
        "billing",
        "wf-on-one-beta",
        Some(json!({ "tenant": "beta" })),
    )
    .await;

    let (status, json) = get_json(
        &app,
        "/workflows?workflow_name=onboarding&search_attr=tenant:acme&limit=10",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mut ids = workflow_ids(&json);
    ids.sort();
    assert_eq!(
        ids,
        vec!["wf-on-one-acme".to_string(), "wf-on-zero-acme".to_string()],
        "filter must apply to results from every shard"
    );

    // Shard merge respects the limit cap.
    let (_, json) = get_json(&app, "/workflows?search_attr=tenant:acme&limit=1").await;
    assert_eq!(
        json.as_array().map(Vec::len),
        Some(1),
        "limit must clamp the merged shard result set"
    );
}

#[derive(QueryableByName)]
struct ExplainRow {
    #[diesel(sql_type = diesel::sql_types::Text, column_name = "QUERY PLAN")]
    plan: String,
}

#[tokio::test]
async fn workflow_search_attr_predicate_uses_gin_index() {
    let (database_url, _container) = setup_single_database().await;

    let _onboarding = seed_workflow(
        &database_url,
        ShardId::new(0),
        "onboarding",
        "wf-on-acme",
        Some(json!({ "tenant": "acme", "customer_id": "42" })),
    )
    .await;

    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("failed to connect for EXPLAIN");
    // Force the planner to consider the GIN index on the tiny test table.
    // Otherwise the seq scan always wins on cost and hides the asserted plan.
    conn.batch_execute("SET enable_seqscan = off")
        .await
        .expect("disable seqscan should succeed");

    let plans: Vec<ExplainRow> = diesel::sql_query(
        "EXPLAIN SELECT id FROM harvest_workflow_executions \
         WHERE search_attrs @> '{\"tenant\":\"acme\"}'::jsonb",
    )
    .load(&mut conn)
    .await
    .expect("EXPLAIN should succeed");

    let plan_text = plans
        .into_iter()
        .map(|row| row.plan)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("idx_harvest_we_search"),
        "expected EXPLAIN plan to use idx_harvest_we_search, got:\n{plan_text}"
    );
}

#[tokio::test]
async fn workflow_list_filter_failure_cause() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let app = harvest_api_router(api_state);

    let _nd_wf = seed_workflow(
        &database_url,
        ShardId::new(0),
        "onboarding",
        "wf-failed-nd",
        Some(json!({
            "failure_cause": "non_determinism",
            "event_index": 3,
            "expected": "ActivityScheduled",
            "actual": "TimerStarted"
        })),
    )
    .await;

    let _other_wf = seed_workflow(
        &database_url,
        ShardId::new(0),
        "onboarding",
        "wf-failed-other",
        Some(json!({ "tenant": "acme" })),
    )
    .await;

    // Filter by failure_cause=non_determinism.
    let (status, json) = get_json(&app, "/workflows?failure_cause=non_determinism").await;
    assert_eq!(status, StatusCode::OK);
    let ids = workflow_ids(&json);
    assert_eq!(ids, vec!["wf-failed-nd".to_string()]);
}

/// Issue #603: `?nd_blocked=true` returns only RUNNING executions currently
/// blocked on replay non-determinism. Terminal rows carrying a stale marker
/// (operator cancel/terminate escape hatches leave it in place) are excluded,
/// as are healthy RUNNING rows. The block columns surface in the row JSON.
#[tokio::test]
async fn workflow_list_filter_nd_blocked() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let app = harvest_api_router(api_state);

    // A RUNNING execution blocked on divergence.
    let blocked = seed_workflow(
        &database_url,
        ShardId::new(0),
        "onboarding",
        "wf-nd-blocked",
        None,
    )
    .await;
    // A healthy RUNNING execution.
    let _healthy = seed_workflow(
        &database_url,
        ShardId::new(0),
        "onboarding",
        "wf-nd-healthy",
        None,
    )
    .await;
    // A CANCELLED execution with a stale marker (operator escape hatch does
    // not clear the marker; the state filter must hide it).
    let stale = seed_workflow(
        &database_url,
        ShardId::new(0),
        "onboarding",
        "wf-nd-stale",
        None,
    )
    .await;

    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("failed to connect to stamp nd-block columns");
    let now = jiff::Timestamp::now();
    diesel::update(harvest_workflow_executions::table.find(blocked.as_uuid()))
        .set((
            harvest_workflow_executions::nd_blocked_at.eq(Some(now).to_diesel()),
            SetExt(harvest_workflow_executions_ext::nd_block_reason.eq(Some(
                "non-deterministic replay: activity mismatch".to_string(),
            ))),
            harvest_workflow_executions::nd_block_count.eq(2),
        ))
        .execute(&mut conn)
        .await
        .expect("stamp blocked row");
    diesel::update(harvest_workflow_executions::table.find(stale.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("CANCELLED"),
            harvest_workflow_executions::nd_blocked_at.eq(Some(now).to_diesel()),
            SetExt(
                harvest_workflow_executions_ext::nd_block_reason
                    .eq(Some("non-deterministic replay: timer mismatch".to_string())),
            ),
            harvest_workflow_executions::nd_block_count.eq(1),
        ))
        .execute(&mut conn)
        .await
        .expect("stamp stale row");

    let (status, json) = get_json(&app, "/workflows?nd_blocked=true").await;
    assert_eq!(status, StatusCode::OK);
    let ids = workflow_ids(&json);
    assert_eq!(
        ids,
        vec!["wf-nd-blocked".to_string()],
        "only the RUNNING blocked row matches; healthy and stale-terminal rows are excluded"
    );

    // The block columns surface on the row for operator triage (AC5).
    let row = &json.as_array().expect("array response")[0];
    assert!(row["nd_blocked_at"].is_string());
    assert_eq!(
        row["nd_block_reason"],
        "non-deterministic replay: activity mismatch"
    );
    assert_eq!(row["nd_block_count"], 2);

    // Unfiltered list still returns all three rows.
    let (status, json) = get_json(&app, "/workflows?limit=10").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json.as_array().map(Vec::len), Some(3));
}

// ── Issue #498: cursor pagination + time-range filters ───────────────────────

/// Stamp `created_at` directly on an already-inserted execution so tests can
/// control insertion order without relying on `NOW()` timing.
async fn set_created_at(database_url: &str, exec_id: ExecutionId, ts: jiff::Timestamp) {
    use diesel::ExpressionMethods;
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(database_url)
        .await
        .expect("failed to connect for set_created_at");
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set(harvest_workflow_executions::created_at.eq(ts.to_diesel()))
        .execute(&mut conn)
        .await
        .expect("set_created_at should succeed");
}

/// Collect `workflow_id` strings from a paginated envelope
/// `{"workflows":[...], "next_cursor": ...}`.
fn page_ids(value: &Value) -> Vec<String> {
    value["workflows"]
        .as_array()
        .expect("paginated response must have a 'workflows' array")
        .iter()
        .map(|row| {
            row["workflow_id"]
                .as_str()
                .expect("workflow_id must be a string")
                .to_string()
        })
        .collect()
}

/// Extract the `next_cursor` from a paginated envelope (null → None).
fn next_cursor(value: &Value) -> Option<String> {
    value["next_cursor"].as_str().map(str::to_string)
}

#[tokio::test]
async fn workflow_list_started_after_before_filters_are_applied() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let app = harvest_api_router(api_state);

    let old = seed_workflow(&database_url, ShardId::new(0), "billing", "wf-old", None).await;
    let new_wf = seed_workflow(&database_url, ShardId::new(0), "billing", "wf-new", None).await;

    // Back-date wf-old to 2025.
    let old_ts = "2025-01-01T00:00:00Z".parse::<jiff::Timestamp>().unwrap();
    set_created_at(&database_url, old, old_ts).await;

    // Also stamp started_at so the filter on started_at works.
    {
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
            .await
            .unwrap();
        diesel::update(harvest_workflow_executions::table.find(old.as_uuid()))
            .set(harvest_workflow_executions::started_at.eq(old_ts.to_diesel()))
            .execute(&mut conn)
            .await
            .unwrap();
    }

    // started_after=2026 should return only the recent workflow.
    let (status, json) = get_json(&app, "/workflows?started_after=2026-01-01T00:00:00Z").await;
    assert_eq!(status, StatusCode::OK);
    let ids = workflow_ids(&json);
    assert_eq!(ids, vec!["wf-new".to_string()]);

    // started_before=2026 should return only the old one.
    let (status, json) = get_json(&app, "/workflows?started_before=2026-01-01T00:00:00Z").await;
    assert_eq!(status, StatusCode::OK);
    let ids = workflow_ids(&json);
    assert_eq!(ids, vec!["wf-old".to_string()]);

    // Invalid RFC 3339 → 400.
    let (status, _) = get_json(&app, "/workflows?started_after=yesterday").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let _ = new_wf;
}

#[tokio::test]
async fn workflow_list_exec_id_prefix_filter_applied() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let app = harvest_api_router(api_state);

    let exec_id = seed_workflow(
        &database_url,
        ShardId::new(0),
        "billing",
        "wf-prefix-test",
        None,
    )
    .await;

    let id_str = exec_id.to_string();
    let prefix = &id_str[..8];

    // Prefix matches → 1 result.
    let (status, json) = get_json(&app, &format!("/workflows?exec_id_prefix={prefix}")).await;
    assert_eq!(status, StatusCode::OK);
    let ids = workflow_ids(&json);
    assert_eq!(ids, vec!["wf-prefix-test".to_string()]);

    // Non-matching prefix → 0 results.
    let (status, json) = get_json(&app, "/workflows?exec_id_prefix=00000000").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json.as_array().unwrap().as_slice(),
        [] as [serde_json::Value; 0]
    );
}

#[tokio::test]
async fn workflow_list_legacy_call_returns_bare_array() {
    // Callers that pass only limit/state/search_attr must still receive a bare
    // JSON array — no envelope wrapping.
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let app = harvest_api_router(api_state);

    let _ = seed_workflow(&database_url, ShardId::new(0), "billing", "wf-leg", None).await;

    // No pagination params → bare array.
    let (status, json) = get_json(&app, "/workflows?limit=10&state=RUNNING").await;
    assert_eq!(status, StatusCode::OK);
    assert!(json.is_array(), "legacy call must return a bare JSON array");
}

#[tokio::test]
async fn workflow_list_pagination_returns_envelope() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let app = harvest_api_router(api_state);

    // Seed 5 workflows with controlled created_at order.
    for i in 0..5u64 {
        let exec_id = seed_workflow(
            &database_url,
            ShardId::new(0),
            "billing",
            &format!("wf-p-{i:02}"),
            None,
        )
        .await;
        let ts =
            jiff::Timestamp::from_second(1_750_000_000 + i64::try_from(i).unwrap() * 10).unwrap();
        set_created_at(&database_url, exec_id, ts).await;
    }

    // Page 1 — page_size=2 desc.
    let (status, page1) = get_json(&app, "/workflows?page_size=2").await;
    assert_eq!(status, StatusCode::OK);
    let ids1 = page_ids(&page1);
    assert_eq!(ids1.len(), 2, "page 1 must have 2 rows");
    assert_eq!(ids1[0], "wf-p-04", "desc: newest row first");
    assert_eq!(ids1[1], "wf-p-03");

    let cursor1 = next_cursor(&page1).expect("page 1 must have next_cursor");

    // Page 2.
    let (status, page2) = get_json(&app, &format!("/workflows?page_size=2&cursor={cursor1}")).await;
    assert_eq!(status, StatusCode::OK);
    let ids2 = page_ids(&page2);
    assert_eq!(ids2[0], "wf-p-02");
    assert_eq!(ids2[1], "wf-p-01");

    let cursor2 = next_cursor(&page2).expect("page 2 must have next_cursor");

    // Page 3 — last page.
    let (status, page3) = get_json(&app, &format!("/workflows?page_size=2&cursor={cursor2}")).await;
    assert_eq!(status, StatusCode::OK);
    let ids3 = page_ids(&page3);
    assert_eq!(ids3, vec!["wf-p-00"]);
    assert!(
        next_cursor(&page3).is_none(),
        "last page must have null next_cursor"
    );

    // No duplicates or skips across all three pages.
    let mut all: Vec<_> = [ids1, ids2, ids3].concat();
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 5, "all 5 rows must appear exactly once");
}

#[tokio::test]
async fn workflow_list_pagination_asc_order() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let app = harvest_api_router(api_state);

    for i in 0..4u64 {
        let exec_id = seed_workflow(
            &database_url,
            ShardId::new(0),
            "billing",
            &format!("wf-asc-{i:02}"),
            None,
        )
        .await;
        let ts =
            jiff::Timestamp::from_second(1_750_000_000 + i64::try_from(i).unwrap() * 10).unwrap();
        set_created_at(&database_url, exec_id, ts).await;
    }

    // Ascending: oldest first.
    let (status, page1) = get_json(&app, "/workflows?page_size=2&order=asc").await;
    assert_eq!(status, StatusCode::OK);
    let ids1 = page_ids(&page1);
    assert_eq!(ids1[0], "wf-asc-00", "asc: oldest first");
    assert_eq!(ids1[1], "wf-asc-01");

    let cursor1 = next_cursor(&page1).expect("page 1 must have next_cursor");

    let (status, page2) = get_json(
        &app,
        &format!("/workflows?page_size=2&order=asc&cursor={cursor1}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let ids2 = page_ids(&page2);
    assert_eq!(ids2[0], "wf-asc-02");
    assert_eq!(ids2[1], "wf-asc-03");
    assert!(
        next_cursor(&page2).is_none(),
        "last page next_cursor must be null"
    );
}

#[tokio::test]
async fn workflow_list_pagination_keyset_stability_under_concurrent_inserts() {
    // Fetch page 1, insert new rows with newer created_at, then fetch page 2
    // via cursor. The new rows must NOT appear on page 2. A fresh fetch puts
    // them on page 0. No row may be duplicated or skipped.
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let app = harvest_api_router(api_state);

    // Seed 4 "old" workflows with ts < 2026.
    for i in 0..4u64 {
        let exec_id = seed_workflow(
            &database_url,
            ShardId::new(0),
            "billing",
            &format!("wf-stab-{i:02}"),
            None,
        )
        .await;
        let ts =
            jiff::Timestamp::from_second(1_700_000_000 + i64::try_from(i).unwrap() * 10).unwrap();
        set_created_at(&database_url, exec_id, ts).await;
    }

    // Page 1 (desc, page_size=2) → rows 3,2.
    let (status, page1) = get_json(&app, "/workflows?page_size=2").await;
    assert_eq!(status, StatusCode::OK);
    let ids1 = page_ids(&page1);
    assert_eq!(ids1.len(), 2);

    let cursor1 = next_cursor(&page1).expect("must have next_cursor");

    // Insert 2 "new" rows with future timestamps that would sort before the
    // cursor. A fresh request shows them on page 1.
    for i in 0..2u64 {
        let exec_id = seed_workflow(
            &database_url,
            ShardId::new(0),
            "billing",
            &format!("wf-new-{i}"),
            None,
        )
        .await;
        let ts = jiff::Timestamp::from_second(2_000_000_000 + i64::try_from(i).unwrap()).unwrap();
        set_created_at(&database_url, exec_id, ts).await;
    }

    // Page 2 via cursor must return rows 1,0 — the new rows are after the
    // cursor boundary and must NOT appear here.
    let (status, page2) = get_json(&app, &format!("/workflows?page_size=2&cursor={cursor1}")).await;
    assert_eq!(status, StatusCode::OK);
    let ids2 = page_ids(&page2);
    assert_eq!(ids2.len(), 2);

    // No duplicates between page 1 and page 2.
    for id in &ids1 {
        assert!(!ids2.contains(id), "row {id} duplicated across pages");
    }
    // New rows must not appear on page 2.
    assert!(!ids2.contains(&"wf-new-0".to_string()));
    assert!(!ids2.contains(&"wf-new-1".to_string()));
}

#[tokio::test]
async fn workflow_list_pagination_sharded_global_order() {
    let ((shard0_url, shard1_url), _container) = setup_sharded_databases().await;
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(build_two_shard_pool(&shard0_url, &shard1_url));
    let app = harvest_api_router(api_state);

    // Shard 0: 3 workflows, timestamps t+0, t+20, t+40.
    // Shard 1: 3 workflows, timestamps t+10, t+30, t+50.
    // Expected desc order: s1-2(t+50), s0-2(t+40), s1-1(t+30), s0-1(t+20), s1-0(t+10), s0-0(t+0).
    let base_ts: i64 = 1_750_000_000;
    for i in 0..3u64 {
        let exec_id = seed_workflow(
            &shard0_url,
            ShardId::new(0),
            "billing",
            &format!("wf-s0-{i}"),
            None,
        )
        .await;
        set_created_at(
            &shard0_url,
            exec_id,
            jiff::Timestamp::from_second(base_ts + i64::try_from(i).unwrap() * 20).unwrap(),
        )
        .await;
    }
    for i in 0..3u64 {
        let exec_id = seed_workflow(
            &shard1_url,
            ShardId::new(1),
            "billing",
            &format!("wf-s1-{i}"),
            None,
        )
        .await;
        set_created_at(
            &shard1_url,
            exec_id,
            jiff::Timestamp::from_second(base_ts + 10 + i64::try_from(i).unwrap() * 20).unwrap(),
        )
        .await;
    }

    // Page through all 6 with page_size=2.
    let mut all_ids = Vec::new();
    let mut url = "/workflows?page_size=2".to_string();
    loop {
        let (status, page) = get_json(&app, &url).await;
        assert_eq!(status, StatusCode::OK);
        let ids = page_ids(&page);
        assert!(!ids.is_empty(), "page must be non-empty");
        all_ids.extend(ids);
        match next_cursor(&page) {
            Some(c) => url = format!("/workflows?page_size=2&cursor={c}"),
            None => break,
        }
    }

    // All 6 rows present, no duplicates.
    assert_eq!(all_ids.len(), 6, "all 6 rows must appear across pages");
    let mut sorted = all_ids.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), 6, "no row must appear twice");

    // Global order is newest-first (desc).
    assert_eq!(all_ids[0], "wf-s1-2");
    assert_eq!(all_ids[1], "wf-s0-2");
    assert_eq!(all_ids[2], "wf-s1-1");
}

// ─── Issue #506: typed comparison & set predicates ──────────────────────────

/// Extract `workflow_id`s from either a bare array or a `{ workflows: [...] }`
/// pagination envelope (issue #498), so predicate tests can run with or without
/// pagination params.
fn workflow_ids_any(value: &Value) -> Vec<String> {
    let array = value
        .as_array()
        .or_else(|| value.get("workflows").and_then(Value::as_array))
        .expect("expected a workflow array or a paginated envelope");
    array
        .iter()
        .map(|row| {
            row["workflow_id"]
                .as_str()
                .expect("workflow_id must be a string")
                .to_string()
        })
        .collect()
}

/// Seed a `{ amount, phase, retry_count }` fixture covering numeric and string
/// attributes, then prove each predicate isolates exactly the right subset.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn workflow_search_attr_predicate_comparison_and_set() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool));
    let app = harvest_api_router(api_state);

    // amount/phase/retry_count fixtures. `small-amount` deliberately probes the
    // string-vs-number coercion regression: amount=100 must sort ABOVE amount=20
    // numerically, not lexically ("100" < "20" as strings).
    let _big = seed_workflow(
        &database_url,
        ShardId::new(0),
        "payment",
        "wf-big",
        Some(json!({ "amount": 15000, "phase": "blocked", "retry_count": 5 })),
    )
    .await;
    let _mid = seed_workflow(
        &database_url,
        ShardId::new(0),
        "payment",
        "wf-mid",
        Some(json!({ "amount": 100, "phase": "awaiting_approval", "retry_count": 3 })),
    )
    .await;
    let _small = seed_workflow(
        &database_url,
        ShardId::new(0),
        "payment",
        "wf-small",
        Some(json!({ "amount": 20, "phase": "running", "retry_count": 0 })),
    )
    .await;
    // A row whose amount is stored as a STRING — comparison ops must exclude it
    // (typed numeric comparison only matches number-typed stored values).
    let _stramount = seed_workflow(
        &database_url,
        ShardId::new(0),
        "payment",
        "wf-str-amount",
        Some(json!({ "amount": "99999", "phase": "blocked", "retry_count": 9 })),
    )
    .await;

    // amount > 10000 → only the 15000 row (string "99999" excluded).
    let (status, body) = get_json(&app, "/workflows?search_attr_filter=amount:gt:10000").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(workflow_ids_any(&body), vec!["wf-big".to_string()]);

    // Numeric regression: amount > 20 → {15000, 100} but NOT 20 and NOT the
    // string "99999". If this were lexical, "100" > "20" would be false.
    let (_, body) = get_json(&app, "/workflows?search_attr_filter=amount:gt:20").await;
    let mut ids = workflow_ids_any(&body);
    ids.sort();
    assert_eq!(ids, vec!["wf-big".to_string(), "wf-mid".to_string()]);

    // phase IN (blocked, awaiting_approval) → union (string set).
    let (_, body) = get_json(
        &app,
        "/workflows?search_attr_filter=phase:in:blocked,awaiting_approval",
    )
    .await;
    let mut ids = workflow_ids_any(&body);
    ids.sort();
    assert_eq!(
        ids,
        vec![
            "wf-big".to_string(),
            "wf-mid".to_string(),
            "wf-str-amount".to_string(),
        ]
    );

    // retry_count >= 3 AND phase = blocked → intersection. Only wf-big
    // (retry 5, blocked) and wf-str-amount (retry 9, blocked) qualify.
    let (_, body) = get_json(
        &app,
        "/workflows?search_attr_filter=retry_count:gte:3&search_attr_filter=phase:eq:blocked",
    )
    .await;
    let mut ids = workflow_ids_any(&body);
    ids.sort();
    assert_eq!(ids, vec!["wf-big".to_string(), "wf-str-amount".to_string()]);

    // phase exists → every row has a phase key (all 4).
    let (_, body) = get_json(&app, "/workflows?search_attr_filter=phase:exists").await;
    assert_eq!(workflow_ids_any(&body).len(), 4);

    // amount < 100 → only the 20 row (numeric; string "99999" excluded).
    let (_, body) = get_json(&app, "/workflows?search_attr_filter=amount:lt:100").await;
    assert_eq!(workflow_ids_any(&body), vec!["wf-small".to_string()]);

    // phase != blocked → key present and not "blocked": wf-mid + wf-small.
    let (_, body) = get_json(&app, "/workflows?search_attr_filter=phase:ne:blocked").await;
    let mut ids = workflow_ids_any(&body);
    ids.sort();
    assert_eq!(ids, vec!["wf-mid".to_string(), "wf-small".to_string()]);
}

/// A number bound keeps every digit, and an `IN` list has no length limit.
/// The SQLite twin is `search_attr_filter_keeps_every_digit_and_long_sets`.
#[tokio::test]
async fn workflow_search_attr_predicate_keeps_every_digit_and_long_sets() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool));
    let app = harvest_api_router(api_state);
    for (id, attrs) in [
        (
            "wf-int",
            json!({ "amount": 100, "n": 9_007_199_254_740_993_i64, "customer": "c7" }),
        ),
        (
            "wf-real",
            json!({ "amount": 0.1, "n": 1.5, "customer": "x" }),
        ),
    ] {
        seed_workflow(&database_url, ShardId::new(0), "payment", id, Some(attrs)).await;
    }

    let names: Vec<String> = (0..600).map(|i| format!("c{i}")).collect();
    let mut numbers: Vec<String> = (0..500).map(|i| i.to_string()).collect();
    numbers.push("9007199254740993".to_owned());
    for (query, expected) in [
        ("amount:gte:100.000000000000000001".to_owned(), vec![]),
        (
            "amount:lt:100.000000000000000001".to_owned(),
            vec!["wf-int", "wf-real"],
        ),
        ("amount:lte:0.1".to_owned(), vec!["wf-real"]),
        ("amount:eq:0.1".to_owned(), vec!["wf-real"]),
        ("n:eq:9007199254740993.0".to_owned(), vec!["wf-int"]),
        ("n:ne:9007199254740993.0".to_owned(), vec!["wf-real"]),
        (format!("customer:in:{}", names.join(",")), vec!["wf-int"]),
        (format!("n:in:{}", numbers.join(",")), vec!["wf-int"]),
    ] {
        let (status, body) = get_json(&app, format!("/workflows?search_attr_filter={query}")).await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        assert_eq!(sorted_ids(&body), expected, "{query}");
    }
    for (filter, expected) in [
        ("attrs.n = 9007199254740993.0", vec!["wf-int"]),
        ("attrs.amount >= 100.000000000000000001", vec![]),
        (
            "attrs.amount < 100.000000000000000001",
            vec!["wf-int", "wf-real"],
        ),
    ] {
        let (status, body) = get_json(&app, format!("/workflows?filter={}", enc(filter))).await;
        assert_eq!(status, StatusCode::OK, "{filter}: {body}");
        assert_eq!(sorted_ids(&body), expected, "{filter}");
    }
}

/// Malformed predicates return `400` naming the offending param; nested `.`-path
/// keys are rejected.
#[tokio::test]
async fn workflow_search_attr_predicate_invalid_returns_400() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool));
    let app = harvest_api_router(api_state);

    // Unknown operator.
    let (status, body) = get_json(&app, "/workflows?search_attr_filter=amount:between:1").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.to_string().contains("between"),
        "error should name the bad op, got {body}"
    );

    // Non-numeric value for a comparison op.
    let (status, body) = get_json(&app, "/workflows?search_attr_filter=amount:gt:lots").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.to_string().contains("numeric"),
        "error should explain numeric requirement, got {body}"
    );

    // Nested path key.
    let (status, body) = get_json(&app, "/workflows?search_attr_filter=a.b:eq:1").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.to_string().contains("nested") || body.to_string().contains("top-level"),
        "error should reject nested paths, got {body}"
    );

    // Missing value for eq.
    let (status, _) = get_json(&app, "/workflows?search_attr_filter=amount:eq").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// A comparison predicate narrows on the `?` key-existence operator (issue #506).
/// This proves the index path: it hits the existing `idx_harvest_we_search` GIN
/// index, not a full per-row scan.
#[tokio::test]
async fn workflow_search_attr_predicate_comparison_uses_gin_index() {
    let (database_url, _container) = setup_single_database().await;

    let _seed = seed_workflow(
        &database_url,
        ShardId::new(0),
        "payment",
        "wf-explain",
        Some(json!({ "amount": 15000 })),
    )
    .await;

    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("failed to connect for EXPLAIN");
    conn.batch_execute("SET enable_seqscan = off")
        .await
        .expect("disable seqscan should succeed");

    // Mirrors the SQL the Cmp predicate builds: existence narrows on GIN, then a
    // numeric recheck.
    let plans: Vec<ExplainRow> = diesel::sql_query(
        "EXPLAIN SELECT id FROM harvest_workflow_executions \
         WHERE search_attrs ? 'amount' \
         AND jsonb_typeof(search_attrs -> 'amount') = 'number' \
         AND (search_attrs ->> 'amount')::numeric > 10000",
    )
    .load(&mut conn)
    .await
    .expect("EXPLAIN should succeed");

    let plan_text = plans
        .into_iter()
        .map(|row| row.plan)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("idx_harvest_we_search"),
        "expected EXPLAIN plan to use idx_harvest_we_search, got:\n{plan_text}"
    );
}

/// The list of the agents that are due to wake reads only the agents in the
/// range (issue #2267). The SQL mirrors the bound shape that the `filter`
/// grammar compiles for
/// `workflow_name = 'agent' AND attrs.agent_status = 'idle' AND
/// attrs.agent_next_wake_at < N`.
#[tokio::test]
async fn the_agent_wake_list_uses_the_agent_wake_index() {
    let (database_url, _container) = setup_single_database().await;

    let _seed = seed_workflow(
        &database_url,
        ShardId::new(0),
        "agent",
        "support/ada",
        Some(json!({ "agent_status": "idle", "agent_next_wake_at": 1_730_000_000_000_i64 })),
    )
    .await;

    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("failed to connect for EXPLAIN");
    conn.batch_execute("SET enable_seqscan = off")
        .await
        .expect("disable seqscan should succeed");

    let plans: Vec<ExplainRow> = diesel::sql_query(
        "EXPLAIN SELECT id FROM harvest_workflow_executions \
         WHERE (harvest_workflow_executions.workflow_name = $1 \
           AND harvest_workflow_executions.search_attrs @> $2 \
           AND (harvest_workflow_executions.search_attrs ? $3 \
           AND jsonb_typeof(harvest_workflow_executions.search_attrs -> $3) = 'number' \
           AND (harvest_workflow_executions.search_attrs ->> $3)::numeric < $4::numeric))",
    )
    .bind::<diesel::sql_types::Text, _>("agent")
    .bind::<diesel::sql_types::Jsonb, _>(json!({ "agent_status": "idle" }))
    .bind::<diesel::sql_types::Text, _>("agent_next_wake_at")
    .bind::<diesel::sql_types::Text, _>("1730000000001")
    .load(&mut conn)
    .await
    .expect("EXPLAIN should succeed");

    let plan_text = plans
        .into_iter()
        .map(|row| row.plan)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("idx_harvest_we_agent_wake") && plan_text.contains("Index Cond"),
        "expected a range read on idx_harvest_we_agent_wake, got:\n{plan_text}"
    );
}

/// Predicates push down per shard and the k-way merge composes with keyset
/// pagination — no row duplicated or skipped (issue #506 cross-shard AC).
#[tokio::test]
async fn workflow_search_attr_predicate_applies_across_shards_with_pagination() {
    let ((shard0_url, shard1_url), _container) = setup_sharded_databases().await;
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(build_two_shard_pool(&shard0_url, &shard1_url));
    let app = harvest_api_router(api_state);

    // Three matching rows spread across two shards, plus one non-matching row.
    for (url, shard, id, amount) in [
        (&shard0_url, ShardId::new(0), "wf-s0-a", 50000),
        (&shard0_url, ShardId::new(0), "wf-s0-b", 30000),
        (&shard1_url, ShardId::new(1), "wf-s1-a", 20000),
        (&shard1_url, ShardId::new(1), "wf-s1-low", 5),
    ] {
        let _ = seed_workflow(
            url,
            shard,
            "payment",
            id,
            Some(json!({ "amount": amount, "phase": "blocked" })),
        )
        .await;
    }

    // Page through amount > 10000 with page_size=2; expect exactly the 3 >10k
    // rows across pages, each once, never the amount=5 row.
    let mut all_ids: Vec<String> = Vec::new();
    let mut uri =
        "/workflows?search_attr_filter=amount:gt:10000&page_size=2&order=desc".to_string();
    loop {
        let (status, body) = get_json(&app, uri.clone()).await;
        assert_eq!(status, StatusCode::OK);
        all_ids.extend(workflow_ids_any(&body));
        match body.get("next_cursor").and_then(Value::as_str) {
            Some(cursor) => {
                uri = format!(
                    "/workflows?search_attr_filter=amount:gt:10000&page_size=2&order=desc&cursor={cursor}"
                );
            }
            None => break,
        }
    }

    let mut sorted = all_ids.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(
        sorted,
        vec![
            "wf-s0-a".to_string(),
            "wf-s0-b".to_string(),
            "wf-s1-a".to_string()
        ],
        "predicate must select exactly the >10k rows across shards, no dup/skip"
    );
}

/// Backdate every event of an execution so it appears stalled (no event in the
/// last N minutes) to the `no_progress_minutes` scanner.
async fn backdate_events(database_url: &str, exec_id: ExecutionId, minutes: i64) {
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(database_url)
        .await
        .expect("failed to connect to backdate events");
    let sql = format!(
        "UPDATE harvest_events SET timestamp = NOW() - INTERVAL '{minutes} minutes' \
         WHERE workflow_exec_id = '{}'",
        exec_id.as_uuid()
    );
    autumn_harvest::append_only::with_guard_off(&mut conn, async |c| {
        diesel::sql_query(sql).execute(c).await
    })
    .await
    .expect("backdate update should succeed");
}

/// Regression for issue #506 review finding #1: `search_attr_filter` (and the
/// legacy `search_attr`) must narrow the stalled-workflow (`no_progress_minutes`)
/// path, not be silently dropped.
#[tokio::test]
async fn stalled_workflow_path_applies_search_attr_predicate() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool));
    let app = harvest_api_router(api_state);

    let blocked = seed_workflow(
        &database_url,
        ShardId::new(0),
        "payment",
        "wf-stalled-blocked",
        Some(json!({ "phase": "blocked", "amount": 50000 })),
    )
    .await;
    let open = seed_workflow(
        &database_url,
        ShardId::new(0),
        "payment",
        "wf-stalled-open",
        Some(json!({ "phase": "open", "amount": 10 })),
    )
    .await;
    // Make both look stalled: no event progress for 10 minutes.
    backdate_events(&database_url, blocked, 10).await;
    backdate_events(&database_url, open, 10).await;

    // Typed predicate must narrow the stalled set to only the blocked row.
    let (status, body) = get_json(
        &app,
        "/workflows?no_progress_minutes=5&search_attr_filter=phase:eq:blocked",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        workflow_ids(&body),
        vec!["wf-stalled-blocked".to_string()],
        "stalled path must honor search_attr_filter"
    );

    // Numeric comparison on the stalled path too.
    let (_, body) = get_json(
        &app,
        "/workflows?no_progress_minutes=5&search_attr_filter=amount:gt:1000",
    )
    .await;
    assert_eq!(workflow_ids(&body), vec!["wf-stalled-blocked".to_string()]);

    // Legacy search_attr is also honored on the stalled path now.
    let (_, body) = get_json(
        &app,
        "/workflows?no_progress_minutes=5&search_attr=phase:open",
    )
    .await;
    assert_eq!(workflow_ids(&body), vec!["wf-stalled-open".to_string()]);

    // Sanity: without a predicate, both stalled rows are returned.
    let (_, body) = get_json(&app, "/workflows?no_progress_minutes=5").await;
    let mut ids = workflow_ids(&body);
    ids.sort();
    assert_eq!(
        ids,
        vec![
            "wf-stalled-blocked".to_string(),
            "wf-stalled-open".to_string()
        ]
    );
}

// ── Issue #1982: the `filter` grammar and the change stream ──────────────────

/// Percent-encodes a filter for a query string.
fn enc(raw: &str) -> String {
    let mut out = String::new();
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            let _ = std::fmt::Write::write_fmt(&mut out, format_args!("%{byte:02X}"));
        }
    }
    out
}

fn sorted_ids(value: &Value) -> Vec<String> {
    let mut ids = workflow_ids(value);
    ids.sort();
    ids
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn filter_or_precedence_and_grouping() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool));
    let app = harvest_api_router(api_state);

    for (id, attrs) in [
        ("w-a", json!({ "a": 1 })),
        ("w-ac", json!({ "a": 1, "c": 1 })),
        ("w-b", json!({ "b": 1 })),
        ("w-bc", json!({ "b": 1, "c": 1 })),
        ("w-c", json!({ "c": 1 })),
    ] {
        seed_workflow(&database_url, ShardId::new(0), "flow", id, Some(attrs)).await;
    }
    seed_workflow(&database_url, ShardId::new(0), "other", "w-other", None).await;

    let ids = |body: &Value| sorted_ids(body);
    let list = |filter: &str| format!("/workflows?filter={}", enc(filter));

    // AND binds tighter than OR: a OR (b AND c).
    let (status, body) = get_json(&app, list("attrs.a = 1 OR attrs.b = 1 AND attrs.c = 1")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(ids(&body), ["w-a", "w-ac", "w-bc"]);

    // (a AND c) OR b.
    let (_, body) = get_json(&app, list("attrs.a = 1 AND attrs.c = 1 OR attrs.b = 1")).await;
    assert_eq!(ids(&body), ["w-ac", "w-b", "w-bc"]);

    // A group changes the result: (a OR b) AND c.
    let (_, body) = get_json(&app, list("(attrs.a = 1 OR attrs.b = 1) AND attrs.c = 1")).await;
    assert_eq!(ids(&body), ["w-ac", "w-bc"]);

    // A system field in an OR branch.
    let (_, body) = get_json(&app, list("workflow_name = 'other' OR attrs.b = 1")).await;
    assert_eq!(ids(&body), ["w-b", "w-bc", "w-other"]);

    // IN, EXISTS and != on attributes.
    let (_, body) = get_json(&app, list("attrs.c EXISTS AND attrs.a != 2")).await;
    assert_eq!(ids(&body), ["w-ac"]);
    let (_, body) = get_json(&app, list("workflow_name IN ('other') OR attrs.a IN (1)")).await;
    assert_eq!(ids(&body), ["w-a", "w-ac", "w-other"]);

    // Quotes decide the type: the string "1" matches no number.
    let (_, body) = get_json(&app, list("attrs.a = '1'")).await;
    assert_eq!(ids(&body), Vec::<String>::new());

    // Repeated filters, and other parameters, join with AND.
    let uri = format!(
        "{}&filter={}&workflow_name=flow",
        list("attrs.a = 1 OR attrs.b = 1"),
        enc("attrs.c = 1")
    );
    let (_, body) = get_json(&app, uri).await;
    assert_eq!(ids(&body), ["w-ac", "w-bc"]);

    // The filter composes with `state` and with pagination.
    let (_, body) = get_json(
        &app,
        format!(
            "{}&state=RUNNING&page_size=2",
            list("attrs.c = 1 OR attrs.a = 1")
        ),
    )
    .await;
    assert_eq!(
        body["workflows"].as_array().map(Vec::len),
        Some(2),
        "{body}"
    );
    let cursor = body["next_cursor"]
        .as_str()
        .expect("a second page")
        .to_string();
    let (_, next) = get_json(
        &app,
        format!(
            "{}&state=RUNNING&page_size=2&cursor={}",
            list("attrs.c = 1 OR attrs.a = 1"),
            enc(&cursor)
        ),
    )
    .await;
    let mut both: Vec<String> = body["workflows"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(next["workflows"].as_array().into_iter().flatten())
        .map(|row| row["workflow_id"].as_str().unwrap_or_default().to_string())
        .collect();
    both.sort();
    assert_eq!(both, ["w-a", "w-ac", "w-bc", "w-c"]);
}

#[tokio::test]
async fn filter_errors_return_400() {
    let (database_url, _container) = setup_single_database().await;
    let pool = build_pool(&database_url);
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool));
    let app = harvest_api_router(api_state);

    for (filter, needle) in [
        ("attrs.a = 1 OR state = 'RUNNING'", "index"),
        ("(attrs.a = 1", "')'"),
        ("attrs.a.b = 1", "nested"),
        ("phase = 'x'", "unknown field"),
        ("state = 'MIGRATED'", "state=MIGRATED"),
        ("attrs.a > 1e-2000000000", "out of range"),
    ] {
        let (status, body) = get_json(&app, format!("/workflows?filter={}", enc(filter))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{filter:?}: {body}");
        assert!(body.to_string().contains(needle), "{filter:?}: {body}");
    }

    // The anchor rule reads every `filter` value of the request together.
    let uri = format!(
        "/workflows?filter={}&filter={}",
        enc("attrs.tenant = 'x'"),
        enc("state = 'RUNNING' OR owner = 'alice'")
    );
    let (status, body) = get_json(&app, uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let uri = format!(
        "/workflows?filter={}&filter={}",
        enc("state = 'RUNNING'"),
        enc("state = 'RUNNING' OR owner = 'alice'")
    );
    let (status, body) = get_json(&app, uri).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // An empty value is absent, the same as `state=`.
    let (status, body) = get_json(&app, "/workflows?filter=%20").await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // The predicate limit counts every `filter` value of the request.
    let many = (0..33)
        .map(|i| format!("filter={}", enc(&format!("attrs.k{i} EXISTS"))))
        .collect::<Vec<_>>()
        .join("&");
    let (status, body) = get_json(&app, format!("/workflows?{many}")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.to_string().contains("more than 32 predicates"),
        "{body}"
    );
}

#[tokio::test]
async fn filter_applies_on_the_stalled_path_and_across_shards() {
    let ((shard0_url, shard1_url), _container) = setup_sharded_databases().await;
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(build_two_shard_pool(&shard0_url, &shard1_url));
    let app = harvest_api_router(api_state);

    let blocked = seed_workflow(
        &shard0_url,
        ShardId::new(0),
        "payment",
        "s0-blocked",
        Some(json!({ "phase": "blocked" })),
    )
    .await;
    let big = seed_workflow(
        &shard1_url,
        ShardId::new(1),
        "payment",
        "s1-big",
        Some(json!({ "amount": 50_000 })),
    )
    .await;
    let small = seed_workflow(
        &shard1_url,
        ShardId::new(1),
        "payment",
        "s1-small",
        Some(json!({ "amount": 10 })),
    )
    .await;
    backdate_events(&shard0_url, blocked, 10).await;
    backdate_events(&shard1_url, big, 10).await;
    backdate_events(&shard1_url, small, 10).await;

    let filter = enc("attrs.phase = 'blocked' OR attrs.amount > 1000");
    let (status, body) = get_json(&app, format!("/workflows?filter={filter}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(sorted_ids(&body), ["s0-blocked", "s1-big"]);

    let (status, body) = get_json(
        &app,
        format!("/workflows?no_progress_minutes=5&filter={filter}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(sorted_ids(&body), ["s0-blocked", "s1-big"]);
}

#[tokio::test]
async fn filter_or_explain_uses_the_search_index() {
    let (database_url, _container) = setup_single_database().await;
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("connect for the fixture");
    // 20 000 rows. Few rows match either branch, so the planner must find
    // them through the GIN index, not through a scan in `created_at` order.
    conn.batch_execute(
        "INSERT INTO harvest_workflow_executions
            (workflow_name, workflow_id, shard_id, state, input, started_at, search_attrs)
         SELECT 'payment', 'fx-' || g, 0, 'RUNNING', '{}'::jsonb, NOW(),
                CASE
                    WHEN g % 1000 = 0 THEN jsonb_build_object('phase', 'blocked')
                    WHEN g % 997 = 0 THEN jsonb_build_object('phase', 'open', 'amount', g)
                    ELSE jsonb_build_object('phase', 'p' || (g % 50))
                END
         FROM generate_series(1, 20000) AS g;
         ANALYZE harvest_workflow_executions;",
    )
    .await
    .expect("seed the fixture");

    let filter = enc("attrs.phase = 'blocked' OR attrs.amount > 10000");
    let plan =
        autumn_harvest_plugin::api::explain_workflow_list(&mut conn, &format!("filter={filter}"))
            .await
            .expect("EXPLAIN of the list query")
            .join("\n");
    assert!(
        plan.contains("BitmapOr"),
        "the OR must join index scans:\n{plan}"
    );
    assert_eq!(
        plan.matches("Bitmap Index Scan on idx_harvest_we_search")
            .count(),
        2,
        "each OR branch must use idx_harvest_we_search:\n{plan}"
    );
    assert!(!plan.contains("Seq Scan"), "no full scan:\n{plan}");
}

/// Reads SSE frames until one has `event: <name>`, or the deadline passes.
async fn wait_for_sse_event(
    response: axum::response::Response,
    name: &str,
    deadline: std::time::Duration,
) -> Option<String> {
    use futures::StreamExt as _;
    let mut stream = response.into_body().into_data_stream();
    let mut buf = String::new();
    let sleep = tokio::time::sleep(deadline);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            () = &mut sleep => return None,
            chunk = stream.next() => match chunk {
                Some(Ok(bytes)) => {
                    buf.push_str(&String::from_utf8_lossy(&bytes));
                    while let Some(idx) = buf.find("\n\n") {
                        let frame: String = buf[..idx].to_string();
                        buf.drain(..idx + 2);
                        if frame.lines().any(|l| l.trim_end() == format!("event: {name}")) {
                            return Some(frame);
                        }
                    }
                }
                Some(Err(_)) | None => return None,
            }
        }
    }
}

#[tokio::test]
async fn change_stream_sends_changed_after_an_event() {
    let (database_url, _container) = setup_single_database().await;
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(build_pool(&database_url)));
    api_state
        .set_workflow_result_notification_database_urls([(ShardId::new(0), database_url.clone())]);
    let app = harvest_api_router(api_state);

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/workflows/changes/stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("open the change stream");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("text/event-stream"))
    );

    // The stream listens before it returns, so this NOTIFY is not lost.
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("connect to notify");
    let payload = json!({
        "workflow_exec_id": uuid::Uuid::new_v4(),
        "event_count": 1,
        "last_event_type": "TimerFired",
    });
    diesel::sql_query("SELECT pg_notify('harvest_events', $1)")
        .bind::<diesel::sql_types::Text, _>(payload.to_string())
        .execute(&mut conn)
        .await
        .expect("notify");

    let frame = wait_for_sse_event(response, "changed", std::time::Duration::from_secs(10))
        .await
        .expect("a changed frame after the NOTIFY");
    assert!(frame.contains("\"notifications\":"), "{frame}");
    wire_contract::changed_frame_shape(&wire_contract::parse_sse_frame(&frame).expect("a frame"));
    // The frame names no run and holds no payload.
    assert!(!frame.contains("TimerFired"), "{frame}");
    assert!(
        !frame.contains(
            &payload["workflow_exec_id"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        ),
        "{frame}"
    );
}

#[tokio::test]
async fn change_stream_needs_admin_and_a_notification_url() {
    let (database_url, _container) = setup_single_database().await;

    // No admin boundary and no session: 401.
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(build_pool(&database_url)));
    api_state
        .set_workflow_result_notification_database_urls([(ShardId::new(0), database_url.clone())]);
    let app = harvest_api_router(api_state);
    let (status, _) = get_json(&app, "/workflows/changes/stream").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Admin, but no notification URL: 503.
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(build_pool(&database_url)));
    let app = harvest_api_router(api_state);
    let (status, body) = get_json(&app, "/workflows/changes/stream").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
}

#[tokio::test]
async fn filter_applies_on_the_history_bloat_path() {
    let (database_url, _container) = setup_single_database().await;
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(build_pool(&database_url)));
    let app = harvest_api_router(api_state);

    for (id, attrs) in [
        ("b-a", json!({ "a": 1 })),
        ("b-b", json!({ "b": 1 })),
        ("b-c", json!({ "c": 1 })),
    ] {
        seed_workflow(&database_url, ShardId::new(0), "flow", id, Some(attrs)).await;
    }
    let uri = format!(
        "/workflows?history_bloat_min_events=1&filter={}",
        enc("attrs.a = 1 OR attrs.b = 1")
    );
    let (status, body) = get_json(&app, uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(sorted_ids(&body), ["b-a", "b-b"]);
}

async fn get_html(app: &HarvestApiApp, uri: &str) -> (StatusCode, String) {
    let response = app
        .clone()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .expect("GET request failed");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read the body");
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn vantage_list_filter_and_live_detail_page() {
    let (database_url, _container) = setup_single_database().await;
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(build_pool(&database_url)));
    let ui = autumn_harvest_plugin::harvest_ui_router(api_state);

    let live = seed_workflow(
        &database_url,
        ShardId::new(0),
        "flow",
        "ui-live",
        Some(json!({ "phase": "blocked" })),
    )
    .await;
    let other = seed_workflow(
        &database_url,
        ShardId::new(0),
        "flow",
        "ui-other",
        Some(json!({ "phase": "open" })),
    )
    .await;
    let row = |id: ExecutionId| format!("workflows/{id}");

    // The list applies the filter and marks its live regions.
    let filter = enc("attrs.phase = 'blocked' OR attrs.amount > 10");
    let (status, html) = get_html(&ui, &format!("/workflows?filter={filter}")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains(&row(live)), "{html}");
    assert!(!html.contains(&row(other)), "{html}");
    assert!(
        html.contains(r#"id="live-results" data-live-region"#),
        "{html}"
    );
    assert!(html.contains(r#"<script src="assets/live.js" defer></script>"#));

    // A bad filter keeps the page, lists every row and shows the error inline.
    let (status, html) = get_html(&ui, &format!("/workflows?filter={}", enc("attrs.a ="))).await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains("invalid filter: expected a value"), "{html}");
    assert!(
        html.contains(&row(live)) && html.contains(&row(other)),
        "{html}"
    );

    // The detail page of a live run is live, with the newest event id.
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("connect");
    let newest: Option<i32> = autumn_harvest::schema::harvest_events::table
        .filter(autumn_harvest::schema::harvest_events::workflow_exec_id.eq(live.as_uuid()))
        .select(diesel::dsl::max(
            autumn_harvest::schema::harvest_events::event_id,
        ))
        .first(&mut conn)
        .await
        .expect("newest event id");
    let newest = newest.expect("a started run has an event");
    let (status, html) = get_html(&ui, &format!("/workflows/{live}")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains(r#"<script src="../assets/live.js" defer></script>"#),
        "{html}"
    );
    assert!(
        html.contains(&format!(r#"data-live-last-event-id="{newest}""#)),
        "{html}"
    );
    assert!(
        html.contains(&format!(
            r#"data-live-stream="../../executions/{live}/events/stream""#
        )),
        "{html}"
    );
    assert!(
        html.contains(r#"id="live-detail" data-live-region"#),
        "{html}"
    );
}

#[tokio::test]
async fn change_stream_ends_with_stream_error_when_a_listener_closes() {
    let (database_url, _container) = setup_single_database().await;
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(build_pool(&database_url)));
    api_state
        .set_workflow_result_notification_database_urls([(ShardId::new(0), database_url.clone())]);
    let app = harvest_api_router(api_state);
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/workflows/changes/stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("open the change stream");
    assert_eq!(response.status(), StatusCode::OK);

    // End the LISTEN backend of this test database.
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("connect");
    diesel::sql_query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE datname = current_database() AND query LIKE 'LISTEN%' \
         AND pid <> pg_backend_pid()",
    )
    .execute(&mut conn)
    .await
    .expect("terminate the listener");

    let frame = wait_for_sse_event(response, "stream-error", std::time::Duration::from_secs(10))
        .await
        .expect("a stream-error frame after the listener closes");
    assert!(frame.contains("listener_closed"), "{frame}");
    wire_contract::change_stream_error_shape(
        &wire_contract::parse_sse_frame(&frame).expect("a frame"),
    );
}

#[tokio::test]
async fn filter_that_names_a_canary_workflow_shows_it() {
    let (database_url, _container) = setup_single_database().await;
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(build_pool(&database_url)));
    let app = harvest_api_router(api_state);

    let canary = autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX;
    seed_workflow(
        &database_url,
        ShardId::new(0),
        canary,
        "c-1",
        Some(json!({ "x": 1 })),
    )
    .await;
    seed_workflow(
        &database_url,
        ShardId::new(0),
        "flow",
        "f-1",
        Some(json!({ "x": 1 })),
    )
    .await;

    // A filter that names the canary shows it, the same as `workflow_name=`.
    for filter in [
        format!("workflow_name = '{canary}'"),
        format!("workflow_name IN ('{canary}') OR attrs.y = 1"),
    ] {
        let (status, body) = get_json(&app, format!("/workflows?filter={}", enc(&filter))).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(sorted_ids(&body), ["c-1"], "{filter}");
    }

    // A filter that does not name it keeps the default exclusion.
    let (_, body) = get_json(&app, format!("/workflows?filter={}", enc("attrs.x = 1"))).await;
    assert_eq!(sorted_ids(&body), ["f-1"]);
    let filter = format!("workflow_name = '{canary}' OR attrs.x = 1");
    let (_, body) = get_json(&app, format!("/workflows?filter={}", enc(&filter))).await;
    assert_eq!(sorted_ids(&body), ["c-1", "f-1"]);
}

#[tokio::test]
async fn change_stream_signals_a_triage_update() {
    let (database_url, _container) = setup_single_database().await;
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(build_pool(&database_url)));
    api_state
        .set_workflow_result_notification_database_urls([(ShardId::new(0), database_url.clone())]);
    let app = harvest_api_router(api_state);
    let exec_id = seed_workflow(&database_url, ShardId::new(0), "flow", "t-1", None).await;

    let stream = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/workflows/changes/stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("open the change stream");
    assert_eq!(stream.status(), StatusCode::OK);

    // A triage update appends no event. It still changes `owner`, a
    // filterable field, so the list must hear about it.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("/workflows/{exec_id}/triage"))
                .header("content-type", "application/json")
                .body(Body::from(json!({ "owner": "alice" }).to_string()))
                .unwrap(),
        )
        .await
        .expect("triage");
    assert_eq!(response.status(), StatusCode::OK);

    let frame = wait_for_sse_event(stream, "changed", std::time::Duration::from_secs(10))
        .await
        .expect("a changed frame after the triage update");
    wire_contract::changed_frame_shape(&wire_contract::parse_sse_frame(&frame).expect("a frame"));
}

#[tokio::test]
async fn change_stream_signals_a_search_attribute_update() {
    let (database_url, _container) = setup_single_database().await;
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(build_pool(&database_url)));
    api_state
        .set_workflow_result_notification_database_urls([(ShardId::new(0), database_url.clone())]);
    let app = harvest_api_router(api_state);
    let exec_id = seed_workflow(&database_url, ShardId::new(0), "flow", "sa-1", None).await;

    let stream = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/workflows/changes/stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("open the change stream");
    assert_eq!(stream.status(), StatusCode::OK);

    // A workflow cycle can upsert search attributes and append no event, for
    // example when it then parks on a signal wait.
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("connect");
    let patch: std::collections::HashMap<String, Option<Value>> =
        std::iter::once(("phase".to_string(), Some(json!("blocked")))).collect();
    autumn_harvest::store::update_search_attrs(&mut conn, exec_id, &patch)
        .await
        .expect("update search attributes");

    let frame = wait_for_sse_event(stream, "changed", std::time::Duration::from_secs(10))
        .await
        .expect("a changed frame after the search attribute update");
    wire_contract::changed_frame_shape(&wire_contract::parse_sse_frame(&frame).expect("a frame"));
}
