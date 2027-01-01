//! The queue and task eligibility routes on SQLite.
//!
//! Each case is the twin of a test in `eligibility_tests.rs`. The app has a
//! control database, so a test can add the registry row of another
//! process. A test adds task rows to the Harvest file on a queue that the
//! app does not poll, so no driver claims them.
//!
//! One file is one shard, and each process may drive it. So no row of this
//! layout reports `wrong_shard_assignment`.

// The `#[workflow]` macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::time::Duration;

use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::config::{AutumnConfig, DatabaseConfig};
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// A workflow that the app registers. No test starts it.
#[workflow]
async fn eligibility_idle(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Ok(Value::Null)
}

/// The queue of each seeded task. The app does not poll it.
const QUEUE: &str = "test-queue";

fn control_pool(
    path: &Path,
) -> diesel_async::pooled_connection::deadpool::Pool<autumn_web::db::RuntimeConnection> {
    autumn_web::db::create_pool(&DatabaseConfig {
        url: Some(format!("sqlite://{}", path.display())),
        ..DatabaseConfig::default()
    })
    .expect("control pool")
    .expect("a url gives a pool")
}

/// Boot an app on `dir` with a control database and the `profile`.
fn app_with(dir: &Path, profile: &str) -> TestClient {
    let control_db = dir.join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    TestApp::new()
        .config(config)
        .profile(profile)
        .with_db(control_pool(&control_db))
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![eligibility_idle])
                .worker(
                    WorkerConfig {
                        worker_heartbeat_interval: Duration::from_millis(250),
                        ..WorkerConfig::default()
                    }
                    .with_queues(["default"]),
                )
                .sqlite_path(dir.join("app.harvest.db"))
                .api("/harvest"),
        )
        .build()
}

fn app(dir: &Path) -> TestClient {
    app_with(dir, "dev")
}

fn open(dir: &Path, name: &str) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(dir.join(name)).expect("database");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

/// A registry row of another process.
struct Worker<'a> {
    id: &'a str,
    queues: &'a [&'a str],
    build: &'a str,
    status: &'a str,
    max_concurrency: i64,
    in_flight: i64,
    labels: Value,
    /// Whether the process claims each queue, also an unlisted one.
    every_queue: bool,
    /// The stored handler set, or `None` for a row of an older build.
    handlers: Option<Value>,
}

impl Worker<'_> {
    const fn active(id: &str) -> Worker<'_> {
        Worker {
            id,
            queues: &[QUEUE],
            build: "v2",
            status: "Active",
            max_concurrency: 10,
            in_flight: 0,
            labels: Value::Null,
            every_queue: false,
            handlers: None,
        }
    }
}

/// Add the registry row of another process with a fresh heartbeat.
fn seed_worker(dir: &Path, worker: &Worker<'_>) {
    let labels = if worker.labels.is_null() {
        json!({})
    } else {
        worker.labels.clone()
    };
    open(dir, "control.db")
        .execute(
            "INSERT INTO harvest_fleet_workers \
             (worker_id, started_at, last_heartbeat_at, queues, shard_assignments, \
              max_concurrency, in_flight_count, host, version, status, build_id, labels, \
              max_concurrent_sessions, in_use_sessions, owner, pid, beat, every_queue, \
              handlers) \
             VALUES (?1, ?2, ?2, ?3, '[0]', ?4, ?5, 'elsewhere', '0.0.0', ?6, ?7, ?8, 0, 0, \
              'elsewhere', 1, 1, ?9, ?10)",
            rusqlite::params![
                worker.id,
                now_ms(),
                json!(worker.queues).to_string(),
                worker.max_concurrency,
                worker.in_flight,
                worker.status,
                worker.build,
                labels.to_string(),
                i32::from(worker.every_queue),
                worker.handlers.as_ref().map(Value::to_string),
            ],
        )
        .expect("seed a worker row");
}

/// A task row of the Harvest file.
#[derive(Default)]
struct Task<'a> {
    state: &'a str,
    build: Option<&'a str>,
    concurrency: Option<(&'a str, i64)>,
    requires: Option<&'a str>,
}

/// Add one task row on [`QUEUE`]. A build adds a `PAUSED` run that holds
/// it, so no driver touches the run. Returns the task id.
fn seed_task(dir: &Path, task: &Task<'_>) -> String {
    let task_id = uuid::Uuid::new_v4().to_string();
    let exec_id = uuid::Uuid::new_v4().to_string();
    let at = now_ms() - 5_000;
    let conn = open(dir, "app.harvest.db");
    if let Some(build) = task.build {
        conn.execute(
            "INSERT INTO harvest_executions \
             (exec_id, workflow_name, input_json, state, assigned_build_id) \
             VALUES (?1, 'eligibility_idle', 'null', 'PAUSED', ?2)",
            rusqlite::params![exec_id, build],
        )
        .expect("seed a run");
    }
    conn.execute(
        "INSERT INTO harvest_tasks \
         (task_id, exec_id, activity_id, name, input_json, queue, state, attempt, run_at, \
          seq, scheduled_at, concurrency_key, concurrency_cap, required_capabilities) \
         VALUES (?1, ?2, 'a-1', 'charge', 'null', ?3, ?4, 0, ?5, \
          (SELECT coalesce(max(seq), 0) + 1 FROM harvest_tasks), ?5, ?6, ?7, ?8)",
        rusqlite::params![
            task_id,
            exec_id,
            QUEUE,
            if task.state.is_empty() {
                "PENDING"
            } else {
                task.state
            },
            at,
            task.concurrency.map(|(key, _)| key),
            task.concurrency.map(|(_, cap)| cap),
            task.requires,
        ],
    )
    .expect("seed a task row");
    task_id
}

async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    let response = client.get(&format!("/harvest{path}")).send().await;
    let status = response.status.as_u16();
    (
        status,
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}

/// The reason codes of `worker` in `body`, or `None` when it is eligible.
fn reasons<'a>(body: &'a Value, worker: &str) -> Option<Vec<&'a str>> {
    body["ineligible_workers"]
        .as_array()
        .expect("ineligible list")
        .iter()
        .find(|row| row["worker_id"] == worker)
        .map(|row| {
            row["reason_codes"]
                .as_array()
                .expect("reason codes")
                .iter()
                .filter_map(Value::as_str)
                .collect()
        })
}

fn eligible_ids(body: &Value) -> Vec<&str> {
    body["eligible_workers"]
        .as_array()
        .expect("eligible list")
        .iter()
        .filter_map(|row| row["worker_id"].as_str())
        .collect()
}

/// Twin of `test_queue_and_task_eligibility_scenarios`.
#[tokio::test(flavor = "multi_thread")]
async fn queue_eligibility_names_each_worker_reason() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    seed_task(
        dir.path(),
        &Task {
            build: Some("v2"),
            ..Task::default()
        },
    );
    seed_task(
        dir.path(),
        &Task {
            concurrency: Some(("tenant-1", 1)),
            ..Task::default()
        },
    );
    // A claimed task on the same key fills its cap.
    seed_task(
        dir.path(),
        &Task {
            state: "RUNNING",
            concurrency: Some(("tenant-1", 1)),
            ..Task::default()
        },
    );
    seed_worker(dir.path(), &Worker::active("worker-eligible"));
    seed_worker(
        dir.path(),
        &Worker {
            build: "v1",
            ..Worker::active("worker-incompatible-build")
        },
    );
    seed_worker(
        dir.path(),
        &Worker {
            queues: &["other-queue"],
            ..Worker::active("worker-wrong-queue")
        },
    );
    seed_worker(
        dir.path(),
        &Worker {
            status: "Draining",
            ..Worker::active("worker-draining")
        },
    );
    seed_worker(
        dir.path(),
        &Worker {
            status: "Stopped",
            ..Worker::active("worker-stopped")
        },
    );
    seed_worker(
        dir.path(),
        &Worker {
            max_concurrency: 2,
            in_flight: 2,
            ..Worker::active("worker-full-capacity")
        },
    );

    let (status, body) = get(&client, "/admin/queues/test-queue/eligibility").await;

    assert_eq!(status, 200, "{body}");
    assert_eq!(body["queue_name"], QUEUE);
    assert_eq!(body["pending_count"], 2, "{body}");
    assert!(body["oldest_pending_age_secs"].as_i64().is_some(), "{body}");
    assert_eq!(body["required_build_ids"], json!(["v2"]));
    let eligible = eligible_ids(&body);
    assert!(eligible.contains(&"worker-eligible"), "{body}");
    assert!(eligible.contains(&"worker-full-capacity"), "{body}");
    // The v1 build cannot run the v2 task, and the other task waits on its
    // full concurrency key.
    assert_eq!(
        reasons(&body, "worker-incompatible-build"),
        Some(vec!["build_incompatible", "concurrency_saturated"])
    );
    assert!(
        reasons(&body, "worker-wrong-queue")
            .is_some_and(|codes| codes.contains(&"wrong_queue_subscription")),
        "{body}"
    );
    assert!(
        reasons(&body, "worker-draining").is_some_and(|codes| codes.contains(&"worker_draining")),
        "{body}"
    );
    assert!(
        reasons(&body, "worker-stopped").is_some_and(|codes| codes.contains(&"worker_stopped")),
        "{body}"
    );
    assert_eq!(body["summary"]["diagnosis"], "healthy");
    assert!(body["shards"]["0"].is_object(), "{body}");
}

/// Twin of `test_task_eligibility_endpoints`.
#[tokio::test(flavor = "multi_thread")]
async fn task_eligibility_reports_an_incompatible_build() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let task_id = seed_task(
        dir.path(),
        &Task {
            build: Some("v2"),
            ..Task::default()
        },
    );
    seed_worker(
        dir.path(),
        &Worker {
            build: "v1",
            ..Worker::active("worker-incompatible")
        },
    );

    let (status, body) = get(&client, &format!("/admin/tasks/{task_id}/eligibility")).await;

    assert_eq!(status, 200, "{body}");
    assert_eq!(body["task_id"], task_id);
    assert_eq!(body["queue_name"], QUEUE);
    assert_eq!(body["required_build_id"], "v2");
    assert_eq!(body["assigned_shard"], 0);
    assert_eq!(body["pending_count"], 1);
    assert_eq!(
        reasons(&body, "worker-incompatible"),
        Some(vec!["build_incompatible"])
    );
    // The process of the app polls only `default`, so no worker can run
    // the task.
    assert_eq!(body["summary"]["diagnosis"], "no_eligible_workers");
}

/// A driver that claims each queue serves a queue that its row does not
/// list. Postgres lists each queue of a worker, so it has no twin.
#[tokio::test(flavor = "multi_thread")]
async fn a_driver_that_claims_each_queue_serves_an_unlisted_queue() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let task_id = seed_task(dir.path(), &Task::default());
    seed_worker(
        dir.path(),
        &Worker {
            queues: &["other-queue"],
            every_queue: true,
            ..Worker::active("worker-every-queue")
        },
    );
    seed_worker(
        dir.path(),
        &Worker {
            queues: &["other-queue"],
            ..Worker::active("worker-listed-only")
        },
    );

    let (status, body) = get(&client, "/admin/queues/test-queue/eligibility").await;
    assert_eq!(status, 200, "{body}");
    assert!(
        eligible_ids(&body).contains(&"worker-every-queue"),
        "{body}"
    );
    assert_eq!(
        reasons(&body, "worker-listed-only"),
        Some(vec!["wrong_queue_subscription"])
    );
    assert_eq!(body["summary"]["diagnosis"], "healthy", "{body}");

    let (status, body) = get(&client, &format!("/admin/tasks/{task_id}/eligibility")).await;
    assert_eq!(status, 200, "{body}");
    assert!(
        eligible_ids(&body).contains(&"worker-every-queue"),
        "{body}"
    );
    assert_eq!(body["summary"]["diagnosis"], "healthy", "{body}");
}

/// A process claims only the activity types that it registers. A row with
/// a handler set that lacks the type of the backlog cannot run it. A row of
/// an older build has no handler set and counts for each type. The
/// Postgres registry stores no handler set, so it has no twin.
#[tokio::test(flavor = "multi_thread")]
async fn a_process_without_the_handler_of_the_task_is_not_eligible() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let task_id = seed_task(dir.path(), &Task::default());
    seed_worker(
        dir.path(),
        &Worker {
            handlers: Some(json!({ "activities": ["ship"], "workflows": [] })),
            ..Worker::active("worker-other-handler")
        },
    );

    // Each online process lacks the handler of `charge`.
    let (status, body) = get(&client, "/admin/queues/test-queue/eligibility").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        reasons(&body, "worker-other-handler"),
        Some(vec!["handler_not_registered"])
    );
    assert_eq!(
        body["summary"]["diagnosis"], "no_eligible_workers",
        "{body}"
    );
    let (status, body) = get(&client, &format!("/admin/tasks/{task_id}/eligibility")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        reasons(&body, "worker-other-handler"),
        Some(vec!["handler_not_registered"])
    );
    assert_eq!(
        body["summary"]["diagnosis"], "no_eligible_workers",
        "{body}"
    );

    seed_worker(
        dir.path(),
        &Worker {
            handlers: Some(json!({ "activities": ["charge"], "workflows": [] })),
            ..Worker::active("worker-charge")
        },
    );
    seed_worker(dir.path(), &Worker::active("worker-older-build"));
    let (status, body) = get(&client, &format!("/admin/tasks/{task_id}/eligibility")).await;
    assert_eq!(status, 200, "{body}");
    let eligible = eligible_ids(&body);
    assert!(eligible.contains(&"worker-charge"), "{body}");
    assert!(eligible.contains(&"worker-older-build"), "{body}");
    assert_eq!(body["summary"]["diagnosis"], "healthy", "{body}");
}

/// Twin of the `404` and `400` cases of the Postgres task route.
#[tokio::test(flavor = "multi_thread")]
async fn task_eligibility_answers_404_and_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let (status, _) = get(
        &client,
        &format!("/admin/tasks/{}/eligibility", uuid::Uuid::new_v4()),
    )
    .await;
    assert_eq!(status, 404);
    let (status, _) = get(&client, "/admin/tasks/not-a-uuid/eligibility").await;
    assert_eq!(status, 400);
}

/// Twin of `test_queue_paused_survives_the_worker_reason_short_circuit`
/// and of the label checks of `test_worker_capabilities_routing_and_triage`.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_pause_and_an_unmet_label_are_reasons() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    seed_task(
        dir.path(),
        &Task {
            requires: Some("gpu=true"),
            ..Task::default()
        },
    );
    seed_worker(dir.path(), &Worker::active("worker-no-gpu"));
    seed_worker(
        dir.path(),
        &Worker {
            labels: json!({ "gpu": "true" }),
            ..Worker::active("worker-gpu")
        },
    );
    seed_worker(
        dir.path(),
        &Worker {
            status: "Draining",
            ..Worker::active("worker-draining")
        },
    );

    let (_, body) = get(&client, "/admin/queues/test-queue/eligibility").await;
    assert_eq!(
        reasons(&body, "worker-no-gpu"),
        Some(vec!["unsatisfied_requirement:gpu=true"])
    );
    assert!(eligible_ids(&body).contains(&"worker-gpu"), "{body}");

    let response = client
        .post("/harvest/admin/queues/test-queue/pause")
        .header("x-harvest-actor", "ops@example.com")
        .json(&json!({ "reason": "deploy freeze" }))
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 200);

    let (_, body) = get(&client, "/admin/queues/test-queue/eligibility").await;
    assert_eq!(
        reasons(&body, "worker-gpu"),
        Some(vec!["queue_paused"]),
        "{body}"
    );
    // The pause leads the reasons of a draining worker too.
    assert_eq!(
        reasons(&body, "worker-draining"),
        Some(vec!["queue_paused", "worker_draining"]),
        "{body}"
    );
    // The process of the app polls only `default`, so the fleet is not
    // only draining.
    assert_eq!(
        body["summary"]["diagnosis"], "no_eligible_workers",
        "{body}"
    );
}

/// Twin of the admin gate of the Postgres routes.
#[tokio::test(flavor = "multi_thread")]
async fn both_eligibility_routes_require_admin() {
    let dir = tempfile::tempdir().unwrap();
    // `test` is not `dev`, so no admin boundary is open.
    let client = app_with(dir.path(), "test");
    let (status, _) = get(&client, "/admin/queues/test-queue/eligibility").await;
    assert_eq!(status, 401);
    let (status, _) = get(
        &client,
        &format!("/admin/tasks/{}/eligibility", uuid::Uuid::new_v4()),
    )
    .await;
    assert_eq!(status, 401);
}
