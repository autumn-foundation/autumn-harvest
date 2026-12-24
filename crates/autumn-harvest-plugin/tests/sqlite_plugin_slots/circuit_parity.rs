//! The circuit breakers over the slot files.
//!
//! A Postgres worker process keeps one breaker registry for every shard
//! that it polls. A force through the admin route, and each automatic trip,
//! therefore holds the activity on each shard of that process. Slot mode
//! keeps that rule: each runtime of one process shares one registry. So a
//! force holds the activity in every slot file of the process, also in a
//! slot file that opens after the force. The tests mirror
//! `force_open_and_close_through_shared_registry` and
//! `declared_breaker_trips_and_short_circuits`.

use super::*;

/// A breaker with a cooldown of one second. A forced breaker has no probe
/// time, so its claim defers the task by five seconds.
#[activity(circuit_breaker = CircuitBreakerPolicy::new(
    3,
    Duration::from_secs(60),
    Duration::from_secs(1)
))]
async fn slot_breaker(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Always fails. Its retries follow at once, so two calls trip the breaker.
#[activity(
    circuit_breaker = CircuitBreakerPolicy::new(
        2,
        Duration::from_secs(60),
        Duration::from_secs(30)
    ),
    retry = autumn_harvest::policy::RetryPolicy {
        max_attempts: 20,
        initial_interval: Duration::from_millis(10),
        backoff_coefficient: 1.0,
        max_interval: Duration::from_millis(10),
        non_retryable_errors: Vec::new(),
        jitter: autumn_harvest::policy::JitterPolicy::None,
    }
)]
async fn slot_trips(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    Err("the downstream is down".to_owned())
}

#[workflow]
async fn slot_breaker_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&slot_breaker_info(), n)
        .await
        .map_err(|error| error.to_string())
}

#[workflow]
async fn slot_trips_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&slot_trips_info(), n)
        .await
        .map_err(|error| error.to_string())
}

/// The workflows of this module.
pub fn workflows() -> Vec<WorkflowInfo> {
    vec![slot_breaker_flow_info(), slot_trips_flow_info()]
}

/// The activities of this module.
pub fn activities() -> Vec<ActivityInfo> {
    vec![slot_breaker_info(), slot_trips_info()]
}

/// The path of the breaker of `activity`.
fn circuit(activity: &str) -> String {
    format!("/harvest/admin/circuits/{activity}")
}

/// Force the breaker of `activity` open or closed through the admin route.
/// Returns the snapshot of the answer.
async fn force(client: &TestClient, activity: &str, open: bool) -> Value {
    let verb = if open { "force-open" } else { "force-close" };
    let (status, body) = post(client, &format!("{}/{verb}", circuit(activity)), &json!({})).await;
    assert_eq!(status, 200, "{verb}: {body}");
    assert_eq!(body["forced_open"], open, "{verb}: {body}");
    body
}

/// The snapshot of the breaker of `activity` that the read route reports.
async fn snapshot(client: &TestClient, activity: &str) -> Value {
    let response = client.get(&circuit(activity)).send().await;
    response.assert_ok();
    response.json()
}

/// The milliseconds since the epoch, as the task rows store them.
fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

/// Whether the task of `exec` in the file at `path` waits as a deferral:
/// `PENDING`, due more than one second from now.
fn deferred_in(path: &Path, exec: &str) -> bool {
    let conn = rusqlite::Connection::open(path).expect("open the slot file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    let mut statement = conn
        .prepare("SELECT state, run_at FROM harvest_tasks WHERE exec_id = ?1")
        .expect("prepare the task read");
    let rows = statement
        .query_map(rusqlite::params![exec], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })
        .expect("the task read")
        .collect::<Result<Vec<_>, _>>()
        .expect("each task");
    rows.iter()
        .any(|(state, run_at)| state == "PENDING" && *run_at > now_ms() + 1_000)
}

/// Wait until the breaker defers the task of `exec` in the file at `path`.
/// A run that completes first fails the test: the breaker did not hold it.
async fn assert_held(client: &TestClient, path: &Path, exec: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        assert_ne!(
            state_of(client, exec).await,
            "COMPLETED",
            "the forced breaker did not hold the run of {}",
            path.display()
        );
        if path.exists() && deferred_in(path, exec) {
            return;
        }
        assert!(Instant::now() < deadline, "no deferral of {exec}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A force through the admin route holds the activity of a run in an open
/// slot file. A force close frees it, and the run completes. Twin of
/// `force_open_and_close_through_shared_registry`.
#[tokio::test(flavor = "multi_thread")]
async fn a_force_holds_an_activity_in_an_open_slot_file_and_a_close_frees_it() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let target = slot(4096);
    let warm = start(
        &host.client,
        "slot_flow",
        &id_on(4, "slot_flow", target, "warm"),
        json!(false),
    )
    .await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{warm}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;

    force(&host.client, "slot_breaker", true).await;
    let id = id_on(4, "slot_breaker_flow", target, "held");
    let exec = start(&host.client, "slot_breaker_flow", &id, json!(7)).await;
    assert_held(&host.client, &host.slot_file(target), &exec).await;

    force(&host.client, "slot_breaker", false).await;
    let done = wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    assert_eq!(done["execution"]["output"], 7, "{done}");
    host.close_all().await;
}

/// A slot file that opens after the force reads the forced breaker too. A
/// Postgres shard that a worker starts to poll later reads the same one
/// registry. The read route reports the forced state.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_file_that_opens_after_a_force_sees_it() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let target = slot(8192);
    assert!(!host.slot_file(target).exists(), "the slot has no file yet");

    force(&host.client, "slot_breaker", true).await;
    let id = id_on(4, "slot_breaker_flow", target, "late");
    let exec = start(&host.client, "slot_breaker_flow", &id, json!(3)).await;
    assert_held(&host.client, &host.slot_file(target), &exec).await;
    let read = snapshot(&host.client, "slot_breaker").await;
    assert_eq!(read["forced_open"], true, "{read}");
    assert_eq!(read["state"], "open", "{read}");

    force(&host.client, "slot_breaker", false).await;
    wait_for(
        &host.client,
        &format!("/harvest/workflows/{exec}"),
        |body| body["execution"]["state"] == "COMPLETED",
    )
    .await;
    host.close_all().await;
}

/// Failures in a slot file trip the one breaker of the process. The read
/// route then reports it open, and the list reports the same phase. Twin
/// of `declared_breaker_trips_and_short_circuits`.
#[tokio::test(flavor = "multi_thread")]
async fn a_trip_in_a_slot_file_shows_on_the_read_route() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let id = id_on(4, "slot_trips_flow", slot(12288), "trip");
    start(&host.client, "slot_trips_flow", &id, json!(1)).await;

    let read = wait_for(&host.client, &circuit("slot_trips"), |body| {
        body["state"] == "open"
    })
    .await;
    assert_eq!(read["forced_open"], false, "{read}");
    let response = host.client.get("/harvest/admin/circuits").send().await;
    response.assert_ok();
    let listed: Value = response.json();
    let row = listed
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["activity_name"] == "slot_trips"))
        .cloned()
        .expect("the listed breaker");
    assert_eq!(row["state"], "open", "{listed}");
    host.close_all().await;
}
