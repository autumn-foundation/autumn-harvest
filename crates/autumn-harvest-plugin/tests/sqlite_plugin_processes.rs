//! Two processes on one volume: one slot fleet root and one control
//! database.
//!
//! Each Harvest file has one driving process. The flock on `<file>.lock`
//! elects it. A process that meets the lock of a sibling leaves the file to
//! that sibling. It drives the files that no sibling holds. The control
//! file has the same election: the loser boots as a standby and takes the
//! control file over when the sibling dies. A slot of a dead process wakes
//! on the survivor, whose open returns each running task to the queue.
//!
//! The parent test is one process. It starts this test binary again as the
//! other process, filtered to `process_child`. The environment carries the
//! directory and the mode. The child prints `PROBE:` markers on stdout, and
//! the parent kills it. This is the pattern of the single-writer lock tests
//! of the SQLite crate. No Postgres and no Docker run.
//!
//! ```bash
//! cargo test -p autumn-harvest-plugin --features sqlite --test sqlite_plugin_processes
//! ```

#![cfg(feature = "sqlite")]
// The `#[workflow]` and `#[activity]` macros need an `async fn`. The
// activity macro reads an unused, underscore-named input.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::shard_rules::fleet_slot_shards;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::ShardId;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::{
    ExecutionFilter, HarvestFleet, HarvestSqlite, tenant_harvest_file,
};
use autumn_harvest_sqlite::SqliteReader;
use autumn_web::config::{AutumnConfig, DatabaseConfig};
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// The directory of the deployment. The child does nothing without it.
const DIR_VAR: &str = "HARVEST_PROCESSES_CHILD_DIR";
/// What the child does: `drive`, `stuck` or `schedule`.
const MODE_VAR: &str = "HARVEST_PROCESSES_CHILD_MODE";
/// The raw slots on which the child starts a run, comma separated.
const SLOTS_VAR: &str = "HARVEST_PROCESSES_CHILD_SLOTS";

/// The slot count of each deployment.
const N: u32 = 4;

/// How many bodies of [`stuck`] began in this process.
static STARTS: AtomicUsize = AtomicUsize::new(0);

/// Whether this process is the child.
fn in_child() -> bool {
    std::env::var_os(DIR_VAR).is_some()
}

/// Names the process that runs it. In the child it never ends, so the
/// child dies with the task `RUNNING`.
#[activity]
async fn stuck(_ctx: &ActivityContext, _input: Value) -> Result<String, String> {
    STARTS.fetch_add(1, Ordering::SeqCst);
    if in_child() {
        std::future::pending::<()>().await;
    }
    Ok("survivor".to_owned())
}

/// Runs [`stuck`] once.
#[workflow]
async fn stuck_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    ctx.execute_activity(&stuck_info(), json!(null))
        .await
        .map_err(|error| error.to_string())
}

/// Waits for its signal, so its slot file stays open.
#[workflow]
async fn park_flow(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// The one step of [`proc_dag`].
#[activity]
async fn proc_step(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!(1))
}

/// A DAG of one step. Its schedule fires on every slot.
#[dag]
fn proc_dag(dag: &mut DagBuilder) {
    let _step = dag.activity(proc_step);
}

/// A schedule of [`proc_dag`] on every slot, every second.
fn every_slot_each_second() -> WorkflowSchedule {
    let mut schedule =
        WorkflowSchedule::new("proc_dag", Schedule::Interval(Duration::from_secs(1)))
            .with_jitter(Duration::ZERO);
    schedule.dag_name = Some("proc_dag".to_owned());
    schedule.with_all_writable_shards()
}

/// The control Harvest file of the deployment in `dir`.
fn control_file(dir: &Path) -> PathBuf {
    dir.join("fleet.harvest.db")
}

fn plugin(dir: &Path, scheduled: bool) -> HarvestPlugin {
    let plugin = HarvestPlugin::new()
        .workflows(workflows![stuck_flow, park_flow])
        .activities(activities![stuck, proc_step])
        .dags(dags![proc_dag])
        .sqlite_slots(N)
        .sqlite_path(control_file(dir))
        .api("/harvest");
    if scheduled {
        plugin.workflow_schedule(every_slot_each_second())
    } else {
        plugin
    }
}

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

/// Boot one process of the deployment in `dir`.
fn boot(dir: &Path, scheduled: bool) -> TestClient {
    let control_db = dir.join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(&control_db))
        .plugin(plugin(dir, scheduled))
        .build()
}

fn fleet_of(client: &TestClient) -> HarvestFleet {
    (*client
        .state()
        .extension::<HarvestFleet>()
        .expect("slot mode installs HarvestFleet"))
    .clone()
}

fn router() -> ShardRouter {
    let slots = fleet_slot_shards(N).expect("a slot count");
    ShardRouter::new(slots.clone(), slots.clone(), slots[0])
}

/// A workflow id of `workflow_name` that the router places on `slot`.
fn id_on(workflow_name: &str, slot: ShardId, prefix: &str) -> String {
    let router = router();
    (0..10_000)
        .map(|n| format!("{prefix}-{n}"))
        .find(|id| router.pick_for_new_workflow(workflow_name, id) == slot)
        .expect("an id on the slot")
}

fn key_of(slot: ShardId) -> FleetDbKey {
    FleetDbKey::slot(u16::try_from(slot.as_i32()).unwrap()).unwrap()
}

/// The Harvest file of `slot`.
fn slot_file(client: &TestClient, slot: ShardId) -> PathBuf {
    tenant_harvest_file(&fleet_of(client).database_fleet().path_of(&key_of(slot)))
}

/// Start `workflow` under `workflow_id`, and return the status and body.
async fn start(client: &TestClient, workflow: &str, workflow_id: &str) -> (u16, Value) {
    let response = client
        .post(&format!("/harvest/workflows/{workflow}/start"))
        .json(&json!({ "workflow_id": workflow_id, "input": null }))
        .send()
        .await;
    let status = response.status.as_u16();
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

/// The names of the slot files that this process drives now.
fn driven(client: &TestClient) -> BTreeSet<String> {
    fleet_of(client)
        .open_tenants()
        .iter()
        .map(FleetDbKey::name)
        .collect()
}

/// The state of `exec` in the file at `path`, read only.
fn state_in(path: &Path, exec: &str) -> Option<String> {
    let reader = SqliteReader::open(path).ok()?;
    let described = reader.describe(exec.parse().ok()?).ok()?;
    described.summary.state.into_value()
}

/// The workflow ids of the runs of `workflow_name` in the file at `path`.
fn workflow_ids_in(path: &Path, workflow_name: &str) -> Vec<String> {
    if !path.exists() {
        return Vec::new();
    }
    SqliteReader::open(path)
        .expect("reader")
        .list_executions(&ExecutionFilter::new().workflow_name(workflow_name))
        .expect("list")
        .executions
        .iter()
        .filter_map(|run| run.workflow_id.clone().into_value())
        .collect()
}

/// Wait up to `within` for `done`.
async fn eventually(within: Duration, what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + within;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ── The child process ───────────────────────────────────────────────────────

/// The child half of each case. It is a no-op in a normal run.
#[tokio::test(flavor = "multi_thread")]
async fn process_child() {
    let Some(dir) = std::env::var_os(DIR_VAR).map(PathBuf::from) else {
        return;
    };
    let mode = std::env::var(MODE_VAR).unwrap_or_default();
    let client = boot(&dir, mode == "schedule");
    let raw_slots: Vec<i32> = std::env::var(SLOTS_VAR)
        .unwrap_or_default()
        .split(',')
        .filter(|raw| !raw.is_empty())
        .map(|raw| raw.parse().expect("a raw slot"))
        .collect();
    for raw in raw_slots {
        let slot = ShardId::new(raw);
        let workflow = if mode == "stuck" {
            "stuck_flow"
        } else {
            "park_flow"
        };
        let (status, body) = start(&client, workflow, &id_on(workflow, slot, "child")).await;
        assert_eq!(status, 201, "{body}");
        let exec = body["execution_id"].as_str().expect("an id");
        println!("PROBE:EXEC:{raw}:{exec}");
    }
    if mode == "stuck" {
        child_waits_for_a_due_wake(&dir).await;
    }
    let names: Vec<String> = driven(&client).into_iter().collect();
    println!("PROBE:DRIVES:{}", names.join(","));
    println!("PROBE:READY");
    // The parent kills this process. Its locks die with it.
    loop {
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}

/// Wait until the body of [`stuck`] runs here and the control database
/// holds a due wake row of its slot.
async fn child_waits_for_a_due_wake(dir: &Path) {
    let control_db = dir.join("control.db");
    eventually(Duration::from_secs(20), "a due wake row", || {
        if STARTS.load(Ordering::SeqCst) == 0 {
            return false;
        }
        let Ok(conn) = rusqlite::Connection::open(&control_db) else {
            return false;
        };
        let now = jiff::Timestamp::now().as_millisecond();
        conn.query_row(
            "SELECT COUNT(*) FROM harvest_tenant_wakes \
             WHERE next_wake_at IS NOT NULL AND next_wake_at <= ?1",
            [now],
            |row| row.get::<_, i64>(0),
        )
        .is_ok_and(|due| due > 0)
    })
    .await;
}

// ── The parent side ──────────────────────────────────────────────────────────

/// The child process. It is killed when it drops.
struct Sibling {
    child: Child,
    /// The `PROBE:` lines of the child, in order.
    lines: mpsc::Receiver<String>,
    /// The runs that the child started, by raw slot.
    execs: Vec<(i32, String)>,
    /// The slot files that the child drove when it was ready.
    drives: BTreeSet<String>,
}

impl Sibling {
    /// Start the child in `mode` on `dir`, with a run on each of `slots`,
    /// and wait until it is ready.
    fn spawn(dir: &Path, mode: &str, slots: &[ShardId]) -> Self {
        let raw: Vec<String> = slots.iter().map(|slot| slot.as_i32().to_string()).collect();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "process_child",
                "--exact",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(DIR_VAR, dir)
            .env(MODE_VAR, mode)
            .env(SLOTS_VAR, raw.join(","))
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (sender, lines) = mpsc::channel();
        // The reader drains stdout to its end, so a full pipe never stops
        // the child.
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { return };
                if let Some(at) = line.find("PROBE:") {
                    let _ = sender.send(line[at..].trim_end().to_owned());
                }
            }
        });
        let mut sibling = Self {
            child,
            lines,
            execs: Vec::new(),
            drives: BTreeSet::new(),
        };
        loop {
            let line = sibling
                .lines
                .recv_timeout(Duration::from_secs(60))
                .expect("the child reports READY");
            if line == "PROBE:READY" {
                return sibling;
            }
            if let Some(rest) = line.strip_prefix("PROBE:EXEC:") {
                let (raw, exec) = rest.split_once(':').expect("slot and id");
                sibling.execs.push((raw.parse().unwrap(), exec.to_owned()));
            } else if let Some(rest) = line.strip_prefix("PROBE:DRIVES:") {
                sibling.drives = rest
                    .split(',')
                    .filter(|name| !name.is_empty())
                    .map(ToOwned::to_owned)
                    .collect();
            }
        }
    }

    /// Kill the child with no clean stop: no destructor runs there.
    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Sibling {
    fn drop(&mut self) {
        self.kill();
    }
}

/// A second process boots beside the first. It leaves the control file to
/// its sibling and still serves the slot files that no sibling holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_process_boots_beside_the_first() {
    let dir = tempfile::tempdir().unwrap();
    let _sibling = Sibling::spawn(dir.path(), "drive", &[]);
    let client = boot(dir.path(), false);

    let response = client.get("/harvest/health/live").send().await;
    response.assert_ok();
    // The sibling drives the control file, so this process stands by.
    let response = client.get("/harvest/health").send().await;
    assert_eq!(response.status.as_u16(), 503);
    assert!(client.state().extension::<HarvestSqlite>().is_none());

    let slot = fleet_slot_shards(N).unwrap()[1];
    let (status, body) = start(&client, "park_flow", &id_on("park_flow", slot, "b")).await;
    assert_eq!(status, 201, "a free slot file serves here: {body}");
    assert!(driven(&client).contains(&key_of(slot).name()));
    fleet_of(&client).database_fleet().close_all().await;
}

/// Each slot file has one driver. A start on a file that the sibling drives
/// is refused at once, and a start on a free file opens it here. The
/// survivor takes a file over when the sibling dies.
#[tokio::test(flavor = "multi_thread")]
async fn two_processes_never_drive_one_slot() {
    let dir = tempfile::tempdir().unwrap();
    let slots = fleet_slot_shards(N).unwrap();
    let mut sibling = Sibling::spawn(dir.path(), "drive", &slots[..2]);
    let theirs: BTreeSet<String> = slots[..2].iter().map(|s| key_of(*s).name()).collect();
    assert_eq!(sibling.drives, theirs);
    let client = boot(dir.path(), false);

    for (n, slot) in slots.iter().enumerate() {
        let (status, body) = start(&client, "park_flow", &id_on("park_flow", *slot, "b")).await;
        let expected = if n < 2 { 503 } else { 201 };
        assert_eq!(status, expected, "{slot:?}: {body}");
    }
    let ours: BTreeSet<String> = slots[2..].iter().map(|s| key_of(*s).name()).collect();
    assert_eq!(driven(&client), ours);
    assert!(sibling.drives.is_disjoint(&driven(&client)));
    // The lock of each file names one driver.
    for (n, slot) in slots.iter().enumerate() {
        let held = autumn_harvest_sqlite::held_by_another_process(&slot_file(&client, *slot))
            .expect("probe");
        assert_eq!(held, n < 2, "{slot:?}");
    }

    // A refusal marks the file for one tick, so the survivor serves it from
    // the next tick on.
    sibling.kill();
    let deadline = Instant::now() + Duration::from_secs(5);
    let (status, body) = loop {
        let (status, body) = start(&client, "park_flow", &id_on("park_flow", slots[0], "c")).await;
        if status != 503 || Instant::now() > deadline {
            break (status, body);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(status, 201, "the survivor drives the file now: {body}");
    assert!(driven(&client).contains(&key_of(slots[0]).name()));
    fleet_of(&client).database_fleet().close_all().await;
}

/// A process dies inside an activity. The survivor wakes its slot file,
/// returns the task to the queue and runs it to the end. The history keeps
/// the start of the dead attempt and replays on the core replayer.
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_process_slot_is_driven_by_the_survivor() {
    let dir = tempfile::tempdir().unwrap();
    let slot = fleet_slot_shards(N).unwrap()[1];
    let mut sibling = Sibling::spawn(dir.path(), "stuck", &[slot]);
    let exec = sibling.execs[0].1.clone();
    let client = boot(dir.path(), false);
    let file = slot_file(&client, slot);

    // The sibling holds the file, so the wake sweep here leaves it alone.
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert_eq!(STARTS.load(Ordering::SeqCst), 0);
    assert!(!driven(&client).contains(&key_of(slot).name()));
    assert_eq!(state_in(&file, &exec).as_deref(), Some("RUNNING"));

    sibling.kill();
    eventually(
        Duration::from_secs(20),
        "the survivor finishes the run",
        || state_in(&file, &exec).as_deref() == Some("COMPLETED"),
    )
    .await;
    assert_eq!(STARTS.load(Ordering::SeqCst), 1, "the body ran once here");

    let history = SqliteReader::open(&file)
        .expect("reader")
        .load_history(exec.parse().expect("an id"))
        .expect("history");
    let started = history
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::ActivityStarted { .. }))
        .count();
    assert_eq!(started, 2, "one start of the dead attempt and one here");
    let report = WorkflowReplayer::new()
        .register(vec![stuck_flow_info()])
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// The standby takes the control file over when its sibling dies. The
/// control routes then answer here.
#[tokio::test(flavor = "multi_thread")]
async fn the_standby_takes_over_the_control_file_after_a_kill() {
    let dir = tempfile::tempdir().unwrap();
    let mut sibling = Sibling::spawn(dir.path(), "drive", &[]);
    let client = boot(dir.path(), false);
    let response = client.get("/harvest/health").send().await;
    assert_eq!(response.status.as_u16(), 503);

    sibling.kill();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let response = client.get("/harvest/health").send().await;
        if response.status.is_success() {
            let body: Value = response.json();
            assert_eq!(
                body["path"],
                control_file(dir.path()).display().to_string(),
                "{body}"
            );
            break;
        }
        assert!(Instant::now() < deadline, "the standby never took over");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(client.state().extension::<HarvestSqlite>().is_some());
    let control = (*client.state().extension::<HarvestSqlite>().unwrap()).clone();
    fleet_of(&client).database_fleet().close_all().await;
    control.shutdown().await.expect("the control driver stops");
}

/// Each slot fires its schedule once per slot time under two processes.
/// The driver of each file fires it, and the survivor goes on after the
/// sibling dies. Twin of the Postgres scheduler HA test, where two ticks on
/// one row start one run.
#[tokio::test(flavor = "multi_thread")]
async fn each_slot_fires_its_schedule_once_under_two_processes() {
    let dir = tempfile::tempdir().unwrap();
    let slots = fleet_slot_shards(N).unwrap();
    let mut sibling = Sibling::spawn(dir.path(), "schedule", &[]);
    let every: BTreeSet<String> = slots.iter().map(|s| key_of(*s).name()).collect();
    assert_eq!(sibling.drives, every, "the first process opens each slot");
    let client = boot(dir.path(), true);
    assert!(driven(&client).is_empty(), "the sibling drives each slot");

    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let before: Vec<usize> = slots
        .iter()
        .map(|slot| workflow_ids_in(&slot_file(&client, *slot), "proc_dag").len())
        .collect();
    sibling.kill();
    let killed = Instant::now();
    eventually(Duration::from_secs(20), "a fire on each slot here", || {
        slots.iter().zip(&before).all(|(slot, count)| {
            workflow_ids_in(&slot_file(&client, *slot), "proc_dag").len() > *count
        })
    })
    .await;
    let elapsed = killed.elapsed().as_secs() + 6;
    for slot in &slots {
        let mut ids = workflow_ids_in(&slot_file(&client, *slot), "proc_dag");
        let count = ids.len();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), count, "{slot:?}: one fire per slot time");
        assert!(
            u64::try_from(count).unwrap() <= elapsed + 2,
            "{slot:?}: {count} fires"
        );
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A request for a file that the sibling drives is refused at once. The
/// probe never waits for the lock retry of an open.
#[tokio::test(flavor = "multi_thread")]
async fn a_sibling_probe_does_not_block_a_request() {
    let dir = tempfile::tempdir().unwrap();
    let slot = fleet_slot_shards(N).unwrap()[2];
    let sibling = Sibling::spawn(dir.path(), "drive", &[slot]);
    let exec = sibling.execs[0].1.clone();
    let client = boot(dir.path(), false);

    let mut elapsed = Vec::new();
    for _ in 0..9 {
        let began = Instant::now();
        let response = client
            .get(&format!("/harvest/workflows/{exec}"))
            .send()
            .await;
        elapsed.push(began.elapsed());
        assert_eq!(response.status.as_u16(), 503);
        let body = String::from_utf8_lossy(&response.body).to_string();
        assert!(body.contains("another process"), "{body}");
    }
    // An open that waits for the lock retry sleeps four times 25 ms. So a
    // request that waited takes 100 ms at least, on any load.
    elapsed.sort();
    assert!(
        elapsed[elapsed.len() / 2] < Duration::from_millis(100),
        "{elapsed:?}"
    );
    fleet_of(&client).database_fleet().close_all().await;
}
