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
//! A process with `harvest.worker_enabled = false` is a front. It drives no
//! file. It reads each file through a reader of its own. It sends each
//! write through the inbox of the control database to the driver of the
//! file. A request of a file that a sibling drives takes the same path.
//!
//! Each process watches `PRAGMA data_version` of the control database. A
//! commit there wakes the inbox drain, the relay and each waiting front of
//! every process, as a Postgres `NOTIFY` wakes its listeners.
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
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, mpsc};
use std::time::{Duration, Instant};

use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::policy::{RetryPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::shard::{ChildPlacement, ShardRouter};
use autumn_harvest::shard_rules::fleet_slot_shards;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::ShardId;
use autumn_harvest_agent::reversibility::{UNDO_REQUEST_TREE, compensation_workflow_id};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::boot_hook::{BootStep, set_boot_hook};
use autumn_harvest_plugin::sqlite::{
    ControlWatch, ExecutionFilter, FLEET_INBOX_SCHEMA_SQL, HarvestFleet, HarvestSqlite,
    HarvestTenant, tenant_harvest_file,
};
use autumn_harvest_sqlite::SqliteReader;
use autumn_web::AppState;
use autumn_web::config::{AutumnConfig, DatabaseConfig};
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// The directory of the deployment. The child does nothing without it.
const DIR_VAR: &str = "HARVEST_PROCESSES_CHILD_DIR";
/// What the child does: `drive`, `stuck`, `schedule` or `front`.
const MODE_VAR: &str = "HARVEST_PROCESSES_CHILD_MODE";
/// The raw slots on which the child starts a run, comma separated.
const SLOTS_VAR: &str = "HARVEST_PROCESSES_CHILD_SLOTS";

/// The heartbeat interval of the child in milliseconds, if set.
const BEAT_VAR: &str = "HARVEST_PROCESSES_CHILD_BEAT_MS";

/// The queues that the child serves, comma separated, if set.
const QUEUES_VAR: &str = "HARVEST_PROCESSES_CHILD_QUEUES";

/// The layout of the child: `single` drives one file with no slots, and
/// `bare` drives one file with no slots and no control database. The
/// default is slot mode.
const LAYOUT_VAR: &str = "HARVEST_PROCESSES_CHILD_LAYOUT";

/// How long each body of [`pid_step`] sleeps in the child, in milliseconds.
const SLEEP_VAR: &str = "HARVEST_PROCESSES_CHILD_SLEEP_MS";

/// How long each decision of [`tail_flow`] sleeps in the child, in
/// milliseconds.
const DECIDE_VAR: &str = "HARVEST_PROCESSES_CHILD_DECIDE_MS";

/// The build id of the child, if set.
const BUILD_VAR: &str = "HARVEST_PROCESSES_CHILD_BUILD";

/// Set to bind the broker source [`orders_source`] to [`conn_flow`].
const CONNECTOR_VAR: &str = "HARVEST_PROCESSES_CHILD_CONNECTOR";

/// The capability labels of the child as `key=value` pairs, comma
/// separated, if set.
const LABELS_VAR: &str = "HARVEST_PROCESSES_CHILD_LABELS";

/// A file whose presence holds the cost-deferrable activities of the
/// child, if set.
const COST_VAR: &str = "HARVEST_PROCESSES_CHILD_COST_FLAG";

/// The config list of the child, as `[harvest.worker] queues` sets it.
const WORKER_QUEUES_ENV: &str = "AUTUMN_HARVEST__WORKER__QUEUES";

/// The queue that only a serving child serves.
const REMOTE: &str = "remote";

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

/// Waits for `go`, then for `stop`. A second `go` would stay in its
/// buffer, so a count of the `go` signals finds a double delivery.
#[workflow]
async fn two_signal_flow(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    for name in ["go", "stop"] {
        ctx.wait_for_signal(name)
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

/// Answers the query `stage`, echoes the args of the query `echo`, and
/// waits for its signal.
#[workflow]
async fn query_flow(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.register_query("stage", || json!("parked"));
    ctx.register_query_handler::<Value, Value, _>("echo", |args: &Value| Ok(args.clone()));
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// Ends at once. A broker message starts it.
#[workflow]
async fn conn_flow(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Waits for its signal, so its slot file stays open.
#[workflow]
async fn park_flow(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// Answers the update `add` with its input, and waits for its signal.
#[workflow]
async fn update_flow(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.register_update_handler_no_validator("add", |input: Value| async move {
        Ok(json!({ "added": input }))
    });
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// A workflow of the reserved compensation type. The post-terminal undo
/// route starts it. It returns its input and the request that it reads.
#[workflow]
async fn agent_compensation(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let request = ctx
        .wait_for_signal(UNDO_REQUEST_TREE)
        .await
        .map_err(|error| error.to_string())?;
    Ok(json!({ "input": input, "request": request }))
}

/// Signals the run `target` with `go` and reports the outcome.
#[workflow]
async fn signal_flow(ctx: &WorkflowContext, target: ExecutionId) -> Result<String, String> {
    match ctx
        .signal_external_workflow(target, "go", json!(null))
        .await
    {
        Ok(()) => Ok("delivered".to_owned()),
        Err(HarvestError::ExternalSignalFailed { reason_code, .. }) => Ok(reason_code),
        Err(other) => Err(other.to_string()),
    }
}

/// Signals the `park_flow` run of the key `id` with `go`, by id, and
/// reports the outcome.
#[workflow]
async fn signal_id_flow(ctx: &WorkflowContext, id: String) -> Result<String, String> {
    match ctx
        .signal_external_workflow_by_id("park_flow", &id, "go", json!(null))
        .await
    {
        Ok(()) => Ok("delivered".to_owned()),
        Err(HarvestError::ExternalSignalFailed { reason_code, .. }) => Ok(reason_code),
        Err(other) => Err(other.to_string()),
    }
}

/// Cancels the `park_flow` run of the key `id`, by id, and reports the
/// outcome.
#[workflow]
async fn cancel_id_flow(ctx: &WorkflowContext, id: String) -> Result<String, String> {
    match ctx
        .request_cancel_external_workflow_by_id("park_flow", &id)
        .await
    {
        Ok(()) => Ok("delivered".to_owned()),
        Err(HarvestError::ExternalCancelFailed { reason_code, .. }) => Ok(reason_code),
        Err(other) => Err(other.to_string()),
    }
}

/// Waits for its `go` signal, whose payload must be an object.
#[workflow]
async fn schema_flow(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// Waits for `go`. Its input schema requires an `email` field.
#[workflow]
async fn email_flow(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// The input schema of [`email_flow`]: an object with an `email` field.
fn email_schema() -> Value {
    json!({ "type": "object", "required": ["email"] })
}

/// [`email_flow`] with [`email_schema`] as its input schema.
fn email_flow_with_schema() -> WorkflowInfo {
    WorkflowInfo {
        input_schema: Some(email_schema),
        ..email_flow_info()
    }
}

/// Awaits one external approval, and answers its output or its error.
#[workflow]
async fn approval_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    match ctx
        .execute_activity_external("proc_sign_off", json!(null), "approvals", 3600)
        .await
    {
        Ok(output) => Ok(format!("ok:{output}")),
        Err(error) => Ok(format!("err:{error}")),
    }
}

/// The object schema of the `go` signal of [`schema_flow`].
fn object_schema() -> Value {
    json!({ "type": "object" })
}

/// The `go` signal of [`schema_flow`], with its argument schema.
const fn schema_go() -> autumn_harvest::SignalHandlerInfo {
    autumn_harvest::SignalHandlerInfo {
        name: "go",
        workflow: "schema_flow",
        module: module_path!(),
        arg_type_hint: "serde_json::Value",
        description: None,
        arg_schema: Some(object_schema),
    }
}

/// Waits for `go`, so it holds the one active run of its tenant quota.
#[workflow(quota(key = "input.tenant", max_active_executions = 1))]
async fn capped_flow(ctx: &WorkflowContext, _input: Value) -> Result<(), String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// An activity with a circuit breaker. No test runs it.
#[activity(circuit_breaker = CircuitBreakerPolicy::new(
    3,
    Duration::from_secs(30),
    Duration::from_secs(60)
))]
async fn breaker_step(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// An activity with a circuit breaker and a cooldown of one second. A
/// forced breaker defers its task by five seconds.
#[activity(circuit_breaker = CircuitBreakerPolicy::new(
    3,
    Duration::from_secs(60),
    Duration::from_secs(1)
))]
async fn front_breaker_step(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn front_breaker_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&front_breaker_step_info(), n)
        .await
        .map_err(|error| error.to_string())
}

/// An activity with a static rate limit. No test runs it.
#[activity(rate_limit_rps = 0.001, rate_limit_burst = 1.0)]
async fn paced_step(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// An activity with a code cap. No test runs it.
#[activity(max_concurrent = 3)]
async fn capped_step(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Fails its first attempt, then backs off for a minute.
#[activity(retry = RetryPolicy::fixed(3, Duration::from_secs(60)).with_jitter(autumn_harvest::policy::JitterPolicy::None))]
async fn backoff_step(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if ctx.attempt() == 1 {
        return Err("transient".to_owned());
    }
    Ok(n)
}

/// Runs [`backoff_step`].
#[workflow]
async fn backoff_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&backoff_step_info(), n)
        .await
        .map_err(|error| error.to_string())
}

/// A type with a start throttle. No test starts it.
#[workflow(throttle(rate = "5/m", burst = 5))]
async fn paced_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let _ = ctx;
    Ok(n)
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

/// The one step of [`fail_dag`]. It always fails.
#[activity]
async fn fail_step(_ctx: &ActivityContext) -> Result<Value, String> {
    Err("the step is down".to_owned())
}

/// A DAG of one step that fails on its one attempt, so a retry has a run.
#[dag]
fn fail_dag(dag: &mut DagBuilder) {
    let _step = dag.activity(fail_step).retry(RetryPolicy {
        max_attempts: 1,
        ..RetryPolicy::default()
    });
}

/// A schedule of [`proc_dag`] on every slot, every second.
fn every_slot_each_second() -> WorkflowSchedule {
    let mut schedule =
        WorkflowSchedule::new("proc_dag", Schedule::Interval(Duration::from_secs(1)))
            .with_jitter(Duration::ZERO);
    schedule.dag_name = Some("proc_dag".to_owned());
    schedule.with_all_writable_shards()
}

/// An archiver that keeps no archive. Each process of a deployment has one,
/// so an archive read finds an archiver on each.
struct EmptyArchive;

impl autumn_harvest::HistoryArchiver for EmptyArchive {
    fn archive(
        &self,
        _doc: &autumn_harvest::history_export::HistoryExportDocument,
    ) -> autumn_harvest::ArchiverFuture<'_> {
        Box::pin(async { Ok(()) })
    }

    fn fetch(&self, _execution_id: &ExecutionId) -> autumn_harvest::ArchiveFetchFuture<'_> {
        Box::pin(async { Ok(None) })
    }
}

/// The control Harvest file of the deployment in `dir`.
/// Names the process that runs it, on the `remote` queue. It sleeps for
/// [`SLEEP_VAR`] first, with a heartbeat every 100 ms.
#[activity(queue = "remote")]
async fn pid_step(ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    println!("PROBE:BODY");
    let sleep_ms: u64 = std::env::var(SLEEP_VAR)
        .ok()
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(0);
    let until = Instant::now() + Duration::from_millis(sleep_ms);
    while Instant::now() < until {
        ctx.heartbeat(json!({ "pid": std::process::id() }))
            .await
            .map_err(|e| e.to_string())?;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(format!("pid-{}", std::process::id()))
}

/// Sends two live chunks on the `remote` queue. It waits first, so that a
/// stream subscriber is in place.
#[activity(queue = "remote")]
async fn remote_speak(ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    tokio::time::sleep(Duration::from_millis(1500)).await;
    ctx.publish_progress(json!({ "text": "hel" }))
        .map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({ "text": "lo" }))
        .map_err(|e| e.to_string())?;
    Ok(format!("pid-{}", std::process::id()))
}

/// Runs [`remote_speak`] and returns the process that ran it.
#[workflow]
async fn remote_speak_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    ctx.execute_activity::<_, String>(&remote_speak_info(), 0)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`pid_step`] and returns the process that ran it.
#[workflow]
async fn remote_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    ctx.execute_activity::<_, String>(&pid_step_info(), 0)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`pid_step`] as a member of a session on the `remote` queue.
#[workflow]
async fn session_remote_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    let session = ctx
        .create_session(SessionOptions::new(REMOTE))
        .await
        .map_err(|e| e.to_string())?;
    let out = session
        .execute_activity_raw("pid_step", json!(0), REMOTE)
        .await
        .map_err(|e| e.to_string())?;
    session.complete().await.map_err(|e| e.to_string())?;
    Ok(out.as_str().unwrap_or_default().to_owned())
}

/// Adds one to its input, and names the process that runs it.
#[activity]
async fn built_step(_ctx: &ActivityContext, n: i64) -> Result<String, String> {
    Ok(format!("{}:pid-{}", n + 1, std::process::id()))
}

/// Runs [`built_step`] on the `default` queue.
#[workflow]
async fn built_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    ctx.execute_activity::<_, String>(&built_step_info(), 1)
        .await
        .map_err(|e| e.to_string())
}

/// Names the process that runs it, as a local activity.
#[activity(local = true)]
async fn local_pid(_ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    Ok(format!("pid-{}", std::process::id()))
}

/// Runs [`local_pid`], spreads two [`tier_flow`] children over the slots,
/// then runs [`built_step`]. Each step reads a type registration or runs
/// user code, so only a process of a compatible build may do it.
#[workflow]
async fn mixed_built_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    let local = ctx
        .execute_local_activity::<_, String>(&local_pid_info(), 0)
        .await
        .map_err(|e| e.to_string())?;
    let children: Vec<(String, Value)> = (0..2)
        .map(|_| ("tier_flow".to_owned(), Value::Null))
        .collect();
    let out = ctx
        .spawn_child_workflow_fan_out_raw_placed(children, &ChildPlacement::Distributed)
        .await
        .map_err(|e| e.to_string())?;
    let step = ctx
        .execute_activity::<_, String>(&built_step_info(), 1)
        .await
        .map_err(|e| e.to_string())?;
    Ok(format!("{local}|{}|{step}", out.len()))
}

/// Spreads two [`tier_flow`] children over the slots and counts them.
#[workflow]
async fn placed_parent(ctx: &WorkflowContext, _input: Value) -> Result<usize, String> {
    let children: Vec<(String, Value)> = (0..2)
        .map(|_| ("tier_flow".to_owned(), Value::Null))
        .collect();
    let out = ctx
        .spawn_child_workflow_fan_out_raw_placed(children, &ChildPlacement::Distributed)
        .await
        .map_err(|e| e.to_string())?;
    Ok(out.len())
}

/// Returns the queue of its run.
#[workflow]
async fn tier_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    Ok(ctx.queue_name().to_string())
}

/// Reports whether `go` had arrived when its one cycle ran. A child with
/// [`DECIDE_VAR`] sleeps in each decision first, so a signal can land
/// while the decision is out.
#[workflow]
async fn tail_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    hold_the_decision();
    let go = ctx.try_wait_for_signal("go").map_err(|e| e.to_string())?;
    Ok(if go.is_some() {
        "signalled"
    } else {
        "unsignalled"
    }
    .to_owned())
}

/// In a child with [`DECIDE_VAR`], report the decision and hold it for
/// that long. The hold changes no command, so each replay agrees.
fn hold_the_decision() {
    let ms = std::env::var(DECIDE_VAR)
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok());
    if let Some(ms) = ms.filter(|_| in_child()) {
        println!("PROBE:DECIDE");
        std::thread::sleep(Duration::from_millis(ms));
    }
}

// ── Remote work with claim-time gates ───────────────────────────────────────

/// Returns the epoch millisecond at which its body runs. One token a second.
#[activity(queue = "remote", rate_limit_rps = 1.0, rate_limit_burst = 1.0)]
async fn remote_paced(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    Ok(jiff::Timestamp::now().as_millisecond())
}

/// Runs [`remote_paced`] once.
#[workflow]
async fn remote_paced_flow(ctx: &WorkflowContext, _input: Value) -> Result<i64, String> {
    ctx.execute_activity(&remote_paced_info(), 0)
        .await
        .map_err(|e| e.to_string())
}

/// A cost-deferrable step. Names the process that runs it.
#[activity(queue = "remote")]
async fn held_step(_ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    println!("PROBE:HELD_BODY");
    Ok(format!("pid-{}", std::process::id()))
}

/// Runs [`held_step`] once.
#[workflow]
async fn held_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    ctx.execute_activity(&held_step_info(), 0)
        .await
        .map_err(|e| e.to_string())
}

/// Needs a worker with the label `gpu = true`. Names the process that runs
/// it.
#[activity(queue = "remote", requires = "gpu = true")]
async fn gpu_step(_ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    println!("PROBE:GPU_BODY");
    Ok(format!("pid-{}", std::process::id()))
}

/// Runs [`gpu_step`] once.
#[workflow]
async fn gpu_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    ctx.execute_activity(&gpu_step_info(), 0)
        .await
        .map_err(|e| e.to_string())
}

/// A remote step with a breaker and a cooldown of one second. A forced
/// breaker defers its task by five seconds.
#[activity(queue = "remote", circuit_breaker = CircuitBreakerPolicy::new(
    3,
    Duration::from_secs(60),
    Duration::from_secs(1)
))]
async fn remote_breaker_step(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    println!("PROBE:BREAKER_BODY");
    Ok(n)
}

/// Runs [`remote_breaker_step`] once.
#[workflow]
async fn remote_breaker_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&remote_breaker_step_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Always fails with a retryable error. Two failures open its breaker,
/// which then fails each call fast.
#[activity(
    queue = "remote",
    retry = RetryPolicy::fixed(10, Duration::from_millis(50)).with_jitter(autumn_harvest::policy::JitterPolicy::None),
    circuit_breaker = CircuitBreakerPolicy::new(
        2,
        Duration::from_secs(60),
        Duration::from_secs(60)
    )
    .with_open_mode(autumn_harvest::policy::CircuitOpenMode::FailFast)
)]
async fn remote_flaky(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    println!("PROBE:FLAKY_BODY");
    Err("the downstream is down".to_owned())
}

/// Runs [`remote_flaky`] once.
#[workflow]
async fn remote_flaky_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&remote_flaky_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// One remote LLM step: check the budget, then record a call of 11 tokens.
#[activity(queue = "remote")]
async fn remote_llm_step(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    ctx.check_llm_budget().await?;
    ctx.record_llm_call(autumn_harvest::llm_ledger::LlmCall::new("model", 5, 6))?;
    Ok(n)
}

/// Runs `input.steps` remote LLM steps under a run budget of 20 tokens.
/// Returns how many ran before a refusal.
#[workflow(quota(key = "input.tenant", max_run_llm_tokens = 20))]
async fn remote_run_budget(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let steps = input["steps"].as_i64().unwrap_or(0);
    for n in 0..steps {
        match ctx
            .execute_activity::<_, i64>(&remote_llm_step_info(), n)
            .await
        {
            Ok(_) => {}
            Err(e) if autumn_harvest::llm_budget::LlmBudgetExceeded::is_refusal(&e) => {
                let refusal = autumn_harvest::llm_budget::LlmBudgetExceeded::from_error(&e)
                    .ok_or("no refusal details")?;
                return Ok(json!({ "ran": n, "resource": refusal.resource.as_str() }));
            }
            Err(e) => return Err(e.to_string()),
        }
    }
    Ok(json!({ "ran": steps }))
}

/// Records two LLM calls.
#[activity(queue = "remote")]
async fn remote_ledger_step(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    ctx.record_llm_call(autumn_harvest::llm_ledger::LlmCall::new("ctx-model", 5, 6))?;
    ctx.record_llm_call(autumn_harvest::llm_ledger::LlmCall::new("ctx-model", 7, 8))?;
    Ok(n)
}

/// Runs [`remote_ledger_step`] once.
#[workflow]
async fn remote_ledger_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&remote_ledger_step_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Names the slot file whose run it serves, or `control` with no slot.
#[activity(queue = "remote")]
async fn remote_whereami(_ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    Ok(HarvestTenant::current().map_or_else(|| "control".to_owned(), |key| key.name()))
}

/// Runs [`remote_whereami`] once.
#[workflow]
async fn remote_where_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    ctx.execute_activity(&remote_whereami_info(), 0)
        .await
        .map_err(|e| e.to_string())
}

/// Names the slot file whose run it serves, or `control` with no slot.
#[activity(local = true)]
async fn local_whereami(_ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    Ok(HarvestTenant::current().map_or_else(|| "control".to_owned(), |key| key.name()))
}

/// Runs [`local_whereami`] once as a local activity.
#[workflow]
async fn local_where_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    ctx.execute_local_activity(&local_whereami_info(), 0)
        .await
        .map_err(|e| e.to_string())
}

/// A local activity that sends two live chunks. It waits first, so that a
/// stream subscriber is in place.
#[activity(local = true)]
async fn local_speak(ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    tokio::time::sleep(Duration::from_millis(1500)).await;
    ctx.publish_progress(json!({ "text": "hel" }))
        .map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({ "text": "lo" }))
        .map_err(|e| e.to_string())?;
    Ok(format!("pid-{}", std::process::id()))
}

/// Runs [`local_speak`] once as a local activity.
#[workflow]
async fn local_speak_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    ctx.execute_local_activity(&local_speak_info(), 0)
        .await
        .map_err(|e| e.to_string())
}

/// The worker knobs of one process.
#[derive(Default)]
struct Knobs {
    /// The heartbeat interval in milliseconds.
    beat_ms: Option<u64>,
    /// The queues that the process serves.
    queues: Option<Vec<String>>,
    /// Whether the process hosts worker sessions.
    sessions: bool,
    /// The build id of the process.
    build_id: Option<String>,
    /// Whether the process binds [`orders_source`] to [`conn_flow`].
    connector: bool,
    /// The capability labels of the process.
    labels: Vec<(String, String)>,
    /// A file whose presence holds [`held_step`] on this process.
    cost_flag: Option<PathBuf>,
}

impl Knobs {
    /// The knobs of the child, from its environment.
    fn of_env() -> Self {
        Self {
            beat_ms: std::env::var(BEAT_VAR)
                .ok()
                .and_then(|raw| raw.parse().ok()),
            queues: std::env::var(QUEUES_VAR)
                .ok()
                .map(|raw| raw.split(',').map(ToOwned::to_owned).collect()),
            sessions: false,
            build_id: std::env::var(BUILD_VAR).ok(),
            connector: std::env::var_os(CONNECTOR_VAR).is_some(),
            labels: std::env::var(LABELS_VAR)
                .ok()
                .map(|raw| {
                    raw.split(',')
                        .filter_map(|pair| pair.split_once('='))
                        .map(|(key, value)| (key.to_owned(), value.to_owned()))
                        .collect()
                })
                .unwrap_or_default(),
            cost_flag: std::env::var_os(COST_VAR).map(PathBuf::from),
        }
    }
}

fn control_file(dir: &Path) -> PathBuf {
    dir.join("fleet.harvest.db")
}

/// The worker config of `knobs`, or `None` when they set nothing.
fn worker_of(knobs: &Knobs) -> Option<autumn_harvest::builder::WorkerConfig> {
    let mut worker = autumn_harvest::builder::WorkerConfig::default();
    if let Some(ms) = knobs.beat_ms {
        worker.worker_heartbeat_interval = Duration::from_millis(ms);
    }
    if let Some(queues) = &knobs.queues {
        worker.queues.clone_from(queues);
    }
    if knobs.sessions {
        worker.max_concurrent_sessions = 4;
    }
    if let Some(build_id) = &knobs.build_id {
        worker.build_id.clone_from(build_id);
    }
    for (key, value) in &knobs.labels {
        worker.labels.insert(key.clone(), value.clone());
    }
    if let Some(flag) = knobs.cost_flag.clone() {
        worker = worker.with_cost_hold(autumn_harvest::cost_hold::CostHold::new(
            move || flag.exists(),
            ["held_step"],
        ));
    }
    let set = knobs.beat_ms.is_some()
        || knobs.queues.is_some()
        || knobs.sessions
        || knobs.build_id.is_some()
        || !knobs.labels.is_empty()
        || knobs.cost_flag.is_some();
    set.then_some(worker)
}

fn plugin(dir: &Path, scheduled: bool, knobs: &Knobs) -> HarvestPlugin {
    let plugin = HarvestPlugin::new()
        .workflows(workflows![
            stuck_flow,
            park_flow,
            query_flow,
            two_signal_flow,
            signal_flow,
            signal_id_flow,
            cancel_id_flow,
            schema_flow,
            approval_flow,
            capped_flow,
            remote_flow,
            remote_speak_flow,
            session_remote_flow,
            tier_flow,
            tail_flow,
            update_flow,
            agent_compensation,
            backoff_flow,
            paced_flow,
            built_flow,
            mixed_built_flow,
            placed_parent,
            conn_flow,
            front_breaker_flow,
            remote_paced_flow,
            held_flow,
            gpu_flow,
            remote_breaker_flow,
            remote_flaky_flow,
            remote_run_budget,
            remote_ledger_flow,
            remote_where_flow,
            local_where_flow,
            local_speak_flow
        ])
        .workflows(vec![email_flow_with_schema()])
        .signals(vec![schema_go()])
        .activities(activities![
            stuck,
            proc_step,
            fail_step,
            pid_step,
            remote_speak,
            breaker_step,
            front_breaker_step,
            paced_step,
            capped_step,
            backoff_step,
            built_step,
            local_pid,
            remote_paced,
            held_step,
            gpu_step,
            remote_breaker_step,
            remote_flaky,
            remote_llm_step,
            remote_ledger_step,
            remote_whereami,
            local_whereami,
            local_speak
        ])
        .dags(dags![proc_dag, fail_dag])
        .sqlite_path(control_file(dir))
        .history_archiver(EmptyArchive)
        .api("/harvest");
    let plugin = if single_layout() {
        plugin
    } else {
        plugin.sqlite_slots(N)
    };
    let plugin = match worker_of(knobs) {
        Some(worker) => plugin.worker(worker),
        None => plugin,
    };
    let plugin = with_connector(plugin, knobs);
    if scheduled {
        plugin.workflow_schedule(every_slot_each_second())
    } else {
        plugin
    }
}

/// The broker source of this process. It holds one message from its
/// creation, so each process sees the same delivery.
#[cfg(feature = "connectors")]
fn orders_source() -> Arc<autumn_harvest_plugin::connector::MockSource> {
    static SOURCE: OnceLock<Arc<autumn_harvest_plugin::connector::MockSource>> = OnceLock::new();
    Arc::clone(SOURCE.get_or_init(|| {
        let source = Arc::new(autumn_harvest_plugin::connector::MockSource::new("orders"));
        source.push_kafka(0, 404, br#"{"order_id":"o-404"}"#);
        source
    }))
}

/// Maps each message to the run `conn-order`, with the message as input.
#[cfg(feature = "connectors")]
fn conn_mapper(
    ctx: &autumn_harvest_plugin::connector::MessageCtx,
) -> Result<
    autumn_harvest_plugin::connector::MappedMessage,
    autumn_harvest_plugin::connector::MappingError,
> {
    use autumn_harvest_plugin::connector::{MappedMessage, MappingError};
    let payload: Value = serde_json::from_slice(&ctx.raw_body)
        .map_err(|e| MappingError::Deserialize(e.to_string()))?;
    Ok(MappedMessage {
        workflow_id: WorkflowId::new("conn-order"),
        payload,
    })
}

/// Binds [`orders_source`] to [`conn_flow`] in the default
/// `BrokerCoordinates` mode, when `knobs` asks for it.
#[cfg(feature = "connectors")]
fn with_connector(plugin: HarvestPlugin, knobs: &Knobs) -> HarvestPlugin {
    use autumn_harvest_plugin::connector::SourceBinding;
    if !knobs.connector {
        return plugin;
    }
    let binding = SourceBinding::starts("orders", "orders", "conn_flow").map_raw(conn_mapper);
    plugin.connector(binding, orders_source() as _)
}

/// A build with no connectors binds no source.
#[cfg(not(feature = "connectors"))]
const fn with_connector(plugin: HarvestPlugin, knobs: &Knobs) -> HarvestPlugin {
    assert!(!knobs.connector, "a source needs the connectors feature");
    plugin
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
    boot_with(dir, scheduled, |_| {})
}

/// The worker knobs of this process: from the environment in a child.
fn own_knobs() -> Knobs {
    if in_child() {
        Knobs::of_env()
    } else {
        Knobs::default()
    }
}

/// As [`boot`], with `init` on the app state before the plugin boots.
fn boot_with(
    dir: &Path,
    scheduled: bool,
    init: impl FnOnce(&AppState) + Send + 'static,
) -> TestClient {
    boot_full(dir, scheduled, &own_knobs(), init)
}

/// As [`boot`], with the worker knobs `knobs`.
fn boot_knobs(dir: &Path, scheduled: bool, knobs: &Knobs) -> TestClient {
    boot_full(dir, scheduled, knobs, |_| {})
}

/// As [`boot`], with the worker knobs `knobs` and `init` on the app state.
fn boot_full(
    dir: &Path,
    scheduled: bool,
    knobs: &Knobs,
    init: impl FnOnce(&AppState) + Send + 'static,
) -> TestClient {
    if bare_layout() {
        return TestApp::new()
            .profile("dev")
            .state_initializer(init)
            .plugin(plugin(dir, scheduled, knobs))
            .build();
    }
    let control_db = dir.join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(&control_db))
        .state_initializer(init)
        .plugin(plugin(dir, scheduled, knobs))
        .build()
}

/// Boot a driver process on the volume `volume`, beside the control
/// database `control_db` that another volume shares.
fn boot_volume(volume: &Path, control_db: &Path) -> TestClient {
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(control_db))
        .plugin(plugin(volume, false, &Knobs::default()))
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

/// Start `workflow` under `workflow_id` with `input`, and return the run.
async fn start_with(
    client: &TestClient,
    workflow: &str,
    workflow_id: &str,
    input: Value,
) -> String {
    let response = client
        .post(&format!("/harvest/workflows/{workflow}/start"))
        .json(&json!({ "workflow_id": workflow_id, "input": input }))
        .send()
        .await;
    let status = response.status.as_u16();
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    assert_eq!(status, 201, "{workflow}: {body}");
    body["execution_id"].as_str().expect("an id").to_owned()
}

/// The names of the slot files that this process drives now.
/// Whether this process is a child that drives one file with no slots.
fn single_layout() -> bool {
    in_child() && std::env::var(LAYOUT_VAR).is_ok_and(|layout| layout == "single") || bare_layout()
}

/// Whether this process is a child that drives one file with no slots and
/// no control database.
fn bare_layout() -> bool {
    in_child() && std::env::var(LAYOUT_VAR).is_ok_and(|layout| layout == "bare")
}

fn driven(client: &TestClient) -> BTreeSet<String> {
    if single_layout() {
        return BTreeSet::new();
    }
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
    if mode == "handoff" {
        hold_the_handoff(&dir);
    }
    if mode == "bootfail" {
        return boot_fail_child(&dir);
    }
    if tenant_triggers::in_tenant_child() {
        return tenant_triggers::front_child(&dir).await;
    }
    let client = boot(&dir, mode == "schedule" || mode == "handoff");
    if mode == "front" {
        return front_child(&client).await;
    }
    print_worker_config(&client).await;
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
    serve(&client).await;
    // The parent kills this process. Its locks die with it.
    loop {
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}

/// The boot of a child that must fail. It reports the panic text of the
/// boot on one line after `PROBE:BOOT_FAILED`.
fn boot_fail_child(dir: &Path) {
    let booted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        drop(boot(dir, false));
    }));
    let text = booted
        .err()
        .map(|payload| panic_text(&*payload))
        .unwrap_or_default();
    println!("PROBE:BOOT_FAILED");
    println!("PROBE:BOOT_ERROR:{}", text.replace('\n', " "));
}

/// Report the `worker` section of `GET /admin/config` on one line.
async fn print_worker_config(client: &TestClient) {
    let response = client.get("/harvest/admin/config").send().await;
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    println!("PROBE:WORKER:{}", body["worker"]);
}

/// Hold the boot of the child at the lock of the control file, until a
/// line on stdin. The child then commits the handoff of the code schedules,
/// reports it, and stops there. So it holds the lock and opens no slot.
fn hold_the_handoff(dir: &Path) {
    set_boot_hook(&control_file(dir), |step| match step {
        BootStep::ControlLocked => {
            println!("PROBE:LOCKED");
            let mut line = String::new();
            let _ = std::io::stdin().read_line(&mut line);
        }
        BootStep::ControlHandedOff => {
            println!("PROBE:HANDED");
            // The parent kills this process.
            loop {
                std::thread::park();
            }
        }
        BootStep::StandbyRead => {}
    });
}

/// The front child. It reports the files that it drives, then runs each
/// request that a line of stdin names, and prints the answer on one line.
///
/// A request line is a JSON object with `method`, `path`, `body` and
/// optional `headers`. An answer line is `PROBE:RESP:` and a JSON object with `status` and `body`.
async fn front_child(client: &TestClient) {
    let names: Vec<String> = driven(client).into_iter().collect();
    println!("PROBE:DRIVES:{}", names.join(","));
    println!(
        "PROBE:CONTROL:{}",
        client.state().extension::<HarvestSqlite>().is_some()
    );
    println!("PROBE:READY");
    serve(client).await;
}

/// Run each request that a line of stdin names, and print the answer on one
/// line. It returns when stdin closes. A line that is no request is skipped.
async fn serve(client: &TestClient) {
    let (sender, mut requests) = tokio::sync::mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        for line in std::io::stdin().lines() {
            let Ok(line) = line else { return };
            if sender.send(line).is_err() {
                return;
            }
        }
    });
    while let Some(line) = requests.recv().await {
        let Ok(request) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let Some(path) = request["path"].as_str() else {
            continue;
        };
        let method = request["method"].as_str().unwrap_or("POST");
        let (status, body) =
            send_with(client, method, path, &request["body"], &request["headers"]).await;
        let answer = json!({ "status": status, "body": body });
        println!("PROBE:RESP:{answer}");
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
    /// Whether the child installed a control `HarvestSqlite`.
    control: Option<bool>,
    /// The `worker` section of `GET /admin/config` of the child.
    worker: Value,
}

impl Sibling {
    /// Start the child in `mode` on `dir`, with a run on each of `slots`,
    /// and wait until it is ready.
    fn spawn(dir: &Path, mode: &str, slots: &[ShardId]) -> Self {
        Self::spawn_with(dir, mode, slots, &[])
    }

    /// As [`spawn`](Self::spawn), with the extra environment `envs`.
    fn spawn_with(dir: &Path, mode: &str, slots: &[ShardId], envs: &[(&str, &str)]) -> Self {
        Self::spawn_until(dir, mode, slots, envs, "PROBE:READY")
    }

    /// As [`spawn_with`](Self::spawn_with), but wait for the line `until`.
    fn spawn_until(
        dir: &Path,
        mode: &str,
        slots: &[ShardId],
        envs: &[(&str, &str)],
        until: &str,
    ) -> Self {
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
            .env(
                "AUTUMN_HARVEST__WORKER_ENABLED",
                if mode == "front" { "false" } else { "true" },
            )
            .envs(envs.iter().copied())
            .stdin(Stdio::piped())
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
            control: None,
            worker: Value::Null,
        };
        loop {
            let line = sibling
                .lines
                .recv_timeout(Duration::from_secs(60))
                .unwrap_or_else(|_| panic!("the child reports {until}"));
            if line == until {
                return sibling;
            }
            if let Some(rest) = line.strip_prefix("PROBE:EXEC:") {
                let (raw, exec) = rest.split_once(':').expect("slot and id");
                sibling.execs.push((raw.parse().unwrap(), exec.to_owned()));
            } else if let Some(rest) = line.strip_prefix("PROBE:CONTROL:") {
                sibling.control = Some(rest == "true");
            } else if let Some(rest) = line.strip_prefix("PROBE:WORKER:") {
                sibling.worker = serde_json::from_str(rest).unwrap_or(Value::Null);
            } else if let Some(rest) = line.strip_prefix("PROBE:DRIVES:") {
                sibling.drives = rest
                    .split(',')
                    .filter(|name| !name.is_empty())
                    .map(ToOwned::to_owned)
                    .collect();
            }
        }
    }

    /// Send one request to a front child, and return its status and body.
    fn call(&mut self, method: &str, path: &str, body: &Value) -> (u16, Value) {
        self.call_with(method, path, body, &Value::Null)
    }

    /// [`Self::call`] with each header of `headers`, a JSON object of
    /// strings.
    fn call_with(
        &mut self,
        method: &str,
        path: &str,
        body: &Value,
        headers: &Value,
    ) -> (u16, Value) {
        use std::io::Write as _;
        let request = json!({ "method": method, "path": path, "body": body, "headers": headers });
        let stdin = self.child.stdin.as_mut().expect("the stdin of the child");
        writeln!(stdin, "{request}").expect("a request line");
        stdin.flush().expect("a flush");
        loop {
            let line = self
                .lines
                .recv_timeout(Duration::from_secs(60))
                .expect("the child answers");
            if let Some(rest) = line.strip_prefix("PROBE:RESP:") {
                let answer: Value = serde_json::from_str(rest).expect("an answer line");
                let status = u16::try_from(answer["status"].as_u64().unwrap()).unwrap();
                return (status, answer["body"].clone());
            }
        }
    }

    /// Take the stdin and the `PROBE:` lines of the child.
    fn take_pipes(&mut self) -> (ChildStdin, mpsc::Receiver<String>) {
        let stdin = self.child.stdin.take().expect("the stdin of the child");
        let (_, empty) = mpsc::channel();
        (stdin, std::mem::replace(&mut self.lines, empty))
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
/// goes through the inbox to the sibling. A start on a free file opens it
/// here. The survivor takes a file over when the sibling dies.
#[tokio::test(flavor = "multi_thread")]
async fn two_processes_never_drive_one_slot() {
    let dir = tempfile::tempdir().unwrap();
    let slots = fleet_slot_shards(N).unwrap();
    let mut sibling = Sibling::spawn(dir.path(), "drive", &slots[..2]);
    let theirs: BTreeSet<String> = slots[..2].iter().map(|s| key_of(*s).name()).collect();
    assert_eq!(sibling.drives, theirs);
    let client = boot(dir.path(), false);

    for slot in &slots {
        let (status, body) = start(&client, "park_flow", &id_on("park_flow", *slot, "b")).await;
        assert_eq!(status, 201, "{slot:?}: {body}");
        let exec = body["execution_id"].as_str().expect("an id");
        let state = state_in(&slot_file(&client, *slot), exec);
        assert_eq!(state.as_deref(), Some("RUNNING"), "{slot:?}");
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

    // A probe marks the file for one tick, so the survivor drives it from
    // the next tick on. A start inside that tick goes through the inbox.
    // The sweep of the survivor applies it and closes the file again.
    sibling.kill();
    let (status, body) = start(&client, "park_flow", &id_on("park_flow", slots[0], "c")).await;
    assert_eq!(status, 201, "the survivor serves the file now: {body}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (status, body) = start(&client, "park_flow", &id_on("park_flow", slots[0], "d")).await;
    assert_eq!(status, 201, "the survivor opens the file now: {body}");
    eventually(
        Duration::from_secs(5),
        "the survivor drives the file",
        || driven(&client).contains(&key_of(slots[0]).name()),
    )
    .await;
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

/// The worker row of the process that drives `slot`, as `GET /workers`
/// of `client` reads it.
async fn worker_driving(client: &TestClient, slot: ShardId) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let response = client.get("/harvest/workers").send().await;
        let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
        let row = body.as_array().and_then(|rows| {
            rows.iter()
                .find(|row| {
                    row["shard_assignments"]
                        .as_array()
                        .is_some_and(|ids| ids.contains(&json!(slot.as_i32())))
                })
                .cloned()
        });
        if let Some(row) = row {
            return row;
        }
        assert!(
            Instant::now() < deadline,
            "no worker drives {slot:?}: {body}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Wait until `client` drives the file of `slot` after its sibling let go.
///
/// A sweep probe marks the file as the sibling's for one tick. An open in
/// that tick gets a front handle, so a signal then goes through the inbox.
/// The inbox sweep and the wake sweep apply it through a background open,
/// and close the file again. A request open counts as a use, so the fleet
/// keeps the file open until its idle close.
async fn takes_over(client: &TestClient, slot: ShardId) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let fleet = fleet_of(client);
    loop {
        let opened = fleet.open(&key_of(slot)).await.map(drop);
        if driven(client).contains(&key_of(slot).name()) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "this process never drives {slot:?}: {opened:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Twin of `drain_release_tests::drain_joins_a_cooperative_activity_and_a_peer_retries_it`.
/// A drained process closes its slot
/// files at the deadline, so the sibling drives them. The run then ends on
/// the sibling, and its history replays.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_hands_its_slots_to_the_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let slot = fleet_slot_shards(N).unwrap()[1];
    let sibling = Sibling::spawn_with(dir.path(), "drive", &[slot], &[(BEAT_VAR, "100")]);
    let exec = sibling.execs[0].1.clone();
    let client = boot(dir.path(), false);
    let file = slot_file(&client, slot);
    assert!(autumn_harvest_sqlite::held_by_another_process(&file).expect("probe"));

    let row = worker_driving(&client, slot).await;
    let worker = row["worker_id"].as_str().expect("an id").to_owned();
    let deadline = (jiff::Timestamp::now() + jiff::SignedDuration::from_secs(1)).to_string();
    let response = client
        .post(&format!("/harvest/workers/{worker}/drain"))
        .json(&json!({ "deadline_at": deadline }))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(body["outcome"], "accepted", "{body}");
    // The sibling booted first, so it drives the control file too.
    assert_eq!(
        body["shard_ids"],
        json!([slot.as_i32(), ShardId::UNENCODED.as_i32()]),
        "{body}"
    );

    eventually(
        Duration::from_secs(20),
        "the drained process lets go",
        || !autumn_harvest_sqlite::held_by_another_process(&file).unwrap_or(true),
    )
    .await;
    takes_over(&client, slot).await;
    let response = client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .json(&Value::Null)
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 202);
    eventually(Duration::from_secs(10), "the run ends here", || {
        state_in(&file, &exec).as_deref() == Some("COMPLETED")
    })
    .await;
    assert!(driven(&client).contains(&key_of(slot).name()));
    let response = client
        .get(&format!("/harvest/workers/{worker}"))
        .send()
        .await;
    response.assert_ok();
    let row: Value = response.json();
    assert_eq!(row["status"], "Stopped", "{row}");
    assert_eq!(row["shard_assignments"], json!([]), "{row}");
    assert_replays(history_in(&file, &exec), park_flow_info()).await;
    drop(sibling);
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

/// The runs of `workflow_name` in the file at `path`: each execution id
/// and its state. A file that its driver has not built yet has no runs.
#[cfg(feature = "connectors")]
fn runs_in(path: &Path, workflow_name: &str) -> Vec<(String, String)> {
    if !path.exists() {
        return Vec::new();
    }
    let conn = rusqlite::Connection::open(path).expect("the slot file");
    let Ok(mut statement) =
        conn.prepare("SELECT exec_id, state FROM harvest_executions WHERE workflow_name = ?1")
    else {
        return Vec::new();
    };
    statement
        .query_map([workflow_name], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("the run rows")
        .map(|row| row.expect("a run row"))
        .collect()
}

/// The start idempotency claims of `workflow_name` in the file at `path`.
fn claims_in(path: &Path, workflow_name: &str) -> i64 {
    rusqlite::Connection::open(path)
        .expect("the slot file")
        .query_row(
            "SELECT COUNT(*) FROM harvest_start_idempotency WHERE workflow_name = ?1",
            [workflow_name],
            |row| row.get(0),
        )
        .expect("the claim count")
}

/// A broker redelivery on another process starts no second run. The first
/// process drives the control file, takes the message and starts the run,
/// which ends. It dies before the ack reaches the broker. The standby takes
/// the control file over, and the broker delivers the message again. The
/// key of the coordinates dedups the start, so the slot file holds one run
/// and one claim of that key.
#[cfg(feature = "connectors")]
#[tokio::test(flavor = "multi_thread")]
async fn a_broker_coordinates_redelivery_on_another_process_starts_one_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut sibling = Sibling::spawn_with(dir.path(), "drive", &[], &[(CONNECTOR_VAR, "1")]);
    let knobs = Knobs {
        connector: true,
        ..Knobs::default()
    };
    let client = boot_knobs(dir.path(), false, &knobs);
    let slot = router().pick_for_new_workflow("conn_flow", "conn-order");
    let file = slot_file(&client, slot);
    eventually(Duration::from_secs(30), "the end of the first run", || {
        let runs = runs_in(&file, "conn_flow");
        runs.len() == 1 && runs[0].1 == "COMPLETED"
    })
    .await;
    let exec = runs_in(&file, "conn_flow")[0].0.clone();
    assert!(
        orders_source().acked().is_empty(),
        "the standby takes no message"
    );

    sibling.kill();
    let source = orders_source();
    eventually(Duration::from_secs(30), "the ack of the redelivery", || {
        !source.acked().is_empty()
    })
    .await;
    let runs = runs_in(&file, "conn_flow");
    assert_eq!(runs.len(), 1, "the redelivery starts no run: {runs:?}");
    assert_eq!(runs[0].0, exec, "{runs:?}");
    assert_eq!(claims_in(&file, "conn_flow"), 1, "one claim names the run");
    assert_replays(history_in(&file, &exec), conn_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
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

/// A standby that reads the control file before its owner commits the
/// handoff of the code schedules waits for the commit. So each slot that
/// the standby takes keeps the pause of the moved schedule, and no slot
/// fires it with the code defaults.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_waits_for_the_handoff_of_the_code_schedules() {
    use std::io::Write as _;
    let dir = tempfile::tempdir().unwrap();
    let control = control_file(dir.path());
    control_with_a_paused_row(&control);
    // The owner takes the lock of the control file, then holds the handoff.
    let mut owner = Sibling::spawn_until(dir.path(), "handoff", &[], &[], "PROBE:LOCKED");
    let pipes = Mutex::new(Some(owner.take_pipes()));
    // The first read of the standby lets the owner commit the handoff.
    set_boot_hook(&control, move |step| {
        if step != BootStep::StandbyRead {
            return;
        }
        let taken = pipes.lock().unwrap_or_else(PoisonError::into_inner).take();
        let Some((mut stdin, lines)) = taken else {
            return;
        };
        writeln!(stdin, "go").expect("a line to the owner");
        stdin.flush().expect("a flush");
        while lines
            .recv_timeout(Duration::from_secs(60))
            .expect("the owner commits the handoff")
            != "PROBE:HANDED"
        {}
    });

    let client = boot(dir.path(), true);
    let taken = driven(&client);
    assert!(!taken.is_empty(), "the standby takes no slot");
    for slot in fleet_slot_shards(N).unwrap() {
        if !taken.contains(&key_of(slot).name()) {
            continue;
        }
        let file = slot_file(&client, slot);
        let row = SqliteReader::open(&file)
            .expect("reader")
            .list_schedules()
            .expect("list")
            .into_iter()
            .find(|row| row.workflow_name == "proc_dag")
            .unwrap_or_else(|| panic!("{slot:?} holds no row"));
        assert!(
            row.paused,
            "{slot:?} runs the schedule with its code defaults"
        );
        assert_eq!(row.pause_reason.as_deref(), Some("incident 5"), "{slot:?}");
    }
    owner.kill();
    fleet_of(&client).database_fleet().close_all().await;
}

/// A control file with a paused row of the schedule, as a boot with one
/// file left it.
fn control_with_a_paused_row(control: &Path) {
    let mut runtime = autumn_harvest_sqlite::SqliteRuntime::open(control).expect("open");
    runtime.register_dag(&__autumn_dag_info_proc_dag());
    runtime
        .upsert_schedule(&every_slot_each_second())
        .expect("the schedule");
    runtime
        .pause_schedule_with_reason("proc_dag", Some("incident 5"))
        .expect("the pause");
}

/// The text of a panic payload.
fn panic_text(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            payload
                .downcast_ref::<&str>()
                .map(|text| (*text).to_owned())
        })
        .unwrap_or_default()
}

/// The shutdown of the app ends the wait of a standby for the schedule
/// handoff. The owner holds the lock of the control file and never commits
/// the handoff. The app shuts down at the first read of the standby.
#[tokio::test(flavor = "multi_thread")]
async fn a_shutdown_ends_the_wait_for_the_schedule_handoff() {
    let dir = tempfile::tempdir().unwrap();
    let control = control_file(dir.path());
    control_with_a_paused_row(&control);
    // The owner takes the lock of the control file and stops there.
    let _owner = Sibling::spawn_until(dir.path(), "handoff", &[], &[], "PROBE:LOCKED");
    let app: Arc<OnceLock<AppState>> = Arc::default();
    let shut = Arc::clone(&app);
    set_boot_hook(&control, move |step| {
        if step == BootStep::StandbyRead
            && let Some(state) = shut.get()
        {
            state.trigger_shutdown_for_test();
        }
    });

    let (sender, outcome) = mpsc::channel();
    let runtime = tokio::runtime::Handle::current();
    let root = dir.path().to_owned();
    std::thread::spawn(move || {
        let _entered = runtime.enter();
        let booted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(boot_with(&root, true, move |state| {
                let _ = app.set(state.clone());
            }));
        }));
        let _ = sender.send(booted.err().map(|payload| panic_text(&*payload)));
    });
    let failure = outcome
        .recv_timeout(Duration::from_secs(30))
        .expect("the shutdown ends the wait for the schedule handoff")
        .expect("the boot fails");
    assert!(
        failure.contains("the shutdown came before the schedule handoff"),
        "{failure}"
    );
}

/// A read of a file that the sibling drives uses a reader of this process
/// at once. The probe never waits for the lock retry of an open.
///
/// The test counts each try of this process that finds the lock of the
/// file held. A read that opened the file would find the sibling there and
/// wait in the retry. A clock cannot tell that wait from the load of a busy
/// machine, so the test reads the count, not the time.
#[tokio::test(flavor = "multi_thread")]
async fn a_sibling_probe_does_not_block_a_request() {
    let dir = tempfile::tempdir().unwrap();
    let slot = fleet_slot_shards(N).unwrap()[2];
    let sibling = Sibling::spawn(dir.path(), "drive", &[slot]);
    let exec = sibling.execs[0].1.clone();
    let client = boot(dir.path(), false);
    let retries = autumn_harvest_sqlite::watch_lock_retries(&slot_file(&client, slot))
        .expect("a watch of the slot file");

    for _ in 0..9 {
        let response = client
            .get(&format!("/harvest/workflows/{exec}"))
            .send()
            .await;
        assert_eq!(response.status.as_u16(), 200);
        let body: Value = response.json();
        assert_eq!(body["execution"]["state"], "RUNNING", "{body}");
    }
    assert_eq!(
        retries.load(Ordering::Relaxed),
        0,
        "a read waited in the lock retry of an open"
    );
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Fronts ───────────────────────────────────────────────────────────────────

/// The history of `exec` in the file at `path`.
fn history_in(path: &Path, exec: &str) -> Vec<WorkflowEvent> {
    SqliteReader::open(path)
        .expect("reader")
        .load_history(exec.parse().expect("an id"))
        .expect("history")
}

/// Replay `history` on the core replayer, and assert that it succeeds.
async fn assert_replays(history: Vec<WorkflowEvent>, info: WorkflowInfo) {
    let report = WorkflowReplayer::new()
        .register(vec![info])
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// The count of the `SignalReceived` events of `name` in `history`.
fn signals_named(history: &[WorkflowEvent], name: &str) -> usize {
    history
        .iter()
        .filter(|event| {
            matches!(event, WorkflowEvent::SignalReceived { signal_name, .. } if signal_name == name)
        })
        .count()
}

/// A front process boots with `harvest.worker_enabled = false`. It drives no
/// file and runs no task. Its start and its signal run on the driver process,
/// and its answers are those of a start and a signal there. Twin of the
/// Postgres API replica, whose writes a worker process runs.
#[tokio::test(flavor = "multi_thread")]
async fn worker_enabled_false_boots_and_its_start_runs_on_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    assert!(front.drives.is_empty(), "a front drives no slot file");
    assert_eq!(
        front.control,
        Some(true),
        "a front serves the control routes"
    );

    let slot = fleet_slot_shards(N).unwrap()[1];
    let workflow_id = id_on("park_flow", slot, "front");
    let (status, body) = front.call(
        "POST",
        "/harvest/workflows/park_flow/start",
        &json!({ "workflow_id": workflow_id, "input": null }),
    );
    assert_eq!(status, 201, "{body}");
    assert_eq!(body["workflow_id"], workflow_id.as_str(), "{body}");
    assert_eq!(body["state"], "RUNNING", "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    assert!(
        driven(&client).contains(&key_of(slot).name()),
        "the driver process opened the slot file"
    );
    let file = slot_file(&client, slot);
    assert_eq!(state_in(&file, &exec).as_deref(), Some("RUNNING"));

    let (status, body) = front.call(
        "POST",
        &format!("/harvest/workflows/{exec}/signal/go"),
        &Value::Null,
    );
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["signal_delivered"], true, "{body}");
    eventually(Duration::from_secs(10), "the run completes", || {
        state_in(&file, &exec).as_deref() == Some("COMPLETED")
    })
    .await;
    assert_replays(history_in(&file, &exec), park_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// A control write of a front reaches the control file of its own volume.
///
/// Two hosts share one control database, and each drives the control file
/// of its own volume. Each host drains the inbox of its control file. So a
/// row for the control file of one volume must not reach the other host,
/// which would apply it to its own control file.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_control_write_stays_on_its_volume() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let other = dir.path().join("other-host");
    std::fs::create_dir_all(&other).unwrap();
    let other_host = boot_volume(&other, &dir.path().join("control.db"));
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let names: Vec<String> = (0..8).map(|n| format!("volume-days-{n}")).collect();
    for name in &names {
        let (status, body) = front.call("POST", "/harvest/calendars", &json!({ "name": name }));
        assert_eq!(status, 201, "{name}: {body}");
    }
    for name in &names {
        assert_eq!(
            calendar_dates(&control_file(dir.path()), name),
            Some(Vec::new()),
            "{name}: the control file of the front volume holds the calendar"
        );
        assert_eq!(
            calendar_dates(&control_file(&other), name),
            None,
            "{name}: the control file of the other host holds no calendar"
        );
    }
    fleet_of(&other_host).database_fleet().close_all().await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// A keyed start of a front reserves its key on the driver process. The key
/// routes the start to one slot file, and the second start with that key
/// answers the first run as a dedup. Twin of the Postgres API replica, whose
/// keyed start a worker process dedups.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_keyed_start_dedups_on_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let request = json!({ "input": null, "idempotency_key": "front-key-1" });

    let (status, first) = front.call("POST", "/harvest/workflows/park_flow/start", &request);
    assert_eq!(status, 201, "{first}");
    assert_eq!(first["started_fresh"], true, "{first}");
    assert_eq!(first["deduplicated"], false, "{first}");
    let exec = first["execution_id"].as_str().expect("an id").to_owned();

    let (status, second) = front.call("POST", "/harvest/workflows/park_flow/start", &request);
    assert_eq!(status, 200, "{second}");
    assert_eq!(second["execution_id"], exec.as_str(), "{second}");
    assert_eq!(second["started_fresh"], false, "{second}");
    assert_eq!(second["deduplicated"], true, "{second}");

    let slot = router().pick_for_idempotency_key("park_flow", "front-key-1");
    let file = slot_file(&client, slot);
    assert_eq!(state_in(&file, &exec).as_deref(), Some("RUNNING"));
    assert_eq!(claims_in(&file, "park_flow"), 1, "one claim of the key");

    let (status, body) = front.call(
        "POST",
        &format!("/harvest/workflows/{exec}/signal/go"),
        &Value::Null,
    );
    assert_eq!(status, 202, "{body}");
    eventually(Duration::from_secs(10), "the run completes", || {
        state_in(&file, &exec).as_deref() == Some("COMPLETED")
    })
    .await;
    assert_replays(history_in(&file, &exec), park_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front read sees each commit of the driver process. A list fans out
/// over the slot files through the readers of the front.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_read_sees_the_driver_commit() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[2];
    let (status, body) = start(&client, "park_flow", &id_on("park_flow", slot, "read")).await;
    assert_eq!(status, 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();

    let (status, body) = front.call("GET", &format!("/harvest/workflows/{exec}"), &Value::Null);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["execution"]["state"], "RUNNING", "{body}");
    let (status, body) = front.call(
        "GET",
        "/harvest/workflows?workflow_name=park_flow",
        &Value::Null,
    );
    assert_eq!(status, 200, "{body}");
    assert!(body.to_string().contains(&exec), "{body}");

    let response = client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .json(&Value::Null)
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 202);
    let file = slot_file(&client, slot);
    eventually(Duration::from_secs(10), "the run completes", || {
        state_in(&file, &exec).as_deref() == Some("COMPLETED")
    })
    .await;
    let (status, body) = front.call("GET", &format!("/harvest/workflows/{exec}"), &Value::Null);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["execution"]["state"], "COMPLETED", "{body}");
    assert_replays(history_in(&file, &exec), park_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// The driver applies a front signal, and the DONE write of the inbox row
/// is lost. The control database then holds the row as `PENDING`, and the
/// applied set of the file holds the apply. The next sweep answers the
/// stored outcome and applies nothing again.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_signal_is_applied_once_after_a_lost_done() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[3];
    let (status, body) = start(
        &client,
        "two_signal_flow",
        &id_on("two_signal_flow", slot, "once"),
    )
    .await;
    assert_eq!(status, 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();

    let (status, body) = front.call(
        "POST",
        &format!("/harvest/workflows/{exec}/signal/go"),
        &Value::Null,
    );
    assert_eq!(status, 202, "{body}");
    let control = rusqlite::Connection::open(dir.path().join("control.db")).unwrap();
    let done: Vec<(String, String)> = control
        .prepare("SELECT delivery_id, outcome FROM harvest_fleet_inbox WHERE state = 'DONE'")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(done.len(), 1, "one inbox row: {done:?}");
    let (id, outcome) = done[0].clone();

    // The DONE write is lost.
    control
        .execute(
            "UPDATE harvest_fleet_inbox SET state = 'PENDING', outcome = NULL, \
             done_at = NULL, epoch = 0 WHERE delivery_id = ?1",
            [&id],
        )
        .unwrap();
    eventually(Duration::from_secs(10), "the sweep answers the row", || {
        control
            .query_row(
                "SELECT state FROM harvest_fleet_inbox WHERE delivery_id = ?1",
                [&id],
                |row| row.get::<_, String>(0),
            )
            .is_ok_and(|state| state == "DONE")
    })
    .await;
    let again: String = control
        .query_row(
            "SELECT outcome FROM harvest_fleet_inbox WHERE delivery_id = ?1",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(again, outcome, "the stored outcome");
    let file = slot_file(&client, slot);
    assert_eq!(
        signals_named(&history_in(&file, &exec), "go"),
        1,
        "the signal landed once"
    );

    let (status, body) = front.call(
        "POST",
        &format!("/harvest/workflows/{exec}/signal/stop"),
        &Value::Null,
    );
    assert_eq!(status, 202, "{body}");
    eventually(Duration::from_secs(10), "the run completes", || {
        state_in(&file, &exec).as_deref() == Some("COMPLETED")
    })
    .await;
    assert_replays(history_in(&file, &exec), two_signal_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front opens a reader for each request. A restore that replaces the
/// slot file is then visible at the next read, and a reader of the old file
/// never answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_read_after_a_restore_sees_the_new_file() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let (status, body) = start(&client, "park_flow", &id_on("park_flow", slot, "kept")).await;
    assert_eq!(status, 201, "{body}");
    let kept = body["execution_id"].as_str().expect("an id").to_owned();
    let file = slot_file(&client, slot);
    let copy = dir.path().join("copy.harvest.db");
    rusqlite::Connection::open(&file)
        .unwrap()
        .execute("VACUUM INTO ?1", [copy.display().to_string()])
        .unwrap();
    let (status, body) = start(&client, "park_flow", &id_on("park_flow", slot, "lost")).await;
    assert_eq!(status, 201, "{body}");
    let lost = body["execution_id"].as_str().expect("an id").to_owned();
    let (status, body) = front.call("GET", &format!("/harvest/workflows/{lost}"), &Value::Null);
    assert_eq!(status, 200, "{body}");

    // The restore: the driver closes the file, and the older copy replaces it.
    fleet_of(&client)
        .database_fleet()
        .close(&key_of(slot))
        .await;
    for suffix in ["-wal", "-shm"] {
        let side = PathBuf::from(format!("{}{suffix}", file.display()));
        let _ = std::fs::remove_file(side);
    }
    std::fs::rename(&copy, &file).unwrap();

    let (status, body) = front.call("GET", &format!("/harvest/workflows/{lost}"), &Value::Null);
    assert_eq!(status, 404, "the new file holds no such run: {body}");
    let (status, body) = front.call("GET", &format!("/harvest/workflows/{kept}"), &Value::Null);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["execution"]["state"], "RUNNING", "{body}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A second front start of a live key returns the run of the first start,
/// as a start of the driver process does. With `reject_duplicate`, the
/// answer is the Postgres `409` that names the run. The file holds one run.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_start_with_an_idempotency_key_returns_the_existing_run() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[0];
    let workflow_id = id_on("park_flow", slot, "key");
    let body = json!({ "workflow_id": workflow_id, "input": null });
    let (status, first) = front.call("POST", "/harvest/workflows/park_flow/start", &body);
    assert_eq!(status, 201, "{first}");
    let (status, second) = front.call("POST", "/harvest/workflows/park_flow/start", &body);
    assert_eq!(status, 200, "{second}");
    assert_eq!(second["execution_id"], first["execution_id"], "{second}");
    assert_eq!(second["state"], "RUNNING", "{second}");

    let rejected = json!({
        "workflow_id": workflow_id,
        "input": null,
        "reuse_policy": "reject_duplicate",
    });
    let (status, body) = front.call("POST", "/harvest/workflows/park_flow/start", &rejected);
    assert_eq!(status, 409, "{body}");
    assert_eq!(
        body["existing_execution_id"], first["execution_id"],
        "{body}"
    );
    let file = slot_file(&client, slot);
    assert_eq!(workflow_ids_in(&file, "park_flow"), vec![workflow_id]);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A keyed retry of a front returns the first run before the input schema
/// check, as the Postgres committed-replay probe does. The front checks
/// no input of a replay, and the driver process answers it. A fresh key
/// still meets the schema.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_keyed_retry_replays_before_the_input_schema() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let path = "/harvest/workflows/email_flow/start";
    let valid = json!({ "input": { "email": "a@b.com" }, "idempotency_key": "front-replay" });
    let (status, first) = front.call("POST", path, &valid);
    assert_eq!(status, 201, "{first}");

    let invalid = json!({ "input": {}, "idempotency_key": "front-replay" });
    let (status, second) = front.call("POST", path, &invalid);
    assert_eq!(status, 200, "the replay skips the schema: {second}");
    assert_eq!(second["execution_id"], first["execution_id"], "{second}");
    assert_eq!(second["deduplicated"], true, "{second}");
    assert_eq!(second["started_fresh"], false, "{second}");
    assert_eq!(second["state"], "RUNNING", "{second}");

    let fresh = json!({ "input": {}, "idempotency_key": "front-fresh" });
    let (status, body) = front.call("POST", path, &fresh);
    assert_eq!(status, 400, "a fresh key meets the schema: {body}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front retry with the header key and a body that does not parse
/// returns the first run, as on Postgres. Such a body routes by the key
/// only, so a `workflow_id` of another slot in the retry body does not move
/// it. A fresh header key and a request with no key get the body error.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_header_key_replays_a_malformed_body() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let path = "/harvest/workflows/email_flow/start";
    let keyed = |key: &str| json!({ "Idempotency-Key": key });
    let target = router().pick_for_idempotency_key("email_flow", "front-malformed");
    let elsewhere = (0..10_000)
        .map(|n| format!("elsewhere-{n}"))
        .find(|id| router().pick_for_new_workflow("email_flow", id) != target)
        .expect("a workflow id on another slot");
    let valid = json!({ "input": { "email": "a@b.com" } });
    let (status, first) = front.call_with("POST", path, &valid, &keyed("front-malformed"));
    assert_eq!(status, 201, "{first}");

    let not_a_request = json!("not a start request");
    let wrong_type = json!({
        "workflow_id": elsewhere,
        "input": { "email": "a@b.com" },
        "execution_timeout_secs": "not-a-number",
    });
    for malformed in [not_a_request.clone(), wrong_type] {
        let (status, replay) = front.call_with("POST", path, &malformed, &keyed("front-malformed"));
        assert_eq!(status, 200, "the header key replays {malformed}: {replay}");
        assert_eq!(replay["execution_id"], first["execution_id"], "{replay}");
        assert_eq!(replay["deduplicated"], true, "{replay}");
    }
    let (status, fresh) = front.call_with("POST", path, &not_a_request, &keyed("front-other"));
    assert_eq!(status, 400, "a miss gets the body error: {fresh}");
    let (status, unkeyed) = front.call("POST", path, &not_a_request);
    assert_eq!(status, 400, "{unkeyed}");
    let exec: String = rusqlite::Connection::open(slot_file(&client, target))
        .expect("the slot file of the key")
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE workflow_name = 'email_flow'",
            [],
            |row| row.get(0),
        )
        .expect("one run on the slot file of the key");
    assert_eq!(json!(exec), first["execution_id"]);
    fleet_of(&client).database_fleet().close_all().await;
}

/// The task queue that the run `exec` in the file at `path` stores.
fn queue_in(path: &Path, exec: &str) -> String {
    rusqlite::Connection::open(path)
        .expect("the slot file")
        .query_row(
            "SELECT queue_name FROM harvest_executions WHERE exec_id = ?1",
            [exec],
            |row| row.get(0),
        )
        .expect("the run row")
}

/// A front start keeps the queue of its body, as a start of the driver
/// process does. The run stores `bulk`, not `default`.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_start_keeps_the_queue_of_its_body() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[2];
    let workflow_id = id_on("park_flow", slot, "queue");
    let (status, body) = front.call(
        "POST",
        "/harvest/workflows/park_flow/start",
        &json!({ "workflow_id": workflow_id, "input": null, "queue": "bulk" }),
    );
    assert_eq!(status, 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    let file = slot_file(&client, slot);
    assert_eq!(queue_in(&file, &exec), "bulk");
    fleet_of(&client).database_fleet().close_all().await;
}

/// Send one request of `method` to the process of `client`, and return
/// its status and body. A body that is not JSON reads as `null`.
async fn send(client: &TestClient, method: &str, path: &str, body: &Value) -> (u16, Value) {
    send_with(client, method, path, body, &Value::Null).await
}

/// [`send`] with each header of `headers`, a JSON object of strings.
async fn send_with(
    client: &TestClient,
    method: &str,
    path: &str,
    body: &Value,
    headers: &Value,
) -> (u16, Value) {
    let mut request = match method {
        "GET" => client.get(path),
        "DELETE" => client.delete(path),
        "PUT" => client.put(path).json(body),
        "PATCH" => client.patch(path).json(body),
        _ => client.post(path).json(body),
    };
    for (name, value) in headers.as_object().into_iter().flatten() {
        if let Some(value) = value.as_str() {
            request = request.header(name.as_str(), value);
        }
    }
    let response = request.send().await;
    let status = response.status.as_u16();
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

/// Send one request to the driver process, and return its status and body.
async fn call(client: &TestClient, path: &str, body: &Value) -> (u16, Value) {
    let response = client.post(path).json(body).send().await;
    let status = response.status.as_u16();
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

/// A refusal of a front write is the refusal of the driver process, body
/// included. A signal that breaks its schema keeps its `violations`. A
/// start over its quota keeps the flat quota body. An update with no
/// handler keeps its `409` body. The update id is fresh for each call.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_refusal_answers_the_body_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];

    let schema_id = id_on("schema_flow", slot, "schema");
    let exec = start_with(&client, "schema_flow", &schema_id, Value::Null).await;
    let signal = format!("/harvest/workflows/{exec}/signal/go");
    let driver = call(&client, &signal, &json!(42)).await;
    assert_eq!(driver.0, 400, "{}", driver.1);
    assert!(driver.1["violations"].is_array(), "{}", driver.1);
    assert_eq!(front.call("POST", &signal, &json!(42)), driver, "signal");

    let tenant = json!({ "tenant": "t1" });
    start_with(
        &client,
        "capped_flow",
        &id_on("capped_flow", slot, "q0"),
        tenant.clone(),
    )
    .await;
    let start = "/harvest/workflows/capped_flow/start";
    let driver = call(
        &client,
        start,
        &json!({ "workflow_id": id_on("capped_flow", slot, "q1"), "input": tenant }),
    )
    .await;
    assert_eq!(driver.0, 429, "{}", driver.1);
    assert_eq!(driver.1["error"], "quota exceeded", "{}", driver.1);
    let fronted = front.call(
        "POST",
        start,
        &json!({ "workflow_id": id_on("capped_flow", slot, "q2"), "input": tenant }),
    );
    assert_eq!(fronted, driver, "quota");

    let update = format!("/harvest/workflows/{exec}/update/nope");
    let without_id = |(status, mut body): (u16, Value)| {
        let id = body
            .as_object_mut()
            .and_then(|body| body.remove("update_id"));
        assert!(id.is_some_and(|id| id.is_string()), "an update id: {body}");
        (status, body)
    };
    let driver = without_id(call(&client, &update, &json!({ "input": null })).await);
    assert_eq!(driver.0, 409, "{}", driver.1);
    let fronted = without_id(front.call("POST", &update, &json!({ "input": null })));
    assert_eq!(fronted, driver, "update");
    fleet_of(&client).database_fleet().close_all().await;
}

// ── The wake-up across processes ─────────────────────────────────────────────

/// The tick of a slow driver: the ceiling of `harvest.sqlite.tick_ms`. A
/// write that waits for a tick of that driver misses each bound below.
const SLOW_TICK: (&str, &str) = ("AUTUMN_HARVEST_SQLITE__TICK_MS", "60000");

/// How long a wake may take after its commit.
const WAKE_WITHIN: Duration = Duration::from_secs(5);

/// The Harvest file in `dir` that holds `exec`.
fn file_holding(dir: &Path, exec: &str) -> Option<PathBuf> {
    for entry in std::fs::read_dir(dir).ok()?.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if let Some(found) = file_holding(&path, exec) {
                return Some(found);
            }
        } else if path.to_string_lossy().ends_with(".harvest.db") && state_in(&path, exec).is_some()
        {
            return Some(path);
        }
    }
    None
}

/// A front start reaches an idle driver within one second, though the
/// driver ticks once a minute. The watcher of the control database wakes
/// the inbox drain of the driver and the wait of the front. Twin of the
/// Postgres worker that a `NOTIFY` wakes before its next poll.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_start_reaches_an_idle_driver_within_one_second_with_a_60_second_tick() {
    let dir = tempfile::tempdir().unwrap();
    let _driver = Sibling::spawn_with(dir.path(), "drive", &[], &[SLOW_TICK]);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let start_body =
        |prefix: &str| json!({ "workflow_id": id_on("park_flow", slot, prefix), "input": null });

    // The first start creates the slot file. The later writes find it open.
    let (status, body) = front.call(
        "POST",
        "/harvest/workflows/park_flow/start",
        &start_body("warm"),
    );
    assert_eq!(status, 201, "{body}");
    let began = Instant::now();
    let (status, body) = front.call(
        "POST",
        "/harvest/workflows/park_flow/start",
        &start_body("woken"),
    );
    let elapsed = began.elapsed();
    assert_eq!(status, 201, "{body}");
    assert!(
        elapsed < Duration::from_secs(1),
        "the start took {elapsed:?}"
    );
    let exec = body["execution_id"].as_str().expect("an id").to_owned();

    let began = Instant::now();
    let (status, body) = front.call(
        "POST",
        &format!("/harvest/workflows/{exec}/signal/go"),
        &Value::Null,
    );
    let elapsed = began.elapsed();
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["signal_delivered"], true, "{body}");
    assert!(
        elapsed < Duration::from_secs(1),
        "the signal took {elapsed:?}"
    );
    let file = file_holding(dir.path(), &exec).expect("the slot file of the run");
    eventually(Duration::from_secs(10), "the run completes", || {
        state_in(&file, &exec).as_deref() == Some("COMPLETED")
    })
    .await;
    assert_replays(history_in(&file, &exec), park_flow_info()).await;
}

/// A control database with the inbox table, and no process on it.
fn bare_control(dir: &Path) -> (PathBuf, rusqlite::Connection) {
    let path = dir.join("control.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA journal_mode = WAL;").unwrap();
    conn.execute_batch(FLEET_INBOX_SCHEMA_SQL).unwrap();
    (path, conn)
}

/// Post one inbox row through `conn`.
fn post_row(conn: &rusqlite::Connection, id: &str) {
    conn.execute(
        "INSERT INTO harvest_fleet_inbox (delivery_id, target_key, routing_slot, op, posted_at) \
         VALUES (?1, 'slot:1', 1, '{}', 0)",
        [id],
    )
    .unwrap();
}

/// A post that rolls back sends no wake. A later post that commits wakes
/// the watcher, so the watcher was live. Twin of the Postgres
/// `a_rolled_back_write_sends_no_wake`.
#[tokio::test(flavor = "multi_thread")]
async fn a_rolled_back_post_sends_no_wake() {
    let dir = tempfile::tempdir().unwrap();
    let (path, mut conn) = bare_control(dir.path());
    let watch = ControlWatch::open(&path).expect("a watch");
    let mut wake = watch.subscribe();

    let tx = conn.transaction().unwrap();
    post_row(&tx, "rolled-back");
    tx.rollback().unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), wake.changed())
            .await
            .is_err(),
        "a rolled-back post sends no wake"
    );

    post_row(&conn, "committed");
    tokio::time::timeout(WAKE_WITHIN, wake.changed())
        .await
        .expect("a committed post wakes the watcher");
}

/// A post wakes the watcher after its commit, and not before. Twin of the
/// Postgres `a_registered_pool_wakes_after_commit_and_not_before`.
#[tokio::test(flavor = "multi_thread")]
async fn a_wake_arrives_after_commit_and_not_before() {
    let dir = tempfile::tempdir().unwrap();
    let (path, mut conn) = bare_control(dir.path());
    let watch = ControlWatch::open(&path).expect("a watch");
    let mut wake = watch.subscribe();

    let tx = conn.transaction().unwrap();
    post_row(&tx, "row");
    assert!(
        tokio::time::timeout(Duration::from_millis(500), wake.changed())
            .await
            .is_err(),
        "no wake may arrive before commit"
    );
    tx.commit().unwrap();
    tokio::time::timeout(WAKE_WITHIN, wake.changed())
        .await
        .expect("a wake after commit");
}

/// A signal to a run in a file of the sibling goes through the inbox. The
/// commit of the sibling wakes the relay here, so the caller records the
/// outcome before the retry wait of one second ends. Twin of the Postgres
/// signal outbox, whose sweep a `NOTIFY` wakes.
#[tokio::test(flavor = "multi_thread")]
async fn a_relay_reads_an_inbox_outcome_at_the_wake_of_the_sibling_commit() {
    let dir = tempfile::tempdir().unwrap();
    let slots = fleet_slot_shards(N).unwrap();
    // This process drives the control file. A standby relays too: see
    // `a_standby_relays_by_id_requests_between_slot_files`.
    let client = boot(dir.path(), false);
    let sibling = Sibling::spawn(dir.path(), "drive", &slots[1..2]);
    let target = sibling.execs[0].1.clone();
    assert!(!driven(&client).contains(&key_of(slots[1]).name()));

    let began = Instant::now();
    let response = client
        .post("/harvest/workflows/signal_flow/start")
        .json(&json!({ "workflow_id": id_on("signal_flow", slots[2], "caller"), "input": target }))
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 201);
    let body: Value = response.json();
    let caller = body["execution_id"].as_str().expect("an id").to_owned();
    let caller_file = slot_file(&client, slots[2]);
    eventually(Duration::from_secs(10), "the caller completes", || {
        state_in(&caller_file, &caller).as_deref() == Some("COMPLETED")
    })
    .await;
    let elapsed = began.elapsed();
    assert!(
        elapsed < Duration::from_secs(1),
        "the caller waited {elapsed:?} for the inbox outcome"
    );
    let target_file = slot_file(&client, slots[1]);
    eventually(Duration::from_secs(10), "the target completes", || {
        state_in(&target_file, &target).as_deref() == Some("COMPLETED")
    })
    .await;
    assert_replays(history_in(&caller_file, &caller), signal_flow_info()).await;
    assert_replays(history_in(&target_file, &target), park_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

// ── By-id requests across processes ──────────────────────────────────────────

/// Whether the history of `exec` in the file at `path` records the
/// delivery of its external signal or cancel.
fn records_delivery(path: &Path, exec: &str) -> bool {
    let Ok(reader) = SqliteReader::open(path) else {
        return false;
    };
    reader
        .load_history(exec.parse().expect("an id"))
        .is_ok_and(|history| {
            history.iter().any(|event| {
                matches!(
                    event,
                    WorkflowEvent::ExternalSignalDelivered { .. }
                        | WorkflowEvent::ExternalCancelDelivered { .. }
                )
            })
        })
}

/// Wait until the caller `exec` in the file at `path` records its delivery
/// and completes.
async fn delivered(path: &Path, exec: &str, what: &str) {
    eventually(Duration::from_secs(20), what, || {
        records_delivery(path, exec) && state_in(path, exec).as_deref() == Some("COMPLETED")
    })
    .await;
}

/// A by-id signal and a by-id cancel reach runs in a file that the sibling
/// drives. This process cannot open that file, so the fan-out reads it
/// through a reader, and the op goes through the inbox to the sibling.
/// Twin of the Postgres by-id delivery to a run on another shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_by_id_signal_and_cancel_reach_a_file_that_the_sibling_drives() {
    let dir = tempfile::tempdir().unwrap();
    let slots = fleet_slot_shards(N).unwrap();
    let client = boot(dir.path(), false);
    let sibling = Sibling::spawn(dir.path(), "drive", &slots[1..2]);
    let target = sibling.execs[0].1.clone();
    let target_id = id_on("park_flow", slots[1], "child");
    assert!(!driven(&client).contains(&key_of(slots[1]).name()));
    let doomed_id = id_on("park_flow", slots[1], "doomed");
    let doomed = start_with(&client, "park_flow", &doomed_id, json!(null)).await;
    let target_file = slot_file(&client, slots[1]);
    eventually(
        Duration::from_secs(10),
        "the sibling starts the run",
        || state_in(&target_file, &doomed).as_deref() == Some("RUNNING"),
    )
    .await;

    let signaller_id = id_on("signal_id_flow", slots[2], "far-signal");
    let signaller = start_with(&client, "signal_id_flow", &signaller_id, json!(target_id)).await;
    let canceller_id = id_on("cancel_id_flow", slots[3], "far-cancel");
    let canceller = start_with(&client, "cancel_id_flow", &canceller_id, json!(doomed_id)).await;

    let signaller_file = slot_file(&client, slots[2]);
    delivered(&signaller_file, &signaller, "the by-id signal").await;
    let canceller_file = slot_file(&client, slots[3]);
    delivered(&canceller_file, &canceller, "the by-id cancel").await;
    eventually(Duration::from_secs(10), "the target completes", || {
        state_in(&target_file, &target).as_deref() == Some("COMPLETED")
    })
    .await;
    assert_eq!(
        state_in(&target_file, &doomed).as_deref(),
        Some("CANCELLED")
    );
    assert_replays(
        history_in(&signaller_file, &signaller),
        signal_id_flow_info(),
    )
    .await;
    assert_replays(
        history_in(&canceller_file, &canceller),
        cancel_id_flow_info(),
    )
    .await;
    drop(sibling);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A process that lost the control file stands by, and still drives slot
/// files. Its relay needs no driver of the control file. A by-id signal
/// reaches a run in another file of this process, and one in a file of the
/// sibling. A signal to an exec id reaches its file too.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_relays_by_id_requests_between_slot_files() {
    let dir = tempfile::tempdir().unwrap();
    let slots = fleet_slot_shards(N).unwrap();
    let sibling = Sibling::spawn(dir.path(), "drive", &slots[1..2]);
    let far_id = id_on("park_flow", slots[1], "child");
    let far = sibling.execs[0].1.clone();
    let client = boot(dir.path(), false);
    assert!(
        client.state().extension::<HarvestSqlite>().is_none(),
        "the sibling drives the control file, so this process stands by"
    );

    let near_id = id_on("park_flow", slots[3], "near");
    let near = start_with(&client, "park_flow", &near_id, json!(null)).await;
    let other = start_with(
        &client,
        "park_flow",
        &id_on("park_flow", slots[3], "other"),
        json!(null),
    )
    .await;
    let near_file = slot_file(&client, slots[3]);
    assert!(driven(&client).contains(&key_of(slots[3]).name()));

    let by_id = start_with(
        &client,
        "signal_id_flow",
        &id_on("signal_id_flow", slots[2], "near"),
        json!(near_id),
    )
    .await;
    let by_exec = start_with(
        &client,
        "signal_flow",
        &id_on("signal_flow", slots[2], "other"),
        json!(other),
    )
    .await;
    let to_far = start_with(
        &client,
        "signal_id_flow",
        &id_on("signal_id_flow", slots[0], "far"),
        json!(far_id),
    )
    .await;

    let caller_file = slot_file(&client, slots[2]);
    delivered(&caller_file, &by_id, "the by-id signal to this process").await;
    delivered(&caller_file, &by_exec, "the exec id signal to this process").await;
    let far_caller_file = slot_file(&client, slots[0]);
    delivered(&far_caller_file, &to_far, "the by-id signal to the sibling").await;
    let far_file = slot_file(&client, slots[1]);
    for (file, exec) in [(&near_file, &near), (&near_file, &other), (&far_file, &far)] {
        eventually(Duration::from_secs(10), "each target completes", || {
            state_in(file, exec).as_deref() == Some("COMPLETED")
        })
        .await;
    }
    assert_replays(history_in(&caller_file, &by_id), signal_id_flow_info()).await;
    assert_replays(history_in(&far_caller_file, &to_far), signal_id_flow_info()).await;
    drop(sibling);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A standby reads the batch jobs. The sibling drives the control file, so
/// the read of the slots that a job still waits for reaches that file
/// through the relay. The list answers `200`, and an unknown job `404`.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_reads_the_batch_jobs() {
    let dir = tempfile::tempdir().unwrap();
    let _sibling = Sibling::spawn(dir.path(), "drive", &[]);
    let client = boot(dir.path(), false);
    assert!(
        client.state().extension::<HarvestSqlite>().is_none(),
        "the sibling drives the control file, so this process stands by"
    );
    let list = client.get("/harvest/batch-operations").send().await;
    let text = String::from_utf8_lossy(&list.body).into_owned();
    assert_eq!(list.status.as_u16(), 200, "{text}");
    let unknown = format!("/harvest/batch-operations/{}", uuid::Uuid::new_v4());
    let one = client.get(&unknown).send().await;
    let text = String::from_utf8_lossy(&one.body).into_owned();
    assert_eq!(one.status.as_u16(), 404, "{text}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A standby reads the lineage of a slot run in full. The sibling drives
/// the control file, so each level reads that file through its driver. The
/// read stays complete. Twin of the Postgres
/// `children_and_tree_read_a_lineage_over_three_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_reads_a_whole_lineage() {
    let dir = tempfile::tempdir().unwrap();
    let _sibling = Sibling::spawn(dir.path(), "drive", &[]);
    let client = boot(dir.path(), false);
    assert!(
        client.state().extension::<HarvestSqlite>().is_none(),
        "the sibling drives the control file, so this process stands by"
    );
    let slot = fleet_slot_shards(N).unwrap()[1];
    let exec = start_with(
        &client,
        "placed_parent",
        &id_on("placed_parent", slot, "lineage"),
        json!(null),
    )
    .await;
    completes(&slot_file(&client, slot), &exec, Duration::from_secs(30)).await;

    for (path, rows) in [("children", "/items"), ("tree", "/root/children")] {
        let response = client
            .get(&format!("/harvest/workflows/{exec}/{path}"))
            .send()
            .await;
        response.assert_ok();
        let body: Value = response.json();
        assert_eq!(body["status"], "complete", "{path}: {body}");
        let unavailable = body["unavailable_shards"].as_array().map_or(0, Vec::len);
        assert_eq!(unavailable, 0, "{path}: {body}");
        let found = body.pointer(rows).and_then(Value::as_array).map(Vec::len);
        assert_eq!(found, Some(2), "{path}: {body}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A standby pauses a queue in each file, the control file included. A
/// sibling drives the control file, so the write reaches it through the
/// relay of the standby. Before, the control shard failed with `Stopped`,
/// and the pause answered `partial`. The resume reaches each file too.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_pauses_a_queue_in_the_control_file_too() {
    let dir = tempfile::tempdir().unwrap();
    let _sibling = Sibling::spawn(dir.path(), "drive", &[]);
    let client = boot(dir.path(), false);
    assert!(
        client.state().extension::<HarvestSqlite>().is_none(),
        "the sibling drives the control file, so this process stands by"
    );
    let every: Vec<i64> = fleet_slot_shards(N)
        .unwrap()
        .iter()
        .map(|slot| i64::from(slot.as_i32()))
        .chain([0xFFFF])
        .collect();
    let shard_ids = |body: &Value| -> Vec<i64> {
        let mut ids: Vec<i64> = body["shards"]
            .as_array()
            .map(|shards| {
                shards
                    .iter()
                    .filter_map(|shard| shard["shard_id"].as_i64())
                    .collect()
            })
            .unwrap_or_default();
        ids.sort_unstable();
        ids
    };

    for (path, body) in [
        (
            "/harvest/admin/queues/default/pause",
            json!({ "reason": "drill" }),
        ),
        ("/harvest/admin/queues/default/resume", json!({})),
    ] {
        let (status, answer) = call(&client, path, &body).await;
        assert_eq!(status, 200, "{path}: {answer}");
        assert_eq!(answer["status"], "complete", "{path}: {answer}");
        assert_eq!(shard_ids(&answer), every, "{path}: {answer}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Erasure of the inbox copies ──────────────────────────────────────────────

/// The input and the signal payload that the front erasure test looks for.
const FRONT_MARKER: &str = "front-payload-marker";

/// The `(delivery_id, op, outcome)` of each inbox row of the control
/// database of `dir`.
fn inbox_rows(dir: &Path) -> Vec<(String, String, Option<String>)> {
    let control = rusqlite::Connection::open(dir.join("control.db")).unwrap();
    control.busy_timeout(Duration::from_secs(5)).unwrap();
    control
        .prepare("SELECT delivery_id, op, outcome FROM harvest_fleet_inbox ORDER BY posted_at")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A front sends its start and its signal through the inbox. Each row keeps
/// the input or the payload in its op. An erasure of the run through the
/// route tombstones those copies. Each row stays, so a second post of a
/// delivery still changes nothing. Twin of the Postgres erasure, which
/// leaves no copy of a payload outside the erased rows.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_tombstones_the_inbox_copies_of_a_front_start_and_signal() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let workflow_id = id_on("park_flow", slot, "erased");
    let (status, body) = front.call(
        "POST",
        "/harvest/workflows/park_flow/start",
        &json!({ "workflow_id": workflow_id, "input": { "secret": FRONT_MARKER } }),
    );
    assert_eq!(status, 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    let (status, body) = front.call(
        "POST",
        &format!("/harvest/workflows/{exec}/signal/go"),
        &json!({ "secret": FRONT_MARKER }),
    );
    assert_eq!(status, 202, "{body}");
    let file = slot_file(&client, slot);
    eventually(Duration::from_secs(10), "the run completes", || {
        state_in(&file, &exec).as_deref() == Some("COMPLETED")
    })
    .await;
    let rows = inbox_rows(dir.path());
    assert_eq!(rows.len(), 2, "a start row and a signal row: {rows:?}");
    assert!(
        rows.iter().all(|(_, op, _)| op.contains(FRONT_MARKER)),
        "each op holds its payload: {rows:?}"
    );

    let (status, body) = call(
        &client,
        &format!("/harvest/workflows/{exec}/erase-payloads"),
        &json!({ "reason": "gdpr" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(
        body["failures"].as_array().is_none_or(Vec::is_empty),
        "{body}"
    );

    let rows = inbox_rows(dir.path());
    assert_eq!(rows.len(), 2, "each row stays: {rows:?}");
    for (id, op, outcome) in &rows {
        assert!(
            !op.contains(FRONT_MARKER),
            "the op of {id} holds a payload of the erased run: {op}"
        );
        assert!(op.contains("_harvest_erased"), "{op}");
        let outcome = outcome.as_deref().unwrap_or_default();
        assert!(!outcome.contains(FRONT_MARKER), "{outcome}");
    }

    // A second post of a delivery changes nothing.
    let control = rusqlite::Connection::open(dir.path().join("control.db")).unwrap();
    control.busy_timeout(Duration::from_secs(5)).unwrap();
    let (id, _, _) = &rows[0];
    let posted = control
        .execute(
            "INSERT INTO harvest_fleet_inbox \
             (delivery_id, target_key, routing_slot, op, posted_at) VALUES (?1, 'x', 0, ?2, 0) \
             ON CONFLICT (delivery_id) DO NOTHING",
            rusqlite::params![id, json!({ "secret": FRONT_MARKER }).to_string()],
        )
        .unwrap();
    assert_eq!(posted, 0, "the row of the delivery stays");
    assert_eq!(inbox_rows(dir.path()), rows);
    fleet_of(&client).database_fleet().close_all().await;
}

/// Store a dead letter of the run `exec` in the Harvest file `file`. Return
/// its id.
fn store_dead_letter(file: &Path, exec: &str, queue: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let conn = rusqlite::Connection::open(file).expect("the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn.execute(
        "INSERT INTO harvest_dead_letters \
           (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
            input_json, error, attempts, failed_at, owner, severity, workflow_name, \
            quota_key) \
         SELECT ?1, ?2, ?3, 'ACTIVITY', ?4, NULL, '{}', 'boom', 3, ?5, NULL, NULL, \
                (SELECT workflow_name FROM harvest_executions WHERE exec_id = ?4), NULL",
        rusqlite::params![
            id,
            uuid::Uuid::new_v4().to_string(),
            queue,
            exec,
            jiff::Timestamp::now().as_microsecond(),
        ],
    )
    .expect("store a dead letter");
    id
}

/// The number of dead letters in the Harvest file `file`.
fn dead_letters_in(file: &Path) -> i64 {
    rusqlite::Connection::open(file)
        .expect("the Harvest file")
        .query_row("SELECT COUNT(*) FROM harvest_dead_letters", [], |row| {
            row.get(0)
        })
        .expect("a count")
}

/// A front reads the dead letters of a file that the driver process
/// drives. Its replay, its bulk discard and its redrive go through the
/// inbox to that driver, as a Postgres route writes any shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_replays_and_discards_the_dead_letters_of_a_driven_slot() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[3];
    let (status, body) = start(&client, "park_flow", &id_on("park_flow", slot, "dlq")).await;
    assert_eq!(status, 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    let file = slot_file(&client, slot);
    let replayed = store_dead_letter(&file, &exec, "default");
    store_dead_letter(&file, &exec, "gone");
    store_dead_letter(&file, &exec, "redriven");

    let (status, body) = front.call("GET", "/harvest/dead-letters", &Value::Null);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body.as_array().map(Vec::len), Some(3), "{body}");

    let (status, body) = front.call(
        "POST",
        &format!("/harvest/dead-letters/{replayed}/replay"),
        &json!({}),
    );
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["task_id"], exec.as_str(), "{body}");

    let (status, body) = front.call(
        "POST",
        "/harvest/dead-letters/discard",
        &json!({ "queue_name": "gone" }),
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["acted_on"], 1, "{body}");

    let (status, body) = front.call(
        "POST",
        "/harvest/dlq/redrive",
        &json!({ "queue": "redriven" }),
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["skipped"], 1, "a live run skips: {body}");
    assert_eq!(dead_letters_in(&file), 0);

    let (status, body) = front.call(
        "POST",
        &format!("/harvest/workflows/{exec}/signal/go"),
        &Value::Null,
    );
    assert_eq!(status, 202, "{body}");
    eventually(Duration::from_secs(10), "the run completes", || {
        state_in(&file, &exec).as_deref() == Some("COMPLETED")
    })
    .await;
    assert_replays(history_in(&file, &exec), park_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Front reads ──────────────────────────────────────────────────────────────

/// Send one request to the driver process, and return its status and body.
async fn driver_get(client: &TestClient, path: &str) -> (u16, Value) {
    let response = client.get(path).send().await;
    let status = response.status.as_u16();
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

/// Start a parked run on each slot through `client`, so that process opens
/// and drives every slot file.
async fn drive_every_slot(client: &TestClient) {
    for slot in fleet_slot_shards(N).unwrap() {
        let (status, body) = start(client, "park_flow", &id_on("park_flow", slot, "every")).await;
        assert_eq!(status, 201, "{body}");
    }
}

/// A diagnosis with the age of its last event removed. That age moves with
/// the clock of each call.
fn without_age(answer: (u16, Value)) -> (u16, Value) {
    let (status, mut body) = answer;
    if let Some(object) = body.as_object_mut() {
        object.remove("last_event_age_seconds");
    }
    (status, body)
}

/// Ask `driver` and `front` for the diagnosis of `exec` until the two agree
/// and the run has a live worker. The front reads the liveness from the
/// heartbeat of the driver, which can lag one beat. Returns the last two
/// answers.
fn diagnoses(
    driver: &mut Sibling,
    front: &mut Sibling,
    exec: &str,
) -> ((u16, Value), (u16, Value)) {
    let path = format!("/harvest/workflows/{exec}/diagnose");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let from_driver = without_age(driver.call("GET", &path, &Value::Null));
        let from_front = without_age(front.call("GET", &path, &Value::Null));
        if from_driver == from_front || Instant::now() >= deadline {
            return (from_driver, from_front);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A front diagnoses a parked run as the driver process does. The liveness
/// of the run comes from the heartbeat of the process that drives its file,
/// as a Postgres API replica reads the worker table.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_diagnosis_of_a_parked_run_matches_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let slot = fleet_slot_shards(N).unwrap()[1];
    let mut driver = Sibling::spawn_with(dir.path(), "drive", &[slot], &[(BEAT_VAR, "100")]);
    let exec = driver.execs[0].1.clone();
    let mut front = Sibling::spawn(dir.path(), "front", &[]);

    let (from_driver, from_front) = diagnoses(&mut driver, &mut front, &exec);
    assert_eq!(from_driver.0, 200, "{}", from_driver.1);
    assert_ne!(from_driver.1["health"], "stalled", "{}", from_driver.1);
    assert_eq!(from_front, from_driver, "the front diagnoses as the driver");
}

/// A front diagnoses a run whose activity runs on the driver process. The
/// driver holds the task, so the front reports a live claimant, not an
/// orphan.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_diagnosis_of_a_running_activity_sees_the_live_driver() {
    let dir = tempfile::tempdir().unwrap();
    let slot = fleet_slot_shards(N).unwrap()[2];
    let mut driver = Sibling::spawn_with(dir.path(), "stuck", &[slot], &[(BEAT_VAR, "100")]);
    let exec = driver.execs[0].1.clone();
    let mut front = Sibling::spawn(dir.path(), "front", &[]);

    let (from_driver, from_front) = diagnoses(&mut driver, &mut front, &exec);
    assert_eq!(from_driver.0, 200, "{}", from_driver.1);
    let body = from_driver.1.to_string();
    assert!(!body.contains("orphan"), "{body}");
    assert_eq!(from_front, from_driver, "the front diagnoses as the driver");
}

/// A front preflight finds the writer lock with the sibling that drives the
/// control file, and the queues that it runs. The driver serves each
/// queue of the code, so each queue has a worker.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_preflight_finds_the_writer_lock_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let mut driver = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[(BEAT_VAR, "100"), (QUEUES_VAR, "default,remote")],
    );
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let status_of = |body: &Value, name: &str| {
        body["checks"]
            .as_array()
            .and_then(|checks| checks.iter().find(|check| check["name"] == name))
            .map_or(Value::Null, |check| check["status"].clone())
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    let (status, body) = loop {
        let answer = front.call("GET", "/harvest/admin/preflight", &Value::Null);
        if status_of(&answer.1, "writer_lock") == "pass" || Instant::now() >= deadline {
            break answer;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(status, 200, "{body}");
    let (_, from_driver) = driver.call("GET", "/harvest/admin/preflight", &Value::Null);
    for name in ["shard_availability", "writer_lock", "worker_coverage"] {
        assert_eq!(
            status_of(&from_driver, name),
            "pass",
            "{name}: {from_driver}"
        );
        assert_eq!(status_of(&body, name), "pass", "{name}: {body}");
    }
}

/// A driver of one file with no task market and no queue list serves each
/// queue, the `remote` queue of an activity too. A front reads its worker
/// row, so the front answers the same coverage check as the driver.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_preflight_credits_each_queue_to_a_driver_that_serves_each_queue() {
    let dir = tempfile::tempdir().unwrap();
    let single = (LAYOUT_VAR, "single");
    let mut driver = Sibling::spawn_with(dir.path(), "drive", &[], &[(BEAT_VAR, "100"), single]);
    let mut front = Sibling::spawn_with(dir.path(), "front", &[], &[single]);
    let path = "/harvest/admin/preflight";
    let (_, from_driver) = driver.call("GET", path, &Value::Null);
    assert_eq!(
        coverage_of(&from_driver),
        (json!("pass"), json!([])),
        "{from_driver}"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let from_front = loop {
        let (_, body) = front.call("GET", path, &Value::Null);
        if coverage_of(&body).0 == "pass" || Instant::now() >= deadline {
            break body;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(
        coverage_of(&from_front),
        coverage_of(&from_driver),
        "the front answers as the driver: {from_front}"
    );
}

/// Two processes on a plain single-file deployment: one driver and one
/// front. The front starts a run, signals it and reads it. Each write goes
/// through the inbox to the driver, which runs the decisions and the
/// activity of the `remote` queue. The driver has no queue list, so it
/// serves each queue.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_runs_a_workflow_through_the_driver_of_a_single_file() {
    let dir = tempfile::tempdir().unwrap();
    let single = (LAYOUT_VAR, "single");
    let driver = Sibling::spawn_with(dir.path(), "drive", &[], &[single]);
    let mut front = Sibling::spawn_with(dir.path(), "front", &[], &[single]);
    let read = |front: &mut Sibling, exec: &str| {
        front.call("GET", &format!("/harvest/workflows/{exec}"), &Value::Null)
    };

    let (status, body) = front.call(
        "POST",
        "/harvest/workflows/park_flow/start",
        &json!({ "workflow_id": "single-park", "input": null }),
    );
    assert_eq!(status, 201, "{body}");
    let parked = body["execution_id"].as_str().expect("an id").to_owned();
    let (status, body) = front.call(
        "POST",
        &format!("/harvest/workflows/{parked}/signal/go"),
        &Value::Null,
    );
    assert_eq!(status, 202, "{body}");

    let (status, body) = front.call(
        "POST",
        "/harvest/workflows/remote_flow/start",
        &json!({ "workflow_id": "single-remote", "input": null }),
    );
    assert_eq!(status, 201, "{body}");
    let remote = body["execution_id"].as_str().expect("an id").to_owned();

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (_, parked_body) = read(&mut front, &parked);
        let (_, remote_body) = read(&mut front, &remote);
        let done = |body: &Value| body["execution"]["state"] == "COMPLETED";
        if done(&parked_body) && done(&remote_body) {
            assert_eq!(
                remote_body["execution"]["output"],
                json!(format!("pid-{}", driver.child.id())),
                "the driver runs the activity: {remote_body}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "both runs complete: {parked_body} {remote_body}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A plain single-file deployment has a task market. The config of the
/// driver of the file names the `default` queue only. The config of a
/// standby process names the `remote` queue. The standby claims the
/// activity from the market and runs it.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_of_a_single_file_runs_a_queue_that_the_driver_does_not_serve() {
    let dir = tempfile::tempdir().unwrap();
    let single = (LAYOUT_VAR, "single");
    let mut driver = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[
            single,
            (QUEUES_VAR, "default,remote"),
            ("AUTUMN_HARVEST__WORKER__QUEUES", "default"),
        ],
    );
    let standby = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[
            single,
            (QUEUES_VAR, "default,remote"),
            ("AUTUMN_HARVEST__WORKER__QUEUES", "remote"),
        ],
    );
    let (status, body) = driver.call(
        "POST",
        "/harvest/workflows/remote_flow/start",
        &json!({ "workflow_id": "single-market", "input": null }),
    );
    assert_eq!(status, 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    let deadline = Instant::now() + Duration::from_secs(20);
    let body = loop {
        let (_, body) = driver.call("GET", &format!("/harvest/workflows/{exec}"), &Value::Null);
        if body["execution"]["state"] == "COMPLETED" || Instant::now() >= deadline {
            break body;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(body["execution"]["state"], "COMPLETED", "{body}");
    assert_eq!(
        body["execution"]["output"],
        json!(format!("pid-{}", standby.child.id())),
        "the standby runs the activity: {body}"
    );
}

/// A single file with no control database serves a front and a task
/// market, as Postgres serves them with no other database. The processes
/// share a control file beside the Harvest file. The front sends each
/// write there. The driver serves the `default` queue, and a standby
/// claims the activity of the `remote` queue from the market.
#[tokio::test(flavor = "multi_thread")]
async fn a_single_file_with_no_control_database_serves_a_front_and_a_market() {
    let dir = tempfile::tempdir().unwrap();
    let bare = (LAYOUT_VAR, "bare");
    let both = (QUEUES_VAR, "default,remote");
    let _driver = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[bare, both, ("AUTUMN_HARVEST__WORKER__QUEUES", "default")],
    );
    let standby = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[bare, both, ("AUTUMN_HARVEST__WORKER__QUEUES", "remote")],
    );
    let mut front = Sibling::spawn_with(dir.path(), "front", &[], &[bare, both]);
    assert!(
        !dir.path().join("control.db").exists(),
        "no process opens a control database"
    );

    let (status, body) = front.call(
        "POST",
        "/harvest/workflows/park_flow/start",
        &json!({ "workflow_id": "bare-park", "input": null }),
    );
    assert_eq!(status, 201, "{body}");
    let parked = body["execution_id"].as_str().expect("an id").to_owned();
    let (status, body) = front.call(
        "POST",
        &format!("/harvest/workflows/{parked}/signal/go"),
        &Value::Null,
    );
    assert_eq!(status, 202, "{body}");
    let (status, body) = front.call(
        "POST",
        "/harvest/workflows/remote_flow/start",
        &json!({ "workflow_id": "bare-remote", "input": null }),
    );
    assert_eq!(status, 201, "{body}");
    let remote = body["execution_id"].as_str().expect("an id").to_owned();

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (_, parked_body) =
            front.call("GET", &format!("/harvest/workflows/{parked}"), &Value::Null);
        let (_, remote_body) =
            front.call("GET", &format!("/harvest/workflows/{remote}"), &Value::Null);
        let done = |body: &Value| body["execution"]["state"] == "COMPLETED";
        if done(&parked_body) && done(&remote_body) {
            assert_eq!(
                remote_body["execution"]["output"],
                json!(format!("pid-{}", standby.child.id())),
                "the standby runs the activity: {remote_body}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "both runs complete: {parked_body} {remote_body}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A single file with no control database shares one worker registry
/// between its processes. So the market sweep of the driver sees the
/// heartbeat of the standby. A claim that outlasts the stale window stays
/// with the standby, and its body runs once.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_claim_of_a_single_file_with_no_control_database_runs_once() {
    let dir = tempfile::tempdir().unwrap();
    let bare = (LAYOUT_VAR, "bare");
    let both = (QUEUES_VAR, "default,remote");
    let beat = (BEAT_VAR, "100");
    let mut driver = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[
            bare,
            both,
            beat,
            ("AUTUMN_HARVEST__WORKER__QUEUES", "default"),
        ],
    );
    let standby = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[
            bare,
            both,
            beat,
            (SLEEP_VAR, "1500"),
            ("AUTUMN_HARVEST__WORKER__QUEUES", "remote"),
        ],
    );
    let (status, body) = driver.call(
        "POST",
        "/harvest/workflows/remote_flow/start",
        &json!({ "workflow_id": "bare-long", "input": null }),
    );
    assert_eq!(status, 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    let deadline = Instant::now() + Duration::from_secs(30);
    let body = loop {
        let (_, body) = driver.call("GET", &format!("/harvest/workflows/{exec}"), &Value::Null);
        if body["execution"]["state"] == "COMPLETED" || Instant::now() >= deadline {
            break body;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(body["execution"]["state"], "COMPLETED", "{body}");
    let bodies = standby
        .lines
        .try_iter()
        .filter(|line| line == "PROBE:BODY")
        .count();
    assert_eq!(bodies, 1, "no sweep takes the live claim back: {body}");
}

/// A front lists the completion triggers that the driver process stores.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_lists_the_completion_triggers_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (status, body) = call(
        &client,
        "/harvest/admin/completion-triggers",
        &json!({
            "source_workflow_name": "park_flow",
            "target_workflow_name": "stuck_flow",
        }),
    )
    .await;
    assert_eq!(status, 201, "{body}");

    let from_driver = driver_get(&client, "/harvest/admin/completion-triggers").await;
    assert_eq!(
        from_driver.1.as_array().map(Vec::len),
        Some(1),
        "{from_driver:?}"
    );
    let from_front = front.call("GET", "/harvest/admin/completion-triggers", &Value::Null);
    assert_eq!(from_front, from_driver);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front lists the queue holds of each file that the driver process
/// drives.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_lists_the_paused_queues_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (status, body) = call(
        &client,
        "/harvest/admin/queues/held/pause",
        &json!({ "reason": "front read" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    let from_driver = driver_get(&client, "/harvest/admin/queues/paused").await;
    assert_eq!(from_driver.1["status"], "complete", "{from_driver:?}");
    let from_front = front.call("GET", "/harvest/admin/queues/paused", &Value::Null);
    assert_eq!(from_front, from_driver);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front lists the activity holds of each file that the driver process
/// drives.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_lists_the_paused_activities_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (status, body) = call(&client, "/harvest/activities/stuck/pause", &json!({})).await;
    assert_eq!(status, 200, "{body}");

    for path in ["/harvest/activities", "/harvest/activities/stuck"] {
        let from_driver = driver_get(&client, path).await;
        assert_eq!(from_driver.0, 200, "{path}: {from_driver:?}");
        let from_front = front.call("GET", path, &Value::Null);
        assert_eq!(from_front, from_driver, "{path}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front lists the external handoffs of each file that the driver process
/// drives.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_lists_the_external_handoffs_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let mut front = Sibling::spawn(dir.path(), "front", &[]);

    let from_driver = driver_get(&client, "/harvest/admin/external-handoffs").await;
    assert_eq!(from_driver.0, 200, "{from_driver:?}");
    assert_eq!(from_driver.1["status"], "ok", "{from_driver:?}");
    let from_front = front.call("GET", "/harvest/admin/external-handoffs", &Value::Null);
    assert_eq!(from_front, from_driver);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front lists the admission gates that the driver process stores.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_lists_the_admission_gates_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (status, body) = call(
        &client,
        "/harvest/admin/gates",
        &json!({ "scope_kind": "fleet", "reason": "front read" }),
    )
    .await;
    assert_eq!(status, 201, "{body}");

    let from_driver = driver_get(&client, "/harvest/admin/gates").await;
    assert_eq!(
        from_driver.1["gates"].as_array().map(Vec::len),
        Some(1),
        "{from_driver:?}"
    );
    let from_front = front.call("GET", "/harvest/admin/gates", &Value::Null);
    assert_eq!(from_front, from_driver);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front reads the batch jobs that the driver process stores.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_reads_the_batch_jobs_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (status, body) = call(
        &client,
        "/harvest/batch-operations",
        &json!({ "action": "Cancel", "filter": { "workflow_name": "park_flow" } }),
    )
    .await;
    assert_eq!(status, 202, "{body}");
    let job = body["batch_job_id"].as_str().expect("a job id").to_owned();

    let one = format!("/harvest/batch-operations/{job}");
    let from_driver = driver_get(&client, &one).await;
    assert_eq!(from_driver.0, 200, "{from_driver:?}");
    // The driver can move the job on between the two reads, so the front
    // reads the same job, not the same progress.
    let from_front = front.call("GET", &one, &Value::Null);
    assert_eq!(from_front.0, 200, "{from_front:?}");
    assert_eq!(from_front.1["id"], from_driver.1["id"], "{from_front:?}");

    let (status, listed) = front.call("GET", "/harvest/batch-operations", &Value::Null);
    assert_eq!(status, 200, "{listed}");
    assert_eq!(listed.as_array().map(Vec::len), Some(1), "{listed}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front previews a batch with the count of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_previews_a_batch_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let request = json!({
        "action": "Cancel",
        "filter": { "workflow_name": "park_flow" },
        "dry_run": true,
    });

    let from_driver = call(&client, "/harvest/batch-operations", &request).await;
    assert_eq!(from_driver.0, 200, "{from_driver:?}");
    let from_front = front.call("POST", "/harvest/batch-operations", &request);
    assert_eq!(from_front, from_driver);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front runs the replay diagnosis and the replay canary of the runs that
/// the driver process drives.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_replays_a_run_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let (status, body) = start(&client, "park_flow", &id_on("park_flow", slot, "replay")).await;
    assert_eq!(status, 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();

    let path = format!("/harvest/workflows/{exec}/replay-diagnosis");
    let from_driver = call(&client, &path, &json!({})).await;
    assert_eq!(from_driver.0, 200, "{from_driver:?}");
    let from_front = front.call("POST", &path, &json!({}));
    assert_eq!(from_front, from_driver, "replay-diagnosis");

    let canary = "/harvest/admin/workflows/replay-canary";
    let (status, body) = call(&client, canary, &json!({})).await;
    assert_eq!(status, 200, "{body}");
    let (status, body) = front.call("POST", canary, &json!({}));
    assert_eq!(status, 200, "replay-canary: {body}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front reads the archive of a run through the archiver of the app, as
/// the driver process does. The archive has no copy of a live run.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_reads_the_archived_history_through_the_archiver_of_the_app() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[3];
    let (status, body) = start(&client, "park_flow", &id_on("park_flow", slot, "archive")).await;
    assert_eq!(status, 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();

    // Each answer names its own request, so the comparison drops that id.
    let unnamed = |(status, mut body): (u16, Value)| {
        if let Some(object) = body.as_object_mut() {
            object.remove("request_id");
        }
        (status, body)
    };
    let path = format!("/harvest/workflows/{exec}/archived-history");
    let from_driver = unnamed(driver_get(&client, &path).await);
    assert_eq!(from_driver.0, 404, "{from_driver:?}");
    let from_front = unnamed(front.call("GET", &path, &Value::Null));
    assert_eq!(from_front, from_driver);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front does not run the retention passes, so its status says that
/// another process runs them, as a Postgres replica with no janitor does.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_retention_status_says_that_another_process_runs_it() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);

    let (status, from_driver) = driver_get(&client, "/harvest/admin/retention").await;
    assert_eq!(status, 200, "{from_driver}");
    assert!(
        from_driver.get("placed_elsewhere").is_none(),
        "{from_driver}"
    );
    let (status, body) = front.call("GET", "/harvest/admin/retention", &Value::Null);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["placed_elsewhere"], true, "{body}");
    assert_eq!(body["per_shard"], json!([]), "{body}");
    assert_eq!(body["config"], from_driver["config"], "{body}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front forwards `run-now` to the driver of the file, which queues the
/// pass, as a Postgres call reaches the process that owns retention. The
/// answer and the audit row are those of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_retention_run_now_queues_a_pass_on_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let path = "/harvest/admin/retention/run-now";

    let from_driver = call(&client, path, &json!({})).await;
    assert_eq!(from_driver.0, 200, "{from_driver:?}");
    assert_eq!(from_driver.1["ok"], true, "{from_driver:?}");
    let from_front = front.call("POST", path, &json!({}));
    assert_eq!(from_front, from_driver);
    let statuses = untargeted(&client, autumn_harvest::audit::OP_RETENTION_RUN_NOW).await;
    assert_eq!(statuses, [json!("succeeded"), json!("succeeded")]);
    fleet_of(&client).database_fleet().close_all().await;
}

/// The breakers of a file live in the memory of its driver. A front reads
/// them through the driver, so it shows the phases of the driver process.
/// A force from the front changes the breaker of the driver process, and
/// writes the audit row of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_reads_and_forces_the_circuit_breakers_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let list = "/harvest/admin/circuits";
    let one = "/harvest/admin/circuits/breaker_step";

    let from_driver = driver_get(&client, list).await;
    assert_eq!(from_driver.0, 200, "{from_driver:?}");
    assert_eq!(from_driver.1[0]["activity_name"], "breaker_step");
    assert_eq!(front.call("GET", list, &Value::Null), from_driver);

    let forced = front.call("POST", &format!("{one}/force-open"), &Value::Null);
    assert_eq!(forced.0, 200, "{forced:?}");
    assert_eq!(forced.1["forced_open"], true, "{forced:?}");
    let from_driver = driver_get(&client, one).await;
    assert_eq!(from_driver.1["forced_open"], true, "{from_driver:?}");
    assert_eq!(front.call("GET", one, &Value::Null), from_driver);

    let from_front = front.call("POST", &format!("{one}/force-close"), &Value::Null);
    let from_driver = call(&client, &format!("{one}/force-close"), &Value::Null).await;
    assert_eq!(from_driver.1["forced_open"], false, "{from_driver:?}");
    assert_eq!(from_front, from_driver);

    let missing = "/harvest/admin/circuits/stuck";
    let from_driver = without_request_id(driver_get(&client, missing).await);
    assert_eq!(from_driver.0, 404, "{from_driver:?}");
    assert_eq!(
        without_request_id(front.call("GET", missing, &Value::Null)),
        from_driver
    );
    let from_driver =
        without_request_id(call(&client, &format!("{missing}/force-open"), &Value::Null).await);
    let from_front =
        without_request_id(front.call("POST", &format!("{missing}/force-open"), &Value::Null));
    assert_eq!(from_front, from_driver);

    let rows = audit_of(&client, autumn_harvest::audit::OP_CIRCUIT_FORCE_OPEN).await;
    assert_eq!(statuses_of(&rows, "breaker_step"), [json!("succeeded")]);
    let rows = audit_of(&client, autumn_harvest::audit::OP_CIRCUIT_FORCE_CLOSE).await;
    assert_eq!(
        statuses_of(&rows, "breaker_step"),
        [json!("succeeded"), json!("succeeded")]
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// Whether the task of `exec` in the file at `path` waits as a breaker
/// deferral: `PENDING`, due more than one second from now.
fn deferred_in(path: &Path, exec: &str) -> bool {
    let Ok(conn) = rusqlite::Connection::open(path) else {
        return false;
    };
    let now = jiff::Timestamp::now().as_millisecond();
    conn.query_row(
        "SELECT COUNT(*) FROM harvest_tasks \
         WHERE exec_id = ?1 AND state = 'PENDING' AND run_at > ?2",
        rusqlite::params![exec, now + 1_000],
        |row| row.get::<_, i64>(0),
    )
    .is_ok_and(|held| held > 0)
}

/// A force from a front reaches the driver process. That process shares
/// one breaker registry over each file that it drives, as a Postgres worker
/// process shares one over its shards. So the force holds the activity of
/// a run in a slot file, and the read of the front reports it. A force
/// close from the front frees the run.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_force_holds_an_activity_in_a_slot_file_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let one = "/harvest/admin/circuits/front_breaker_step";
    let target = fleet_slot_shards(N).unwrap()[2];

    let forced = front.call("POST", &format!("{one}/force-open"), &Value::Null);
    assert_eq!(forced.0, 200, "{forced:?}");
    assert_eq!(forced.1["forced_open"], true, "{forced:?}");
    let id = id_on("front_breaker_flow", target, "front-held");
    let exec = start_with(&client, "front_breaker_flow", &id, json!(5)).await;
    let path = slot_file(&client, target);
    eventually(Duration::from_secs(15), "a breaker deferral", || {
        assert_ne!(
            state_in(&path, &exec).as_deref(),
            Some("COMPLETED"),
            "the forced breaker did not hold the run of the slot file"
        );
        deferred_in(&path, &exec)
    })
    .await;
    let read = front.call("GET", one, &Value::Null);
    assert_eq!(read.1["forced_open"], true, "{read:?}");
    assert_eq!(read.1["state"], "open", "{read:?}");

    let closed = front.call("POST", &format!("{one}/force-close"), &Value::Null);
    assert_eq!(closed.0, 200, "{closed:?}");
    eventually(Duration::from_secs(15), "the freed run", || {
        state_in(&path, &exec).as_deref() == Some("COMPLETED")
    })
    .await;
    fleet_of(&client).database_fleet().close_all().await;
}

// ── The task market ──────────────────────────────────────────────────────────

/// The worker knobs of a parent that watches its siblings closely.
const fn watching() -> Knobs {
    Knobs {
        beat_ms: Some(200),
        queues: None,
        sessions: false,
        build_id: None,
        connector: false,
        labels: Vec::new(),
        cost_flag: None,
    }
}

/// The environment of a child that serves `remote` and sleeps `sleep_ms`
/// in each body, with a heartbeat interval of `beat_ms`.
const fn serving(
    beat_ms: &'static str,
    sleep_ms: &'static str,
) -> [(&'static str, &'static str); 3] {
    [
        (QUEUES_VAR, "default,remote"),
        (BEAT_VAR, beat_ms),
        (SLEEP_VAR, sleep_ms),
    ]
}

/// The output of `exec` in the file at `path`.
fn output_in(path: &Path, exec: &str) -> Value {
    let conn = rusqlite::Connection::open(path).expect("the slot file");
    let raw: Option<String> = conn
        .query_row(
            "SELECT output_json FROM harvest_executions WHERE exec_id = ?1",
            [exec],
            |row| row.get(0),
        )
        .expect("the run row");
    raw.map_or(Value::Null, |raw| {
        serde_json::from_str(&raw).expect("an output")
    })
}

/// The reclaims of the `pid_step` task of `exec` in the file at `path`.
fn pid_step_reclaims(path: &Path, exec: &str) -> i64 {
    let conn = rusqlite::Connection::open(path).expect("the slot file");
    conn.query_row(
        "SELECT reclaims FROM harvest_tasks WHERE exec_id = ?1 AND name = 'pid_step'",
        [exec],
        |row| row.get(0),
    )
    .expect("the task row")
}

/// The count of the `ActivityStarted` events in `history`.
fn starts_in(history: &[WorkflowEvent]) -> usize {
    history
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::ActivityStarted { .. }))
        .count()
}

/// The output that [`pid_step`] returns in the process `pid`.
fn ran_on(pid: u32) -> Value {
    json!(format!("pid-{pid}"))
}

impl Sibling {
    /// Wait up to `within` for the line `marker` of the child.
    fn wait_for(&self, marker: &str, within: Duration) {
        let deadline = Instant::now() + within;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = self
                .lines
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("the child prints {marker}"));
            if line == marker {
                return;
            }
        }
    }

    /// Whether the child printed `marker` since the last read.
    fn printed(&self, marker: &str) -> bool {
        self.lines.try_iter().any(|line| line == marker)
    }
}

/// Start `remote_flow` on a slot, and return the run and its file.
async fn start_remote(client: &TestClient, workflow: &str, raw: usize) -> (String, PathBuf) {
    let slot = fleet_slot_shards(N).unwrap()[raw];
    let exec = start_with(
        client,
        workflow,
        &id_on(workflow, slot, "market"),
        Value::Null,
    )
    .await;
    (exec, slot_file(client, slot))
}

/// Wait until `exec` in `file` completes.
async fn completes(file: &Path, exec: &str, within: Duration) {
    eventually(within, "the run completes", || {
        state_in(file, exec).as_deref() == Some("COMPLETED")
    })
    .await;
}

/// The driver process serves only `default`. A task of the `remote` queue
/// goes through the task market of the control database to the sibling
/// that serves it. The driver applies its result, and the history
/// replays. Twin of a Postgres worker that polls only its own queues.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_of_an_unserved_queue_runs_on_the_serving_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    let (exec, file) = start_remote(&client, "remote_flow", 2).await;

    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(sibling.child.id()));
    let history = history_in(&file, &exec);
    assert_eq!(starts_in(&history), 1, "{history:?}");
    assert_replays(history, remote_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// The data of each `activity` frame of the SSE body `body`.
fn activity_frames(body: &str) -> Vec<Value> {
    body.split("\n\n")
        .filter(|frame| frame.lines().any(|line| line == "event: activity"))
        .filter_map(|frame| {
            let data: String = frame
                .lines()
                .filter_map(|line| line.strip_prefix("data:"))
                .map(str::trim_start)
                .collect();
            serde_json::from_str(&data).ok()
        })
        .collect()
}

/// A remote activity runs on the sibling, and the driver of its file
/// relays each live chunk through the task market. So a subscriber of
/// `GET /workflows/{id}/stream` on the driver gets both chunks, in order,
/// as `activity` frames. Inline twin:
/// `stream_parity::progress_stream_sends_an_activity_chunk_as_an_activity_frame`.
/// Postgres twin, where `NOTIFY` reaches each process:
/// `activity_progress_db_tests::a_live_chunk_arrives_before_the_activity_completes_and_is_never_stored`.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_activity_chunk_reaches_a_stream_of_its_driver() {
    use autumn_web::reexports::axum;
    use tower::ServiceExt as _;

    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let fleet = fleet_of(&client);
    let sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    let (exec, file) = start_remote(&client, "remote_speak_flow", 2).await;
    let app = client.into_router();
    let resp = app
        .oneshot(
            axum::http::Request::get(format!("/harvest/workflows/{exec}/stream"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), axum::http::StatusCode::OK);
    let body = tokio::time::timeout(
        Duration::from_secs(30),
        axum::body::to_bytes(resp.into_body(), usize::MAX),
    )
    .await
    .expect("the stream ends with its run")
    .unwrap();
    let body = String::from_utf8_lossy(&body);

    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(sibling.child.id()));
    let frames = activity_frames(&body);
    let texts: Vec<&Value> = frames.iter().map(|frame| &frame["data"]).collect();
    assert_eq!(
        texts,
        [&json!({ "text": "hel" }), &json!({ "text": "lo" })],
        "body: {body}"
    );
    assert_eq!(
        frames[0]["_harvest_activity"]["activity_type"],
        "remote_speak"
    );
    assert_eq!(frames[0]["_harvest_activity"]["attempt"], 1);
    assert_eq!(frames[1]["_harvest_activity"]["index"], 1);
    assert_replays(history_in(&file, &exec), remote_speak_flow_info()).await;
    fleet.database_fleet().close_all().await;
}

/// A sibling decides a run of the `slow` queue, which the driver does not
/// serve. The local activity of the cycle runs on the sibling. The decision
/// claim writes its live chunks to the market row. The driver of the file
/// relays them, as it relays the chunks of a remote activity. So a
/// subscriber of `GET /workflows/{id}/stream` on the driver gets both
/// chunks, in order, as `activity` frames. Inline twin:
/// `remote_progress::an_inline_local_activity_hands_its_chunks_to_its_sink`.
/// Postgres twin, where `NOTIFY` reaches each process:
/// `activity_progress_db_tests::a_local_activity_sends_its_live_chunks`.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_decided_local_activity_chunk_reaches_a_stream_of_its_driver() {
    use autumn_web::reexports::axum;
    use tower::ServiceExt as _;

    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let fleet = fleet_of(&client);
    let decider = Sibling::spawn_with(dir.path(), "drive", &[], &[(QUEUES_VAR, "default,slow")]);
    let slot = fleet_slot_shards(N).unwrap()[2];
    let response = client
        .post("/harvest/workflows/local_speak_flow/start")
        .json(&json!({
            "workflow_id": id_on("local_speak_flow", slot, "lspeak"),
            "input": null,
            "queue": "slow",
        }))
        .send()
        .await;
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    assert_eq!(response.status.as_u16(), 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    let file = slot_file(&client, slot);
    let app = client.into_router();
    let resp = app
        .oneshot(
            axum::http::Request::get(format!("/harvest/workflows/{exec}/stream"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), axum::http::StatusCode::OK);
    let body = tokio::time::timeout(
        Duration::from_secs(30),
        axum::body::to_bytes(resp.into_body(), usize::MAX),
    )
    .await
    .expect("the stream ends with its run")
    .unwrap();
    let body = String::from_utf8_lossy(&body);

    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(
        output_in(&file, &exec),
        json!(format!("pid-{}", decider.child.id())),
        "the sibling runs the local activity"
    );
    let frames = activity_frames(&body);
    let texts: Vec<&Value> = frames.iter().map(|frame| &frame["data"]).collect();
    assert_eq!(
        texts,
        [&json!({ "text": "hel" }), &json!({ "text": "lo" })],
        "body: {body}"
    );
    assert_eq!(
        frames[0]["_harvest_activity"]["activity_type"],
        "local_speak"
    );
    assert_eq!(frames[0]["_harvest_activity"]["attempt"], 1);
    assert_eq!(frames[1]["_harvest_activity"]["index"], 1);
    assert_replays(history_in(&file, &exec), local_speak_flow_info()).await;
    fleet.database_fleet().close_all().await;
}

/// A session member of the `remote` queue runs on the worker of its
/// session, the driver process. The sibling that serves `remote` never
/// gets it. Twin of the Postgres session pin.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_task_goes_only_to_its_session_worker() {
    let dir = tempfile::tempdir().unwrap();
    let knobs = Knobs {
        sessions: true,
        ..Knobs::default()
    };
    let client = boot_knobs(dir.path(), false, &knobs);
    let sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    let (exec, file) = start_remote(&client, "session_remote_flow", 1).await;

    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(std::process::id()));
    assert!(
        !sibling.printed("PROBE:BODY"),
        "the sibling never runs a session member"
    );
    assert_replays(history_in(&file, &exec), session_remote_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// The claimant beats while its long body runs, so the witness never
/// returns its claim. The body runs once. Twin of
/// `poison_pill_tests::live_worker_task_is_not_reclaimed`.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_remote_claim_is_not_reclaimed() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot_knobs(dir.path(), false, &watching());
    let sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("200", "3000"));
    let (exec, file) = start_remote(&client, "remote_flow", 3).await;

    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(sibling.child.id()));
    assert_eq!(pid_step_reclaims(&file, &exec), 0, "no reclaim");
    let history = history_in(&file, &exec);
    assert_eq!(starts_in(&history), 1, "{history:?}");
    assert_replays(history, remote_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// The first claimant beats too seldom, so the witness reads it as dead
/// and returns its claim. A second claimant runs the task and wins. The
/// late result of the first claimant changes nothing. Twin of
/// `activity_claim_epoch_tests::stale_completion_while_b_runs_changes_nothing_and_b_wins`.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_remote_result_changes_nothing_and_the_new_claim_wins() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot_knobs(dir.path(), false, &watching());
    let slow = Sibling::spawn_with(dir.path(), "drive", &[], &serving("60000", "6000"));
    let (exec, file) = start_remote(&client, "remote_flow", 0).await;
    slow.wait_for("PROBE:BODY", Duration::from_secs(30));

    let fast = Sibling::spawn_with(dir.path(), "drive", &[], &serving("200", "0"));
    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(fast.child.id()));
    assert_eq!(pid_step_reclaims(&file, &exec), 1, "one reclaim");

    // The slow body posts its result after about six seconds.
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert_eq!(output_in(&file, &exec), ran_on(fast.child.id()));
    let history = history_in(&file, &exec);
    let completions = history
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::ActivityCompleted { .. }))
        .count();
    assert_eq!(completions, 1, "{history:?}");
    assert_replays(history, remote_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// A claimant dies while its body runs. The witness sees its registry row
/// go stale and returns the claim with one crash strike. Another serving
/// process runs the task. Twin of
/// `poison_pill_tests::last_strike_waits_for_a_second_sweep`: under the
/// threshold the return is at once, and the quarantine waits for two
/// sweeps. The market unit tests prove the second half.
#[tokio::test(flavor = "multi_thread")]
async fn a_crashed_claimant_task_is_reclaimed_and_last_strike_waits_for_a_second_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot_knobs(dir.path(), false, &watching());
    let mut doomed = Sibling::spawn_with(dir.path(), "drive", &[], &serving("200", "600000"));
    let (exec, file) = start_remote(&client, "remote_flow", 1).await;
    doomed.wait_for("PROBE:BODY", Duration::from_secs(30));
    doomed.kill();

    let survivor = Sibling::spawn_with(dir.path(), "drive", &[], &serving("200", "0"));
    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(survivor.child.id()));
    assert_eq!(pid_step_reclaims(&file, &exec), 1, "one reclaim");
    let history = history_in(&file, &exec);
    assert_eq!(
        starts_in(&history),
        1,
        "only the applied claim starts: {history:?}"
    );
    assert_replays(history, remote_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// The count of market rows of the task `task_id`, or `None` while the
/// table does not exist yet.
fn market_rows_of(dir: &Path, task_id: &str) -> Option<i64> {
    let conn = rusqlite::Connection::open(dir.join("control.db")).expect("the control database");
    conn.query_row(
        "SELECT COUNT(*) FROM harvest_fleet_tasks WHERE task_id = ?1",
        [task_id],
        |row| row.get(0),
    )
    .ok()
}

/// A settled row whose task is no remote work of its file stays after a
/// restart: no driver lists it as running. The nudge of the market then
/// opens the file, and its driver syncs once and deletes the row. So the
/// row does not keep its input and its result for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_driver_deletes_its_settled_orphan_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let exec = start_with(
        &client,
        "built_flow",
        &id_on("built_flow", slot, "orphan"),
        Value::Null,
    )
    .await;
    let file = slot_file(&client, slot);
    completes(&file, &exec, Duration::from_secs(30)).await;
    eventually(Duration::from_secs(30), "the market table", || {
        market_rows_of(dir.path(), "orphan-task").is_some()
    })
    .await;

    let conn = rusqlite::Connection::open(dir.path().join("control.db")).unwrap();
    conn.execute(
        "INSERT INTO harvest_fleet_tasks (target_key, task_id, attempt, reclaims, name, queue, \
         task, state, kind, result, posted_at, updated_at) \
         VALUES (?1, 'orphan-task', 0, 0, 'pid_step', 'remote', '{}', 'DONE', 'activity', \
         '{}', 0, 0)",
        [key_of(slot).name()],
    )
    .unwrap();
    drop(conn);

    eventually(Duration::from_secs(30), "the orphan row goes", || {
        market_rows_of(dir.path(), "orphan-task") == Some(0)
    })
    .await;
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Claim-time gates of remote work ─────────────────────────────────────────

/// Wait until the market holds a `PENDING` row of the activity `name`.
async fn published(dir: &Path, name: &str) {
    let control = dir.join("control.db");
    eventually(Duration::from_secs(30), "a published market row", || {
        let Ok(conn) = rusqlite::Connection::open(&control) else {
            return false;
        };
        conn.query_row(
            "SELECT COUNT(*) FROM harvest_fleet_tasks WHERE name = ?1 AND state = 'PENDING'",
            [name],
            |row| row.get::<_, i64>(0),
        )
        .is_ok_and(|count| count > 0)
    })
    .await;
}

/// The serving environment `serving("1000", "0")` with `extra` added.
fn serving_with<'a>(extra: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut envs = serving("1000", "0").to_vec();
    envs.extend_from_slice(extra);
    envs
}

/// Start `workflow` on the slot `raw` with `input`, after this process
/// drives each slot. So no sibling claims the run inline, and its remote
/// task goes through the market.
async fn start_driven(
    client: &TestClient,
    workflow: &str,
    raw: usize,
    prefix: &str,
    input: Value,
) -> (String, PathBuf) {
    let slot = fleet_slot_shards(N).unwrap()[raw];
    let exec = start_with(client, workflow, &id_on(workflow, slot, prefix), input).await;
    (exec, slot_file(client, slot))
}

/// The run stays `RUNNING` for `quiet`. The caller then checks the child
/// with `ran_no_body`. A borrow of a `Sibling` across an await makes the
/// test future not `Send`.
async fn stays_waiting(file: &Path, exec: &str, quiet: Duration) {
    tokio::time::sleep(quiet).await;
    assert_eq!(
        state_in(file, exec).as_deref(),
        Some("RUNNING"),
        "the remote task waits"
    );
}

/// `sibling` printed no `marker`, so no body ran on it.
fn ran_no_body(sibling: &Sibling, marker: &str) {
    assert!(!sibling.printed(marker), "no body ran: {marker}");
}

/// Each remote task takes its rate token when it starts on a serving
/// process, not when the market gets it. So the tasks that wait out an
/// outage of each serving process start one token apart, never in one
/// burst. Twin of `rate_limit_key_tests::ac6_dynamic_defer_not_fail` and
/// `concurrency_and_rate_limit_contention_never_over_dispatches`.
#[tokio::test(flavor = "multi_thread")]
async fn remote_rate_limited_tasks_never_burst_after_a_worker_outage() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let slot = fleet_slot_shards(N).unwrap()[2];
    let mut runs = Vec::new();
    for prefix in ["rate-a", "rate-b", "rate-c"] {
        let id = id_on("remote_paced_flow", slot, prefix);
        runs.push(start_with(&client, "remote_paced_flow", &id, Value::Null).await);
    }
    let file = slot_file(&client, slot);
    // No process serves `remote` for longer than the three tokens take.
    tokio::time::sleep(Duration::from_millis(3500)).await;

    let _sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    let mut starts = Vec::new();
    for exec in &runs {
        completes(&file, exec, Duration::from_secs(30)).await;
        starts.push(output_in(&file, exec).as_i64().expect("a start time"));
    }
    starts.sort_unstable();
    for pair in starts.windows(2) {
        assert!(pair[1] - pair[0] >= 700, "the starts burst: {starts:?}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A serving process whose cost signal is high claims no remote task of a
/// deferrable activity. The task runs there once the signal falls. Twin of
/// `cost_hold_tests::a_high_signal_holds_a_deferrable_activity_until_it_falls`.
#[tokio::test(flavor = "multi_thread")]
async fn a_cost_hold_on_the_serving_worker_holds_a_remote_deferrable_activity() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let flag = dir.path().join("cost-high");
    std::fs::write(&flag, b"").unwrap();
    let flag_text = flag.display().to_string();
    let sibling = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &serving_with(&[(COST_VAR, &flag_text)]),
    );
    let (exec, file) = start_driven(&client, "held_flow", 1, "held", Value::Null).await;

    stays_waiting(&file, &exec, Duration::from_secs(4)).await;
    ran_no_body(&sibling, "PROBE:HELD_BODY");

    std::fs::remove_file(&flag).unwrap();
    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(sibling.child.id()));
    fleet_of(&client).database_fleet().close_all().await;
}

/// A remote task whose `requires` no serving process meets waits in the
/// market. A capable process then claims it. Twin of
/// `capability_miss_tests::activity_capability_miss_is_released_for_a_capable_peer`.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_activity_with_requires_waits_for_a_capable_worker() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let plain = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    let (exec, file) = start_driven(&client, "gpu_flow", 3, "gpu", Value::Null).await;

    stays_waiting(&file, &exec, Duration::from_secs(4)).await;
    ran_no_body(&plain, "PROBE:GPU_BODY");

    let capable = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &serving_with(&[(LABELS_VAR, "gpu=true")]),
    );
    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(capable.child.id()));
    assert!(!plain.printed("PROBE:GPU_BODY"));
    fleet_of(&client).database_fleet().close_all().await;
}

/// Post `path` on the child until it answers `200`. A child answers `503`
/// until its backend runs.
fn sibling_call_until_ok(sibling: &mut Sibling, path: &str) -> (u16, Value) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let answer = sibling.call("POST", path, &Value::Null);
        if answer.0 == 200 || Instant::now() > deadline {
            assert_eq!(answer.0, 200, "{path}: {answer:?}");
            return answer;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A breaker that an operator forced open on the serving process stops
/// each remote call of its activity. A close lets the call run. Twin of
/// `circuit_breaker_wiring_tests::force_open_and_close_through_shared_registry`.
#[tokio::test(flavor = "multi_thread")]
async fn a_forced_open_breaker_stops_remote_calls() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let mut sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    let one = "/harvest/admin/circuits/remote_breaker_step";
    let forced = sibling_call_until_ok(&mut sibling, &format!("{one}/force-open"));
    assert_eq!(forced.1["forced_open"], true, "{forced:?}");
    let (exec, file) = start_driven(&client, "remote_breaker_flow", 0, "forced", json!(7)).await;

    stays_waiting(&file, &exec, Duration::from_secs(4)).await;
    ran_no_body(&sibling, "PROBE:BREAKER_BODY");

    let closed = sibling_call_until_ok(&mut sibling, &format!("{one}/force-close"));
    assert_eq!(closed.1["forced_open"], false, "{closed:?}");
    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), json!(7));
    fleet_of(&client).database_fleet().close_all().await;
}

/// The remote failures of an activity count on the breaker of the serving
/// process. Two failures open it, and the next call fails fast with
/// `CircuitOpen`. Twin of
/// `circuit_breaker_wiring_tests::declared_breaker_trips_and_short_circuits`.
#[tokio::test(flavor = "multi_thread")]
async fn remote_failures_open_the_breaker() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    let (exec, file) = start_driven(&client, "remote_flaky_flow", 1, "flaky", json!(1)).await;

    eventually(Duration::from_secs(30), "the run fails", || {
        state_in(&file, &exec).as_deref() == Some("FAILED")
    })
    .await;
    let history = history_in(&file, &exec);
    let last = history
        .iter()
        .rev()
        .find_map(|event| match event {
            WorkflowEvent::ActivityFailed { error_type, .. } => Some(error_type.clone()),
            _ => None,
        })
        .expect("a failure");
    assert_eq!(
        last, "CircuitOpen",
        "the open breaker fails the call fast: {history:?}"
    );
    let bodies = sibling
        .lines
        .try_iter()
        .filter(|line| line == "PROBE:FLAKY_BODY")
        .count();
    assert_eq!(bodies, 2, "two failures open the breaker");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A queue pause placed after the market got a task holds the task. No
/// serving process claims it until the resume. Twin of
/// `queue_pause_tests::pause_holds_dispatch_and_resume_releases_it`.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_pause_after_publication_holds_the_unclaimed_remote_task() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let (exec, file) = start_driven(&client, "remote_flow", 2, "qpause", Value::Null).await;
    published(dir.path(), "pid_step").await;
    let paused = call(
        &client,
        &format!("/harvest/admin/queues/{REMOTE}/pause"),
        &json!({ "reason": "maintenance" }),
    )
    .await;
    assert_eq!(paused.0, 200, "{paused:?}");

    let sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    stays_waiting(&file, &exec, Duration::from_secs(4)).await;
    ran_no_body(&sibling, "PROBE:BODY");

    let resumed = call(
        &client,
        &format!("/harvest/admin/queues/{REMOTE}/resume"),
        &json!({}),
    )
    .await;
    assert_eq!(resumed.0, 200, "{resumed:?}");
    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(sibling.child.id()));
    fleet_of(&client).database_fleet().close_all().await;
}

/// An activity pause placed after the market got a task holds the task.
/// Twin of `activity_pause_tests::pause_holds_dispatch_and_resume_releases_it`.
#[tokio::test(flavor = "multi_thread")]
async fn an_activity_pause_after_publication_holds_it() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let (exec, file) = start_driven(&client, "remote_flow", 3, "apause", Value::Null).await;
    published(dir.path(), "pid_step").await;
    let paused = call(
        &client,
        "/harvest/activities/pid_step/pause",
        &json!({ "reason": "maintenance" }),
    )
    .await;
    assert_eq!(paused.0, 200, "{paused:?}");

    let sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    stays_waiting(&file, &exec, Duration::from_secs(4)).await;
    ran_no_body(&sibling, "PROBE:BODY");

    let resumed = call(&client, "/harvest/activities/pid_step/resume", &json!({})).await;
    assert_eq!(resumed.0, 200, "{resumed:?}");
    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(sibling.child.id()));
    fleet_of(&client).database_fleet().close_all().await;
}

/// Pin the runs of the `default` queue to the build `v1`.
async fn pin_default_to_v1(client: &TestClient) {
    let pinned = call(
        client,
        "/harvest/admin/build-routing/policies",
        &json!({ "queue_name": "default", "build_id": "v1" }),
    )
    .await;
    assert_eq!(pinned.0, 200, "{pinned:?}");
}

/// The knobs of a parent of the build `v1`.
fn build_v1() -> Knobs {
    Knobs {
        build_id: Some("v1".to_owned()),
        ..Knobs::default()
    }
}

/// A compat pair that an operator adds after the market got a task lets
/// the new build claim it. The claim reads the current pairs, not the
/// pairs at the publish. Twin of
/// `build_routing_tests::declared_compat_makes_new_build_eligible_for_old_tasks`.
#[tokio::test(flavor = "multi_thread")]
async fn a_compat_pair_added_after_publication_lets_the_new_build_claim() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot_knobs(dir.path(), false, &build_v1());
    pin_default_to_v1(&client).await;
    drive_every_slot(&client).await;
    let newer = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &serving_with(&[(BUILD_VAR, "v2")]),
    );
    let (exec, file) = start_driven(&client, "remote_flow", 0, "compat-add", Value::Null).await;
    published(dir.path(), "pid_step").await;
    stays_waiting(&file, &exec, Duration::from_secs(3)).await;
    ran_no_body(&newer, "PROBE:BODY");

    let added = call(
        &client,
        "/harvest/admin/build-routing/compat",
        &json!({ "build_id": "v2", "compatible_with": "v1" }),
    )
    .await;
    assert!(added.0 < 300, "{added:?}");
    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(newer.child.id()));
    fleet_of(&client).database_fleet().close_all().await;
}

/// A compat pair that an operator revokes after the market got a task
/// stops the build of the pair. The old snapshot of the publish does not
/// let it claim. Twin of
/// `build_routing_tests::compat_set_can_remove_a_declaration`.
#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_pair_stops_the_old_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot_knobs(dir.path(), false, &build_v1());
    pin_default_to_v1(&client).await;
    let added = call(
        &client,
        "/harvest/admin/build-routing/compat",
        &json!({ "build_id": "v2", "compatible_with": "v1" }),
    )
    .await;
    assert!(added.0 < 300, "{added:?}");
    drive_every_slot(&client).await;
    let (exec, file) = start_driven(&client, "remote_flow", 1, "compat-revoke", Value::Null).await;
    published(dir.path(), "pid_step").await;
    let revoked = send(
        &client,
        "DELETE",
        "/harvest/admin/build-routing/compat/v2/v1",
        &Value::Null,
    )
    .await;
    assert!(revoked.0 < 300, "{revoked:?}");

    let newer = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &serving_with(&[(BUILD_VAR, "v2")]),
    );
    stays_waiting(&file, &exec, Duration::from_secs(4)).await;
    ran_no_body(&newer, "PROBE:BODY");

    let older = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &serving_with(&[(BUILD_VAR, "v1")]),
    );
    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), ran_on(older.child.id()));
    fleet_of(&client).database_fleet().close_all().await;
}

/// A remote LLM step reads the budget of its run. The spend of the earlier
/// remote steps counts, so the third step is refused. Twin of
/// `llm_budget_tests::a_run_budget_stops_further_llm_steps_once_exceeded`
/// and `a_tenant_budget_stops_llm_steps_across_runs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_llm_step_sees_the_run_budget() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let _sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    let input = json!({ "tenant": "acme", "steps": 5 });
    let (exec, file) = start_driven(&client, "remote_run_budget", 2, "budget", input).await;

    completes(&file, &exec, Duration::from_secs(60)).await;
    assert_eq!(
        output_in(&file, &exec),
        json!({ "ran": 2, "resource": "run_llm_tokens" })
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// The count of the LLM ledger rows of `exec` in the file at `path`.
fn ledger_rows_in(path: &Path, exec: &str) -> i64 {
    let conn = rusqlite::Connection::open(path).expect("the slot file");
    conn.query_row(
        "SELECT COUNT(*) FROM harvest_llm_ledger WHERE exec_id = ?1",
        [exec],
        |row| row.get(0),
    )
    .expect("the ledger count")
}

/// A remote step writes one ledger row per LLM call, with its completion.
/// Twin of `llm_ledger_tests::the_worker_path_writes_one_row_per_call_outside_the_ciphertext`.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_llm_step_writes_its_ledger_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let _sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    let (exec, file) = start_driven(&client, "remote_ledger_flow", 3, "ledger", json!(4)).await;

    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), json!(4));
    assert_eq!(ledger_rows_in(&file, &exec), 2, "one row per call");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A remote body runs in the fleet scope of the slot file of its run, as
/// an inline body does. `HarvestTenant::current` names that slot. No
/// Postgres twin: the fleet scope exists only on this backend.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_activity_sees_its_source_slot_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let _sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "0"));
    let slot = fleet_slot_shards(N).unwrap()[2];
    let (exec, file) = start_driven(&client, "remote_where_flow", 2, "where", Value::Null).await;

    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), json!(key_of(slot).name()));
    fleet_of(&client).database_fleet().close_all().await;
}

/// A sibling decides the run. Its local activity runs in the fleet scope
/// of the slot file of the run, as an inline local activity does. No
/// Postgres twin: the fleet scope exists only on this backend.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_decided_local_activity_sees_its_source_slot_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let _decider = Sibling::spawn_with(dir.path(), "drive", &[], &[(QUEUES_VAR, "default,slow")]);
    let slot = fleet_slot_shards(N).unwrap()[2];
    let response = client
        .post("/harvest/workflows/local_where_flow/start")
        .json(&json!({
            "workflow_id": id_on("local_where_flow", slot, "lwhere"),
            "input": null,
            "queue": "slow",
        }))
        .send()
        .await;
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    assert_eq!(response.status.as_u16(), 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    let file = slot_file(&client, slot);

    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(output_in(&file, &exec), json!(key_of(slot).name()));
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Decisions routed by queue ────────────────────────────────────────────────

/// The market rows of kind `decision` in `state`.
fn decision_rows(dir: &Path, state: &str) -> i64 {
    let conn = rusqlite::Connection::open(dir.join("control.db")).expect("the control database");
    conn.query_row(
        "SELECT COUNT(*) FROM harvest_fleet_tasks WHERE kind = 'decision' AND state = ?1",
        [state],
        |row| row.get(0),
    )
    .unwrap_or(0)
}

/// The queue lists of the worker rows of the control database.
fn worker_queue_rows(dir: &Path) -> Vec<Value> {
    let conn = rusqlite::Connection::open(dir.join("control.db")).expect("the control database");
    let Ok(mut statement) = conn.prepare("SELECT queues FROM harvest_fleet_workers") else {
        return Vec::new();
    };
    statement
        .query_map([], |row| row.get::<_, String>(0))
        .expect("the worker rows")
        .map(|raw| serde_json::from_str(&raw.expect("a row")).expect("a queue list"))
        .collect()
}

/// Start `workflow` on `queue` through the front `front`, and return the
/// run and its file.
fn start_on_queue(
    dir: &Path,
    front: &mut Sibling,
    workflow: &str,
    queue: &str,
) -> (String, PathBuf) {
    let (status, body) = front.call(
        "POST",
        &format!("/harvest/workflows/{workflow}/start"),
        &json!({ "workflow_id": format!("tier-{queue}"), "input": null, "queue": queue }),
    );
    assert_eq!(status, 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    let file = file_holding(dir, &exec).expect("the file of the run");
    (exec, file)
}

/// `[harvest.worker] queues` narrows the driver of a process. A tier of
/// `priority` decides the `priority` run. The `default` run waits as a
/// decision row of the market. A full tier then drains it. `GET
/// /admin/config` and the worker row report the lists. Twin of
/// `api_scheduler_integration.rs::a_worker_polls_only_the_queues_that_config_names`.
#[tokio::test(flavor = "multi_thread")]
async fn a_priority_tier_leaves_a_default_run_waiting_and_a_full_tier_drains_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut tier = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[
            (QUEUES_VAR, "default,priority"),
            (WORKER_QUEUES_ENV, "priority"),
        ],
    );
    assert_eq!(
        tier.worker["queues"],
        json!(["priority"]),
        "{}",
        tier.worker
    );
    assert_eq!(
        tier.worker["declared_queues"],
        json!(["default", "priority"]),
        "{}",
        tier.worker
    );
    assert_eq!(
        tier.worker["queue_source"],
        json!("explicit"),
        "{}",
        tier.worker
    );
    eventually(Duration::from_secs(10), "the worker row", || {
        worker_queue_rows(dir.path()) == vec![json!(["priority"])]
    })
    .await;

    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (default_run, default_file) =
        start_on_queue(dir.path(), &mut front, "tier_flow", "default");
    let (priority_run, priority_file) =
        start_on_queue(dir.path(), &mut front, "tier_flow", "priority");
    completes(&priority_file, &priority_run, Duration::from_secs(30)).await;
    assert_eq!(output_in(&priority_file, &priority_run), json!("priority"));
    // The `default` run has had the same time. It must still wait.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        state_in(&default_file, &default_run).as_deref(),
        Some("RUNNING"),
        "the priority tier ran a default run"
    );
    assert_eq!(
        decision_rows(dir.path(), "PENDING"),
        1,
        "the default decision waits"
    );
    tier.kill();
    front.kill();

    // A tier with no list decides each declared queue, so it drains `default`.
    let knobs = Knobs {
        queues: Some(vec!["default".to_owned(), "priority".to_owned()]),
        ..Knobs::default()
    };
    let client = boot_knobs(dir.path(), false, &knobs);
    completes(&default_file, &default_run, Duration::from_secs(30)).await;
    assert_eq!(output_in(&default_file, &default_run), json!("default"));
    for (file, exec) in [
        (&default_file, &default_run),
        (&priority_file, &priority_run),
    ] {
        assert_replays(history_in(file, exec), tier_flow_info()).await;
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A signal reaches the driver while the decision of its run is out. The
/// verdict read a stale tail, so the driver discards it and publishes a
/// fresh decision. The serving process decides again, with the signal.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_decision_on_a_stale_tail_is_discarded_and_runs_again() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let decider = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[(QUEUES_VAR, "default,slow"), (DECIDE_VAR, "2000")],
    );
    let slot = fleet_slot_shards(N).unwrap()[2];
    let response = client
        .post("/harvest/workflows/tail_flow/start")
        .json(&json!({
            "workflow_id": id_on("tail_flow", slot, "tail"),
            "input": null,
            "queue": "slow",
        }))
        .send()
        .await;
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    assert_eq!(response.status.as_u16(), 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    let file = slot_file(&client, slot);

    decider.wait_for("PROBE:DECIDE", Duration::from_secs(30));
    let (status, body) = call(
        &client,
        &format!("/harvest/workflows/{exec}/signal/go"),
        &Value::Null,
    )
    .await;
    assert_eq!(status, 202, "{body}");
    completes(&file, &exec, Duration::from_secs(30)).await;
    assert_eq!(
        output_in(&file, &exec),
        json!("signalled"),
        "the stale verdict never applies"
    );
    decider.wait_for("PROBE:DECIDE", Duration::from_secs(1));
    let history = history_in(&file, &exec);
    assert_eq!(signals_named(&history, "go"), 1, "{history:?}");
    assert_replays(history, tail_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// A queue that code does not declare stops the boot, and the error names
/// it and the declared queues. No worker row is written. Twin of
/// `api_scheduler_integration.rs::an_undeclared_worker_queue_fails_the_boot_with_its_name`.
#[tokio::test(flavor = "multi_thread")]
async fn an_undeclared_worker_queue_fails_the_boot_with_its_name() {
    let dir = tempfile::tempdir().unwrap();
    let child = Sibling::spawn_until(
        dir.path(),
        "bootfail",
        &[],
        &[
            (QUEUES_VAR, "default,priority"),
            (WORKER_QUEUES_ENV, "priorty"),
        ],
        "PROBE:BOOT_FAILED",
    );
    let line = child
        .lines
        .recv_timeout(Duration::from_secs(30))
        .expect("the boot error");
    let message = line
        .strip_prefix("PROBE:BOOT_ERROR:")
        .expect("a boot error line");
    assert!(message.contains("priorty"), "{message}");
    assert!(message.contains("default, priority"), "{message}");
    assert!(worker_queue_rows(dir.path()).is_empty(), "no worker row");
}

// ── Front queries ────────────────────────────────────────────────────────────

/// Start a `query_flow` run through `client`, and wait until its query
/// answers there. Returns the run and its workflow id.
async fn start_query_run(client: &TestClient) -> (String, String) {
    let workflow_id = "query-1".to_owned();
    let exec = start_with(client, "query_flow", &workflow_id, Value::Null).await;
    let path = format!("/harvest/workflows/{exec}/query/stage");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (status, body) = driver_get(client, &path).await;
        if status == 200 {
            break;
        }
        assert!(Instant::now() < deadline, "the query never answers: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    (exec, workflow_id)
}

/// A query through a front reaches the run that the driver process drives.
/// The execution-id routes and the workflow-id routes answer as on the
/// driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_query_answers_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (exec, workflow_id) = start_query_run(&client).await;
    let by_id = format!("/harvest/workflows/by-id/query_flow/{workflow_id}/query");
    let args = json!({ "args": { "n": 7 } });
    let gets = [
        format!("/harvest/workflows/{exec}/query/stage"),
        format!("{by_id}/stage"),
    ];
    for path in &gets {
        let from_driver = driver_get(&client, path).await;
        assert_eq!(from_driver.0, 200, "{path}: {from_driver:?}");
        let from_front = front.call("GET", path, &Value::Null);
        assert_eq!(from_front, from_driver, "{path}");
    }
    let posts = [
        format!("/harvest/workflows/{exec}/query/echo"),
        format!("{by_id}/echo"),
    ];
    for path in &posts {
        let from_driver = call(&client, path, &args).await;
        assert_eq!(from_driver.0, 200, "{path}: {from_driver:?}");
        assert_eq!(from_driver.1["result"], json!({ "n": 7 }), "{path}");
        let from_front = front.call("POST", path, &args);
        assert_eq!(from_front, from_driver, "{path}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front lists the query names of a run that the driver process drives.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_lists_the_query_names_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (exec, _) = start_query_run(&client).await;
    let path = format!("/harvest/workflows/{exec}/queries");
    let from_driver = driver_get(&client, &path).await;
    assert_eq!(from_driver.0, 200, "{from_driver:?}");
    assert_eq!(from_driver.1, json!(["echo", "stage"]));
    let from_front = front.call("GET", &path, &Value::Null);
    assert_eq!(from_front, from_driver);
    fleet_of(&client).database_fleet().close_all().await;
}

/// An answer with the request id of its body removed. Each request has
/// its own id.
fn without_request_id(answer: (u16, Value)) -> (u16, Value) {
    let (status, mut body) = answer;
    if let Some(object) = body.as_object_mut() {
        object.remove("request_id");
    }
    (status, body)
}

/// A front refuses an unknown query name and an unknown run as the driver
/// process does: the same status and the same body.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_query_refusal_answers_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (exec, _) = start_query_run(&client).await;
    let unknown = ExecutionId::new();
    let paths = [
        format!("/harvest/workflows/{exec}/query/nope"),
        format!("/harvest/workflows/{unknown}/query/stage"),
        format!("/harvest/workflows/{unknown}/queries"),
    ];
    for path in &paths {
        let from_driver = without_request_id(driver_get(&client, path).await);
        assert!(from_driver.0 >= 400, "{path}: {from_driver:?}");
        let from_front = without_request_id(front.call("GET", path, &Value::Null));
        assert_eq!(from_front, from_driver, "{path}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Front signals by workflow id ─────────────────────────────────────────────

/// A front signals a run by its workflow id. The driver process resolves
/// the key and delivers the signal, so the run completes. The answer names
/// the run, as on the driver process. A key with no run answers the
/// refusal of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_by_id_signal_reaches_the_run_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let workflow_id = id_on("park_flow", slot, "keyed");
    let exec = start_with(&client, "park_flow", &workflow_id, Value::Null).await;
    let file = slot_file(&client, slot);

    let path = format!("/harvest/workflows/by-id/park_flow/{workflow_id}/signal/go");
    let (status, body) = front.call("POST", &path, &Value::Null);
    assert_eq!(status, 202, "{body}");
    assert_eq!(
        body,
        json!({ "execution_id": exec, "ok": true, "signal_delivered": true })
    );
    eventually(Duration::from_secs(10), "the run completes", || {
        state_in(&file, &exec).as_deref() == Some("COMPLETED")
    })
    .await;

    let missing = id_on("park_flow", slot, "missing");
    let path = format!("/harvest/workflows/by-id/park_flow/{missing}/signal/go");
    let from_driver = without_request_id(call(&client, &path, &Value::Null).await);
    assert_eq!(from_driver.0, 404, "{from_driver:?}");
    let from_front = without_request_id(front.call("POST", &path, &Value::Null));
    assert_eq!(from_front, from_driver);
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Build routing ────────────────────────────────────────────────────────────

/// The driver runs the build `old`. The `default` queue pins new runs to
/// `new`, so the driver neither decides the run nor runs its work. The
/// decision waits in the market. A sibling of the build `new` then decides
/// the run. It runs the local activity in its decision, places the
/// children on the slots and runs the task, and the history replays. Twin
/// of the build filter of the Postgres claim: the claimant of a workflow
/// task runs its local activities inline.
#[tokio::test(flavor = "multi_thread")]
async fn a_driver_of_an_incompatible_build_leaves_the_decision_to_a_compatible_worker() {
    let dir = tempfile::tempdir().unwrap();
    let knobs = Knobs {
        build_id: Some("old".to_owned()),
        ..Knobs::default()
    };
    let client = boot_knobs(dir.path(), false, &knobs);
    let response = client
        .post("/harvest/admin/build-routing/policies")
        .json(&json!({ "queue_name": "default", "build_id": "new" }))
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 200, "{:?}", response.body);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let exec = start_with(
        &client,
        "mixed_built_flow",
        &id_on("mixed_built_flow", slot, "build"),
        Value::Null,
    )
    .await;
    let file = slot_file(&client, slot);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(state_in(&file, &exec).as_deref(), Some("RUNNING"));
    assert_eq!(
        decision_rows(dir.path(), "PENDING"),
        1,
        "the decision waits for a worker of the build"
    );

    let sibling = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[(QUEUES_VAR, "default,remote"), (BUILD_VAR, "new")],
    );
    completes(&file, &exec, Duration::from_secs(60)).await;
    let pid = sibling.child.id();
    assert_eq!(
        output_in(&file, &exec),
        json!(format!("pid-{pid}|2|2:pid-{pid}")),
        "the sibling runs the local activity and the task"
    );
    assert_replays(history_in(&file, &exec), mixed_built_flow_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// A decision of a parent that spreads its children over the slots goes to
/// the market. The decider of the sibling holds the router of the fleet, as
/// each slot driver does, so it places the children, and the parent
/// completes. Twin of the Postgres
/// `cross_shard_children_tests::a_distributed_fan_out_places_children_on_other_shards`.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_decision_with_distributed_child_placement_starts_the_child() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let response = client
        .post("/harvest/workflows/placed_parent/start")
        .json(&json!({
            "workflow_id": id_on("placed_parent", slot, "placed"),
            "input": null,
            "queue": REMOTE,
        }))
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 201, "{:?}", response.body);
    let body: Value = serde_json::from_slice(&response.body).expect("a body");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    let file = slot_file(&client, slot);

    let _sibling = Sibling::spawn_with(dir.path(), "drive", &[], &[(QUEUES_VAR, "default,remote")]);
    completes(&file, &exec, Duration::from_secs(60)).await;
    assert_eq!(output_in(&file, &exec), json!(2), "both children ran");
    assert_replays(history_in(&file, &exec), placed_parent_info()).await;
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Front writes that the driver runs ───────────────────────────────────────

/// An answer with each of `ids` replaced by one mark. The driver process
/// and the front each write their own rows, so only the ids differ.
fn masked(answer: (u16, Value), ids: &[String]) -> (u16, Value) {
    let (status, body) = answer;
    let mut text = body.to_string();
    for id in ids.iter().filter(|id| !id.is_empty()) {
        text = text.replace(id.as_str(), "<id>");
    }
    (
        status,
        serde_json::from_str(&text).expect("an answer in JSON"),
    )
}

/// The ids that an answer of a with-start write names: its run, its key
/// and its update.
fn ids_of(answer: &(u16, Value)) -> Vec<String> {
    ["execution_id", "workflow_id", "update_id"]
        .iter()
        .filter_map(|field| answer.1[field].as_str().map(ToOwned::to_owned))
        .collect()
}

/// Store a `FAILED` completion delivery of `exec` in `file`, under the
/// callback index `index`. Returns its id.
fn store_failed_delivery(file: &Path, exec: &str, index: i64) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let conn = rusqlite::Connection::open(file).expect("the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    let now = jiff::Timestamp::now().as_microsecond();
    conn.execute(
        "INSERT INTO harvest_completion_deliveries \
           (id, exec_id, callback_index, workflow_name, workflow_id, target_url, event_filter, \
            terminal_state, payload, state, attempt, max_attempts, retry_policy, \
            next_attempt_at, last_error, created_at_us, updated_at_us) \
         VALUES (?1, ?2, ?3, 'park_flow', 'callback', 'http://127.0.0.1:9/hook', '[]', \
                 'COMPLETED', '{}', 'FAILED', 3, 3, '{}', 0, 'boom', ?4, ?4)",
        rusqlite::params![id, exec, index, now],
    )
    .expect("store a delivery");
    id
}

/// The state of the completion delivery `id` in `file`.
fn delivery_state(file: &Path, id: &str) -> String {
    rusqlite::Connection::open(file)
        .expect("the Harvest file")
        .query_row(
            "SELECT state FROM harvest_completion_deliveries WHERE id = ?1",
            [id],
            |row| row.get(0),
        )
        .expect("a delivery")
}

/// The audit rows of `operation` that the driver process lists, oldest
/// first.
async fn audit_of(client: &TestClient, operation: &str) -> Vec<Value> {
    let (status, body) = driver_get(
        client,
        &format!("/harvest/admin/audit?operation={operation}"),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let mut rows = body.as_array().cloned().expect("audit rows");
    rows.reverse();
    rows
}

/// The statuses of the audit rows in `rows` whose target is `target`.
fn statuses_of(rows: &[Value], target: &str) -> Vec<Value> {
    rows.iter()
        .filter(|row| row["target_id"] == target)
        .map(|row| row["status"].clone())
        .collect()
}

/// A front redrives a failed completion delivery of a run that the driver
/// process drives. The answer, the effect on the row and the audit row are
/// those of the driver process. An unknown delivery answers its `404`.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_redrives_a_completion_delivery_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let workflow_id = id_on("park_flow", slot, "redrive");
    let exec = start_with(&client, "park_flow", &workflow_id, Value::Null).await;
    let file = slot_file(&client, slot);
    let by_driver = store_failed_delivery(&file, &exec, 0);
    let by_front = store_failed_delivery(&file, &exec, 1);
    let redrive =
        |id: &str| format!("/harvest/workflows/{exec}/completion-deliveries/{id}/redrive");

    let from_driver = call(&client, &redrive(&by_driver), &Value::Null).await;
    assert_eq!(from_driver.0, 202, "{from_driver:?}");
    let from_front = front.call("POST", &redrive(&by_front), &Value::Null);
    assert_eq!(
        masked(from_front, std::slice::from_ref(&by_front)),
        masked(from_driver, std::slice::from_ref(&by_driver))
    );
    for id in [&by_driver, &by_front] {
        assert_eq!(delivery_state(&file, id), "PENDING", "{id}");
    }

    let unknown = uuid::Uuid::new_v4().to_string();
    let from_driver = without_request_id(call(&client, &redrive(&unknown), &Value::Null).await);
    assert_eq!(from_driver.0, 404, "{from_driver:?}");
    let from_front = without_request_id(front.call("POST", &redrive(&unknown), &Value::Null));
    assert_eq!(from_front, from_driver);

    let rows = audit_of(&client, "completion_callback.redrive").await;
    assert_eq!(statuses_of(&rows, &by_driver), [json!("succeeded")]);
    assert_eq!(statuses_of(&rows, &by_front), [json!("succeeded")]);
    assert_eq!(
        statuses_of(&rows, &unknown),
        [json!("failed"), json!("failed")]
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front registers a completion trigger in the file that the driver
/// process drives. The answer has the shape of the answer of the driver
/// process, and the driver process lists the trigger.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_creates_a_completion_trigger_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let path = "/harvest/admin/completion-triggers";
    let request = json!({
        "source_workflow_name": "park_flow",
        "target_workflow_name": "stuck_flow",
    });

    let (status, created) = front.call("POST", path, &request);
    assert_eq!(status, 201, "{created}");
    assert_eq!(driver_get(&client, path).await, (200, json!([created])));

    let (status, from_driver) = call(&client, path, &request).await;
    assert_eq!(status, 201, "{from_driver}");
    let keys = |body: &Value| {
        body.as_object()
            .map(|object| object.keys().cloned().collect::<BTreeSet<_>>())
            .unwrap_or_default()
    };
    assert_eq!(keys(&created), keys(&from_driver));
    for field in ["source_workflow_name", "target_workflow_name"] {
        assert_eq!(created[field], from_driver[field], "{field}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front signal-with-start starts a run of the driver process and signals
/// it. The answer is that of the driver process. The run completes on the
/// signal, and each call writes one audit row.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_signal_with_start_starts_and_signals_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let path = "/harvest/workflows/park_flow/signal-with-start";
    let body = |id: &str| json!({ "workflow_id": id, "signal_name": "go", "signal_payload": 1 });

    let from_driver = call(&client, path, &body(&id_on("park_flow", slot, "sws-d"))).await;
    assert_eq!(from_driver.0, 201, "{from_driver:?}");
    let from_front = front.call("POST", path, &body(&id_on("park_flow", slot, "sws-f")));
    assert_eq!(from_front.0, 201, "{from_front:?}");
    let run = from_front.1["execution_id"]
        .as_str()
        .expect("a run")
        .to_owned();
    let (driver_ids, front_ids) = (ids_of(&from_driver), ids_of(&from_front));
    assert_eq!(
        masked(from_front, &front_ids),
        masked(from_driver, &driver_ids)
    );

    let file = slot_file(&client, slot);
    eventually(Duration::from_secs(10), "the front run completes", || {
        state_in(&file, &run).as_deref() == Some("COMPLETED")
    })
    .await;
    let rows = audit_of(&client, "workflow.signal_with_start").await;
    let statuses: Vec<Value> = rows.iter().map(|row| row["status"].clone()).collect();
    assert_eq!(
        statuses,
        [json!("succeeded"), json!("succeeded")],
        "{rows:?}"
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front starts the compensation of a run tree that the driver process
/// drives. The answer and the audit row are those of the driver process.
/// The compensation reads the request.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_starts_a_compensation_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let root_of_driver = start_with(
        &client,
        "park_flow",
        &id_on("park_flow", slot, "root-d"),
        Value::Null,
    )
    .await;
    let root_of_front = start_with(
        &client,
        "park_flow",
        &id_on("park_flow", slot, "root-f"),
        Value::Null,
    )
    .await;
    let path = |root: &str| format!("/harvest/workflows/{root}/agent-compensation");
    let request = |root: &str| json!({ "calls": [{ "exec": root, "step": 1, "call_id": "w1" }] });

    let from_driver = call(&client, &path(&root_of_driver), &request(&root_of_driver)).await;
    assert_eq!(from_driver.0, 201, "{from_driver:?}");
    let from_front = front.call("POST", &path(&root_of_front), &request(&root_of_front));
    assert_eq!(from_front.0, 201, "{from_front:?}");
    let run = from_front.1["execution_id"]
        .as_str()
        .expect("a run")
        .to_owned();
    let mut driver_ids = ids_of(&from_driver);
    driver_ids.extend([compensation_workflow_id(&root_of_driver), root_of_driver]);
    let mut front_ids = ids_of(&from_front);
    front_ids.extend([
        compensation_workflow_id(&root_of_front),
        root_of_front.clone(),
    ]);
    assert_eq!(
        masked(from_front, &front_ids),
        masked(from_driver, &driver_ids)
    );

    let deadline = Instant::now() + Duration::from_secs(10);
    let done = loop {
        let (status, body) = driver_get(&client, &format!("/harvest/workflows/{run}")).await;
        if status == 200 && body["execution"]["state"] == "COMPLETED" {
            break body["execution"].clone();
        }
        assert!(
            Instant::now() < deadline,
            "the compensation never completes: {body}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(
        done["output"]["request"]["calls"][0]["exec"],
        json!(root_of_front),
        "{done}"
    );
    let rows = audit_of(&client, "workflow.agent_answer").await;
    let statuses: Vec<Value> = rows.iter().map(|row| row["status"].clone()).collect();
    assert_eq!(
        statuses,
        [json!("succeeded"), json!("succeeded")],
        "{rows:?}"
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front update-with-start starts a run of the driver process and admits
/// its update. The result of the handler comes back through the inbox, so
/// the answer is that of the driver process. A refusal answers the body of
/// the driver process, and each call writes one audit row.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_update_with_start_answers_the_update_result_of_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let path = "/harvest/workflows/update_flow/update-with-start";
    let body = |id: &str, update: &str| json!({ "workflow_id": id, "update_name": update, "update_args": 7 });

    for update in ["add", "nope"] {
        let from_driver = call(
            &client,
            path,
            &body(&id_on("update_flow", slot, &format!("{update}-d")), update),
        )
        .await;
        let from_front = front.call(
            "POST",
            path,
            &body(&id_on("update_flow", slot, &format!("{update}-f")), update),
        );
        if update == "add" {
            assert_eq!(from_driver.0, 201, "{from_driver:?}");
            assert_eq!(
                from_driver.1["result"],
                json!({ "added": 7 }),
                "{from_driver:?}"
            );
        } else {
            assert!(from_driver.0 >= 400, "{from_driver:?}");
        }
        let (driver_ids, front_ids) = (ids_of(&from_driver), ids_of(&from_front));
        assert_eq!(
            masked(without_request_id(from_front), &front_ids),
            masked(without_request_id(from_driver), &driver_ids),
            "{update}"
        );
    }
    let rows = audit_of(&client, "workflow.update_with_start").await;
    let statuses: Vec<Value> = rows.iter().map(|row| row["status"].clone()).collect();
    assert_eq!(statuses.len(), 4, "{rows:?}");
    assert_eq!(statuses[0], statuses[1], "{rows:?}");
    assert_eq!(statuses[2], statuses[3], "{rows:?}");
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Front holds and overrides that the driver runs ──────────────────────────

/// An answer with each field named in `volatile` removed at any depth, and
/// with its request id removed. A field of a clock or of a fresh row
/// differs between two calls.
fn steady(answer: (u16, Value), volatile: &[&str]) -> (u16, Value) {
    fn strip(value: &mut Value, volatile: &[&str]) {
        match value {
            Value::Object(object) => {
                object.retain(|key, _| key != "request_id" && !volatile.contains(&key.as_str()));
                object.values_mut().for_each(|value| strip(value, volatile));
            }
            Value::Array(items) => items.iter_mut().for_each(|value| strip(value, volatile)),
            _ => {}
        }
    }
    let (status, mut body) = answer;
    strip(&mut body, volatile);
    (status, body)
}

/// A front answer and a driver answer of one route, with their own
/// targets masked and their volatile fields removed.
fn same_answer(
    (from_front, front_ids): ((u16, Value), &[String]),
    (from_driver, driver_ids): ((u16, Value), &[String]),
    volatile: &[&str],
    what: &str,
) {
    assert_eq!(
        masked(steady(from_front, volatile), front_ids),
        masked(steady(from_driver, volatile), driver_ids),
        "{what}"
    );
}

/// Start one `park_flow` run for the driver process and one for the front,
/// on one slot. Returns the workflow ids and the runs.
async fn two_parked(client: &TestClient, prefix: &str) -> ([String; 2], [String; 2]) {
    let slot = fleet_slot_shards(N).unwrap()[1];
    let ids = [
        id_on("park_flow", slot, &format!("{prefix}-d")),
        id_on("park_flow", slot, &format!("{prefix}-f")),
    ];
    let runs = [
        start_with(client, "park_flow", &ids[0], Value::Null).await,
        start_with(client, "park_flow", &ids[1], Value::Null).await,
    ];
    (ids, runs)
}

/// A front pauses and resumes a run of the driver process, by its run id
/// and by its workflow id. Each answer and each audit row is that of the
/// driver process. An unknown run answers the refusal of the driver
/// process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_pauses_and_resumes_a_run_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (ids, runs) = two_parked(&client, "pause").await;
    let volatile = ["paused_at", "pause_duration_secs"];
    let by_run = |run: &str, verb: &str| format!("/harvest/workflows/{run}/{verb}");
    let by_id = |id: &str, verb: &str| format!("/harvest/workflows/by-id/park_flow/{id}/{verb}");
    let reason = json!({ "reason": "maintenance" });

    for (verb, body) in [("pause", &reason), ("resume", &Value::Null)] {
        let from_driver = call(&client, &by_run(&runs[0], verb), body).await;
        assert_eq!(from_driver.0, 200, "{verb}: {from_driver:?}");
        let from_front = front.call("POST", &by_run(&runs[1], verb), body);
        same_answer(
            (from_front, &runs[1..]),
            (from_driver, &runs[..1]),
            &volatile,
            verb,
        );
    }
    let file = slot_file(&client, fleet_slot_shards(N).unwrap()[1]);
    assert_eq!(state_in(&file, &runs[1]).as_deref(), Some("RUNNING"));
    for (verb, body) in [("pause", &reason), ("resume", &Value::Null)] {
        let from_driver = call(&client, &by_id(&ids[0], verb), body).await;
        assert_eq!(from_driver.0, 200, "by id {verb}: {from_driver:?}");
        let from_front = front.call("POST", &by_id(&ids[1], verb), body);
        same_answer(
            (from_front, &[ids[1].clone(), runs[1].clone()]),
            (from_driver, &[ids[0].clone(), runs[0].clone()]),
            &volatile,
            verb,
        );
    }

    let unknown = ExecutionId::new().to_string();
    let from_driver = call(&client, &by_run(&unknown, "pause"), &reason).await;
    assert_eq!(from_driver.0, 404, "{from_driver:?}");
    let from_front = front.call("POST", &by_run(&unknown, "pause"), &reason);
    assert_eq!(steady(from_front, &[]), steady(from_driver, &[]));

    let rows = audit_of(&client, autumn_harvest::audit::OP_WORKFLOW_PAUSE).await;
    assert_eq!(statuses_of(&rows, &runs[1]), statuses_of(&rows, &runs[0]));
    assert_eq!(statuses_of(&rows, &runs[1]).len(), 2, "{rows:?}");
    assert_eq!(statuses_of(&rows, &unknown).len(), 2, "{rows:?}");
    let rows = audit_of(&client, autumn_harvest::audit::OP_WORKFLOW_RESUME).await;
    assert_eq!(statuses_of(&rows, &runs[1]), statuses_of(&rows, &runs[0]));
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front holds and releases a queue and an activity type in each file,
/// as the driver process does. The answers list the same files, and each
/// call writes one audit row.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_holds_a_queue_and_an_activity_in_each_file_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let volatile = ["paused_at", "paused_duration_secs"];
    let names = |kind: &str| [format!("{kind}-of-driver"), format!("{kind}-of-front")];
    let routes = [
        (
            "queue",
            "/harvest/admin/queues",
            json!({ "reason": "maintenance" }),
        ),
        (
            "activity",
            "/harvest/activities",
            json!({ "reason": "maintenance" }),
        ),
    ];
    for (kind, base, reason) in &routes {
        let [of_driver, of_front] = names(kind);
        for (verb, body) in [("pause", reason), ("resume", &json!({}))] {
            let from_driver = call(&client, &format!("{base}/{of_driver}/{verb}"), body).await;
            assert_eq!(from_driver.0, 200, "{kind} {verb}: {from_driver:?}");
            assert!(
                from_driver.1["shards"]
                    .as_array()
                    .is_some_and(|shards| shards.len() > 1),
                "the hold reaches each file: {from_driver:?}"
            );
            let from_front = front.call("POST", &format!("{base}/{of_front}/{verb}"), body);
            same_answer(
                (from_front, std::slice::from_ref(&of_front)),
                (from_driver, std::slice::from_ref(&of_driver)),
                &volatile,
                &format!("{kind} {verb}"),
            );
        }
    }
    for operation in [
        autumn_harvest::audit::OP_QUEUE_PAUSE,
        autumn_harvest::audit::OP_QUEUE_RESUME,
        autumn_harvest::audit::OP_ACTIVITY_PAUSE,
        autumn_harvest::audit::OP_ACTIVITY_RESUME,
    ] {
        let rows = audit_of(&client, operation).await;
        let kind = operation.split('.').next().unwrap_or_default();
        let [of_driver, of_front] = names(kind);
        assert_eq!(
            statuses_of(&rows, &of_front),
            statuses_of(&rows, &of_driver),
            "{operation}"
        );
        assert_eq!(statuses_of(&rows, &of_front), [json!("succeeded")]);
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// The first backing-off task of `exec` in the file at `path`.
async fn backing_off_task(path: &Path, exec: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let later = jiff::Timestamp::now().as_millisecond() + 10_000;
        let found = rusqlite::Connection::open(path).ok().and_then(|conn| {
            conn.query_row(
                "SELECT task_id FROM harvest_tasks \
                 WHERE exec_id = ?1 AND state = 'PENDING' AND attempt = 1 AND run_at > ?2",
                rusqlite::params![exec, later],
                |row| row.get::<_, String>(0),
            )
            .ok()
        });
        if let Some(task) = found {
            return task;
        }
        assert!(Instant::now() < deadline, "no backing-off task of {exec}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A front runs a retry-now and a fail-now of a task of the driver process.
/// Each answer and each audit row is that of the driver process. An
/// unknown task answers the `404` of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_retries_and_fails_a_task_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let file = slot_file(&client, slot);
    let mut runs = Vec::new();
    for name in ["retry-d", "retry-f", "fail-d", "fail-f"] {
        let id = id_on("backoff_flow", slot, name);
        let exec = start_with(&client, "backoff_flow", &id, json!(7)).await;
        let task = backing_off_task(&file, &exec).await;
        runs.push([exec, task]);
    }
    let route = |[exec, task]: &[String; 2], verb: &str| {
        format!("/harvest/workflows/{exec}/activities/{task}/{verb}")
    };

    let from_driver = call(&client, &route(&runs[0], "retry-now"), &Value::Null).await;
    assert_eq!(from_driver.0, 202, "{from_driver:?}");
    assert_eq!(from_driver.1["advanced"], true, "{from_driver:?}");
    let from_front = front.call("POST", &route(&runs[1], "retry-now"), &Value::Null);
    same_answer(
        (from_front, &runs[1]),
        (from_driver, &runs[0]),
        &["next_retry_at"],
        "retry-now",
    );
    for [exec, _] in &runs[..2] {
        eventually(Duration::from_secs(10), "the retried run completes", || {
            state_in(&file, exec).as_deref() == Some("COMPLETED")
        })
        .await;
    }

    let reason = json!({ "reason": "operator" });
    let from_driver = call(&client, &route(&runs[2], "fail-now"), &reason).await;
    assert!(from_driver.0 >= 400, "{from_driver:?}");
    let from_front = front.call("POST", &route(&runs[3], "fail-now"), &reason);
    same_answer(
        (from_front, &runs[3]),
        (from_driver, &runs[2]),
        &[],
        "fail-now",
    );

    let unknown = [runs[0][0].clone(), uuid::Uuid::new_v4().to_string()];
    for verb in ["retry-now", "fail-now"] {
        let from_driver = call(&client, &route(&unknown, verb), &json!({})).await;
        assert_eq!(from_driver.0, 404, "{verb}: {from_driver:?}");
        let from_front = front.call("POST", &route(&unknown, verb), &json!({}));
        assert_eq!(steady(from_front, &[]), steady(from_driver, &[]), "{verb}");
    }
    for operation in [
        autumn_harvest::audit::OP_ACTIVITY_RETRY_NOW,
        autumn_harvest::audit::OP_ACTIVITY_FAIL_NOW,
    ] {
        let rows = audit_of(&client, operation).await;
        let index = usize::from(operation.ends_with("fail_now")) * 2;
        assert_eq!(
            statuses_of(&rows, &runs[index + 1][1]),
            statuses_of(&rows, &runs[index][1]),
            "{operation}"
        );
        assert_eq!(statuses_of(&rows, &unknown[1]).len(), 2, "{operation}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front settles and beats an external token through the driver
/// process. An unknown token answers the `404` of the driver process, and
/// each settle writes the audit row of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_external_token_call_answers_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let token = uuid::Uuid::new_v4().to_string();
    let calls = [
        ("complete", json!({ "output": { "ok": true } })),
        ("fail", json!({ "error": "denied" })),
        ("heartbeat", json!({ "extend_by_secs": 60 })),
    ];
    for (verb, body) in &calls {
        let path = format!("/harvest/activities/external/{token}/{verb}");
        let from_driver = call(&client, &path, body).await;
        assert_eq!(from_driver.0, 404, "{verb}: {from_driver:?}");
        let from_front = front.call("POST", &path, body);
        assert_eq!(steady(from_front, &[]), steady(from_driver, &[]), "{verb}");
    }
    for operation in [
        autumn_harvest::audit::OP_EXTERNAL_ACTIVITY_COMPLETE,
        autumn_harvest::audit::OP_EXTERNAL_ACTIVITY_FAIL,
    ] {
        let rows = audit_of(&client, operation).await;
        assert_eq!(
            statuses_of(&rows, &token),
            [json!("failed"), json!("failed")],
            "{operation}"
        );
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// The token of the one pending handoff of `exec`, read on the driver
/// process. The handoff list reads every file.
async fn token_of(client: &TestClient, exec: &str) -> String {
    let path = format!("/harvest/admin/external-handoffs?execution_id={exec}");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (_, body) = driver_get(client, &path).await;
        if let Some(token) = body["items"][0]["token"].as_str() {
            return token.to_owned();
        }
        assert!(Instant::now() < deadline, "no handoff of {exec}: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A front settles and beats the token of a run in a slot file that the
/// driver process drives. Each call goes through the inbox to that driver,
/// as a Postgres token route reaches the shard of its run.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_settles_the_token_of_a_run_in_a_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[2];
    let file = slot_file(&client, slot);
    let approved = start_with(
        &client,
        "approval_flow",
        &id_on("approval_flow", slot, "approved"),
        Value::Null,
    )
    .await;
    let denied = start_with(
        &client,
        "approval_flow",
        &id_on("approval_flow", slot, "denied"),
        Value::Null,
    )
    .await;

    let token = token_of(&client, &approved).await;
    let beat = front.call(
        "POST",
        &format!("/harvest/activities/external/{token}/heartbeat"),
        &json!({ "extend_by_secs": 60 }),
    );
    assert_eq!(beat.0, 200, "{beat:?}");
    assert_eq!(beat.1["status"], "extended", "{beat:?}");
    let ack = front.call(
        "POST",
        &format!("/harvest/activities/external/{token}/complete"),
        &json!({ "output": "yes" }),
    );
    assert_eq!(ack.0, 200, "{ack:?}");
    assert_eq!(ack.1["status"], "completed", "{ack:?}");

    let token = token_of(&client, &denied).await;
    let ack = front.call(
        "POST",
        &format!("/harvest/activities/external/{token}/fail"),
        &json!({ "error": "no" }),
    );
    assert_eq!(ack.0, 200, "{ack:?}");
    assert_eq!(ack.1["status"], "failed", "{ack:?}");

    for exec in [&approved, &denied] {
        eventually(Duration::from_secs(10), "the run completes", || {
            state_in(&file, exec).as_deref() == Some("COMPLETED")
        })
        .await;
        assert_replays(history_in(&file, exec), approval_flow_info()).await;
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// Erase the payloads of `exec` through the driver process, and check that
/// no inbox row keeps [`FRONT_MARKER`]. Each row stays.
async fn assert_erasure_tombstones_the_inbox(client: &TestClient, dir: &Path, exec: &str) {
    let before = inbox_rows(dir);
    let (status, body) = call(
        client,
        &format!("/harvest/workflows/{exec}/erase-payloads"),
        &json!({ "reason": "gdpr" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(
        body["failures"].as_array().is_none_or(Vec::is_empty),
        "{body}"
    );
    let rows = inbox_rows(dir);
    assert_eq!(rows.len(), before.len(), "each row stays: {rows:?}");
    for (id, op, outcome) in &rows {
        assert!(
            !op.contains(FRONT_MARKER),
            "the op of {id} holds a payload of the erased run: {op}"
        );
        assert!(op.contains("_harvest_erased"), "{op}");
        let outcome = outcome.as_deref().unwrap_or_default();
        assert!(!outcome.contains(FRONT_MARKER), "{outcome}");
    }
}

/// The trigger that refuses each completion of an external token in a
/// Harvest file. A test adds it to make the driver refuse a settle.
const REFUSE_SETTLE: &str = "CREATE TRIGGER test_refuse_settle \
    BEFORE UPDATE OF state ON harvest_external_tasks WHEN NEW.state = 'COMPLETED' \
    BEGIN SELECT RAISE(ABORT, 'the test refuses the settle'); END";

/// Run `sql` on the Harvest file `file`.
fn execute_on(file: &Path, sql: &str) {
    let conn = rusqlite::Connection::open(file).expect("the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn.execute_batch(sql).expect("the statement runs");
}

/// The driver refuses a settle that a front forwards. The inbox row of the
/// settle keeps its output, so the row names the run of the token. An
/// erasure of that run then tombstones the row, as it tombstones each
/// Postgres row of the run.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_front_settle_keeps_its_run_on_the_inbox_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let file = slot_file(&client, slot);
    let exec = start_with(
        &client,
        "approval_flow",
        &id_on("approval_flow", slot, "refused"),
        Value::Null,
    )
    .await;
    let token = token_of(&client, &exec).await;
    execute_on(&file, REFUSE_SETTLE);

    let path = format!("/harvest/activities/external/{token}/complete");
    let body = json!({ "output": { "secret": FRONT_MARKER } });
    let fronted = front.call("POST", &path, &body);
    assert!(
        fronted.0 >= 400 && fronted.0 != 404,
        "the driver refuses the settle: {fronted:?}"
    );
    let rows = inbox_rows(dir.path());
    assert_eq!(rows.len(), 1, "the settle row: {rows:?}");
    assert!(rows[0].1.contains(FRONT_MARKER), "{rows:?}");

    execute_on(&file, "DROP TRIGGER test_refuse_settle");
    terminate_each(&client, dir.path(), std::slice::from_ref(&exec)).await;
    assert_erasure_tombstones_the_inbox(&client, dir.path(), &exec).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// The driver refuses a signal-with-start that a front forwards, because
/// its signal breaks the schema. The inbox row keeps the signal payload,
/// so the row names the live run of the key. An erasure of that run then
/// tombstones the row.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_front_signal_with_start_keeps_its_run_on_the_inbox_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slot = fleet_slot_shards(N).unwrap()[3];
    let file = slot_file(&client, slot);
    let workflow_id = id_on("schema_flow", slot, "refused-sws");
    let exec = start_with(&client, "schema_flow", &workflow_id, Value::Null).await;

    let body = json!({
        "workflow_id": workflow_id,
        "signal_name": "go",
        "signal_payload": FRONT_MARKER,
    });
    let fronted = front.call(
        "POST",
        "/harvest/workflows/schema_flow/signal-with-start",
        &body,
    );
    assert_eq!(fronted.0, 400, "{fronted:?}");
    assert!(fronted.1["violations"].is_array(), "{fronted:?}");
    let rows = inbox_rows(dir.path());
    assert_eq!(rows.len(), 1, "the signal-with-start row: {rows:?}");
    assert!(rows[0].1.contains(FRONT_MARKER), "{rows:?}");

    let (status, answer) = call(
        &client,
        &format!("/harvest/workflows/{exec}/signal/go"),
        &json!({}),
    )
    .await;
    assert_eq!(status, 202, "{answer}");
    eventually(Duration::from_secs(10), "the run completes", || {
        state_in(&file, &exec).as_deref() == Some("COMPLETED")
    })
    .await;
    assert_erasure_tombstones_the_inbox(&client, dir.path(), &exec).await;
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front sets and clears the pacing override of a start throttle and of
/// an activity rate limit, and sets a rate-limit bucket. Each answer and
/// each audit row is that of the driver process, and the driver process
/// reads each change.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_sets_and_clears_the_pacing_overrides_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let volatile = ["expires_at", "override_expires_at"];
    let overrides = [
        (
            "/harvest/admin/start-throttle/paced_flow/override",
            json!({ "refill_per_sec": 2.0, "burst": 3.0, "ttl_secs": 600 }),
        ),
        (
            "/harvest/admin/rate-limits/paced_step/override",
            json!({ "refill_rate": 2.0, "burst": 3.0, "ttl_secs": 600 }),
        ),
    ];
    for (path, body) in &overrides {
        let from_front = front.call("POST", path, body);
        assert_eq!(from_front.0, 200, "{path}: {from_front:?}");
        let from_driver = call(&client, path, body).await;
        same_answer((from_front, &[]), (from_driver, &[]), &volatile, path);
        let from_front = front.call("DELETE", path, &Value::Null);
        assert_eq!(from_front.0, 200, "{path}: {from_front:?}");
        let from_driver = send(&client, "DELETE", path, &Value::Null).await;
        same_answer((from_front, &[]), (from_driver, &[]), &volatile, path);
    }

    let bucket = json!({ "refill_rate": 4.0, "burst": 8.0 });
    let from_front = front.call("POST", "/harvest/admin/rate-limits/front-key", &bucket);
    let from_driver = call(&client, "/harvest/admin/rate-limits/driver-key", &bucket).await;
    assert_eq!(from_driver, (200, json!({ "ok": true })));
    assert_eq!(from_front, from_driver);
    let (status, buckets) = driver_get(&client, "/harvest/admin/rate-limits").await;
    assert_eq!(status, 200, "{buckets}");
    assert!(buckets.to_string().contains("front-key"), "{buckets}");

    for (operation, target) in [
        (
            autumn_harvest::audit::OP_START_THROTTLE_PACING_OVERRIDE_SET,
            None,
        ),
        (
            autumn_harvest::audit::OP_START_THROTTLE_PACING_OVERRIDE_CLEAR,
            None,
        ),
        (
            autumn_harvest::audit::OP_RATE_LIMIT_PACING_OVERRIDE_SET,
            None,
        ),
        (
            autumn_harvest::audit::OP_RATE_LIMIT_PACING_OVERRIDE_CLEAR,
            None,
        ),
        ("rate_limit_override", Some("front-key")),
    ] {
        let rows = audit_of(&client, operation).await;
        let statuses: Vec<Value> = rows
            .iter()
            .filter(|row| target.is_none_or(|target| row["target_id"] == target))
            .map(|row| row["status"].clone())
            .collect();
        let expected = if target.is_some() { 1 } else { 2 };
        assert_eq!(
            statuses,
            vec![json!("succeeded"); expected],
            "{operation}: {rows:?}"
        );
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front creates and lifts an admission gate in the file of the driver
/// process. Each answer is that of the driver process, a refusal keeps
/// its flat body, and the driver process lists the gate of the front.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_creates_and_lifts_a_gate_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let path = "/harvest/admin/gates";
    let volatile = ["id", "created_at"];
    let gate =
        json!({ "scope_kind": "workflow_name", "scope_value": "park_flow", "reason": "freeze" });

    let from_front = front.call("POST", path, &gate);
    assert_eq!(from_front.0, 201, "{from_front:?}");
    let id = from_front.1["id"].as_str().expect("a gate id").to_owned();
    let from_driver = call(&client, path, &gate).await;
    let driver_id = from_driver.1["id"].as_str().expect("a gate id").to_owned();
    same_answer((from_front, &[]), (from_driver, &[]), &volatile, "create");
    let (status, listed) = driver_get(&client, path).await;
    assert_eq!(status, 200, "{listed}");
    assert!(listed.to_string().contains(&id), "{listed}");

    let blank = json!({ "scope_kind": "fleet", "reason": "" });
    let from_driver = call(&client, path, &blank).await;
    assert_eq!(from_driver.0, 400, "{from_driver:?}");
    assert_eq!(front.call("POST", path, &blank), from_driver);

    let lift = |id: &str| format!("{path}/{id}");
    assert_eq!(
        front.call("DELETE", &lift(&id), &Value::Null),
        (200, json!({ "lifted": true }))
    );
    assert_eq!(
        send(&client, "DELETE", &lift(&driver_id), &Value::Null).await,
        (200, json!({ "lifted": true }))
    );
    assert_eq!(
        front.call("DELETE", &lift(&id), &Value::Null),
        (200, json!({ "lifted": false }))
    );
    let rows = audit_of(&client, autumn_harvest::audit::OP_GATE_LIFT).await;
    assert_eq!(statuses_of(&rows, &id), [json!("succeeded")]);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A gate that a front sets blocks a start through the front whose run
/// lands in a slot file of the driver process. A lift through the front
/// frees that slot file. Postgres reads its one gate store for a start on
/// every shard the same way.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_gate_blocks_a_front_start_in_a_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let gate =
        json!({ "scope_kind": "workflow_name", "scope_value": "conn_flow", "reason": "hold" });
    let created = front.call("POST", "/harvest/admin/gates", &gate);
    assert_eq!(created.0, 201, "{created:?}");
    let id = created.1["id"].as_str().expect("a gate id").to_owned();
    let listed = front.call("GET", "/harvest/admin/gates", &Value::Null);
    assert_eq!(
        listed.1["gates"].as_array().map(Vec::len),
        Some(1),
        "{listed:?}"
    );

    let workflow_id = id_on("conn_flow", ShardId::new(8192), "front-gate");
    let start = json!({ "workflow_id": workflow_id, "input": null });
    let path = "/harvest/workflows/conn_flow/start";
    let blocked = front.call("POST", path, &start);
    assert_eq!(
        blocked,
        (
            503,
            json!({ "error": "admission blocked", "gate_id": id, "reason": "hold" })
        ),
        "the front start meets the gate of the control route"
    );
    assert_eq!(
        workflow_ids_in(&slot_file(&client, ShardId::new(8192)), "conn_flow"),
        [] as [String; 0]
    );

    assert_eq!(
        front.call(
            "DELETE",
            &format!("/harvest/admin/gates/{id}"),
            &Value::Null
        ),
        (200, json!({ "lifted": true }))
    );
    let freed = front.call("POST", path, &start);
    assert_eq!(freed.0, 201, "a lift frees the slot file: {freed:?}");
    let exec: ExecutionId = freed.1["execution_id"]
        .as_str()
        .expect("an id")
        .parse()
        .unwrap();
    assert_eq!(exec.shard(), ShardId::new(8192));
    fleet_of(&client).database_fleet().close_all().await;
}

/// A queue gate that a front sets matches the queue of a front start whose
/// run lands in a slot file. A gate on `billing` refuses a start on
/// `billing` and admits one on `default`. A gate on `default` admits a
/// start on `billing`. A Postgres shard matches the queue of its start the
/// same way.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_queue_gate_matches_the_queue_of_a_front_start() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let gate = json!({ "scope_kind": "queue", "scope_value": "billing", "reason": "billing down" });
    let created = front.call("POST", "/harvest/admin/gates", &gate);
    assert_eq!(created.0, 201, "{created:?}");
    let id = created.1["id"].as_str().expect("a gate id").to_owned();

    let path = "/harvest/workflows/conn_flow/start";
    let billed = id_on("conn_flow", ShardId::new(8192), "front-billing");
    let billing = json!({ "workflow_id": billed, "input": null, "queue": "billing" });
    assert_eq!(
        front.call("POST", path, &billing),
        (
            503,
            json!({ "error": "admission blocked", "gate_id": id, "reason": "billing down" })
        ),
        "the front start on billing meets the gate"
    );
    let open = id_on("conn_flow", ShardId::new(8192), "front-default");
    let passed = front.call("POST", path, &json!({ "workflow_id": open, "input": null }));
    assert_eq!(passed.0, 201, "a default start passes: {passed:?}");
    assert_eq!(
        front.call(
            "DELETE",
            &format!("/harvest/admin/gates/{id}"),
            &Value::Null
        ),
        (200, json!({ "lifted": true }))
    );

    let gate = json!({ "scope_kind": "queue", "scope_value": "default", "reason": "default down" });
    let created = front.call("POST", "/harvest/admin/gates", &gate);
    assert_eq!(created.0, 201, "{created:?}");
    let freed = front.call("POST", path, &billing);
    assert_eq!(freed.0, 201, "a billing start passes: {freed:?}");
    let exec: ExecutionId = freed.1["execution_id"]
        .as_str()
        .expect("an id")
        .parse()
        .unwrap();
    assert_eq!(exec.shard(), ShardId::new(8192));
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front creates, fills and deletes a calendar in the file of the driver
/// process. Each answer is that of the driver process, refusals included.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_writes_a_calendar_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let volatile = ["created_at", "updated_at"];
    let names = ["cal-d".to_owned(), "cal-f".to_owned()];
    let create = |name: &str| json!({ "name": name, "description": "holidays" });

    let from_driver = call(&client, "/harvest/calendars", &create(&names[0])).await;
    assert_eq!(from_driver.0, 201, "{from_driver:?}");
    let from_front = front.call("POST", "/harvest/calendars", &create(&names[1]));
    same_answer(
        (from_front, &names[1..]),
        (from_driver, &names[..1]),
        &volatile,
        "create",
    );
    let from_driver = call(&client, "/harvest/calendars", &create(&names[1])).await;
    assert_eq!(from_driver.0, 409, "{from_driver:?}");
    let from_front = front.call("POST", "/harvest/calendars", &create(&names[0]));
    same_answer(
        (from_front, &names[..1]),
        (from_driver, &names[1..]),
        &[],
        "taken",
    );

    let dates = json!({ "exclusion_dates": ["2027-01-01", "2027-12-25"] });
    let path = "/harvest/calendars/cal-f";
    assert_eq!(front.call("PUT", path, &dates), (204, Value::Null));
    let (status, detail) = driver_get(&client, path).await;
    assert_eq!(status, 200, "{detail}");
    assert!(detail.to_string().contains("2027-12-25"), "{detail}");
    assert_eq!(front.call("DELETE", path, &Value::Null), (204, Value::Null));
    assert_eq!(driver_get(&client, path).await.0, 404);
    let from_driver = send(&client, "DELETE", path, &Value::Null).await;
    assert_eq!(from_driver.0, 404, "{from_driver:?}");
    assert_eq!(
        steady(front.call("DELETE", path, &Value::Null), &[]),
        steady(from_driver, &[])
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// Open the Harvest file at `path` for a test read or write.
fn open_file(path: &Path) -> rusqlite::Connection {
    assert!(path.exists(), "no Harvest file at {}", path.display());
    let conn = rusqlite::Connection::open(path).expect("open the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// The stored SLA budget of the run `exec` of the file at `path`.
fn sla_ms(path: &Path, exec: &str) -> Option<i64> {
    open_file(path)
        .query_row(
            "SELECT sla_ms FROM harvest_executions WHERE exec_id = ?1",
            rusqlite::params![exec],
            |row| row.get(0),
        )
        .expect("the run row")
}

/// Insert a pending task row of `capped_step` under its code cap, on a
/// queue that no worker polls. Returns its id.
fn parked_capped_task(path: &Path) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    open_file(path)
        .execute(
            "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, queue, \
             state, attempt, run_at, seq, scheduled_at, concurrency_key, concurrency_cap) \
             VALUES (?1, ?2, ?3, 'capped_step', 'null', 'parked', 'PENDING', 0, 0, \
                     (SELECT COALESCE(MAX(seq), 0) + 1 FROM harvest_tasks), 0, 'capped_step', 3)",
            rusqlite::params![
                id,
                uuid::Uuid::new_v4().to_string(),
                uuid::Uuid::new_v4().to_string()
            ],
        )
        .expect("insert a task row");
    id
}

/// The stored cap of the task row `id` of the file at `path`.
fn task_cap(path: &Path, id: &str) -> Option<i64> {
    open_file(path)
        .query_row(
            "SELECT concurrency_cap FROM harvest_tasks WHERE task_id = ?1",
            rusqlite::params![id],
            |row| row.get(0),
        )
        .expect("the task row")
}

/// A front changes the run defaults of a workflow type and the defaults of
/// an activity type. The job reaches the rows of each slot file through the
/// driver process of that file, as a Postgres change reaches each shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_type_default_change_reaches_every_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let mut runs = Vec::new();
    for slot in fleet_slot_shards(N).unwrap() {
        let exec = start_with(
            &client,
            "park_flow",
            &id_on("park_flow", slot, "sla"),
            Value::Null,
        )
        .await;
        let file = slot_file(&client, slot);
        let task = parked_capped_task(&file);
        runs.push((file, exec, task));
    }

    let (status, answer) = front.call(
        "PATCH",
        "/harvest/admin/workflow-types/park_flow/run-defaults",
        &json!({ "sla_secs": 600, "recompute_in_flight": true }),
    );
    assert_eq!(status, 200, "{answer}");
    let report = &answer["recompute"];
    assert_eq!(report["moved_runs"], 4, "{report}");
    assert_eq!(report["unavailable_shards"], json!([]), "{report}");
    let (status, answer) = front.call(
        "PATCH",
        "/harvest/admin/activity-types/capped_step/defaults",
        &json!({ "max_concurrent": 2 }),
    );
    assert_eq!(status, 200, "{answer}");
    let report = &answer["cap_rewrite"];
    assert_eq!(report["rewritten_tasks"], 4, "{report}");
    assert_eq!(report["unavailable_shards"], json!([]), "{report}");
    for (file, exec, task) in &runs {
        assert_eq!(sla_ms(file, exec), Some(600_000), "{}", file.display());
        assert_eq!(task_cap(file, task), Some(2), "{}", file.display());
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// The refill rate and the override refill rate of the bucket `key` in
/// the table `table` of the file at `path`. `None` when no row exists.
fn bucket(path: &Path, table: &str, key: &str) -> Option<(f64, Option<f64>)> {
    use rusqlite::OptionalExtension as _;
    open_file(path)
        .query_row(
            &format!("SELECT refill_rate, override_refill_rate FROM {table} WHERE bucket_key = ?1"),
            rusqlite::params![key],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .expect("a bucket read")
}

/// A front sets a rate-limit baseline and each pacing override. Each write
/// reaches the bucket of every slot file and of the control file, as the
/// Postgres routes write every shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_pacing_write_reaches_every_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let files: Vec<PathBuf> = fleet_slot_shards(N)
        .unwrap()
        .into_iter()
        .map(|slot| slot_file(&client, slot))
        .chain([control_file(dir.path())])
        .collect();

    let answer = front.call(
        "POST",
        "/harvest/admin/rate-limits/front-key",
        &json!({ "refill_rate": 4.0, "burst": 8.0 }),
    );
    assert_eq!(answer, (200, json!({ "ok": true })));
    for file in &files {
        let row = bucket(file, "harvest_rate_limit_buckets", "front-key");
        assert_eq!(row.map(|row| row.0), Some(4.0), "{}", file.display());
    }

    let overrides = [
        (
            "/harvest/admin/rate-limits/paced_step/override",
            json!({ "refill_rate": 2.0, "burst": 3.0, "ttl_secs": 600 }),
            "harvest_rate_limit_buckets",
        ),
        (
            "/harvest/admin/start-throttle/paced_flow/override",
            json!({ "refill_per_sec": 2.0, "burst": 3.0, "ttl_secs": 600 }),
            "harvest_start_throttle_buckets",
        ),
    ];
    for (path, body, table) in &overrides {
        let (status, set) = front.call("POST", path, body);
        assert_eq!(status, 200, "{path}: {set}");
        let key = set["key"].as_str().expect("the bucket key").to_owned();
        for file in &files {
            let row = bucket(file, table, &key);
            assert_eq!(
                row.and_then(|row| row.1),
                Some(2.0),
                "{path}: {}",
                file.display()
            );
        }
        let (status, cleared) = front.call("DELETE", path, &Value::Null);
        assert_eq!(status, 200, "{path}: {cleared}");
        for file in &files {
            let row = bucket(file, table, &key).expect("the bucket stays");
            assert_eq!(row.1, None, "{path}: {}", file.display());
        }
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// The excluded dates of the calendar `name` in the file at `path`, in date
/// order. `None` when the file holds no such calendar.
fn calendar_dates(path: &Path, name: &str) -> Option<Vec<String>> {
    use rusqlite::OptionalExtension as _;
    let conn = open_file(path);
    conn.query_row(
        "SELECT 1 FROM harvest_calendars WHERE name = ?1",
        rusqlite::params![name],
        |_| Ok(()),
    )
    .optional()
    .expect("a calendar read")?;
    let mut statement = conn
        .prepare(
            "SELECT excluded_date FROM harvest_calendar_exclusions \
             WHERE calendar_name = ?1 ORDER BY excluded_date",
        )
        .expect("prepare the date read");
    let dates = statement
        .query_map(rusqlite::params![name], |row| row.get(0))
        .expect("the date read")
        .collect::<Result<Vec<String>, _>>()
        .expect("each date");
    Some(dates)
}

/// A front creates, fills and deletes a calendar. Each slot file holds a
/// run first. Each write reaches every slot file and the control file, as
/// each Postgres calendar write reaches every shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_calendar_write_reaches_every_slot_file() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    drive_every_slot(&client).await;
    let (status, created) = front.call(
        "POST",
        "/harvest/calendars",
        &json!({ "name": "front-days", "description": "holidays" }),
    );
    assert_eq!(status, 201, "{created}");
    let files: Vec<PathBuf> = fleet_slot_shards(N)
        .unwrap()
        .into_iter()
        .map(|slot| slot_file(&client, slot))
        .chain([control_file(dir.path())])
        .collect();
    for file in &files {
        assert_eq!(
            calendar_dates(file, "front-days"),
            Some(Vec::new()),
            "{}",
            file.display()
        );
    }

    let dates = json!({ "exclusion_dates": ["2027-01-01", "2027-12-25"] });
    let path = "/harvest/calendars/front-days";
    assert_eq!(front.call("PUT", path, &dates), (204, Value::Null));
    for file in &files {
        assert_eq!(
            calendar_dates(file, "front-days"),
            Some(vec!["2027-01-01".to_owned(), "2027-12-25".to_owned()]),
            "{}",
            file.display()
        );
    }
    assert_eq!(front.call("DELETE", path, &Value::Null), (204, Value::Null));
    for file in &files {
        assert_eq!(
            calendar_dates(file, "front-days"),
            None,
            "{}",
            file.display()
        );
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front sets and clears a fairness weight in each file, as the driver
/// process does.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_sets_and_clears_a_fairness_weight_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    drive_every_slot(&client).await;
    let keys = ["key-d".to_owned(), "key-f".to_owned()];
    let path = |key: &str| format!("/harvest/admin/queues/default/fairness/{key}");
    let weight = json!({ "weight": 2.5 });
    let volatile = ["updated_at", "created_at"];

    let from_driver = call(&client, &path(&keys[0]), &weight).await;
    assert_eq!(from_driver.0, 200, "{from_driver:?}");
    let from_front = front.call("POST", &path(&keys[1]), &weight);
    same_answer(
        (from_front, &keys[1..]),
        (from_driver, &keys[..1]),
        &volatile,
        "set",
    );
    let from_driver = send(&client, "DELETE", &path(&keys[0]), &Value::Null).await;
    assert_eq!(from_driver.0, 200, "{from_driver:?}");
    let from_front = front.call("DELETE", &path(&keys[1]), &Value::Null);
    same_answer(
        (from_front, &keys[1..]),
        (from_driver, &keys[..1]),
        &volatile,
        "clear",
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// One build routing write: its method, the paths and bodies of the driver
/// and of the front, and the names that the two answers mask.
type RoutingWrite<'a> = (&'a str, String, String, Value, Value, &'a [String]);

/// A front writes the build routing of each file, as the driver process
/// does. It sets a policy and a ramp, ends the ramp, and declares and
/// revokes a compat pair.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_writes_the_build_routing_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    drive_every_slot(&client).await;
    let queues = ["routed-d".to_owned(), "routed-f".to_owned()];
    let builds = ["build-d".to_owned(), "build-f".to_owned()];
    let volatile = ["id", "created_at", "updated_at", "declared_at"];
    let policy = |queue: &str| json!({ "queue_name": queue, "build_id": "base" });
    let ramp =
        |queue: &str| json!({ "queue_name": queue, "target_build_id": "next", "ramp_percent": 25 });
    let pair = |build: &str| json!({ "build_id": build, "compatible_with": "base" });
    let writes: [RoutingWrite<'_>; 5] = [
        (
            "POST",
            "/harvest/admin/build-routing/policies".to_owned(),
            "/harvest/admin/build-routing/policies".to_owned(),
            policy(&queues[0]),
            policy(&queues[1]),
            &queues,
        ),
        (
            "POST",
            "/harvest/admin/build-routing/ramp".to_owned(),
            "/harvest/admin/build-routing/ramp".to_owned(),
            ramp(&queues[0]),
            ramp(&queues[1]),
            &queues,
        ),
        (
            "DELETE",
            format!("/harvest/admin/build-routing/ramp/{}", queues[0]),
            format!("/harvest/admin/build-routing/ramp/{}", queues[1]),
            Value::Null,
            Value::Null,
            &queues,
        ),
        (
            "POST",
            "/harvest/admin/build-routing/compat".to_owned(),
            "/harvest/admin/build-routing/compat".to_owned(),
            pair(&builds[0]),
            pair(&builds[1]),
            &builds,
        ),
        (
            "DELETE",
            format!("/harvest/admin/build-routing/compat/{}/base", builds[0]),
            format!("/harvest/admin/build-routing/compat/{}/base", builds[1]),
            Value::Null,
            Value::Null,
            &builds,
        ),
    ];
    for (method, driver_path, front_path, driver_body, front_body, names) in writes {
        let from_driver = send(&client, method, &driver_path, &driver_body).await;
        assert!(from_driver.0 < 300, "{driver_path}: {from_driver:?}");
        let from_front = front.call(method, &front_path, &front_body);
        same_answer(
            (from_front, &names[1..]),
            (from_driver, &names[..1]),
            &volatile,
            &front_path,
        );
    }
    let routing = driver_get(&client, "/harvest/admin/build-routing").await;
    let listed = routing.1.to_string();
    assert!(listed.contains("routed-f"), "{listed}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front sets and releases the legal hold of a run of the driver
/// process. Each answer and each audit row is that of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_sets_and_releases_a_legal_hold_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (_, runs) = two_parked(&client, "hold").await;
    let volatile = ["legal_hold_set_at", "hold_until", "created_at"];
    let reason = json!({ "reason": "litigation" });
    for (verb, body) in [
        ("legal-hold", &reason),
        ("legal-hold/release", &Value::Null),
    ] {
        let from_driver = call(
            &client,
            &format!("/harvest/workflows/{}/{verb}", runs[0]),
            body,
        )
        .await;
        assert_eq!(from_driver.0, 200, "{verb}: {from_driver:?}");
        let from_front = front.call(
            "POST",
            &format!("/harvest/workflows/{}/{verb}", runs[1]),
            body,
        );
        same_answer(
            (from_front, &runs[1..]),
            (from_driver, &runs[..1]),
            &volatile,
            verb,
        );
    }
    for operation in [
        autumn_harvest::audit::OP_LEGAL_HOLD_SET,
        autumn_harvest::audit::OP_LEGAL_HOLD_RELEASE,
    ] {
        let rows = audit_of(&client, operation).await;
        assert_eq!(
            statuses_of(&rows, &runs[1]),
            [json!("succeeded")],
            "{operation}"
        );
    }
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Front runs, batches, DAGs and schedules that the driver runs ────────────

/// The `execution_id` of each object at any depth of `value`, and each
/// value of a field in `fields`, so a mask removes each fresh id.
fn fresh_ids(value: &Value, fields: &[&str], found: &mut Vec<String>) {
    match value {
        Value::Object(object) => {
            for (key, value) in object {
                if fields.contains(&key.as_str())
                    && let Some(id) = value.as_str()
                {
                    found.push(id.to_owned());
                }
                fresh_ids(value, fields, found);
            }
        }
        Value::Array(items) => items.iter().for_each(|item| fresh_ids(item, fields, found)),
        _ => {}
    }
}

/// The fresh ids of `answer`, as [`fresh_ids`] finds them, then `known`.
fn ids_in(answer: &(u16, Value), fields: &[&str], known: &[String]) -> Vec<String> {
    let mut found = Vec::new();
    fresh_ids(&answer.1, fields, &mut found);
    found.extend(known.iter().cloned());
    // A longer id first, so a mask never cuts a longer id that holds it.
    found.sort_by_key(|id| std::cmp::Reverse(id.len()));
    found
}

/// The statuses of the audit rows of `operation` that name no target. The
/// first half are the rows of the driver process, the second those of
/// the front.
async fn untargeted(client: &TestClient, operation: &str) -> Vec<Value> {
    audit_of(client, operation)
        .await
        .iter()
        .filter(|row| row["target_id"].is_null())
        .map(|row| row["status"].clone())
        .collect()
}

/// Wait until `exec` is in `state` in a Harvest file of `dir`.
async fn reaches(dir: &Path, exec: &str, state: &str) {
    eventually(Duration::from_secs(20), &format!("{exec} {state}"), || {
        file_holding(dir, exec)
            .and_then(|path| state_in(&path, exec))
            .as_deref()
            == Some(state)
    })
    .await;
}

/// Terminate each run of `runs` through the driver process, and wait for
/// the terminal state.
async fn terminate_each(client: &TestClient, dir: &Path, runs: &[String]) {
    for run in runs {
        let path = format!("/harvest/workflows/{run}/terminate");
        let (status, body) = call(client, &path, &json!({ "reason": "done" })).await;
        assert!([200, 202].contains(&status), "{status}: {body}");
        reaches(dir, run, "TERMINATED").await;
    }
}

/// A front resets a cohort as the driver process does. A filter that
/// names nothing gets the `400` body of the driver process. A preview and
/// a reset that skips each run write the audit rows of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_batch_resets_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let _ = two_parked(&client, "batch-reset").await;
    let path = "/harvest/workflows/batch_reset";
    let body = |filter: Value, point: Value, preview: bool| {
        json!({
            "filter": filter,
            "reset_point": point,
            "reason": "bad deploy",
            "operator_id": "oncall",
            "preview": preview,
        })
    };
    let cohort = json!({ "workflow_name": "park_flow" });
    let missing = json!({ "type": "first_activity_run", "activity_name": "missing_step" });
    for request in [
        body(
            json!({}),
            json!({ "type": "event_id", "event_id": 0 }),
            false,
        ),
        body(
            cohort.clone(),
            json!({ "type": "event_id", "event_id": 0 }),
            true,
        ),
        body(cohort, missing, false),
    ] {
        let from_driver = call(&client, path, &request).await;
        let from_front = front.call("POST", path, &request);
        assert_eq!(
            steady(from_front, &[]),
            steady(from_driver, &[]),
            "{request}"
        );
    }
    let statuses = untargeted(&client, autumn_harvest::audit::OP_BATCH_RESET).await;
    assert_eq!(statuses.len(), 4, "{statuses:?}");
    for pair in statuses.chunks(2) {
        assert_eq!(pair[0], pair[1], "{statuses:?}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front starts a batch in each slot file as the driver process does.
/// An atomic batch with a bad item stops at the check on the control file,
/// with the `409` of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_batch_starts_in_each_slot_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let slots = fleet_slot_shards(N).unwrap();
    let path = "/harvest/workflows/batch_start";
    let batch = |who: &str| {
        let ids: Vec<String> = slots
            .iter()
            .map(|slot| id_on("park_flow", *slot, &format!("bs-{who}")))
            .collect();
        let items: Vec<Value> = ids
            .iter()
            .map(|id| json!({ "workflow_name": "park_flow", "workflow_id": id, "input": 1 }))
            .collect();
        (ids, json!({ "items": items, "atomic": false }))
    };
    let (driver_ids, request) = batch("d");
    let from_driver = call(&client, path, &request).await;
    assert_eq!(from_driver.0, 200, "{from_driver:?}");
    let (front_ids, request) = batch("f");
    let from_front = front.call("POST", path, &request);
    let front_mask = ids_in(&from_front, &["execution_id"], &front_ids);
    let driver_mask = ids_in(&from_driver, &["execution_id"], &driver_ids);
    let started: Vec<String> = from_front.1["results"]
        .as_array()
        .map(|results| {
            results
                .iter()
                .filter_map(|result| result["execution_id"].as_str().map(ToOwned::to_owned))
                .collect()
        })
        .unwrap_or_default();
    same_answer(
        (from_front, &front_mask),
        (from_driver, &driver_mask),
        &[],
        "best effort",
    );
    assert_eq!(started.len(), slots.len(), "one run for each slot");
    for run in &started {
        reaches(dir.path(), run, "RUNNING").await;
    }

    let bad = json!({
        "items": [
            { "workflow_name": "park_flow", "workflow_id": "bs-atomic" },
            { "workflow_name": "not_registered", "workflow_id": "bs-unknown" },
        ],
        "atomic": true,
    });
    let from_driver = call(&client, path, &bad).await;
    assert_eq!(from_driver.0, 409, "{from_driver:?}");
    let from_front = front.call("POST", path, &bad);
    assert_eq!(steady(from_front, &[]), steady(from_driver, &[]));

    let mut statuses = untargeted(&client, autumn_harvest::audit::OP_BATCH_START).await;
    statuses.sort_by_key(ToString::to_string);
    assert_eq!(
        statuses,
        [
            json!("failed"),
            json!("failed"),
            json!("succeeded"),
            json!("succeeded")
        ]
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front submits a batch operation as the driver process does. The job
/// is stored where the driver process stores it, and the audit row names
/// it.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_submits_a_batch_operation_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let path = "/harvest/batch-operations";
    let request = json!({
        "action": "Signal",
        "filter": { "workflow_name": "park_flow" },
        "signal_name": "go",
        "signal_payload": { "note": "batch" },
    });
    let from_driver = call(&client, path, &request).await;
    assert_eq!(from_driver.0, 202, "{from_driver:?}");
    let from_front = front.call("POST", path, &request);
    let driver_job = ids_in(&from_driver, &["batch_job_id"], &[]);
    let front_job = ids_in(&from_front, &["batch_job_id"], &[]);
    same_answer(
        (from_front, &front_job),
        (from_driver, &driver_job),
        &[],
        "submit",
    );
    let (status, listed) = driver_get(&client, path).await;
    assert_eq!(status, 200, "{listed}");
    assert_eq!(listed.as_array().map(Vec::len), Some(2), "{listed}");
    let rows = audit_of(&client, autumn_harvest::audit::OP_BATCH_SUBMIT).await;
    assert_eq!(statuses_of(&rows, &front_job[0]), [json!("succeeded")]);
    assert_eq!(statuses_of(&rows, &driver_job[0]), [json!("succeeded")]);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front plans and resets a run as the driver process does. The plan
/// seals an overdue run, so it runs on the driver too. An unknown run gets
/// the refusal of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_resets_a_run_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (_, runs) = two_parked(&client, "reset").await;
    let request = json!({
        "reset_to_event_id": 0,
        "reason": "bad deploy",
        "operator_id": "oncall",
    });
    let path = |run: &str, query: &str| format!("/harvest/workflows/{run}/reset{query}");
    for query in ["?dry_run=true", ""] {
        let from_driver = call(&client, &path(&runs[0], query), &request).await;
        assert!(
            [200, 201].contains(&from_driver.0),
            "{query}: {from_driver:?}"
        );
        let from_front = front.call("POST", &path(&runs[1], query), &request);
        let front_mask = ids_in(&from_front, &["new_exec_id"], &runs[1..]);
        let driver_mask = ids_in(&from_driver, &["new_exec_id"], &runs[..1]);
        same_answer(
            (from_front, &front_mask),
            (from_driver, &driver_mask),
            &[],
            query,
        );
    }
    reaches(dir.path(), &runs[1], "TERMINATED").await;
    let unknown = ExecutionId::new().to_string();
    let from_driver = call(&client, &path(&unknown, ""), &request).await;
    let from_front = front.call("POST", &path(&unknown, ""), &request);
    assert_eq!(steady(from_front, &[]), steady(from_driver, &[]));

    let rows = audit_of(&client, autumn_harvest::audit::OP_WORKFLOW_RESET).await;
    assert_eq!(statuses_of(&rows, &runs[1]), [json!("succeeded")]);
    assert_eq!(statuses_of(&rows, &runs[0]), [json!("succeeded")]);
    assert_eq!(statuses_of(&rows, &unknown).len(), 2, "{rows:?}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front forks a run as the driver process does, and writes the audit
/// row of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_forks_a_run_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (ids, runs) = two_parked(&client, "fork").await;
    let request = json!({ "reason": "replay", "operator_id": "oncall" });
    let path = |run: &str| format!("/harvest/workflows/{run}/fork");
    let from_driver = call(&client, &path(&runs[0]), &request).await;
    assert_eq!(from_driver.0, 201, "{from_driver:?}");
    let from_front = front.call("POST", &path(&runs[1]), &request);
    let fields = ["new_exec_id", "workflow_id", "new_workflow_id"];
    let front_mask = ids_in(&from_front, &fields, &[runs[1].clone(), ids[1].clone()]);
    let driver_mask = ids_in(&from_driver, &fields, &[runs[0].clone(), ids[0].clone()]);
    let forked = from_front.1["new_exec_id"].as_str().map(ToOwned::to_owned);
    same_answer(
        (from_front, &front_mask),
        (from_driver, &driver_mask),
        &[],
        "fork",
    );
    reaches(dir.path(), &forked.expect("a forked run"), "RUNNING").await;
    let rows = audit_of(&client, autumn_harvest::audit::OP_WORKFLOW_FORK).await;
    assert_eq!(statuses_of(&rows, &runs[1]), [json!("succeeded")]);
    assert_eq!(statuses_of(&rows, &runs[0]), [json!("succeeded")]);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front reruns a finished run as the driver process does, and writes
/// the audit row of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_reruns_a_run_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (ids, runs) = two_parked(&client, "rerun").await;
    terminate_each(&client, dir.path(), &runs).await;
    let request = json!({ "input": { "again": true } });
    let path = |run: &str| format!("/harvest/workflows/{run}/rerun");
    let from_driver = call(&client, &path(&runs[0]), &request).await;
    assert_eq!(from_driver.0, 201, "{from_driver:?}");
    let from_front = front.call("POST", &path(&runs[1]), &request);
    let fields = ["execution_id"];
    let front_mask = ids_in(&from_front, &fields, &[runs[1].clone(), ids[1].clone()]);
    let driver_mask = ids_in(&from_driver, &fields, &[runs[0].clone(), ids[0].clone()]);
    let rerun = from_front.1["execution_id"].as_str().map(ToOwned::to_owned);
    same_answer(
        (from_front, &front_mask),
        (from_driver, &driver_mask),
        &[],
        "rerun",
    );
    reaches(dir.path(), &rerun.expect("a new run"), "RUNNING").await;
    let rows = audit_of(&client, autumn_harvest::audit::OP_WORKFLOW_RERUN).await;
    assert_eq!(statuses_of(&rows, &runs[1]), [json!("succeeded")]);
    assert_eq!(statuses_of(&rows, &runs[0]), [json!("succeeded")]);
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front patches a DAG schedule as the driver process does: an override
/// and a pause. A bad value gets the `400` of the driver process. Each
/// call writes the audit row of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_patches_a_dag_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (status, body) = call(&client, "/harvest/dags/proc_dag/trigger", &json!({})).await;
    assert_eq!(status, 201, "{body}");
    let volatile = ["updated_at", "created_at", "next_run_at", "last_run_at"];
    let path = "/harvest/dags/proc_dag";
    for patch in [
        json!({ "max_active_runs": 7, "reason": "incident" }),
        json!({ "paused": true }),
        json!({ "schedule_expr": "interval:0" }),
        json!({ "clear_override": true, "paused": false }),
    ] {
        let from_driver = send(&client, "PATCH", path, &patch).await;
        let from_front = front.call("PATCH", path, &patch);
        assert_eq!(
            steady(from_front, &volatile),
            steady(from_driver, &volatile),
            "{patch}"
        );
    }
    let rows = audit_of(&client, autumn_harvest::audit::OP_DAG_PATCH).await;
    let statuses = statuses_of(&rows, "proc_dag");
    assert_eq!(statuses.len(), 8, "{rows:?}");
    for pair in statuses.chunks(2) {
        assert_eq!(pair[0], pair[1], "{rows:?}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front triggers a DAG run as the driver process does, and writes the
/// audit row of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_triggers_a_dag_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let path = "/harvest/dags/proc_dag/trigger";
    let request = json!({ "conf": { "day": "monday" } });
    let from_driver = call(&client, path, &request).await;
    assert_eq!(from_driver.0, 201, "{from_driver:?}");
    let from_front = front.call("POST", path, &request);
    let fields = ["execution_id", "workflow_id"];
    let front_mask = ids_in(&from_front, &fields, &[]);
    let driver_mask = ids_in(&from_driver, &fields, &[]);
    let run = from_front.1["execution_id"].as_str().map(ToOwned::to_owned);
    same_answer(
        (from_front, &front_mask),
        (from_driver, &driver_mask),
        &[],
        "trigger",
    );
    reaches(dir.path(), &run.expect("a DAG run"), "COMPLETED").await;
    let rows = audit_of(&client, autumn_harvest::audit::OP_DAG_TRIGGER).await;
    assert_eq!(
        statuses_of(&rows, "proc_dag"),
        [json!("succeeded"), json!("succeeded")]
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front plans and retries a failed DAG run as the driver process does.
/// The retry writes the audit row of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_retries_a_dag_run_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let mut runs = Vec::new();
    for _ in 0..2 {
        let (status, body) = call(&client, "/harvest/dags/fail_dag/trigger", &json!({})).await;
        assert_eq!(status, 201, "{body}");
        let run = body["execution_id"].as_str().expect("a run").to_owned();
        reaches(dir.path(), &run, "FAILED").await;
        runs.push(run);
    }
    let path = |run: &str| format!("/harvest/dags/fail_dag/runs/{run}/retry");
    let body = |dry_run: bool| {
        json!({
            "from_nodes": ["fail_step"],
            "reason": "the step is back",
            "operator_id": "oncall",
            "dry_run": dry_run,
        })
    };
    for dry_run in [true, false] {
        let from_driver = call(&client, &path(&runs[0]), &body(dry_run)).await;
        assert!(
            [200, 201].contains(&from_driver.0),
            "{dry_run}: {from_driver:?}"
        );
        let from_front = front.call("POST", &path(&runs[1]), &body(dry_run));
        let fields = ["new_run_exec_id"];
        let front_mask = ids_in(&from_front, &fields, &runs[1..]);
        let driver_mask = ids_in(&from_driver, &fields, &runs[..1]);
        same_answer(
            (from_front, &front_mask),
            (from_driver, &driver_mask),
            &[],
            &format!("dry run {dry_run}"),
        );
    }
    let rows = audit_of(&client, autumn_harvest::audit::OP_DAG_RETRY).await;
    assert_eq!(
        statuses_of(&rows, "fail_dag"),
        [json!("succeeded"), json!("succeeded")]
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front erases the payloads of a finished run as the driver process
/// does. A live run gets the `409` of the driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_erases_the_payloads_of_a_run_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (_, live) = two_parked(&client, "erase-live").await;
    let (_, runs) = two_parked(&client, "erase").await;
    terminate_each(&client, dir.path(), &runs).await;
    let request = json!({ "reason": "gdpr request" });
    let path = |run: &str| format!("/harvest/workflows/{run}/erase-payloads");
    for pair in [&live, &runs] {
        let from_driver = call(&client, &path(&pair[0]), &request).await;
        let from_front = front.call("POST", &path(&pair[1]), &request);
        same_answer(
            (from_front, &pair[1..]),
            (from_driver, &pair[..1]),
            &[],
            "erase",
        );
    }
    let rows = audit_of(&client, autumn_harvest::audit::OP_WORKFLOW_ERASE_PAYLOADS).await;
    for pair in [&live, &runs] {
        assert_eq!(statuses_of(&rows, &pair[1]), statuses_of(&rows, &pair[0]));
        assert_eq!(statuses_of(&rows, &pair[1]).len(), 1, "{rows:?}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front sets the triage fields of a run as the driver process does. The
/// audit row of the front names each change, as that of the driver does.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_triages_a_run_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let (_, runs) = two_parked(&client, "triage").await;
    let request = json!({ "owner": "alice", "severity": "high", "note": "look" });
    let path = |run: &str| format!("/harvest/workflows/{run}/triage");
    let from_driver = send(&client, "PATCH", &path(&runs[0]), &request).await;
    assert_eq!(from_driver.0, 200, "{from_driver:?}");
    let from_front = front.call("PATCH", &path(&runs[1]), &request);
    same_answer(
        (from_front, &runs[1..]),
        (from_driver, &runs[..1]),
        &[],
        "triage",
    );
    let rows = audit_of(&client, autumn_harvest::audit::OP_WORKFLOW_ANNOTATE).await;
    let summary = |run: &str| {
        rows.iter()
            .filter(|row| row["target_id"] == run)
            .map(|row| (row["status"].clone(), row["error_summary"].clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(summary(&runs[1]), summary(&runs[0]));
    assert_eq!(summary(&runs[1]).len(), 1, "{rows:?}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front writes an API schedule as the driver process does. The writes
/// are a create, an edit, a pause, a resume, a forced trigger, a dry-run
/// backfill and a delete. Each answer and each audit row is that of the
/// driver process.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_writes_an_api_schedule_as_the_driver_process() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let volatile = [
        "created_at",
        "updated_at",
        "next_run_at",
        "triggered_at",
        "planned_timestamps",
    ];
    let mut ids = Vec::new();
    for (who, workflow) in [("driver", "two_signal_flow"), ("front", "query_flow")] {
        let create = json!({ "workflow_name": workflow, "schedule_expr": "interval:3600" });
        let answer = if who == "driver" {
            call(&client, "/harvest/admin/schedules/workflow", &create).await
        } else {
            front.call("POST", "/harvest/admin/schedules/workflow", &create)
        };
        assert_eq!(answer.0, 201, "{who}: {answer:?}");
        ids.push((
            answer.1["id"].as_str().expect("an id").to_owned(),
            workflow,
            answer,
        ));
    }
    let [
        (driver_id, driver_name, created_by_driver),
        (front_id, front_name, created_by_front),
    ] = <[_; 2]>::try_from(ids).expect("two schedules");
    let driver_mask = [driver_id.clone(), driver_name.to_owned()];
    let front_mask = [front_id.clone(), front_name.to_owned()];
    same_answer(
        (created_by_front, &front_mask),
        (created_by_driver, &driver_mask),
        &volatile,
        "create",
    );
    let steps = [
        ("PATCH", "", json!({ "max_active_runs": 2, "input": 3 })),
        ("POST", "/pause", json!({ "reason": "maintenance" })),
        ("POST", "/trigger", json!({})),
        ("POST", "/trigger?force=true", json!({})),
        ("POST", "/resume", json!({})),
        (
            "POST",
            "/backfill",
            json!({
                "from": "2026-01-01T00:00:00Z",
                "to": "2026-01-01T03:00:00Z",
                "dry_run": true,
            }),
        ),
        ("DELETE", "", Value::Null),
    ];
    for (method, suffix, body) in &steps {
        let at = |id: &str| format!("/harvest/admin/schedules/{id}{suffix}");
        let from_driver = send(&client, method, &at(&driver_id), body).await;
        let from_front = front.call(method, &at(&front_id), body);
        let mut front_ids = ids_in(&from_front, &["execution_id", "workflow_id"], &front_mask);
        let mut driver_ids = ids_in(&from_driver, &["execution_id", "workflow_id"], &driver_mask);
        front_ids.sort_by_key(|id| std::cmp::Reverse(id.len()));
        driver_ids.sort_by_key(|id| std::cmp::Reverse(id.len()));
        same_answer(
            (from_front, &front_ids),
            (from_driver, &driver_ids),
            &volatile,
            &format!("{method} {suffix}"),
        );
    }
    for operation in [
        autumn_harvest::audit::OP_SCHEDULE_CREATE,
        autumn_harvest::audit::OP_SCHEDULE_UPDATE,
        autumn_harvest::audit::OP_SCHEDULE_PAUSE,
        autumn_harvest::audit::OP_SCHEDULE_TRIGGER,
        autumn_harvest::audit::OP_SCHEDULE_RESUME,
        autumn_harvest::audit::OP_SCHEDULE_BACKFILL,
        autumn_harvest::audit::OP_SCHEDULE_DELETE,
    ] {
        let rows = audit_of(&client, operation).await;
        let of = |id: &str, name: &str| {
            let mut statuses = statuses_of(&rows, id);
            statuses.extend(statuses_of(&rows, name));
            statuses
        };
        let from_front = of(&front_id, front_name);
        assert!(!from_front.is_empty(), "{operation}: {rows:?}");
        assert_eq!(from_front, of(&driver_id, driver_name), "{operation}");
    }
    fleet_of(&client).database_fleet().close_all().await;
}

/// The status and the `uncovered` list of the `worker_coverage` check of a
/// preflight body.
fn coverage_of(body: &Value) -> (Value, Value) {
    body["checks"]
        .as_array()
        .and_then(|checks| {
            checks
                .iter()
                .find(|check| check["name"] == "worker_coverage")
        })
        .map_or((Value::Null, Value::Null), |check| {
            (
                check["status"].clone(),
                check["details"]["uncovered"].clone(),
            )
        })
}

/// A preflight credits a queue only to a live process that serves it, as
/// a Postgres preflight reads the worker rows. The driver serves only
/// `default`, so `remote` is uncovered on the driver and on a front. A
/// sibling that serves `remote` through the task market covers it.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_preflight_credits_the_queues_that_live_processes_serve() {
    let dir = tempfile::tempdir().unwrap();
    let knobs = Knobs {
        beat_ms: Some(200),
        queues: Some(vec!["default".to_owned()]),
        sessions: false,
        build_id: None,
        connector: false,
        labels: Vec::new(),
        cost_flag: None,
    };
    let client = boot_knobs(dir.path(), false, &knobs);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let path = "/harvest/admin/preflight";
    let settled = |front: &mut Sibling, want: &str| {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let answer = front.call("GET", path, &Value::Null);
            if coverage_of(&answer.1).0 == want || Instant::now() >= deadline {
                return answer;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
    };

    let (_, from_driver) = driver_get(&client, path).await;
    assert_eq!(
        coverage_of(&from_driver),
        (json!("fail"), json!(["remote"])),
        "{from_driver}"
    );
    let (_, from_front) = settled(&mut front, "fail");
    assert_eq!(
        coverage_of(&from_front),
        (json!("fail"), json!(["remote"])),
        "{from_front}"
    );

    let _serving = Sibling::spawn_with(dir.path(), "drive", &[], &serving("200", "0"));
    let (_, from_front) = settled(&mut front, "pass");
    assert_eq!(
        coverage_of(&from_front),
        (json!("pass"), json!([])),
        "{from_front}"
    );
    eventually(
        Duration::from_secs(15),
        "the driver credits the sibling",
        || {
            worker_queue_rows(dir.path()).iter().any(|queues| {
                queues
                    .as_array()
                    .is_some_and(|q| q.contains(&json!("remote")))
            })
        },
    )
    .await;
    let (_, from_driver) = driver_get(&client, path).await;
    assert_eq!(
        coverage_of(&from_driver),
        (json!("pass"), json!([])),
        "{from_driver}"
    );
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Observability of remote work ─────────────────────────────────────────────

/// The scaling signal of `queue` on the driver process, or `Null` when the
/// route names no such queue.
async fn scaling_of(client: &TestClient, queue: &str) -> Value {
    let (status, body) = driver_get(client, "/harvest/admin/queues/scaling").await;
    assert_eq!(status, 200, "{body}");
    body.as_array()
        .expect("a list of signals")
        .iter()
        .find(|signal| signal["queue"] == queue)
        .cloned()
        .unwrap_or(Value::Null)
}

/// Read the scaling signal of `queue` until `done` holds, and return the
/// last one.
async fn scaling_until(client: &TestClient, queue: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let signal = scaling_of(client, queue).await;
        if done(&signal) || Instant::now() >= deadline {
            return signal;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The diagnosis of `exec` on the driver process.
async fn diagnosis_of(client: &TestClient, exec: &str) -> Value {
    let (status, body) = driver_get(client, &format!("/harvest/workflows/{exec}/diagnose")).await;
    assert_eq!(status, 200, "{body}");
    body
}

/// A task that the market got and no process claimed is backlog, as a
/// Postgres `PENDING` row is. Once a serving process claims it and runs
/// its body, it is in flight once, and the backlog is empty. Twin of
/// `scaling_api_tests::single_shard_scaling_signals_endpoint_correctly_categorizes_tasks_and_workers`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unclaimed_remote_task_is_backlog_in_scaling_and_a_claimed_one_counts_once() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let (_exec, _file) = start_driven(&client, "remote_flow", 2, "scale", Value::Null).await;
    published(dir.path(), "pid_step").await;

    let unclaimed = scaling_of(&client, REMOTE).await;
    assert_eq!(unclaimed["backlog"], 1, "{unclaimed}");
    assert_eq!(unclaimed["in_flight"], 0, "{unclaimed}");

    // The sibling claims the published task while it boots, so its body
    // can start before the ready line. The poll waits for the claim.
    let _sibling = Sibling::spawn_with(dir.path(), "drive", &[], &serving("1000", "600000"));
    let claimed = scaling_until(&client, REMOTE, |signal| {
        signal["in_flight"] == 1 && signal["active_workers"] == 1
    })
    .await;
    assert_eq!(claimed["backlog"], 0, "{claimed}");
    assert_eq!(claimed["in_flight"], 1, "{claimed}");
    assert_eq!(claimed["active_workers"], 1, "{claimed}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A task that the market got and no process serves is pending demand of
/// its queue, and the report names the queue uncovered. Twin of
/// `queue_coverage_integration::queue_with_no_workers_is_reported_uncovered`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unclaimed_remote_task_is_pending_demand_in_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let (exec, _file) = start_driven(&client, "remote_flow", 1, "demand", Value::Null).await;
    published(dir.path(), "pid_step").await;

    let (status, report) =
        driver_get(&client, "/harvest/admin/queue-coverage?queue_name=remote").await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["uncovered"], true, "{report}");
    assert_eq!(report["total_uncovered_queues"], 1, "{report}");
    let item = report["items"]
        .as_array()
        .expect("items")
        .iter()
        .find(|item| item["queue_name"] == REMOTE)
        .cloned()
        .unwrap_or_else(|| panic!("the remote queue is uncovered: {report}"));
    assert_eq!(item["pending_count"], 1, "{report}");
    assert_eq!(item["sample_execution_ids"], json!([exec]), "{report}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A task that the market got and no process serves has no live worker,
/// though the driver of its file runs. The report names its queue. Twin
/// of `stall_diagnosis_integration::ac3_pending_activity_with_no_live_worker_is_stalled_and_names_the_queue`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unclaimed_remote_activity_with_no_serving_worker_diagnoses_no_worker() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let (exec, _file) = start_driven(&client, "remote_flow", 3, "noworker", Value::Null).await;
    published(dir.path(), "pid_step").await;

    let body = diagnosis_of(&client, &exec).await;
    assert_eq!(body["blocked_on"]["type"], "activity_no_worker", "{body}");
    assert_eq!(body["blocked_on"]["queue"], REMOTE, "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A serving process claims a task and dies while its body runs. The
/// claim has no live holder, so the run is stalled with no live worker,
/// though the driver of its file runs. Twin of
/// `stall_diagnosis_integration::held_activity_whose_claimant_is_gone_reports_no_worker`.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_activity_of_a_dead_claimant_diagnoses_orphaned() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot_knobs(dir.path(), false, &watching());
    drive_every_slot(&client).await;
    let mut doomed = Sibling::spawn_with(dir.path(), "drive", &[], &serving("200", "600000"));
    let (exec, _file) = start_driven(&client, "remote_flow", 0, "orphan", Value::Null).await;
    doomed.wait_for("PROBE:BODY", Duration::from_secs(30));
    let live = diagnosis_of(&client, &exec).await;
    assert_eq!(live["health"], "healthy", "{live}");
    doomed.kill();

    let deadline = Instant::now() + Duration::from_secs(30);
    let body = loop {
        let body = diagnosis_of(&client, &exec).await;
        if body["health"] != "healthy" || Instant::now() >= deadline {
            break body;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(body["blocked_on"]["type"], "activity_no_worker", "{body}");
    assert_eq!(body["blocked_on"]["queue"], REMOTE, "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// A run of a queue that no process serves publishes its decision to the
/// market, and no process claims it. The report names the workflow queue
/// with no worker, though the driver of the file runs and registers the
/// type. Twin of
/// `stall_diagnosis_integration::claimed_workflow_task_on_a_dead_queue_reports_workflow_no_worker`.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_decided_run_with_no_decider_diagnoses_workflow_no_worker() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let slot = fleet_slot_shards(N).unwrap()[1];
    let response = client
        .post("/harvest/workflows/tail_flow/start")
        .json(&json!({
            "workflow_id": id_on("tail_flow", slot, "nodecider"),
            "input": null,
            "queue": "slow",
        }))
        .send()
        .await;
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    assert_eq!(response.status.as_u16(), 201, "{body}");
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    eventually(Duration::from_secs(30), "a published decision", || {
        decision_rows(dir.path(), "PENDING") == 1
    })
    .await;

    let body = diagnosis_of(&client, &exec).await;
    assert_eq!(body["blocked_on"]["type"], "workflow_no_worker", "{body}");
    assert_eq!(body["blocked_on"]["queue"], "slow", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// The codec rotation report reads a slot file that a sibling process
/// drives. This process holds a front handle for that file, so the read
/// goes through the read-only connection, not through a driver.
#[tokio::test(flavor = "multi_thread")]
async fn the_codec_rotation_report_reads_a_slot_file_that_a_sibling_drives() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let theirs = fleet_slot_shards(N).unwrap()[2];
    let mut sibling = Sibling::spawn(dir.path(), "drive", &[theirs]);
    let (status, body) = sibling.call(
        "POST",
        "/harvest/workflows/park_flow/start",
        &json!({ "workflow_id": id_on("park_flow", theirs, "codec"), "input": null }),
    );
    assert_eq!(status, 201, "{body}");

    let response = client.get("/harvest/admin/codec/rotation").send().await;
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    assert_eq!(response.status.as_u16(), 200, "{body}");
    let unavailable = body["unavailable_shards"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert!(unavailable.is_empty(), "{body}");
    assert_ne!(body["status"], "partial", "{body}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// The diagnosis of `exec` until `done` holds, or the last one after 30 s.
async fn diagnosis_until(client: &TestClient, exec: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let body = diagnosis_of(client, exec).await;
        if done(&body) || Instant::now() >= deadline {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A remote task pinned to the build `v1` waits while the one serving
/// process runs `v2`. That process serves the queue, but its build may not
/// claim the task, so the run has no live worker. A compat pair from `v2`
/// to `v1` then counts as cover, and the run is healthy again. Twin of
/// `stall_diagnosis_integration::task_requiring_an_absent_build_reports_no_worker_despite_queue_coverage`
/// and `declared_build_compatibility_counts_as_coverage`.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_activity_pinned_to_an_absent_build_diagnoses_no_worker() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot_knobs(dir.path(), false, &build_v1());
    pin_default_to_v1(&client).await;
    drive_every_slot(&client).await;
    let newer = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[
            (QUEUES_VAR, "default,remote"),
            (BEAT_VAR, "1000"),
            (SLEEP_VAR, "600000"),
            (BUILD_VAR, "v2"),
        ],
    );
    let (exec, file) = start_driven(&client, "remote_flow", 0, "absent", Value::Null).await;
    published(dir.path(), "pid_step").await;
    stays_waiting(&file, &exec, Duration::from_secs(2)).await;
    ran_no_body(&newer, "PROBE:BODY");

    let body = diagnosis_of(&client, &exec).await;
    assert_eq!(body["blocked_on"]["type"], "activity_no_worker", "{body}");
    assert_eq!(body["blocked_on"]["queue"], REMOTE, "{body}");
    assert_eq!(body["health"], "stalled", "{body}");

    let added = call(
        &client,
        "/harvest/admin/build-routing/compat",
        &json!({ "build_id": "v2", "compatible_with": "v1" }),
    )
    .await;
    assert!(added.0 < 300, "{added:?}");
    let body = diagnosis_until(&client, &exec, |body| body["health"] == "healthy").await;
    assert_eq!(body["health"], "healthy", "{body}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// The decision of a run pinned to the build `new` waits in the market.
/// The driver runs `old`. It serves the queue and registers the type, but
/// its build may not claim the decision, so the run has no live worker.
/// Twin of the build half of
/// `stall_diagnosis_integration::claimed_workflow_task_on_a_dead_queue_reports_workflow_no_worker`.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_decision_pinned_to_an_absent_build_diagnoses_workflow_no_worker() {
    let dir = tempfile::tempdir().unwrap();
    let knobs = Knobs {
        build_id: Some("old".to_owned()),
        ..Knobs::default()
    };
    let client = boot_knobs(dir.path(), false, &knobs);
    let pinned = call(
        &client,
        "/harvest/admin/build-routing/policies",
        &json!({ "queue_name": "default", "build_id": "new" }),
    )
    .await;
    assert_eq!(pinned.0, 200, "{pinned:?}");
    let slot = fleet_slot_shards(N).unwrap()[1];
    let exec = start_with(
        &client,
        "mixed_built_flow",
        &id_on("mixed_built_flow", slot, "absent"),
        Value::Null,
    )
    .await;
    eventually(Duration::from_secs(30), "a published decision", || {
        decision_rows(dir.path(), "PENDING") == 1
    })
    .await;

    let body = diagnosis_of(&client, &exec).await;
    assert_eq!(body["blocked_on"]["type"], "workflow_no_worker", "{body}");
    assert_eq!(body["blocked_on"]["queue"], "default", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
    fleet_of(&client).database_fleet().close_all().await;
}

/// The worker detail of a serving process lists the market row that it
/// claimed, as a Postgres worker lists each row that it claimed. The task
/// runs on a file that the serving process does not drive, so only the
/// market names it.
#[tokio::test(flavor = "multi_thread")]
async fn the_worker_detail_of_a_serving_process_lists_its_market_claim() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let server = Sibling::spawn_with(dir.path(), "drive", &[], &serving("200", "600000"));
    let (_exec, _file) = start_driven(&client, "remote_flow", 0, "detail", Value::Null).await;
    server.wait_for("PROBE:BODY", Duration::from_secs(30));
    let (claimant, task_id): (String, String) = {
        let conn = rusqlite::Connection::open(dir.path().join("control.db")).expect("control");
        conn.query_row(
            "SELECT claimant, task_id FROM harvest_fleet_tasks \
             WHERE kind = 'activity' AND state = 'RUNNING'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .expect("a claimed market row")
    };

    let (status, detail) = driver_get(&client, &format!("/harvest/workers/{claimant}")).await;
    assert_eq!(status, 200, "{detail}");
    assert_eq!(detail["active_task_ids"], json!([task_id]), "{detail}");
    fleet_of(&client).database_fleet().close_all().await;
}

// ── Replicas: what one process sees of its peers ────────────────────────────

/// Add the live registry row of a peer process that serves `queues` on the
/// build `build`. No process runs behind it, so it claims nothing. Its row
/// names no handler, so it counts for each type.
fn seed_peer(dir: &Path, worker_id: &str, queues: &[&str], build: &str) {
    let conn = rusqlite::Connection::open(dir.join("control.db")).expect("the control database");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn.execute(
        "INSERT INTO harvest_fleet_workers \
         (worker_id, started_at, last_heartbeat_at, queues, shard_assignments, \
          max_concurrency, in_flight_count, host, version, status, build_id, labels, \
          max_concurrent_sessions, in_use_sessions, owner, pid, beat) \
         VALUES (?1, ?2, ?2, ?3, '[]', 4, 0, 'elsewhere', '0.0.0', 'Active', ?4, '{}', \
          0, 0, 'elsewhere', 1, 1)",
        rusqlite::params![
            worker_id,
            jiff::Timestamp::now().as_millisecond(),
            json!(queues).to_string(),
            build
        ],
    )
    .expect("seed a peer row");
}

/// The breaker of the driver is forced open. A peer process also serves
/// the queue of the remote task, and its breaker is out of sight. So the
/// forced breaker is no block of the task. Twin of
/// `stall_diagnosis_integration::open_circuit_is_not_reported_when_a_peer_replica_could_also_dispatch`.
#[tokio::test(flavor = "multi_thread")]
async fn a_forced_breaker_of_the_driver_is_no_block_while_a_peer_serves_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    drive_every_slot(&client).await;
    let forced = call(
        &client,
        "/harvest/admin/circuits/remote_breaker_step/force-open",
        &Value::Null,
    )
    .await;
    assert_eq!(forced.0, 200, "{forced:?}");
    seed_peer(dir.path(), "worker-peer-replica", &[REMOTE], "");
    let (exec, _file) =
        start_driven(&client, "remote_breaker_flow", 0, "peer-breaker", json!(3)).await;
    published(dir.path(), "remote_breaker_step").await;

    let body = diagnosis_of(&client, &exec).await;
    assert_ne!(
        body["blocked_on"]["type"], "activity_circuit_open",
        "{body}"
    );
    assert_ne!(body["health"], "stalled", "{body}");
    let reasons = body["contributing_reason_codes"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert!(
        !reasons.iter().any(|code| code == "circuit_open"),
        "no reason code claims a block that the verdict declined: {body}"
    );
    fleet_of(&client).database_fleet().close_all().await;
}

/// A front runs no worker, so it drives no breaker. A breaker that holds a
/// run on the driver is the answer of the driver, not of the front. Twin
/// of `stall_diagnosis_integration::open_circuit_is_not_reported_by_an_api_replica_with_no_local_worker`.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_reads_no_breaker_as_the_block_of_a_run() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let mut front = Sibling::spawn(dir.path(), "front", &[]);
    let forced = call(
        &client,
        "/harvest/admin/circuits/front_breaker_step/force-open",
        &Value::Null,
    )
    .await;
    assert_eq!(forced.0, 200, "{forced:?}");
    let target = fleet_slot_shards(N).unwrap()[2];
    let id = id_on("front_breaker_flow", target, "api-replica");
    let exec = start_with(&client, "front_breaker_flow", &id, json!(5)).await;
    let path = slot_file(&client, target);
    eventually(Duration::from_secs(15), "a breaker deferral", || {
        deferred_in(&path, &exec)
    })
    .await;

    let from_driver = diagnosis_of(&client, &exec).await;
    assert_eq!(
        from_driver["blocked_on"]["type"], "activity_circuit_open",
        "{from_driver}"
    );
    let path = format!("/harvest/workflows/{exec}/diagnose");
    let (status, from_front) = front.call("GET", &path, &Value::Null);
    assert_eq!(status, 200, "{from_front}");
    assert_ne!(
        from_front["blocked_on"]["type"], "activity_circuit_open",
        "a front breaker gates no dispatch: {from_front}"
    );
    fleet_of(&client).database_fleet().close_all().await;
}

#[path = "sqlite_plugin_processes/tenant_triggers.rs"]
mod tenant_triggers;

#[path = "sqlite_plugin_processes/change_stream_parity.rs"]
mod change_stream_parity;

#[path = "support/wire_contract.rs"]
mod wire_contract;

#[path = "support/change_stream.rs"]
mod change_stream;
