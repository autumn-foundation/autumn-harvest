//! The operator override of the `max_concurrent` cap of an activity type on
//! the `SQLite` backend.
//!
//! These tests mirror `activity_cap_override_db_tests.rs` in the core crate.
//! The control file holds the override. Each schedule stores the effective
//! cap on its task row, and each claim compares the running count of the
//! key to that stored cap. A rewrite sets the stored cap of the live rows.
//!
//! A drive runs one task at a time. So a test holds a slot of a key with a
//! raw `RUNNING` row of another run, as a task of another worker holds one.
//! A test frees the slot when it marks that row `DONE`. Each history here
//! replays on the core `WorkflowReplayer`.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::activity_defaults::{
    ActivityDefaultChange, ActivityDefaultFields, ActivityDefaultOverride, ActivityDefaultPatch,
    CapRewrite,
};
use autumn_harvest::info::{ActivityInfo, WorkflowHandlerFn, WorkflowInfo};
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::run_defaults::RunDefaultsCache;
use autumn_harvest::{ActivityContext, ExecutionId, WorkflowContext};
use autumn_harvest_sqlite::{RunState, SqliteAuthStore, SqliteError, SqliteRuntime, run_defaults};
use rusqlite::Connection;
use serde_json::{Value, json};
use tempfile::TempDir;
use uuid::Uuid;

use super::dispatch_support::{TestClock, assert_replays, assert_waiting, task_column};

type BoxFut<'a> = Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>>;

/// The cap that code declares in each test.
const CODE_CAP: u32 = 3;

/// The capped activity of most tests.
const STEP: &str = "aco_step";
/// The workflow that calls each activity of its input in order.
const CALL_WF: &str = "aco_call_wf";
/// The workflow that schedules [`FAN_OUT`] steps at once.
const FAN_WF: &str = "aco_fan_wf";
/// The tasks of one fan-out run.
const FAN_OUT: usize = 6;

fn unused_handler(_ctx: &ActivityContext, input: Value) -> BoxFut<'_> {
    Box::pin(async move { Ok(input) })
}

/// A code policy with one retry after one second and no jitter.
const fn code_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 3,
        initial_interval: Duration::from_secs(1),
        backoff_coefficient: 1.0,
        max_interval: Duration::from_secs(1),
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
}

fn step_info(name: &'static str, cap: Option<u32>, key: Option<&'static str>) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "activity_cap_override",
        default_retry_policy: Some(code_policy()),
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: cap,
        concurrency_key: key,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler: unused_handler,
        input_schema: None,
        output_schema: None,
    }
}

fn wf_info(name: &'static str, handler: WorkflowHandlerFn) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "activity_cap_override",
        handler,
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    }
}

/// Call each activity that `input["activities"]` names, in order, with
/// `input["arg"]`.
fn call_wf(ctx: &WorkflowContext, input: Value) -> BoxFut<'_> {
    Box::pin(async move {
        let names: Vec<String> =
            serde_json::from_value(input["activities"].clone()).map_err(|e| e.to_string())?;
        for name in names {
            ctx.execute_activity_raw(&name, input["arg"].clone(), "default")
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(json!("done"))
    })
}

/// Schedule [`FAN_OUT`] steps at once.
fn fan_wf(ctx: &WorkflowContext, _input: Value) -> BoxFut<'_> {
    Box::pin(async move {
        let steps = (0..FAN_OUT)
            .map(|i| (STEP.to_string(), json!({"i": i}), "default".to_string()))
            .collect();
        ctx.execute_activity_fan_out_raw(steps)
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!("done"))
    })
}

/// The input of a run of [`call_wf`] that calls `names` with `arg`.
fn calls(names: &[&str], arg: &Value) -> Value {
    json!({"activities": names, "arg": arg})
}

const fn cap_patch(cap: Option<u32>) -> ActivityDefaultPatch {
    ActivityDefaultPatch {
        max_concurrent: Some(cap),
        ..empty_patch()
    }
}

const fn empty_patch() -> ActivityDefaultPatch {
    ActivityDefaultPatch {
        retry: autumn_harvest::workflow_retry::RetryLimitsPatch {
            max_attempts: None,
            initial_interval: None,
            max_interval: None,
        },
        start_to_close: None,
        heartbeat_timeout: None,
        schedule_to_start: None,
        schedule_to_close: None,
        max_concurrent: None,
    }
}

/// Apply one change in one writer turn of a store on `path`.
fn change(
    path: &Path,
    name: &str,
    edit: ActivityDefaultPatch,
    clear: bool,
) -> Result<Option<ActivityDefaultOverride>, SqliteError> {
    let change = ActivityDefaultChange {
        activity_name: name,
        patch: edit,
        clear,
        actor: "ops",
        reason: Some("protect the downstream"),
    };
    SqliteAuthStore::open(path)
        .expect("open the store")
        .write_tx(|conn| run_defaults::write_activity(conn, &change))
}

/// Store a change and write it through to `cache`, as a route does.
fn apply(
    path: &Path,
    cache: &RunDefaultsCache,
    name: &str,
    edit: ActivityDefaultPatch,
    clear: bool,
) {
    let stored = change(path, name, edit, clear).expect("store the override");
    cache.write_through_activity(name, stored.map(|row| row.fields).unwrap_or_default());
}

/// A second connection on `path` that waits for the writer.
fn connect(path: &Path) -> Connection {
    let conn = Connection::open(path).expect("open");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// Run the rewrite on `path`, which holds the override too.
fn rewrite(path: &Path, name: &str, cap: u32) -> CapRewrite {
    run_defaults::set_live_activity_caps(&connect(path), None, name, CODE_CAP, cap)
        .expect("rewrite")
}

/// Insert a task row of `name` for a run of another worker, with its key
/// and `cap`. Returns its id.
fn raw_task(path: &Path, name: &str, state: &str, cap: u32) -> String {
    raw_task_on(&connect(path), name, state, "default", cap)
}

fn raw_task_on(conn: &Connection, name: &str, state: &str, queue: &str, cap: u32) -> String {
    let id = Uuid::new_v4().to_string();
    conn.execute(
        "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, queue, \
         state, attempt, run_at, seq, scheduled_at, concurrency_key, concurrency_cap) \
         VALUES (?1, ?2, ?3, ?4, 'null', ?5, ?6, 0, 0, \
                 (SELECT COALESCE(MAX(seq), 0) + 1 FROM harvest_tasks), 0, ?4, ?7)",
        rusqlite::params![
            id,
            Uuid::new_v4().to_string(),
            Uuid::new_v4().to_string(),
            name,
            queue,
            state,
            cap
        ],
    )
    .expect("insert a task row");
    id
}

/// Move the raw row `id` to `state`.
fn set_state(path: &Path, id: &str, state: &str) {
    connect(path)
        .execute(
            "UPDATE harvest_tasks SET state = ?2 WHERE task_id = ?1",
            rusqlite::params![id, state],
        )
        .expect("update the row");
}

/// The stored cap of each row of `ids`.
fn caps(path: &Path, ids: &[&str]) -> Vec<Option<i64>> {
    let conn = connect(path);
    ids.iter()
        .map(|id| {
            conn.query_row(
                "SELECT concurrency_cap FROM harvest_tasks WHERE task_id = ?1",
                [id],
                |row| row.get(0),
            )
            .expect("a row")
        })
        .collect()
}

/// The stored key and cap of each task of `exec`, in `seq` order.
fn run_keys(path: &Path, exec: ExecutionId) -> Vec<(Option<String>, Option<String>)> {
    task_column(path, exec, "concurrency_key")
        .into_iter()
        .zip(task_column(path, exec, "concurrency_cap"))
        .collect()
}

/// The stored cap of each task of `exec`, in `seq` order.
fn run_caps(path: &Path, exec: ExecutionId) -> Vec<Option<String>> {
    task_column(path, exec, "concurrency_cap")
}

#[track_caller]
fn assert_done(state: &RunState, why: &str) {
    assert!(
        matches!(state, RunState::Completed(v) if v == &json!("done")),
        "{why}: {state:?}"
    );
}

/// A runtime on a file, with the two workflows of these tests.
struct Fixture {
    _dir: TempDir,
    path: PathBuf,
    rt: SqliteRuntime,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("cap.harvest.db");
        let mut rt = SqliteRuntime::open(&path).expect("open");
        rt.register_workflow(&wf_info(CALL_WF, call_wf));
        rt.register_workflow(&wf_info(FAN_WF, fan_wf));
        Self {
            _dir: dir,
            path,
            rt,
        }
    }

    fn cache(&self) -> Arc<RunDefaultsCache> {
        Arc::clone(self.rt.run_defaults())
    }

    fn set_cap(&self, name: &str, cap: Option<u32>) {
        apply(
            &self.path,
            self.rt.run_defaults(),
            name,
            cap_patch(cap),
            false,
        );
    }

    fn clear(&self, name: &str) {
        apply(
            &self.path,
            self.rt.run_defaults(),
            name,
            empty_patch(),
            true,
        );
    }

    fn start(&mut self, input: Value) -> ExecutionId {
        self.rt.start_workflow(CALL_WF, input).expect("start")
    }

    async fn drive(&mut self, exec: ExecutionId) -> RunState {
        self.rt.run_until_blocked(exec).await.expect("drive")
    }

    /// Check that the history of `exec` replays on the core engine.
    ///
    /// It reads the history at once, so the future holds no runtime.
    fn assert_replays(
        &self,
        exec: ExecutionId,
        name: &'static str,
        handler: WorkflowHandlerFn,
    ) -> impl Future<Output = ()> + Send + use<> {
        let history = self.rt.load_history(exec).expect("history");
        async move { assert_replays(name, handler, history).await }
    }
}

// ── The store ───────────────────────────────────────────────────────────────

#[test]
fn a_cap_round_trips_and_keeps_the_other_fields() {
    let f = Fixture::new();
    let name = "aco_store";

    let both = ActivityDefaultPatch {
        start_to_close: Some(Some(Duration::from_secs(90))),
        ..cap_patch(Some(2))
    };
    let stored = change(&f.path, name, both, false)
        .expect("set")
        .expect("a row");
    assert_eq!(stored.fields.max_concurrent, Some(2));
    assert_eq!(stored.fields.start_to_close, Some(Duration::from_secs(90)));
    assert!(
        run_defaults::load_activity_rows(&connect(&f.path))
            .expect("load")
            .iter()
            .any(|row| row.activity_name == name && row.fields.max_concurrent == Some(2))
    );

    let kept = change(&f.path, name, cap_patch(None), false)
        .expect("clear the cap")
        .expect("the timeout keeps the row");
    assert_eq!(kept.fields.max_concurrent, None);
    assert_eq!(kept.fields.start_to_close, Some(Duration::from_secs(90)));

    let only_cap = "aco_only";
    let stored = change(&f.path, only_cap, cap_patch(Some(1)), false)
        .expect("set")
        .expect("a cap alone is a row");
    assert_eq!(
        stored.fields,
        ActivityDefaultFields {
            max_concurrent: Some(1),
            ..ActivityDefaultFields::default()
        }
    );
    assert!(
        change(&f.path, only_cap, cap_patch(None), false)
            .expect("clear")
            .is_none(),
        "a row that sets no field is deleted"
    );
    assert!(
        run_defaults::get_activity_row(&connect(&f.path), only_cap)
            .expect("get")
            .is_none()
    );
}

#[test]
fn the_write_and_the_table_refuse_a_zero_cap() {
    let f = Fixture::new();
    let name = "aco_zero";

    let refused = change(&f.path, name, cap_patch(Some(0)), false).expect_err("zero");
    assert!(
        matches!(refused, SqliteError::InvalidActivityDefault(_)),
        "{refused}"
    );
    assert!(refused.to_string().contains("max_concurrent"), "{refused}");

    let error = connect(&f.path)
        .execute(
            "INSERT INTO harvest_activity_default_overrides \
             (activity_name, max_concurrent, updated_by, created_at_us, updated_at_us) \
             VALUES (?1, 0, 'ops', 0, 0)",
            [name],
        )
        .expect_err("the table refuses zero");
    assert!(
        error.to_string().contains("CHECK constraint failed"),
        "{error}"
    );

    connect(&f.path)
        .execute(
            "INSERT INTO harvest_activity_default_overrides \
             (activity_name, max_concurrent, updated_by, created_at_us, updated_at_us) \
             VALUES (?1, 2147483647, 'ops', 0, 0)",
            [name],
        )
        .expect("a cap alone passes the row check");
    let stored = run_defaults::get_activity_row(&connect(&f.path), name)
        .expect("the bound decodes")
        .expect("a row");
    assert_eq!(stored.fields.max_concurrent, Some(2_147_483_647));
}

// ── The rewrite and each acceptance criterion, at the claim ─────────────────

/// What the step body does when its input asks it to change the cap.
#[derive(Default)]
struct InBody {
    /// The result of the rewrite that the body ran.
    rewrite: Mutex<Option<CapRewrite>>,
}

/// Register [`STEP`] with a body that lowers the cap to `input["lower"]`
/// while its own task runs, and fails once when `input["fail_once"]` is set.
fn register_changing_step(f: &mut Fixture) -> Arc<InBody> {
    let seen = Arc::new(InBody::default());
    let path = f.path.clone();
    let cache = f.cache();
    let record = Arc::clone(&seen);
    let failed = Arc::new(AtomicBool::new(false));
    f.rt.register_activity_with_body(&step_info(STEP, Some(CODE_CAP), None), move |input| {
        if let Some(cap) = input["lower"].as_u64() {
            let mut done = record.rewrite.lock().expect("lock");
            if done.is_none() {
                let cap = u32::try_from(cap).expect("a cap");
                apply(&path, &cache, STEP, cap_patch(Some(cap)), false);
                *done = Some(rewrite(&path, STEP, cap));
            }
        }
        if input["fail_once"] == json!(true) && !failed.swap(true, Ordering::SeqCst) {
            return Err("transient".to_string());
        }
        Ok(input)
    });
    seen
}

/// AC1 and AC2.
///
/// Two tasks of other runs hold two slots under the code cap of 3, and a
/// third waits. A task of this run takes the third slot. Its body drops the
/// cap to 1 while it runs. The task in flight runs on and completes. The
/// next task waits while one slot is held, and runs when none is.
#[tokio::test]
async fn a_lower_cap_holds_for_each_claim_and_a_task_in_flight_runs_on() {
    let mut f = Fixture::new();
    let seen = register_changing_step(&mut f);
    let held = [
        raw_task(&f.path, STEP, "RUNNING", CODE_CAP),
        raw_task(&f.path, STEP, "RUNNING", CODE_CAP),
    ];
    let waiting = raw_task(&f.path, STEP, "PENDING", CODE_CAP);

    let changer = f.start(calls(&[STEP], &json!({"lower": 1})));
    assert_done(&f.drive(changer).await, "AC2: the task in flight completes");
    assert_eq!(
        *seen.rewrite.lock().expect("lock"),
        Some(CapRewrite {
            rewritten: 4,
            unresolved: 0,
            superseded: false
        }),
        "the pending and the running rows take the new cap"
    );
    assert_eq!(run_caps(&f.path, changer), [Some("1".to_owned())]);
    assert_eq!(
        task_column(&f.path, changer, "attempt"),
        [Some("0".to_owned())]
    );
    assert_eq!(
        caps(&f.path, &[&held[0], &held[1], &waiting]),
        vec![Some(1); 3]
    );

    // AC1: one slot is held and the cap is 1, so no claim admits a task.
    let next = f.start(calls(&[STEP], &json!({})));
    assert_waiting(&f.drive(next).await, "a task waits under the lower cap");
    set_state(&f.path, &held[0], "DONE");
    assert_waiting(
        &f.drive(next).await,
        "the code cap of 3 would admit it, the cap of 1 does not",
    );
    set_state(&f.path, &held[1], "DONE");
    assert_done(&f.drive(next).await, "a free slot admits one task");
    assert_eq!(run_caps(&f.path, next), [Some("1".to_owned())]);

    f.assert_replays(changer, CALL_WF, call_wf).await;
    f.assert_replays(next, CALL_WF, call_wf).await;
}

/// A retry sets its row back to `PENDING` with its stored cap. The rewrite
/// covers a running row, so its retry waits under the new cap too.
#[tokio::test]
async fn a_retry_of_a_task_in_flight_waits_under_the_new_cap() {
    let mut f = Fixture::new();
    let clock = TestClock::install(&mut f.rt, 1_700_000_000_000);
    let seen = register_changing_step(&mut f);
    let other = raw_task(&f.path, STEP, "RUNNING", CODE_CAP);

    let exec = f.start(calls(&[STEP], &json!({"lower": 1, "fail_once": true})));
    assert_waiting(&f.drive(exec).await, "the retry waits for its backoff");
    assert_eq!(
        seen.rewrite.lock().expect("lock").map(|r| r.rewritten),
        Some(2)
    );
    assert_eq!(
        task_column(&f.path, exec, "state"),
        [Some("PENDING".to_owned())]
    );
    assert_eq!(run_caps(&f.path, exec), [Some("1".to_owned())]);

    clock.advance(2_000);
    assert_waiting(&f.drive(exec).await, "the retry waits while one task runs");
    assert_eq!(
        task_column(&f.path, exec, "state"),
        [Some("PENDING".to_owned())]
    );
    assert_eq!(
        task_column(&f.path, exec, "attempt"),
        [Some("1".to_owned())]
    );

    set_state(&f.path, &other, "DONE");
    assert_done(&f.drive(exec).await, "the free slot takes the retry");
    f.assert_replays(exec, CALL_WF, call_wf).await;
}

/// AC3: a clear restores the code cap. The claims admit three tasks again.
#[tokio::test]
async fn a_clear_restores_the_code_cap() {
    let mut f = Fixture::new();
    f.rt.register_activity_with_body(&step_info(STEP, Some(CODE_CAP), None), Ok);
    f.set_cap(STEP, Some(1));
    let held = [
        raw_task(&f.path, STEP, "RUNNING", 1),
        raw_task(&f.path, STEP, "RUNNING", 1),
    ];
    let mut runs = Vec::new();
    for _ in 0..2 {
        let exec = f.start(calls(&[STEP], &json!({})));
        assert_waiting(&f.drive(exec).await, "the cap of 1 holds");
        runs.push(exec);
    }

    f.clear(STEP);
    let done = rewrite(&f.path, STEP, CODE_CAP);
    assert_eq!(done.rewritten, 4, "the held rows and the waiting rows");
    assert!(!done.superseded);
    for exec in &runs {
        assert_eq!(run_caps(&f.path, *exec), [Some("3".to_owned())]);
    }
    assert_eq!(caps(&f.path, &[&held[0], &held[1]]), vec![Some(3); 2]);

    assert_done(
        &f.drive(runs[0]).await,
        "two run, so the third slot is free",
    );
    raw_task(&f.path, STEP, "RUNNING", CODE_CAP);
    assert_waiting(&f.drive(runs[1]).await, "the code cap of 3 holds");
    f.assert_replays(runs[0], CALL_WF, call_wf).await;
}

/// A newer change owns the rows. An older pass stops and changes nothing.
#[test]
fn a_pass_for_a_replaced_cap_stops_and_changes_no_row() {
    let f = Fixture::new();
    let name = "aco_stale";
    let id = raw_task(&f.path, name, "PENDING", CODE_CAP);
    change(&f.path, name, cap_patch(Some(1)), false).expect("lower");
    assert_eq!(
        rewrite(&f.path, name, 2),
        CapRewrite {
            rewritten: 0,
            unresolved: 0,
            superseded: true
        }
    );
    assert_eq!(caps(&f.path, &[&id]), vec![Some(3)]);
}

/// A process with a stale cache can still store the old cap. The next pass
/// rewrites that row. A row that already holds the cap is not counted.
#[test]
fn a_settle_pass_rewrites_a_row_that_a_stale_process_wrote() {
    let f = Fixture::new();
    let name = "aco_settle";
    let first = raw_task(&f.path, name, "PENDING", CODE_CAP);
    change(&f.path, name, cap_patch(Some(1)), false).expect("lower");
    assert_eq!(rewrite(&f.path, name, 1).rewritten, 1);
    let stale = raw_task(&f.path, name, "PENDING", CODE_CAP);
    assert_eq!(rewrite(&f.path, name, 1).rewritten, 1);
    assert_eq!(caps(&f.path, &[&first, &stale]), vec![Some(1); 2]);
    assert_eq!(rewrite(&f.path, name, 1).rewritten, 0);
}

/// The pass changes the live rows of its activity only.
#[test]
fn the_rewrite_changes_only_the_live_rows_of_its_activity() {
    let f = Fixture::new();
    let name = "aco_scope";
    let finished = raw_task(&f.path, name, "DONE", CODE_CAP);
    let foreign = raw_task(&f.path, "aco_other", "PENDING", CODE_CAP);
    let live = raw_task(&f.path, name, "PENDING", CODE_CAP);
    let running = raw_task(&f.path, name, "RUNNING", CODE_CAP);
    let keyless = raw_task(&f.path, name, "PENDING", CODE_CAP);
    connect(&f.path)
        .execute(
            "UPDATE harvest_tasks SET concurrency_key = NULL WHERE task_id = ?1",
            [&keyless],
        )
        .expect("drop the key");

    change(&f.path, name, cap_patch(Some(1)), false).expect("lower");
    assert_eq!(rewrite(&f.path, name, 1).rewritten, 2);
    assert_eq!(
        caps(&f.path, &[&finished, &foreign, &live, &running, &keyless]),
        vec![Some(3), Some(3), Some(1), Some(1), Some(3)],
        "a row with no key takes no cap at claim, so the pass skips it"
    );
}

/// Issue #3235: the pass also sets the live rows of each DAG node that runs
/// the activity under the name `<activity>@<id>`. A name that only starts
/// with the activity name is another activity.
#[test]
fn the_rewrite_covers_the_dag_node_names_of_its_activity() {
    let f = Fixture::new();
    let name = "aco_alias";
    let node = raw_task(&f.path, "aco_alias@list", "PENDING", CODE_CAP);
    let longer = raw_task(&f.path, "aco_alias_more", "PENDING", CODE_CAP);
    let longer_node = raw_task(&f.path, "aco_alias_more@x", "PENDING", CODE_CAP);

    change(&f.path, name, cap_patch(Some(1)), false).expect("lower");
    assert_eq!(rewrite(&f.path, name, 1).rewritten, 1);
    assert_eq!(
        caps(&f.path, &[&node, &longer, &longer_node]),
        vec![Some(1), Some(3), Some(3)]
    );
}

// ── The acceptance criteria through the drive and its cache refresh ────────

/// AC1, AC2 and AC3 through the drive. The cache loads each change from
/// the file, as the refresh loop of a plugin does.
///
/// Run one schedules six steps while three tasks of other runs hold each
/// slot. The cap drops to 1. Two slots free, and the run still waits. The
/// last slot frees, and the steps run. Run two stores the cap of 1. A clear
/// restores the cap of 3 for run three.
#[tokio::test]
async fn a_worker_runs_pending_tasks_under_a_lower_cap() {
    let mut f = Fixture::new();
    let cache = Arc::new(RunDefaultsCache::new());
    f.rt.set_run_defaults(Arc::clone(&cache));
    f.rt.register_activity_with_body(&step_info(STEP, Some(CODE_CAP), None), Ok);
    let held: Vec<String> = (0..3)
        .map(|_| raw_task(&f.path, STEP, "RUNNING", CODE_CAP))
        .collect();

    let first = f.rt.start_workflow(FAN_WF, json!(1)).expect("start");
    assert_waiting(&f.drive(first).await, "the code cap of 3 is full");
    assert_eq!(
        run_caps(&f.path, first),
        vec![Some("3".to_owned()); FAN_OUT]
    );

    change(&f.path, STEP, cap_patch(Some(1)), false).expect("lower");
    run_defaults::refresh(&cache, &connect(&f.path)).expect("refresh");
    let done = rewrite(&f.path, STEP, 1);
    assert_eq!(done.rewritten, 9, "the pending and the running rows");

    // AC2: the held tasks are still running.
    assert_eq!(
        caps(&f.path, &[&held[0], &held[1], &held[2]]),
        vec![Some(1); 3]
    );
    set_state(&f.path, &held[0], "DONE");
    set_state(&f.path, &held[1], "DONE");
    assert_waiting(
        &f.drive(first).await,
        "AC1: one slot is held and the cap is 1",
    );
    set_state(&f.path, &held[2], "DONE");
    assert_done(&f.drive(first).await, "the steps run one at a time");
    f.assert_replays(first, FAN_WF, fan_wf).await;

    // A step scheduled under the override stores the new cap.
    let second = f.rt.start_workflow(FAN_WF, json!(2)).expect("start");
    assert_done(&f.drive(second).await, "no slot is held");
    assert_eq!(
        run_caps(&f.path, second),
        vec![Some("1".to_owned()); FAN_OUT]
    );
    f.assert_replays(second, FAN_WF, fan_wf).await;

    // AC3: a clear restores the code cap.
    change(&f.path, STEP, empty_patch(), true).expect("clear");
    run_defaults::refresh(&cache, &connect(&f.path)).expect("refresh");
    let third = f.rt.start_workflow(FAN_WF, json!(3)).expect("start");
    assert_done(&f.drive(third).await, "no slot is held");
    assert_eq!(
        run_caps(&f.path, third),
        vec![Some("3".to_owned()); FAN_OUT]
    );
    f.assert_replays(third, FAN_WF, fan_wf).await;
}

// ── AC1 for a run that a dead-letter replay or redrive puts back ───────────

/// Insert a dead letter of `exec` with a raw connection.
fn dead_letter(path: &Path, exec: ExecutionId) -> Uuid {
    let id = Uuid::new_v4();
    connect(path)
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
                input_json, error, attempts, failed_at, owner, severity, workflow_name, \
                quota_key) \
             VALUES (?1, ?2, 'default', 'workflow', ?3, NULL, '{}', 'downstream refused', 3, \
                     ?4, NULL, NULL, NULL, NULL)",
            rusqlite::params![
                id.to_string(),
                Uuid::new_v4().to_string(),
                exec.to_string(),
                jiff::Timestamp::now().as_microsecond(),
            ],
        )
        .expect("insert a dead letter");
    id
}

/// A run that a replay puts back schedules its next task under the key of
/// its activity and the override cap. With no override it takes the code
/// cap.
#[tokio::test]
async fn a_replayed_activity_task_waits_under_the_current_cap() {
    let mut f = Fixture::new();
    for name in ["aco_dlq_lowered", "aco_dlq_code"] {
        let mut info = step_info(STEP, Some(CODE_CAP), None);
        info.name = name;
        f.rt.register_activity_with_body(&info, Ok);
    }
    f.set_cap("aco_dlq_lowered", Some(1));
    for (name, cap) in [("aco_dlq_lowered", "1"), ("aco_dlq_code", "3")] {
        let exec = f.start(calls(&[name], &json!({})));
        let entry = dead_letter(&f.path, exec);
        assert_eq!(
            f.rt.replay_dead_letter(entry).expect("replay"),
            exec.as_uuid()
        );
        assert_done(&f.drive(exec).await, "the replayed run completes");
        assert_eq!(
            run_keys(&f.path, exec),
            [(Some(name.to_owned()), Some(cap.to_owned()))]
        );
        f.assert_replays(exec, CALL_WF, call_wf).await;
    }
}

/// A redriven run schedules its next task under the override cap too.
#[tokio::test]
async fn a_redriven_activity_task_waits_under_the_current_cap() {
    let mut f = Fixture::new();
    let name = "aco_dlq_redrive";
    let mut info = step_info(STEP, Some(CODE_CAP), None);
    info.name = name;
    f.rt.register_activity_with_body(&info, Ok);
    // Each step adds three events. A cap of nine seals the run at the third.
    f.rt.set_history_event_hard_cap(Some(9));
    let exec = f.start(calls(&[name; 5], &json!({})));
    let state = f.drive(exec).await;
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    f.rt.set_history_event_hard_cap(None);
    let before = run_caps(&f.path, exec).len();

    f.set_cap(name, Some(2));
    let entry =
        f.rt.list_dead_letters(10, None)
            .expect("list")
            .into_iter()
            .find(|row| row.workflow_exec_id == Some(exec.as_uuid()))
            .expect("the dead letter of the run")
            .id;
    let outcome = f.rt.redrive_dead_letter(entry, None).expect("redrive");
    assert!(
        matches!(
            outcome,
            autumn_harvest::dlq_model::RedriveOutcome::Redriven(_)
        ),
        "{outcome:?}"
    );
    assert_done(&f.drive(exec).await, "the redriven run completes");
    let keys = run_keys(&f.path, exec);
    assert!(
        keys.len() > before,
        "the redrive schedules a task: {keys:?}"
    );
    for (key, cap) in &keys[before..] {
        assert_eq!(key.as_deref(), Some(name));
        assert_eq!(cap.as_deref(), Some("2"), "{keys:?}");
    }
    f.assert_replays(exec, CALL_WF, call_wf).await;
}

// ── Edges of the rewrite ────────────────────────────────────────────────────

/// The pass runs past one batch of 500 rows.
#[test]
fn a_rewrite_runs_past_one_batch() {
    let f = Fixture::new();
    let name = "aco_batch";
    let mut conn = connect(&f.path);
    let tx = conn.transaction().expect("begin");
    for _ in 0..1001 {
        raw_task_on(&tx, name, "PENDING", "default", CODE_CAP);
    }
    tx.commit().expect("commit");
    change(&f.path, name, cap_patch(Some(1)), false).expect("lower");
    assert_eq!(
        rewrite(&f.path, name, 1),
        CapRewrite {
            rewritten: 1001,
            unresolved: 0,
            superseded: false
        }
    );
}

/// A raise above the code cap admits more tasks. The pass covers each queue
/// of the activity.
#[tokio::test]
async fn a_raise_above_the_code_cap_admits_more_tasks_on_each_queue() {
    let mut f = Fixture::new();
    f.rt.register_activity_with_body(&step_info(STEP, Some(CODE_CAP), None), Ok);
    let conn = connect(&f.path);
    for queue in ["aco-raise-a", "aco-raise-a", "aco-raise-b", "aco-raise-b"] {
        raw_task_on(&conn, STEP, "RUNNING", queue, CODE_CAP);
    }
    let exec = f.start(calls(&[STEP], &json!({})));
    assert_waiting(&f.drive(exec).await, "the code cap of 3 is full");

    f.set_cap(STEP, Some(5));
    assert_eq!(rewrite(&f.path, STEP, 5).rewritten, 5);
    assert_done(&f.drive(exec).await, "four run, and the cap is 5");
    f.assert_replays(exec, CALL_WF, call_wf).await;
}

/// Another writer holds the file. One writer holds every row, so the pass
/// waits for it and then sets each row: no row is left unresolved.
#[test]
fn a_held_row_is_unresolved_and_the_next_pass_sets_it() {
    let f = Fixture::new();
    let name = "aco_held";
    let held = raw_task(&f.path, name, "PENDING", CODE_CAP);
    let free = raw_task(&f.path, name, "PENDING", CODE_CAP);
    change(&f.path, name, cap_patch(Some(1)), false).expect("lower");

    let holder = connect(&f.path);
    holder
        .execute_batch("BEGIN IMMEDIATE")
        .expect("hold the write lock");
    holder
        .execute(
            "UPDATE harvest_tasks SET run_at = 1 WHERE task_id = ?1",
            [&held],
        )
        .expect("hold the row");
    let pass = {
        let path = f.path.clone();
        std::thread::spawn(move || rewrite(&path, name, 1))
    };
    std::thread::sleep(Duration::from_millis(300));
    assert!(!pass.is_finished(), "the pass waits for the writer");
    holder.execute_batch("COMMIT").expect("release");
    assert_eq!(
        pass.join().expect("join"),
        CapRewrite {
            rewritten: 2,
            unresolved: 0,
            superseded: false
        }
    );
    assert_eq!(caps(&f.path, &[&held, &free]), vec![Some(1); 2]);
    assert_eq!(rewrite(&f.path, name, 1).rewritten, 0);
}

/// On a tenant file, each batch reads the override from the control file.
///
/// A change that is not committed yet does not stop a pass: the pass reads
/// the committed cap and sets it. The tenant write lock orders the pass and
/// the pass of the newer change, so the newer cap wins. Once that change
/// commits, an older pass stops.
#[test]
fn a_pass_on_another_shard_waits_for_the_override_lock() {
    let control = Fixture::new();
    let tenant = Fixture::new();
    let name = "aco_lock";
    let id = raw_task(&tenant.path, name, "PENDING", CODE_CAP);
    change(&control.path, name, cap_patch(Some(1)), false).expect("lower");

    let holder = connect(&control.path);
    holder
        .execute_batch(&format!(
            "BEGIN IMMEDIATE; UPDATE harvest_activity_default_overrides \
             SET max_concurrent = 2 WHERE activity_name = '{name}'"
        ))
        .expect("a newer change, not committed");
    let store = connect(&control.path);
    let older = run_defaults::set_live_activity_caps(
        &connect(&tenant.path),
        Some(&store),
        name,
        CODE_CAP,
        1,
    )
    .expect("pass");
    assert_eq!(
        older,
        CapRewrite {
            rewritten: 1,
            unresolved: 0,
            superseded: false
        },
        "the pass reads the committed cap"
    );
    holder
        .execute_batch("COMMIT")
        .expect("the newer change commits");

    let stale = run_defaults::set_live_activity_caps(
        &connect(&tenant.path),
        Some(&store),
        name,
        CODE_CAP,
        1,
    )
    .expect("pass");
    assert_eq!(
        stale,
        CapRewrite {
            rewritten: 0,
            unresolved: 0,
            superseded: true
        }
    );
    let newer = run_defaults::set_live_activity_caps(
        &connect(&tenant.path),
        Some(&store),
        name,
        CODE_CAP,
        2,
    )
    .expect("pass");
    assert_eq!(newer.rewritten, 1);
    assert_eq!(caps(&tenant.path, &[&id]), vec![Some(2)]);
}

/// The resolver of the key and the effective cap, at each schedule.
#[tokio::test]
async fn the_resolver_applies_the_override_only_where_it_can() {
    let mut f = Fixture::new();
    let named =
        |name: &'static str, cap: Option<u32>, key: Option<&'static str>| step_info(name, cap, key);
    for info in [
        named("aco_r_own", Some(3), None),
        named("aco_r_keyed", Some(3), Some("aco_r_partner")),
        named("aco_r_plain", None, None),
        named("aco_r_shared_a", Some(2), Some("aco_r_shared")),
        named("aco_r_shared_b", Some(2), Some("aco_r_shared")),
        named("aco_r_remote", Some(2), Some("aco_r_mixed")),
        ActivityInfo {
            is_local: true,
            ..named("aco_r_local", Some(2), Some("aco_r_mixed"))
        },
    ] {
        f.rt.register_activity_with_body(&info, Ok);
    }
    for name in [
        "aco_r_own",
        "aco_r_keyed",
        "aco_r_plain",
        "aco_r_shared_a",
        "aco_r_remote",
    ] {
        f.set_cap(name, Some(1));
    }
    let exec = f.start(calls(
        &[
            "aco_r_own",
            "aco_r_keyed",
            "aco_r_plain",
            "aco_r_shared_a",
            "aco_r_remote",
        ],
        &json!({}),
    ));
    assert_done(&f.drive(exec).await, "each call runs");
    let own = |key: &str, cap: &str| (Some(key.to_owned()), Some(cap.to_owned()));
    assert_eq!(
        run_keys(&f.path, exec),
        [
            own("aco_r_own", "1"),
            own("aco_r_partner", "1"),
            (None, None),
            own("aco_r_shared", "2"),
            own("aco_r_mixed", "1"),
        ],
        "no code cap stores no key, and a shared key keeps its one code cap. \
         A local activity stores no row, so it shares no key"
    );
    f.assert_replays(exec, CALL_WF, call_wf).await;
}

/// An engine activity takes no override.
#[test]
fn an_engine_activity_takes_no_cap_override() {
    let cache = RunDefaultsCache::new();
    let canary = autumn_harvest::canary::CANARY_ACTIVITY_NAME;
    cache.write_through_activity(
        canary,
        ActivityDefaultFields {
            max_concurrent: Some(1),
            ..ActivityDefaultFields::default()
        },
    );
    assert_eq!(
        cache.effective_activity_cap(canary, Some(4), || false),
        Some(4)
    );
}

/// A run that calls an activity this process does not register stores no
/// key and no cap.
#[tokio::test]
async fn a_replay_of_an_unregistered_activity_stores_no_cap() {
    let mut f = Fixture::new();
    f.set_cap("aco_dlq_unknown", Some(1));
    let exec = f.start(calls(&["aco_dlq_unknown"], &json!({})));
    let entry = dead_letter(&f.path, exec);
    f.rt.replay_dead_letter(entry).expect("replay");
    assert!(
        f.rt.run_until_blocked(exec).await.is_err(),
        "the drive stops at the unregistered activity"
    );
    assert_eq!(run_keys(&f.path, exec), [(None, None)]);
}

/// An activity scheduled before its registration takes the effective cap
/// when its first claim freezes its values.
#[tokio::test]
async fn a_late_registration_freezes_the_override_cap() {
    let mut f = Fixture::new();
    f.set_cap(STEP, Some(1));
    let exec = f.start(calls(&[STEP], &json!({})));
    assert!(
        f.rt.run_until_blocked(exec).await.is_err(),
        "the drive stops at the unregistered activity"
    );
    f.rt.register_activity_with_body(&step_info(STEP, Some(CODE_CAP), None), Ok);
    assert_done(&f.drive(exec).await, "the late registration runs");
    assert_eq!(
        run_keys(&f.path, exec),
        [(Some(STEP.to_owned()), Some("1".to_owned()))]
    );
    f.assert_replays(exec, CALL_WF, call_wf).await;
}
