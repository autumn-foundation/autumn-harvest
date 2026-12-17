//! The operator override of the activity defaults on the `SQLite` backend.
//!
//! These tests mirror `activity_default_override_db_tests.rs` in the core
//! crate. The control file holds the overrides, as the default shard does
//! on Postgres. Each change runs in one writer turn, so a route can add its
//! audit row to the same turn.
//!
//! A runtime test sets an override as a route does: it writes the row, then
//! writes it through to the cache of the runtime. A clock in epoch
//! milliseconds holds a retry back, so a step can wait across a change.
//! Each history here replays on the core `WorkflowReplayer`.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;

use autumn_harvest::activity_defaults::{
    ActivityDefaultChange, ActivityDefaultFields, ActivityDefaultOverride, ActivityDefaultPatch,
    MAX_ACTIVITY_CAP, MAX_ACTIVITY_TIMEOUT,
};
use autumn_harvest::info::{ActivityInfo, WorkflowHandlerFn, WorkflowInfo};
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::run_default_rules::RunDefaultChange;
use autumn_harvest::run_defaults::{MAX_RETRY_INTERVAL, RunDefaultPatch, RunDefaultsCache};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::workflow_retry::{RetryLimits, RetryLimitsPatch};
use autumn_harvest::{ActivityContext, ExecutionId, WorkflowContext, WorkflowEvent};
use autumn_harvest_sqlite::{SqliteAuthStore, SqliteError, SqliteRuntime, run_defaults};
use jiff::Timestamp;
use serde_json::{Value, json};
use tempfile::TempDir;

type BoxFut<'a> = Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>>;

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;

const CODE_ATTEMPTS: u32 = 4;
const CODE_INTERVAL: Duration = Duration::from_secs(1);
const CODE_STC: Duration = Duration::from_secs(30);
const CODE_HEARTBEAT: Duration = Duration::from_secs(20);
const CODE_TO_START: Duration = Duration::from_secs(60);
const CODE_TO_CLOSE: Duration = Duration::from_secs(600);

/// Stop the retries and allow longer bounds.
const OVERRIDE: ActivityDefaultFields = ActivityDefaultFields {
    retry: RetryLimits {
        max_attempts: Some(1),
        initial_interval: Some(Duration::from_secs(2)),
        max_interval: None,
    },
    start_to_close: Some(Duration::from_secs(90)),
    heartbeat_timeout: Some(Duration::from_secs(45)),
    schedule_to_start: Some(Duration::from_secs(120)),
    schedule_to_close: Some(Duration::from_mins(20)),
    max_concurrent: None,
};

/// A patch that sets each field of `fields`.
const fn set_all(fields: ActivityDefaultFields) -> ActivityDefaultPatch {
    ActivityDefaultPatch {
        retry: RetryLimitsPatch {
            max_attempts: Some(fields.retry.max_attempts),
            initial_interval: Some(fields.retry.initial_interval),
            max_interval: Some(fields.retry.max_interval),
        },
        start_to_close: Some(fields.start_to_close),
        heartbeat_timeout: Some(fields.heartbeat_timeout),
        schedule_to_start: Some(fields.schedule_to_start),
        schedule_to_close: Some(fields.schedule_to_close),
        max_concurrent: Some(fields.max_concurrent),
    }
}

// ── The store ───────────────────────────────────────────────────────────────

/// A Harvest file with its runtime open, as the plugin holds it.
struct ControlFile {
    _dir: TempDir,
    path: PathBuf,
    _runtime: SqliteRuntime,
}

fn control_file() -> ControlFile {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("control.harvest.db");
    let runtime = SqliteRuntime::open(&path).expect("open the runtime");
    ControlFile {
        _dir: dir,
        path,
        _runtime: runtime,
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
        reason: Some("downstream is slow"),
    };
    SqliteAuthStore::open(path)
        .expect("open the store")
        .write_tx(|conn| run_defaults::write_activity(conn, &change))
}

/// The override of `name` that a second connection reads.
fn get(path: &Path, name: &str) -> Option<ActivityDefaultOverride> {
    let conn = rusqlite::Connection::open(path).expect("open");
    run_defaults::get_activity_row(&conn, name).expect("read")
}

/// Run one raw statement on a second connection.
fn raw(path: &Path, sql: &str) -> rusqlite::Result<usize> {
    rusqlite::Connection::open(path)
        .expect("open")
        .execute(sql, [])
}

/// A table CHECK refusal, as `SQLite` words it.
fn check_refusal(result: &rusqlite::Result<usize>) -> bool {
    matches!(result, Err(error) if error.to_string().contains("CHECK constraint failed"))
}

#[test]
fn a_change_round_trips_and_a_clear_deletes_the_row() {
    let file = control_file();
    let name = "ado_store";

    let stored = change(&file.path, name, set_all(OVERRIDE), false)
        .expect("set")
        .expect("a row");
    assert_eq!(stored.fields, OVERRIDE);
    assert_eq!(stored.updated_by, "ops");
    assert_eq!(stored.reason.as_deref(), Some("downstream is slow"));
    assert!(stored.updated_at >= stored.created_at);
    let read = get(&file.path, name).expect("a row");
    assert_eq!(read.fields, OVERRIDE);
    let conn = rusqlite::Connection::open(&file.path).expect("open");
    assert!(
        run_defaults::load_activity_rows(&conn)
            .expect("load")
            .iter()
            .any(|row| row.activity_name == name && row.fields == OVERRIDE)
    );

    let cleared = change(&file.path, name, ActivityDefaultPatch::default(), true).expect("clear");
    assert_eq!(cleared, None, "a clear that sets nothing deletes the row");
    assert_eq!(get(&file.path, name), None);
}

#[test]
fn a_patch_keeps_the_fields_it_does_not_name() {
    let file = control_file();
    let name = "ado_merge";

    change(&file.path, name, set_all(OVERRIDE), false).expect("set");
    let only_stc = ActivityDefaultPatch {
        start_to_close: Some(None),
        ..ActivityDefaultPatch::default()
    };
    let stored = change(&file.path, name, only_stc, false)
        .expect("patch")
        .expect("a row");
    assert_eq!(
        stored.fields,
        ActivityDefaultFields {
            start_to_close: None,
            ..OVERRIDE
        }
    );
    let fresh = ActivityDefaultPatch {
        heartbeat_timeout: Some(Some(Duration::from_secs(7))),
        ..ActivityDefaultPatch::default()
    };
    let stored = change(&file.path, name, fresh, true)
        .expect("clear and set")
        .expect("a row");
    assert_eq!(
        stored.fields,
        ActivityDefaultFields {
            heartbeat_timeout: Some(Duration::from_secs(7)),
            ..ActivityDefaultFields::default()
        },
        "a clear drops the stored fields before the patch merges"
    );
}

#[test]
fn the_write_refuses_a_value_that_no_schedule_can_use() {
    let file = control_file();
    let name = "ado_refuse";
    let refused = [
        ActivityDefaultPatch {
            start_to_close: Some(Some(Duration::ZERO)),
            ..ActivityDefaultPatch::default()
        },
        ActivityDefaultPatch {
            heartbeat_timeout: Some(Some(Duration::from_micros(500))),
            ..ActivityDefaultPatch::default()
        },
        ActivityDefaultPatch {
            schedule_to_start: Some(Some(Duration::from_micros(1_500))),
            ..ActivityDefaultPatch::default()
        },
        ActivityDefaultPatch {
            schedule_to_close: Some(Some(MAX_ACTIVITY_TIMEOUT + Duration::from_secs(1))),
            ..ActivityDefaultPatch::default()
        },
        ActivityDefaultPatch {
            max_concurrent: Some(Some(0)),
            ..ActivityDefaultPatch::default()
        },
        ActivityDefaultPatch {
            max_concurrent: Some(Some(MAX_ACTIVITY_CAP + 1)),
            ..ActivityDefaultPatch::default()
        },
        ActivityDefaultPatch {
            retry: RetryLimitsPatch {
                max_attempts: Some(Some(0)),
                ..RetryLimitsPatch::default()
            },
            ..ActivityDefaultPatch::default()
        },
        ActivityDefaultPatch {
            retry: RetryLimitsPatch {
                initial_interval: Some(Some(MAX_RETRY_INTERVAL + Duration::from_secs(1))),
                ..RetryLimitsPatch::default()
            },
            ..ActivityDefaultPatch::default()
        },
        ActivityDefaultPatch {
            retry: RetryLimitsPatch {
                initial_interval: Some(Some(Duration::from_secs(10))),
                max_interval: Some(Some(Duration::from_secs(1))),
                ..RetryLimitsPatch::default()
            },
            ..ActivityDefaultPatch::default()
        },
    ];
    for patch in refused {
        let error = change(&file.path, name, patch, false).expect_err("refused");
        assert!(
            matches!(error, SqliteError::InvalidActivityDefault(_)),
            "{patch:?}: {error}"
        );
    }
    assert_eq!(
        get(&file.path, name),
        None,
        "a refused write stores nothing"
    );
}

/// A refusal holds the text of the Postgres rule.
#[test]
fn a_refusal_holds_the_postgres_text() {
    let file = control_file();
    let error = change(
        &file.path,
        "ado_text",
        ActivityDefaultPatch {
            start_to_close: Some(Some(Duration::ZERO)),
            ..ActivityDefaultPatch::default()
        },
        false,
    )
    .expect_err("refused");
    assert_eq!(error.to_string(), "start_to_close_ms must be at least 1");
}

/// One row that the engine cannot read would fail the load of every
/// override. So the table refuses such a row.
#[test]
fn the_table_refuses_a_row_that_the_engine_cannot_read() {
    let file = control_file();
    for (columns, values) in [
        ("start_to_close_ms", "0"),
        ("heartbeat_timeout_ms", "-5"),
        ("schedule_to_close_ms", "3153600000001"),
        ("schedule_to_start_ms", "1.5"),
        ("retry_max_attempts", "0"),
        ("retry_max_attempts", "2147483648"),
        ("retry_initial_interval_ms", "31536000001"),
        ("retry_initial_interval_ms, retry_max_interval_ms", "10, 5"),
        ("max_concurrent", "0"),
        ("max_concurrent", "2147483648"),
        ("reason", "'no field'"),
    ] {
        let sql = format!(
            "INSERT INTO harvest_activity_default_overrides \
             (activity_name, updated_by, created_at_us, updated_at_us, {columns}) \
             VALUES ('ado_check', 'ops', 0, 0, {values})"
        );
        let result = raw(&file.path, &sql);
        assert!(
            check_refusal(&result),
            "{sql} must fail a CHECK: {result:?}"
        );
    }
}

/// A row at each upper bound passes the table and decodes.
#[test]
fn a_row_at_each_bound_loads() {
    let file = control_file();
    let name = "ado_bound";
    raw(
        &file.path,
        "INSERT INTO harvest_activity_default_overrides \
         (activity_name, updated_by, retry_max_attempts, retry_initial_interval_ms, \
          retry_max_interval_ms, start_to_close_ms, heartbeat_timeout_ms, \
          schedule_to_start_ms, schedule_to_close_ms, max_concurrent, created_at_us, \
          updated_at_us) \
         VALUES ('ado_bound', 'ops', 2147483647, 31536000000, 31536000000, 3153600000000, \
                 3153600000000, 3153600000000, 3153600000000, 2147483647, 0, 0)",
    )
    .expect("a row at each bound");
    let stored = get(&file.path, name).expect("a row");
    assert_eq!(stored.fields.schedule_to_close, Some(MAX_ACTIVITY_TIMEOUT));
    assert_eq!(stored.fields.retry.max_interval, Some(MAX_RETRY_INTERVAL));
    assert_eq!(stored.fields.max_concurrent, Some(MAX_ACTIVITY_CAP));
    change(&file.path, name, ActivityDefaultPatch::default(), true).expect("clear");
}

/// One failed load keeps its own map, and the other map still loads.
#[test]
fn a_failed_activity_load_keeps_its_map_and_never_blocks_the_workflows() {
    let file = control_file();
    let name = "ado_isolate";
    change(&file.path, name, set_all(OVERRIDE), false).expect("set");
    let cache = RunDefaultsCache::new();
    let mut conn = rusqlite::Connection::open(&file.path).expect("open");
    run_defaults::refresh(&cache, &conn).expect("refresh");
    assert_eq!(cache.activity(name), Some(OVERRIDE));

    // A workflow override that lands after the first load.
    let workflow = "ado_isolate_wf";
    run_defaults::write(
        &conn,
        &RunDefaultChange {
            workflow_name: workflow,
            patch: RunDefaultPatch {
                sla: Some(Some(Duration::from_secs(60))),
                ..RunDefaultPatch::default()
            },
            clear: false,
            actor: "ops",
            reason: None,
        },
    )
    .expect("a workflow override");
    assert!(cache.get(workflow).is_none());

    // The rename rolls back with the transaction, so the table stays.
    let tx = conn.transaction().expect("begin");
    tx.execute_batch(
        "ALTER TABLE harvest_activity_default_overrides \
         RENAME TO harvest_activity_default_overrides_gone",
    )
    .expect("rename");
    assert!(
        run_defaults::refresh(&cache, &tx).is_err(),
        "the activity load fails"
    );
    tx.rollback().expect("rollback");
    assert_eq!(
        cache.activity(name),
        Some(OVERRIDE),
        "the activity map stays"
    );
    assert!(
        cache.get(workflow).is_some(),
        "the workflow map still loads"
    );
}

#[test]
fn a_refresh_loads_and_drops_the_activity_overrides() {
    let file = control_file();
    let name = "ado_refresh";
    let cache = RunDefaultsCache::new();
    let conn = rusqlite::Connection::open(&file.path).expect("open");

    change(&file.path, name, set_all(OVERRIDE), false).expect("set");
    run_defaults::refresh(&cache, &conn).expect("refresh");
    assert_eq!(cache.activity(name), Some(OVERRIDE));

    change(&file.path, name, ActivityDefaultPatch::default(), true).expect("clear");
    run_defaults::refresh(&cache, &conn).expect("refresh");
    assert_eq!(cache.activity(name), None);
}

/// A write-through after a load starts is newer than the load. So the load
/// keeps it, as the Postgres refresh does.
#[test]
fn a_refresh_keeps_a_write_through_that_is_newer_than_its_load() {
    let file = control_file();
    let cache = RunDefaultsCache::new();
    let ticket = cache.activity_load_ticket();
    cache.write_through_activity("ado_newer", OVERRIDE);
    cache.replace_activities_loaded(ticket, Vec::new());
    assert_eq!(cache.activity("ado_newer"), Some(OVERRIDE));
    let conn = rusqlite::Connection::open(&file.path).expect("open");
    run_defaults::refresh(&cache, &conn).expect("refresh");
    assert_eq!(
        cache.activity("ado_newer"),
        None,
        "a later load reads the file"
    );
}

/// A file that predates the table gains it on its next open.
#[test]
fn an_older_file_gains_the_table_on_open() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("old.harvest.db");
    drop(SqliteRuntime::open(&path).expect("open"));
    raw(&path, "DROP TABLE harvest_activity_default_overrides").expect("drop the table");
    drop(SqliteRuntime::open(&path).expect("reopen"));
    change(&path, "ado_old", set_all(OVERRIDE), false).expect("set");
    assert!(get(&path, "ado_old").is_some());
}

/// A failed audit insert in the same writer turn rolls the change back.
#[test]
fn a_failed_audit_insert_rolls_back_the_override_change() {
    let file = control_file();
    let store = SqliteAuthStore::open(&file.path).expect("open the store");
    let change = ActivityDefaultChange {
        activity_name: "ado_audit",
        patch: set_all(OVERRIDE),
        clear: false,
        actor: "ops",
        reason: None,
    };
    let result: Result<(), SqliteError> = store.write_tx(|conn| {
        run_defaults::write_activity(conn, &change)?;
        conn.execute("INSERT INTO harvest_audit_log (id) VALUES ('x')", [])?;
        Ok(())
    });
    assert!(result.is_err(), "the audit insert fails");
    assert!(
        get(&file.path, "ado_audit").is_none(),
        "the change rolled back"
    );
}

// ── The acceptance criteria, through a runtime ─────────────────────────────

const REMOTE_STEP: &str = "ado_remote_step";
const REMOTE_WF: &str = "ado_remote_wf";

/// A code policy with no jitter, so each delay is exact.
const fn code_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: CODE_ATTEMPTS,
        initial_interval: CODE_INTERVAL,
        backoff_coefficient: 1.0,
        max_interval: CODE_INTERVAL,
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
}

/// The registered body replaces this handler.
fn unused_handler(_ctx: &ActivityContext, input: Value) -> BoxFut<'_> {
    Box::pin(async move { Ok(input) })
}

fn act_info(name: &'static str) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "activity_defaults",
        default_retry_policy: Some(code_policy()),
        default_start_to_close: Some(CODE_STC),
        default_heartbeat_timeout: Some(CODE_HEARTBEAT),
        default_schedule_to_start: Some(CODE_TO_START),
        default_schedule_to_close: Some(CODE_TO_CLOSE),
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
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
        module: "activity_defaults",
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

/// Two typed calls, then a raw call. The first call waits on its retry
/// when its input says so.
fn remote_wf(ctx: &WorkflowContext, input: Value) -> BoxFut<'_> {
    Box::pin(async move {
        let info = act_info(REMOTE_STEP);
        let wait = input["wait"].clone();
        let _: Value = ctx
            .execute_activity(&info, json!({"step": "first", "wait": wait}))
            .await
            .map_err(|e| e.to_string())?;
        let _: Value = ctx
            .execute_activity(&info, json!({"step": "typed"}))
            .await
            .map_err(|e| e.to_string())?;
        ctx.execute_activity_raw(REMOTE_STEP, json!({"step": "raw"}), "default")
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!("done"))
    })
}

const LOCAL_STEP: &str = "ado_local_step";
const LOCAL_WF: &str = "ado_local_wf";

fn local_info() -> ActivityInfo {
    let mut info = act_info(LOCAL_STEP);
    info.is_local = true;
    info.default_heartbeat_timeout = None;
    info.default_schedule_to_start = None;
    info.default_schedule_to_close = None;
    info
}

fn local_wf(ctx: &WorkflowContext, input: Value) -> BoxFut<'_> {
    Box::pin(async move {
        let info = local_info();
        ctx.execute_local_activity::<_, Value>(&info, input)
            .await
            .map_err(|e| e.to_string())
    })
}

/// A runtime on a file, with its clock in epoch milliseconds.
struct Fixture {
    _dir: TempDir,
    path: PathBuf,
    clock: Arc<AtomicI64>,
    /// The failed calls of the waiting first step, and the local calls.
    calls: Arc<AtomicUsize>,
    rt: SqliteRuntime,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("h.db");
        let mut rt = SqliteRuntime::open(&path).expect("open");
        rt.register_workflow(&wf_info(REMOTE_WF, remote_wf));
        rt.register_workflow(&wf_info(LOCAL_WF, local_wf));
        let calls = Arc::new(AtomicUsize::new(0));
        let remote = Arc::clone(&calls);
        // The waiting first step fails its first attempt. Its retry then
        // waits for the clock.
        rt.register_activity_with_body(&act_info(REMOTE_STEP), move |input| {
            if input["wait"] == json!(true) && remote.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err("the first attempt fails".to_string());
            }
            Ok(input)
        });
        let local = Arc::clone(&calls);
        rt.register_activity_with_body(&local_info(), move |input| {
            if local.fetch_add(1, Ordering::SeqCst) == 0 {
                Err("the first call fails".to_string())
            } else {
                Ok(input)
            }
        });
        let clock = Arc::new(AtomicI64::new(T0));
        let read = Arc::clone(&clock);
        rt.set_clock(move || {
            Timestamp::from_millisecond(read.load(Ordering::SeqCst)).expect("a time")
        });
        Self {
            _dir: dir,
            path,
            clock,
            calls,
            rt,
        }
    }

    fn advance(&self, by: Duration) {
        let by = i64::try_from(by.as_millis()).expect("fits");
        self.clock.fetch_add(by, Ordering::SeqCst);
    }

    /// Store `fields` for `name`, then write it through, as a route does.
    fn set(&self, name: &str, fields: ActivityDefaultFields) {
        self.change(name, set_all(fields), false);
    }

    /// Clear the override of `name`, as a route does.
    fn clear(&self, name: &str) {
        self.change(name, ActivityDefaultPatch::default(), true);
    }

    fn change(&self, name: &str, patch: ActivityDefaultPatch, clear: bool) {
        let stored = change(&self.path, name, patch, clear).expect("store the override");
        self.rt
            .run_defaults()
            .write_through_activity(name, stored.map(|row| row.fields).unwrap_or_default());
    }

    fn start(&mut self, name: &str, input: Value) -> ExecutionId {
        self.rt.start_workflow(name, input).expect("start")
    }

    async fn idle(&mut self) {
        self.rt.run_until_idle().await.expect("drive");
    }

    fn state(&self, exec: ExecutionId) -> String {
        self.rt
            .describe(exec)
            .expect("describe")
            .summary
            .state
            .value()
            .expect("a stored state")
            .clone()
    }

    /// The stored values of each activity row of `exec`, in schedule order:
    /// attempts, first delay, attempt bound, heartbeat, wait bound and total
    /// bound.
    fn rows(&self, exec: ExecutionId) -> Vec<Stored> {
        let conn = rusqlite::Connection::open(&self.path).expect("open");
        let mut stmt = conn
            .prepare(
                "SELECT max_attempts, retry_policy_json, start_to_close_ms, \
                 heartbeat_timeout_ms, schedule_to_start_ms, \
                 schedule_to_close_at - scheduled_at, attempt \
                 FROM harvest_tasks WHERE exec_id = ?1 ORDER BY seq",
            )
            .expect("prepare");
        stmt.query_map([exec.to_string()], |row| {
            let policy: String = row.get(1)?;
            let policy: RetryPolicy = serde_json::from_str(&policy).expect("a policy");
            let ms = |n: i64| Duration::from_millis(n.unsigned_abs());
            Ok(Stored {
                values: (
                    row.get(0)?,
                    policy.initial_interval,
                    ms(row.get(2)?),
                    ms(row.get(3)?),
                    ms(row.get(4)?),
                    ms(row.get(5)?),
                ),
                attempt: row.get(6)?,
            })
        })
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("rows")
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
        async move {
            let report = WorkflowReplayer::new()
                .register_fn(name, handler)
                .replay_from_events(history)
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "the history must replay on the core engine:\n{report}"
            );
        }
    }
}

/// The values of one row.
type Values = (u32, Duration, Duration, Duration, Duration, Duration);

/// One stored row: its values, and the attempts it consumed.
struct Stored {
    values: Values,
    attempt: i64,
}

const fn code_values() -> Values {
    (
        CODE_ATTEMPTS,
        CODE_INTERVAL,
        CODE_STC,
        CODE_HEARTBEAT,
        CODE_TO_START,
        CODE_TO_CLOSE,
    )
}

const fn override_values() -> Values {
    (
        1,
        Duration::from_secs(2),
        Duration::from_secs(90),
        Duration::from_secs(45),
        Duration::from_secs(120),
        Duration::from_mins(20),
    )
}

/// AC1, AC2 and AC4.
///
/// The first step is scheduled before the change, and its retry waits. The
/// change lands. The typed step and the raw step are scheduled after it.
/// Replay of that history succeeds. A clear then restores the code values
/// for the next run.
#[tokio::test]
async fn an_activity_scheduled_after_the_change_takes_the_override() {
    let mut f = Fixture::new();
    let exec = f.start(REMOTE_WF, json!({"wait": true}));
    f.idle().await;
    let before = f.rows(exec);
    assert_eq!(
        before.len(),
        1,
        "the run waits on the retry of its first step"
    );
    assert_eq!(
        before[0].values,
        code_values(),
        "scheduled before the change"
    );

    f.set(REMOTE_STEP, OVERRIDE);

    // AC1: a scheduled activity keeps its stored values.
    let first = f.rows(exec);
    assert_eq!(first.len(), 1, "the run still waits on its first step");
    assert_eq!(
        first[0].values,
        code_values(),
        "a scheduled row keeps its values"
    );

    f.advance(Duration::from_secs(5));
    f.idle().await;
    assert_eq!(f.state(exec), "COMPLETED");
    let rows = f.rows(exec);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].values, code_values(), "the first row never changes");
    // The row counts the attempts that failed. One failed, and its retry
    // ran under the stored budget. An override of one attempt would have
    // failed the run instead.
    assert_eq!(rows[0].attempt, 1, "one attempt of the first row failed");
    assert_eq!(
        f.calls.load(Ordering::SeqCst),
        2,
        "the retry of the first row runs under its stored budget, not the override of one attempt"
    );
    assert_eq!(
        rows[1].values,
        override_values(),
        "a typed call takes the override"
    );
    assert_eq!(
        rows[2].values,
        override_values(),
        "a raw call takes the override"
    );

    // AC2: replay of the run that spans the change succeeds.
    f.assert_replays(exec, REMOTE_WF, remote_wf).await;

    // AC4: a clear restores the code values.
    f.clear(REMOTE_STEP);
    let next = f.start(REMOTE_WF, json!({"wait": false}));
    f.idle().await;
    assert_eq!(f.state(next), "COMPLETED");
    let rows = f.rows(next);
    assert_eq!(rows.len(), 3);
    for row in rows {
        assert_eq!(row.values, code_values(), "a clear restores the code value");
    }
    f.assert_replays(next, REMOTE_WF, remote_wf).await;
}

/// An activity scheduled before its registration takes the override when
/// the first claim freezes its values.
///
/// A typed call resolves its retry policy and its `start_to_close` in the
/// context, at the schedule. So only the values that the command does not
/// carry take the override at the claim.
#[tokio::test]
async fn a_late_registration_freezes_the_override() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("late.db");
    let mut rt = SqliteRuntime::open(&path).expect("open");
    rt.register_workflow(&wf_info(REMOTE_WF, remote_wf));
    let exec = rt
        .start_workflow(REMOTE_WF, json!({"wait": false}))
        .expect("start");
    // With no body, the drive stops at the unregistered activity.
    assert!(rt.run_until_idle().await.is_err());
    let stored = change(&path, REMOTE_STEP, set_all(OVERRIDE), false)
        .expect("set")
        .expect("a row");
    rt.run_defaults()
        .write_through_activity(REMOTE_STEP, stored.fields);
    rt.register_activity_with_body(&act_info(REMOTE_STEP), Ok);
    rt.run_until_idle().await.expect("drive");
    let conn = rusqlite::Connection::open(&path).expect("open");
    let frozen: (u32, i64, i64, i64) = conn
        .query_row(
            "SELECT max_attempts, heartbeat_timeout_ms, schedule_to_start_ms, \
             schedule_to_close_at - scheduled_at \
             FROM harvest_tasks WHERE exec_id = ?1 ORDER BY seq LIMIT 1",
            [exec.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .expect("the first row");
    assert_eq!(
        frozen,
        (CODE_ATTEMPTS, 45_000, 120_000, 1_200_000),
        "the claim freezes the override of each value that the command does not carry"
    );
}

/// The retry `max_attempts` and `start_to_close` of each
/// `LocalActivityScheduled` of a history.
fn frozen(history: &[WorkflowEvent]) -> Vec<(Option<u32>, Option<Duration>)> {
    history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::LocalActivityScheduled {
                retry_policy,
                start_to_close_nanos,
                ..
            } => Some((
                retry_policy.as_ref().map(|p| p.max_attempts),
                start_to_close_nanos.map(Duration::from_nanos),
            )),
            _ => None,
        })
        .collect()
}

/// AC3.
///
/// The first run freezes the code values, then retries after the change.
/// An override of one attempt would fail it at once. It keeps its frozen
/// budget and completes. A run started after the change freezes the
/// override.
#[tokio::test]
async fn a_local_activity_frozen_before_the_change_keeps_its_frozen_values() {
    let mut f = Fixture::new();
    let exec = f.start(LOCAL_WF, json!(1));
    f.idle().await;
    assert_eq!(f.state(exec), "RUNNING", "the retry waits for the clock");
    assert_eq!(f.calls.load(Ordering::SeqCst), 1);

    let local_override = ActivityDefaultFields {
        retry: RetryLimits {
            max_attempts: Some(1),
            ..RetryLimits::default()
        },
        start_to_close: Some(Duration::from_secs(45)),
        ..ActivityDefaultFields::default()
    };
    f.set(LOCAL_STEP, local_override);

    f.advance(Duration::from_secs(5));
    f.idle().await;
    assert_eq!(f.state(exec), "COMPLETED");
    let history = f.rt.load_history(exec).expect("history");
    assert_eq!(
        frozen(&history),
        vec![(Some(CODE_ATTEMPTS), Some(CODE_STC))],
        "the recovery appends no new schedule and keeps the frozen values"
    );
    assert_eq!(
        f.calls.load(Ordering::SeqCst),
        2,
        "the recovery retried under the frozen budget"
    );
    f.assert_replays(exec, LOCAL_WF, local_wf).await;

    // A local activity scheduled after the change freezes the override.
    let next = f.start(LOCAL_WF, json!(2));
    f.idle().await;
    assert_eq!(f.state(next), "COMPLETED");
    let history = f.rt.load_history(next).expect("history");
    assert_eq!(
        frozen(&history),
        vec![(Some(1), Some(Duration::from_secs(45)))]
    );
    f.assert_replays(next, LOCAL_WF, local_wf).await;
}
