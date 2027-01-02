//! Unit tests of the runtime.

use autumn_harvest::{ActivityExecId, ExecutionId, TimerId, WorkflowCommand};
use rusqlite::Connection;

use crate::MAX_PAYLOAD_DEPTH;
use crate::runtime::checks::check_depth;
use crate::runtime::commands::{persist_scheduled_activity, persist_started_timer};
use crate::runtime::features::command_name;
use crate::{SqliteError, queue, schema, store};
use serde_json::Value;

fn open() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(schema::SCHEMA).unwrap();
    crate::codec::install_identity(&conn).unwrap();
    schema::migrate(&conn).unwrap();
    conn
}

// Issue #2026: a race can name a losing child it never started. That child
// has no row. The teardown skips it, as Postgres does, and changes nothing.
#[test]
fn a_race_loser_child_with_no_row_is_skipped() {
    let conn = open();
    let parent = ExecutionId::new();
    store::insert_execution(
        &conn,
        parent,
        "wf",
        &parent.to_string(),
        &serde_json::json!(0),
    )
    .unwrap();
    let changed = crate::runtime::terminal::apply_cancel_race_losers(
        &conn,
        parent,
        autumn_harvest::context::LoserCancelReason::RaceLoser,
        (&[], &[ExecutionId::new()], &[]),
        (0, crate::runtime::Fire::Off),
        &mut crate::runtime::terminal::RaceLosers::default(),
    )
    .unwrap();
    assert!(!changed);
    assert!(store::load_history(&conn, parent).unwrap().is_empty());
}

fn insert_run(conn: &Connection) -> ExecutionId {
    let exec = ExecutionId::new();
    store::insert_execution(conn, exec, "wf", &exec.to_string(), &serde_json::json!(0)).unwrap();
    exec
}

/// The teardown of one race that lost its deadline timer `id`.
fn teardown(id: &str) -> WorkflowCommand {
    WorkflowCommand::CancelRaceLosers {
        reason: autumn_harvest::context::LoserCancelReason::RaceLoser,
        activities: vec![],
        children: vec![],
        timers: vec![TimerId::new(id)],
    }
}

/// Applies each teardown of `batch`, and arms each `StartTimer` of it.
/// Returns whether each teardown changed a row.
fn apply_batch(conn: &Connection, exec: ExecutionId, batch: &[WorkflowCommand]) -> Vec<bool> {
    let mut losers = crate::runtime::terminal::RaceLosers::of_batch(batch);
    let mut changed = Vec::new();
    for cmd in batch {
        losers.before(cmd);
        match cmd {
            WorkflowCommand::CancelRaceLosers { reason, timers, .. } => changed.push(
                crate::runtime::terminal::apply_cancel_race_losers(
                    conn,
                    exec,
                    *reason,
                    (&[], &[], timers.as_slice()),
                    (0, crate::runtime::Fire::Off),
                    &mut losers,
                )
                .unwrap(),
            ),
            WorkflowCommand::StartTimer { timer_id, .. } => {
                queue::enqueue_timer(conn, exec, timer_id.as_str(), 1).unwrap();
            }
            other => panic!("unexpected command {other:?}"),
        }
    }
    changed
}

fn timer_rows(conn: &Connection, exec: ExecutionId) -> Vec<String> {
    let mut ids: Vec<String> = queue::timer_ids_up_to(conn, exec, 100)
        .unwrap()
        .unwrap()
        .into_iter()
        .collect();
    ids.sort();
    ids
}

// A group of teardowns deletes each pending timer that it names, once. A
// fired timer, a timer that no race names and the timers of another run stay.
#[test]
fn a_group_of_race_teardowns_deletes_only_its_pending_timers() {
    let conn = open();
    let (exec, other) = (insert_run(&conn), insert_run(&conn));
    for id in ["a", "fired", "kept"] {
        queue::enqueue_timer(&conn, exec, id, 1).unwrap();
    }
    queue::enqueue_timer(&conn, other, "a", 1).unwrap();
    queue::mark_timer_fired(&conn, exec, "fired").unwrap();
    let batch = ["gone", "a", "fired", "a"].map(teardown);
    assert_eq!(
        apply_batch(&conn, exec, &batch),
        [false, true, false, false]
    );
    assert_eq!(timer_rows(&conn, exec), ["fired", "kept"]);
    assert_eq!(timer_rows(&conn, other), ["a"]);
}

// A run can hold more timer rows than the batch names. The teardown then
// deletes by id, and still finds its row.
#[test]
fn a_race_teardown_finds_its_timer_among_many_rows() {
    let conn = open();
    let exec = insert_run(&conn);
    for i in 0..9 {
        queue::enqueue_timer(&conn, exec, &format!("t{i}"), 1).unwrap();
    }
    let batch = ["t8", "gone"].map(teardown);
    assert_eq!(apply_batch(&conn, exec, &batch), [true, false]);
    assert_eq!(timer_rows(&conn, exec).len(), 8);
}

// A command between two teardowns can arm the timer that the second one
// names. The read of the first teardown does not have that row.
#[test]
fn a_race_teardown_deletes_a_timer_that_its_own_batch_armed() {
    let conn = open();
    let exec = insert_run(&conn);
    let (result_tx, _rx) = tokio::sync::oneshot::channel();
    let batch = [
        teardown("x"),
        teardown("y"),
        WorkflowCommand::StartTimer {
            timer_id: TimerId::new("late"),
            duration_secs: 1,
            result_tx,
        },
        teardown("late"),
    ];
    assert_eq!(apply_batch(&conn, exec, &batch), [false, false, true]);
    assert_eq!(timer_rows(&conn, exec), Vec::<String>::new());
}

// Issue #2026: a dropped drive can leave an activity task `RUNNING`. A
// hard cancel from another run ends the run, so no drive reclaims that
// row later. The seal removes it with the pending ones.
#[test]
fn a_hard_cancel_removes_a_stranded_running_task() {
    let conn = open();
    let exec = ExecutionId::new();
    store::insert_execution(&conn, exec, "wf", &exec.to_string(), &serde_json::json!(0)).unwrap();
    queue::enqueue_activity(
        &conn,
        exec,
        ActivityExecId::new(),
        "work",
        &serde_json::json!(0),
        "default",
        0,
        None,
        None,
        None,
        None,
        false,
    )
    .unwrap();
    conn.execute("UPDATE harvest_tasks SET state = 'RUNNING'", [])
        .unwrap();

    crate::composition::cancel_execution(&conn, exec, "ops", 0, crate::runtime::Fire::Off).unwrap();

    let left: i64 = conn
        .query_row("SELECT COUNT(*) FROM harvest_tasks", [], |r| r.get(0))
        .unwrap();
    assert_eq!(left, 0, "the stranded task row must go");
}

// ── unsupported_activity_feature audit (issue #1069) ──────────────────────────
//
// The THIRD author-declared-feature ingress surface: dispatch-time `ActivityInfo`
// defaults the Postgres worker enforces but which are NOT carried on the
// `ScheduleActivity` command. This pins the honor/reject/inert partition
// directly against the private audit fn. Struct-update over a macro-built base
// `ActivityInfo` flips one field at a time. `register_activity` (public)
// drives the same fn's panic path in `tests/activity_info_features.rs`.
mod activity_audit {
    use std::time::Duration;

    use autumn_harvest::ActivityInfo;
    use autumn_harvest::policy::{CircuitBreakerPolicy, RetryPolicy};
    use autumn_harvest::prelude::*;

    use crate::runtime::features::unsupported_activity_feature;

    // A minimal, plain remote activity — its `_info()` supplies a real
    // `ActivityHandlerFn` for `..base_info()` struct-update. Its await-free body
    // is never run (the audit reads only the info), so `unused_async` is allowed.
    #[activity]
    #[allow(clippy::unused_async)]
    async fn base_act(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }

    fn base_info() -> ActivityInfo {
        base_act_info()
    }

    fn rejected_feature(info: &ActivityInfo) -> Option<&'static str> {
        unsupported_activity_feature(info).map(|(feature, _)| feature)
    }

    #[test]
    fn a_plain_activity_is_registrable() {
        // No declared defaults at all → nothing to reject.
        assert_eq!(rejected_feature(&base_info()), None);
    }

    #[test]
    fn honored_and_inert_fields_do_not_reject() {
        // HONORED (handled by register_activity, not reported by the audit):
        // Issue #2029: a local activity runs inline.
        assert_eq!(
            rejected_feature(&ActivityInfo {
                is_local: true,
                ..base_info()
            }),
            None,
        );
        assert_eq!(
            rejected_feature(&ActivityInfo {
                default_schedule_to_close: Some(Duration::from_secs(5)),
                ..base_info()
            }),
            None,
            "schedule_to_close is HONORED (persisted + enforced), not rejected",
        );
        assert_eq!(
            rejected_feature(&ActivityInfo {
                default_retry_policy: Some(RetryPolicy::fixed(3, Duration::from_secs(1))),
                ..base_info()
            }),
            None,
            "retry policy is honored (fallback attempt cap + per-dispatch command)",
        );
        assert_eq!(
            rejected_feature(&ActivityInfo {
                default_start_to_close: Some(Duration::from_secs(2)),
                ..base_info()
            }),
            None,
            "start_to_close is honored via the ScheduleActivity command",
        );
        assert_eq!(
            rejected_feature(&ActivityInfo {
                default_queue: Some("email"),
                ..base_info()
            }),
            None,
            "queue is recorded (single-writer routing is a no-op)",
        );
        // This audit passes a lone concurrency_key. The dispatch checks at
        // registration refuse it, as the Postgres builder does.
        assert_eq!(
            rejected_feature(&ActivityInfo {
                concurrency_key: Some("tenant"),
                ..base_info()
            }),
            None,
            "the feature audit passes a lone concurrency_key",
        );
    }

    #[test]
    fn only_a_refusal_of_postgres_is_reported() {
        // Postgres refuses a total deadline on a local activity, so this
        // backend refuses it too, by name.
        assert_eq!(
            rejected_feature(&ActivityInfo {
                is_local: true,
                default_schedule_to_close: Some(Duration::from_secs(10)),
                ..base_info()
            }),
            Some("schedule_to_close on a local activity"),
        );
        // Each dispatch option passes the audit. Registration honors it, and
        // the `dispatch` module checks its value.
        let honored = [
            ActivityInfo {
                default_schedule_to_start: Some(Duration::from_secs(300)),
                ..base_info()
            },
            ActivityInfo {
                default_heartbeat_timeout: Some(Duration::from_secs(10)),
                ..base_info()
            },
            ActivityInfo {
                circuit_breaker: Some(CircuitBreakerPolicy::new(
                    3,
                    Duration::from_secs(30),
                    Duration::from_secs(10),
                )),
                ..base_info()
            },
            ActivityInfo {
                rate_limit_rps: Some(10.0),
                ..base_info()
            },
            ActivityInfo {
                rate_limit_rps: Some(10.0),
                rate_limit_key_expr: Some("input.tenant_id"),
                ..base_info()
            },
            ActivityInfo {
                max_concurrent: Some(4),
                ..base_info()
            },
            ActivityInfo {
                requires: Some("gpu=true"),
                ..base_info()
            },
            ActivityInfo {
                max_input_bytes: Some(8 * 1024 * 1024),
                ..base_info()
            },
            ActivityInfo {
                max_result_bytes: Some(8 * 1024 * 1024),
                ..base_info()
            },
        ];
        for info in &honored {
            assert_eq!(rejected_feature(info), None, "{info:?}");
        }
    }
}

// Issue #2029: a positive delay or timeout never rounds down to zero.
#[test]
fn duration_to_millis_ceil_rounds_a_fraction_up() {
    use std::time::Duration;

    use crate::runtime::support::duration_to_millis_ceil;
    assert_eq!(duration_to_millis_ceil(Duration::ZERO), 0);
    assert_eq!(duration_to_millis_ceil(Duration::from_micros(1)), 1);
    assert_eq!(duration_to_millis_ceil(Duration::from_micros(1_500)), 2);
    assert_eq!(duration_to_millis_ceil(Duration::from_millis(7)), 7);
    assert_eq!(duration_to_millis_ceil(Duration::MAX), i64::MAX);
}

// `command_name` is EXHAUSTIVE (no `_ => "Unknown"` arm). A future core
// variant is a compile error here, not a silent "Unknown" (issue #1069).
#[test]
fn timer_commands_are_named() {
    let arm = WorkflowCommand::ArmTimer {
        timer_id: TimerId::new("t".to_string()),
        duration_secs: 1,
        for_await: false,
    };
    let cancel = WorkflowCommand::CancelTimer {
        timer_id: TimerId::new("t".to_string()),
    };
    assert_eq!(command_name(&arm), "ArmTimer");
    assert_eq!(command_name(&cancel), "CancelTimer");
}

fn scheduled_count(conn: &Connection, exec: ExecutionId) -> usize {
    store::load_history(conn, exec)
        .unwrap()
        .iter()
        .filter(|e| matches!(e, autumn_harvest::WorkflowEvent::ActivityScheduled { .. }))
        .count()
}

fn task_row_count(conn: &Connection) -> i64 {
    conn.query_row("SELECT COUNT(*) FROM harvest_tasks", [], |r| r.get(0))
        .unwrap()
}

// AC6: the dispatch pair (ActivityScheduled event + task-queue row) rolls
// back together. A scheduled event without its row would wedge the run at
// Stuck on reload.
#[test]
fn schedule_activity_pair_rolls_back_together() {
    let mut conn = open();
    let exec = ExecutionId::new();
    store::insert_execution(
        &conn,
        exec,
        "wf",
        &exec.to_string(),
        &serde_json::json!(null),
    )
    .unwrap();

    {
        let tx = conn.transaction().unwrap();
        persist_scheduled_activity(
            &tx,
            exec,
            ActivityExecId::new(),
            "act",
            &serde_json::json!({}),
            "default",
            0,
            None,
            None,
            None,
            None,
            false,
            None,
        )
        .unwrap();
        // Drop `tx` WITHOUT commit → rollback.
    }

    assert_eq!(scheduled_count(&conn, exec), 0, "event must roll back");
    assert_eq!(task_row_count(&conn), 0, "task row must roll back");
}

// AC6: on commit BOTH land together.
#[test]
fn schedule_activity_pair_commits_together() {
    let mut conn = open();
    let exec = ExecutionId::new();
    store::insert_execution(
        &conn,
        exec,
        "wf",
        &exec.to_string(),
        &serde_json::json!(null),
    )
    .unwrap();

    {
        let tx = conn.transaction().unwrap();
        persist_scheduled_activity(
            &tx,
            exec,
            ActivityExecId::new(),
            "act",
            &serde_json::json!({}),
            "default",
            0,
            None,
            None,
            None,
            None,
            false,
            None,
        )
        .unwrap();
        tx.commit().unwrap();
    }

    assert_eq!(scheduled_count(&conn, exec), 1);
    assert_eq!(task_row_count(&conn), 1);
}

// AC6: the timer dispatch pair (TimerStarted event + timer row) is likewise
// atomic.
#[test]
fn start_timer_pair_rolls_back_together() {
    let mut conn = open();
    let exec = ExecutionId::new();
    store::insert_execution(
        &conn,
        exec,
        "wf",
        &exec.to_string(),
        &serde_json::json!(null),
    )
    .unwrap();

    {
        let tx = conn.transaction().unwrap();
        persist_started_timer(&tx, exec, &TimerId::new("t1"), 60, 60).unwrap();
    }

    assert!(store::load_history(&conn, exec).unwrap().is_empty());
    assert!(!queue::has_unfired_timer(&conn, exec).unwrap());
}

/// A value of `depth` nested one-element arrays.
fn nested(depth: usize) -> Value {
    let mut value = Value::Null;
    for _ in 0..depth {
        value = Value::Array(vec![value]);
    }
    value
}

/// Take a nested value apart from the inside out. A plain drop recurses.
fn tear_down(mut value: Value) {
    while let Value::Array(mut items) = value {
        value = items.pop().unwrap_or(Value::Null);
    }
}

#[test]
fn check_depth_walks_a_huge_value_without_recursion() {
    // A recursive walk overflows the call stack long before this depth.
    let deep = nested(100_000);
    let err = check_depth("memo", &deep).unwrap_err();
    assert!(matches!(
        err,
        SqliteError::PayloadTooDeep { kind: "memo", cap_depth } if cap_depth == MAX_PAYLOAD_DEPTH
    ));
    tear_down(deep);
}

/// Registration of each `WorkflowInfo` field. The runtime honors each field
/// that changes execution or admission, so none of them panics.
// The `#[workflow]` macro references the input param and holds no `.await`. So
// a deliberately-minimal base workflow reads as an unused-underscore-binding /
// unused-async through the expansion. The integration test files allow the same.
#[allow(clippy::used_underscore_binding, clippy::unused_async)]
mod feature_gate_tests {
    use std::time::Duration;

    use autumn_harvest::concurrency::ConcurrencyPolicy;
    use autumn_harvest::debounce::DebouncePolicy;
    use autumn_harvest::event_batch::BatchPolicy;
    use autumn_harvest::policy::RetryPolicy;
    use autumn_harvest::prelude::*;
    use autumn_harvest::quota::QuotaPolicy;
    use autumn_harvest::throttle::ThrottlePolicy;

    // A minimal workflow with no execution or admission field set. Each case
    // changes its macro-generated `WorkflowInfo`.
    #[workflow]
    async fn base_wf(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
        let _ = ctx;
        Ok(0)
    }

    /// Register `info` on a fresh runtime. A refusal would panic here.
    fn registers(info: &WorkflowInfo) {
        let mut rt = crate::runtime::SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(info);
    }

    #[test]
    fn every_admission_field_registers() {
        let mut info = base_wf_info();
        info.concurrency = Some(ConcurrencyPolicy::new("input.tenant_id", 10));
        info.quota = Some(QuotaPolicy::new("input.tenant_id").with_max_active_executions(100));
        info.max_input_bytes = Some(8 * 1024 * 1024);
        info.throttle = Some(
            ThrottlePolicy::from_rate_str("100/m", Some(20.0), Some("input.k"), None)
                .expect("valid rate"),
        );
        registers(&info);

        let mut info = base_wf_info();
        info.debounce = Some(DebouncePolicy {
            key_expr: "input.k",
            window: Duration::from_secs(30),
            max_wait: None,
        });
        registers(&info);

        let mut info = base_wf_info();
        info.batch = Some(BatchPolicy {
            key_expr: "input.k".to_string(),
            max_size: 10,
            max_wait: Duration::from_secs(30),
        });
        registers(&info);
    }

    #[test]
    #[should_panic(expected = "the concurrency limit must be at least 1")]
    fn a_zero_concurrency_limit_is_refused() {
        let mut info = base_wf_info();
        info.concurrency = Some(ConcurrencyPolicy::new("input.k", 0));
        registers(&info);
    }

    #[test]
    #[should_panic(expected = "the throttle burst must be a finite number >= 1.0")]
    fn a_throttle_burst_under_one_token_is_refused() {
        let mut info = base_wf_info();
        let mut throttle =
            ThrottlePolicy::from_rate_str("1/s", None, None, None).expect("valid rate");
        throttle.burst = 0.5;
        info.throttle = Some(throttle);
        registers(&info);
    }

    #[test]
    #[should_panic(expected = "the throttle refill_per_sec must be a finite number > 0")]
    fn a_throttle_with_no_refill_is_refused() {
        let mut info = base_wf_info();
        let mut throttle =
            ThrottlePolicy::from_rate_str("1/s", None, None, None).expect("valid rate");
        throttle.refill_per_sec = 0.0;
        info.throttle = Some(throttle);
        registers(&info);
    }

    #[test]
    fn pure_metadata_and_observability_register() {
        // These fields change no execution here.
        let mut info = base_wf_info();
        info.owner = Some("payments-team");
        info.runbook_url = Some("https://runbook.example/x");
        info.severity = Some("high");
        info.description = Some("does a thing");
        info.input_schema = Some(|| serde_json::json!({"type": "integer"}));
        info.output_schema = Some(|| serde_json::json!({"type": "integer"}));
        info.error_schema = Some(|| serde_json::json!({"type": "string"}));
        info.declared_activities = Some(&["some_activity"]);
        info.declared_children = Some(&["some_child"]);
        registers(&info);
    }

    /// Run `f` and return everything it logged at `WARN` or above.
    fn warnings_during(f: impl FnOnce()) -> String {
        use std::sync::{Arc, Mutex};

        #[derive(Clone, Default)]
        struct Sink(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Sink {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Sink {
            type Writer = Self;
            fn make_writer(&'a self) -> Self {
                self.clone()
            }
        }

        let sink = Sink::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(sink.clone())
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, f);
        let bytes = sink.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    // Issue #2488: `mcp` is inert here, so registration must say so.
    #[test]
    fn an_mcp_workflow_warns_at_registration_and_still_runs() {
        let mut info = base_wf_info();
        info.mcp = true;
        let mut rt = crate::runtime::SqliteRuntime::open_in_memory().unwrap();
        let logged = warnings_during(|| rt.register_workflow(&info));
        assert_eq!(logged.lines().count(), 1, "exactly one event: {logged}");
        assert!(logged.contains("WARN"), "warn level: {logged}");
        assert!(
            logged.contains("workflow=\"base_wf\""),
            "names the workflow: {logged}"
        );
        assert!(
            logged.contains("no HTTP edge"),
            "gives the reason: {logged}"
        );
        assert!(
            rt.start_workflow("base_wf", serde_json::json!(1)).is_ok(),
            "the workflow still starts"
        );
    }

    #[test]
    fn an_mcp_workflow_does_not_warn_when_the_caller_serves_mcp() {
        let mut info = base_wf_info();
        info.mcp = true;
        let mut rt = crate::runtime::SqliteRuntime::open_in_memory().unwrap();
        let logged = warnings_during(|| rt.register_workflow_mcp_served(&info));
        assert!(logged.is_empty(), "no warning expected: {logged}");
        assert!(
            rt.start_workflow("base_wf", serde_json::json!(1)).is_ok(),
            "the workflow still starts"
        );
    }

    #[test]
    fn a_workflow_without_mcp_does_not_warn() {
        let mut rt = crate::runtime::SqliteRuntime::open_in_memory().unwrap();
        let logged = warnings_during(|| rt.register_workflow(&base_wf_info()));
        assert!(logged.is_empty(), "no warning expected: {logged}");
    }

    // Issue #2029: the timeout and the workflow retry are honored.
    #[test]
    fn execution_timeout_and_retry_policy_register() {
        let mut info = base_wf_info();
        info.execution_timeout = Some(Duration::from_secs(30));
        info.retry_policy = Some(RetryPolicy::fixed(2, Duration::from_secs(1)));
        registers(&info);
    }

    // ── Payload caps: direct "nothing persisted" proofs (issue #252) ───────────
    //
    // These reuse `base_wf` and access the runtime's private `conn` (a descendant
    // module of `runtime`) to assert the ROW COUNTS directly. That is the
    // strongest proof that an oversized ingress payload never enters storage.

    // Issue #1069: an oversized START input is rejected BEFORE the insert
    // transaction is opened — no execution row, no `WorkflowStarted` event. RED
    // pre-fix: both were inserted.
    #[test]
    fn oversized_start_input_persists_nothing() {
        let mut rt = crate::runtime::SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(&base_wf_info());

        let big = serde_json::json!("x".repeat(2 * 1024 * 1024 + 1)); // > 2 MiB
        let err = rt.start_workflow("base_wf", big).unwrap_err();
        assert!(
            matches!(
                err,
                crate::SqliteError::PayloadTooLarge {
                    kind: "workflow_input",
                    ..
                }
            ),
            "got {err:?}"
        );

        let execs: i64 = rt
            .conn
            .query_row("SELECT COUNT(*) FROM harvest_executions", [], |r| r.get(0))
            .unwrap();
        let events: i64 = rt
            .conn
            .query_row("SELECT COUNT(*) FROM harvest_events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(execs, 0, "no execution row persisted");
        assert_eq!(events, 0, "no WorkflowStarted event persisted");
    }

    // Issue #1069: an oversized signal payload to a RUNNING target is rejected at
    // ingress — no `harvest_signals` row staged. A fresh (undriven) execution is
    // RUNNING, so the cap check (which runs AFTER the not-found/terminal checks)
    // is reached. RED pre-fix: the oversized row staged.
    #[test]
    fn oversized_signal_payload_stages_no_row() {
        let mut rt = crate::runtime::SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(&base_wf_info());
        let exec = rt.start_workflow("base_wf", serde_json::json!(0)).unwrap();

        let big = serde_json::json!("y".repeat(256 * 1024 + 1)); // > 256 KiB
        let err = rt.send_signal(exec, "go", big).unwrap_err();
        assert!(
            matches!(
                err,
                crate::SqliteError::PayloadTooLarge {
                    kind: "signal_payload",
                    ..
                }
            ),
            "got {err:?}"
        );

        let signals: i64 = rt
            .conn
            .query_row("SELECT COUNT(*) FROM harvest_signals", [], |r| r.get(0))
            .unwrap();
        assert_eq!(signals, 0, "no signal row staged");
    }

    /// Counts the staged rows of signal `name`.
    fn staged(rt: &crate::runtime::SqliteRuntime, name: &str) -> i64 {
        rt.conn
            .query_row(
                "SELECT COUNT(*) FROM harvest_signals WHERE name = ?1",
                [name],
                |r| r.get(0),
            )
            .unwrap()
    }

    // Issue #1985: a promise signal must carry a settlement, as on Postgres.
    #[test]
    fn a_promise_signal_without_a_settlement_stages_no_row() {
        let mut rt = crate::runtime::SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(&base_wf_info());
        let exec = rt.start_workflow("base_wf", serde_json::json!(0)).unwrap();

        let name = "harvest.promise:approval";
        let err = rt
            .send_signal(exec, name, serde_json::json!("not a settlement"))
            .unwrap_err();
        assert!(
            matches!(err, crate::SqliteError::InvalidSignal(_)),
            "got {err:?}"
        );
        assert_eq!(staged(&rt, name), 0, "no signal row staged");
    }

    // Issue #1985: a promise settles once. A second settlement stages no row,
    // as the Postgres idempotency key drops it. Other signals still stage
    // every send.
    #[test]
    fn a_second_promise_settlement_stages_no_row() {
        let mut rt = crate::runtime::SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(&base_wf_info());
        let exec = rt.start_workflow("base_wf", serde_json::json!(0)).unwrap();

        let name = "harvest.promise:approval";
        let first =
            autumn_harvest::durable_promise::PromiseSettlement::resolved(serde_json::json!(1))
                .to_value();
        let second =
            autumn_harvest::durable_promise::PromiseSettlement::rejected("late").to_value();
        rt.send_signal(exec, name, first).unwrap();
        rt.send_signal(exec, name, second).unwrap();
        assert_eq!(staged(&rt, name), 1, "only the first settlement stages");

        rt.send_signal(exec, "go", serde_json::json!(1)).unwrap();
        rt.send_signal(exec, "go", serde_json::json!(2)).unwrap();
        assert_eq!(staged(&rt, "go"), 2, "other signals stage every send");
    }

    // Issue #1985: a retried settlement after the run ends is a no-op, as on
    // Postgres. A settlement the run never had still fails on a terminal run.
    #[test]
    fn a_retried_settlement_after_the_run_ends_is_a_no_op() {
        let mut rt = crate::runtime::SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(&base_wf_info());
        let exec = rt.start_workflow("base_wf", serde_json::json!(0)).unwrap();

        let name = "harvest.promise:approval";
        let settlement =
            autumn_harvest::durable_promise::PromiseSettlement::resolved(serde_json::json!(1))
                .to_value();
        rt.send_signal(exec, name, settlement.clone()).unwrap();
        rt.conn
            .execute(
                "UPDATE harvest_signals SET delivered = 1 WHERE name = ?1",
                [name],
            )
            .unwrap();
        rt.conn
            .execute(
                "UPDATE harvest_executions SET state = 'COMPLETED' WHERE exec_id = ?1",
                [exec.to_string()],
            )
            .unwrap();

        rt.send_signal(exec, name, settlement.clone()).unwrap();
        assert_eq!(staged(&rt, name), 1, "the retry stages no row");

        let err = rt
            .send_signal(exec, "harvest.promise:other", settlement)
            .unwrap_err();
        assert!(
            matches!(err, crate::SqliteError::WorkflowNotRunning { .. }),
            "got {err:?}"
        );
        let err = rt
            .send_signal(exec, "go", serde_json::json!(1))
            .unwrap_err();
        assert!(
            matches!(err, crate::SqliteError::WorkflowNotRunning { .. }),
            "got {err:?}"
        );
    }
}

/// The panic strike map forgets a run that another run seals (issue #2026).
// The `#[workflow]` macro references the input param through its expansion.
#[allow(clippy::used_underscore_binding, clippy::unused_async)]
mod panic_strike_tests {
    use autumn_harvest::ParentClosePolicy;
    use autumn_harvest::prelude::*;
    use serde_json::{Value, json};

    use crate::SqliteError;
    use crate::runtime::{RunState, SqliteRuntime};

    #[workflow]
    async fn always_panics(_ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
        panic!("kaboom")
    }

    #[workflow]
    async fn cancels_target(ctx: &WorkflowContext, target: ExecutionId) -> Result<(), String> {
        ctx.request_cancel_external_workflow(target)
            .await
            .map_err(|e| e.to_string())
    }

    #[tokio::test]
    async fn a_run_cancelled_by_another_run_loses_its_strikes() {
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(&always_panics_info());
        rt.register_workflow(&cancels_target_info());
        let target = rt.start_workflow("always_panics", json!(0)).unwrap();
        let err = rt.run_until_blocked(target).await.unwrap_err();
        assert!(
            matches!(err, SqliteError::WorkflowPanicked { .. }),
            "{err:?}"
        );
        assert_eq!(rt.workflow_panic_strikes.get(&target), Some(&1));

        let canceller = rt.start_workflow("cancels_target", json!(target)).unwrap();
        let state = rt.run_until_blocked(canceller).await.unwrap();

        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        assert!(
            rt.workflow_panic_strikes.is_empty(),
            "the sealed run is forgotten"
        );
    }

    /// Spawns `always_panics` detached under `request_cancel`, then waits.
    #[workflow]
    async fn spawns_panicker(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
        ctx.spawn_child_workflow_detached_raw(
            "always_panics",
            json!(0),
            ParentClosePolicy::RequestCancel,
        )
        .map_err(|e| e.to_string())?;
        ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
    }

    #[tokio::test]
    async fn a_terminate_cascade_forgets_the_strikes_of_descendants() {
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(&always_panics_info());
        rt.register_workflow(&spawns_panicker_info());
        let parent = rt.start_workflow("spawns_panicker", json!(0)).unwrap();
        rt.run_until_blocked(parent).await.unwrap();
        strike_detached_child(&mut rt, parent).await;

        rt.terminate(parent, "ops").unwrap();

        assert!(
            rt.workflow_panic_strikes.is_empty(),
            "the cascade is forgotten"
        );
    }

    /// Give the detached child of `parent` one panic strike.
    async fn strike_detached_child(rt: &mut SqliteRuntime, parent: ExecutionId) {
        let child = rt
            .load_history(parent)
            .unwrap()
            .iter()
            .find_map(|e| match e {
                WorkflowEvent::ChildWorkflowSpawnedDetached { child_id, .. } => Some(*child_id),
                _ => None,
            })
            .unwrap();
        rt.run_until_blocked(child).await.unwrap_err();
        assert_eq!(rt.workflow_panic_strikes.get(&child), Some(&1));
    }

    /// Spawns `always_panics` detached under `request_cancel`, waits for
    /// `go`, then waits for a mutex beside a signal, a refused batch.
    #[workflow]
    async fn spawns_then_unsupported(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
        ctx.spawn_child_workflow_detached_raw(
            "always_panics",
            json!(0),
            ParentClosePolicy::RequestCancel,
        )
        .map_err(|e| e.to_string())?;
        ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
        let (guard, _more) = tokio::join!(ctx.mutex("k").acquire(), ctx.wait_for_signal("more"));
        drop(guard);
        Ok(Value::Null)
    }

    #[tokio::test]
    async fn an_unsupported_seal_forgets_the_strikes_of_descendants() {
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(&always_panics_info());
        rt.register_workflow(&spawns_then_unsupported_info());
        let parent = rt
            .start_workflow("spawns_then_unsupported", json!(0))
            .unwrap();
        rt.run_until_blocked(parent).await.unwrap();
        strike_detached_child(&mut rt, parent).await;

        rt.send_signal(parent, "go", json!(1)).unwrap();
        let err = rt.run_until_blocked(parent).await.unwrap_err();

        assert!(matches!(err, SqliteError::Unsupported(_)), "{err:?}");
        assert!(
            rt.workflow_panic_strikes.is_empty(),
            "the cascade is forgotten"
        );
    }

    /// Spawns `always_panics` detached under `request_cancel`, then waits on
    /// an activity that no one registers.
    #[workflow]
    async fn spawns_then_waits_on_missing(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
        ctx.spawn_child_workflow_detached_raw(
            "always_panics",
            json!(0),
            ParentClosePolicy::RequestCancel,
        )
        .map_err(|e| e.to_string())?;
        ctx.execute_activity_raw("missing", json!(0), "default")
            .await
            .map_err(|e| e.to_string())
    }

    #[tokio::test]
    async fn an_error_path_cancel_forgets_the_strikes_of_descendants() {
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(&always_panics_info());
        rt.register_workflow(&spawns_then_waits_on_missing_info());
        let parent = rt
            .start_workflow("spawns_then_waits_on_missing", json!(0))
            .unwrap();
        let err = rt.run_until_blocked(parent).await.unwrap_err();
        assert!(
            matches!(err, SqliteError::UnregisteredActivity(_)),
            "{err:?}"
        );
        strike_detached_child(&mut rt, parent).await;

        rt.cancel(parent, "ops").unwrap();
        let state = rt.run_until_blocked(parent).await.unwrap();

        assert!(matches!(state, RunState::Cancelled(_)), "{state:?}");
        assert!(
            rt.workflow_panic_strikes.is_empty(),
            "the cascade is forgotten"
        );
    }
}

mod transaction_behavior_tests {
    use rusqlite::{Connection, ErrorCode};

    use crate::runtime::SqliteRuntime;

    /// A runtime transaction takes the write lock when it begins (issue
    /// #2469). A second writer on the file then waits for it, so the
    /// runtime never meets `SQLITE_BUSY_SNAPSHOT` after a read.
    #[test]
    fn a_runtime_transaction_takes_the_write_lock_at_begin() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let mut runtime = SqliteRuntime::open(&path).unwrap();
        let other = Connection::open(&path).unwrap();
        other.busy_timeout(std::time::Duration::ZERO).unwrap();

        let tx = runtime.conn.transaction().unwrap();
        let refused = other
            .execute_batch("CREATE TABLE IF NOT EXISTS probe (x INTEGER)")
            .unwrap_err();
        assert_eq!(refused.sqlite_error_code(), Some(ErrorCode::DatabaseBusy));
        tx.commit().unwrap();
        other
            .execute_batch("CREATE TABLE IF NOT EXISTS probe (x INTEGER)")
            .unwrap();
    }
}

mod replicated_open_tests {
    use crate::runtime::SqliteRuntime;

    fn autocheckpoint(runtime: &SqliteRuntime) -> i64 {
        runtime
            .conn
            .query_row("PRAGMA wal_autocheckpoint", [], |row| row.get(0))
            .unwrap()
    }

    /// A shipped file has one checkpointer: the replicator. A plain file
    /// checkpoints through the hook of its [`CommitSync`], which replaces the
    /// default hook.
    ///
    /// [`CommitSync`]: crate::commit_sync::CommitSync
    #[test]
    fn a_replicated_open_turns_the_auto_checkpoint_off() {
        let dir = tempfile::tempdir().unwrap();
        let plain = SqliteRuntime::open(dir.path().join("plain.db")).unwrap();
        assert!(plain.commit_sync.grouped(), "its hook checkpoints");
        let shipped = SqliteRuntime::open_replicated(dir.path().join("shipped.db")).unwrap();
        assert_eq!(autocheckpoint(&shipped), 0);
        assert!(!shipped.commit_sync.grouped());
    }

    /// The runtime records its fleet epoch and never lowers it.
    #[test]
    fn the_runtime_raises_the_fleet_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("acme.harvest.db");
        let runtime = SqliteRuntime::open_replicated(&path).unwrap();
        assert_eq!(crate::fleet_epoch::read(&path).unwrap(), 0);
        runtime.raise_fleet_epoch(4).unwrap();
        runtime.raise_fleet_epoch(2).unwrap();
        assert_eq!(crate::fleet_epoch::read(&path).unwrap(), 4);
    }
}

// The `#[workflow]` macro references the input param through its expansion.
#[allow(clippy::used_underscore_binding)]
mod claim_sync_tests {
    use autumn_harvest::prelude::*;
    use serde_json::{Value, json};

    use crate::runtime::{ActivitySpec, RunState, SqliteRuntime};

    /// A claim commit skips its sync only on a WAL file that `SQLite`
    /// checkpoints. See [`ClaimSync`](crate::worker::ClaimSync).
    #[test]
    fn only_a_plain_wal_file_defers_the_claim_sync() {
        use crate::worker::ClaimSync;

        let dir = tempfile::tempdir().unwrap();
        let file = SqliteRuntime::open(dir.path().join("plain.db")).unwrap();
        assert_eq!(file.claim_sync, ClaimSync::Deferred);

        let replicated = SqliteRuntime::open_replicated(dir.path().join("shipped.db")).unwrap();
        assert_eq!(replicated.claim_sync, ClaimSync::Full);

        let memory = SqliteRuntime::open_in_memory().unwrap();
        assert_eq!(memory.claim_sync, ClaimSync::Full);
    }

    /// A drive on a file leaves the connection at `synchronous = FULL`, so
    /// each commit after a claim is synced.
    #[tokio::test]
    async fn a_drive_on_a_file_leaves_the_commit_sync_on() {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = SqliteRuntime::open(dir.path().join("drive.db")).unwrap();
        rt.register_workflow(&one_activity_wf_info());
        rt.register_activity_raw("act", ActivitySpec::new(1, Ok));
        let exec = rt.start_workflow("one_activity_wf", json!(1)).unwrap();

        let state = rt.run_until_blocked(exec).await.unwrap();

        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let level: i64 = rt
            .conn
            .query_row("PRAGMA synchronous", [], |row| row.get(0))
            .unwrap();
        assert_eq!(level, 2, "the level is FULL after the drive");
    }

    #[workflow]
    async fn one_activity_wf(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
        ctx.execute_activity_raw("act", json!({"k": 1}), "default")
            .await
            .map_err(|e| e.to_string())
    }
}

mod statement_cache_tests {
    use rusqlite::StatementStatus;

    use crate::runtime::SqliteRuntime;

    /// How often `SQLite` compiled the cached statement `sql` again, after
    /// one use for each run id in `ids`.
    fn recompiles(runtime: &SqliteRuntime, sql: &str, ids: &[&str]) -> i32 {
        for id in ids {
            let mut stmt = runtime.conn.prepare_cached(sql).unwrap();
            let mut rows = stmt.query([id]).unwrap();
            while rows.next().unwrap().is_some() {}
        }
        let stmt = runtime.conn.prepare_cached(sql).unwrap();
        stmt.get_status(StatementStatus::RePrepare)
    }

    /// A cached drive statement keeps its plan when a run id is bound. Without
    /// the planner stability guarantee, `SQLite` compiles an index range
    /// statement again on each bind, and the cache saves nothing.
    #[test]
    fn a_cached_statement_is_not_compiled_again_on_a_bind() {
        let runtime = SqliteRuntime::open_in_memory().unwrap();
        for sql in [
            "SELECT MAX(seq) FROM harvest_events WHERE exec_id = ?1",
            "SELECT event_json FROM harvest_events WHERE exec_id = ?1 ORDER BY seq",
            "SELECT task_id FROM harvest_tasks WHERE state = 'PENDING' AND exec_id = ?1 \
             ORDER BY seq LIMIT 1",
        ] {
            assert_eq!(recompiles(&runtime, sql, &["a", "a", "b", "c"]), 0, "{sql}");
        }
    }
}

// The `#[workflow]` macro references the input param through its expansion.
#[allow(clippy::used_underscore_binding)]
mod history_cache_tests {
    use autumn_harvest::prelude::*;
    use serde_json::{Value, json};

    use crate::runtime::{ActivitySpec, RunState, SqliteRuntime};

    #[workflow]
    async fn works_waits_works(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
        let first = ctx
            .execute_activity_raw("act", json!({"step": 1}), "default")
            .await
            .map_err(|e| e.to_string())?;
        let signal: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
        let last = ctx
            .execute_activity_raw("act", json!({"step": 2}), "default")
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!([first, signal, last]))
    }

    #[workflow]
    async fn works_twice_then_waits(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
        let first = ctx
            .execute_activity_raw("act", json!({"step": 1}), "default")
            .await
            .map_err(|e| e.to_string())?;
        let second = ctx
            .execute_activity_raw("act", json!({"step": 2}), "default")
            .await
            .map_err(|e| e.to_string())?;
        let _signal: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
        Ok(json!([first, second]))
    }

    fn runtime(dir: &tempfile::TempDir, name: &str) -> SqliteRuntime {
        let mut rt = SqliteRuntime::open(dir.path().join(name)).unwrap();
        rt.register_workflow(&works_waits_works_info());
        rt.register_workflow(&works_twice_then_waits_info());
        rt.register_activity_raw("act", ActivitySpec::new(1, Ok));
        rt
    }

    /// The event types of a history. Ids and times differ between two runs.
    fn shape(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<String> {
        rt.load_history(exec)
            .unwrap()
            .iter()
            .map(|event| {
                serde_json::to_value(event).unwrap()["type"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect()
    }

    /// Drive one run to its signal wait, signal it, and drive it to its end.
    async fn drive(rt: &mut SqliteRuntime) -> (ExecutionId, Value) {
        let exec = rt.start_workflow("works_waits_works", json!(1)).unwrap();
        let blocked = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
        rt.send_signal(exec, "go", json!("now")).unwrap();
        match rt.run_until_blocked(exec).await.unwrap() {
            RunState::Completed(output) => (exec, output),
            other => panic!("the run must complete: {other:?}"),
        }
    }

    /// A blocked run stays warm, and a run that ends leaves the cache.
    #[tokio::test]
    async fn a_blocked_run_is_warm_and_an_ended_run_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(&dir, "warm.db");
        let exec = rt.start_workflow("works_waits_works", json!(1)).unwrap();

        let blocked = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
        assert!(rt.history_cache.holds(exec), "a blocked run stays warm");
        let warm = rt.history_cache.load(&rt.conn, exec).unwrap();
        assert_eq!(warm.events.len(), rt.load_history(exec).unwrap().len());
        rt.history_cache.keep(exec, warm);

        rt.send_signal(exec, "go", json!("now")).unwrap();
        let done = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(done, RunState::Completed(_)), "{done:?}");
        assert!(
            !rt.history_cache.holds(exec),
            "an ended run leaves the cache"
        );
    }

    /// The cache, the full load and the stored mark read one byte measure
    /// under a resizing codec. The drive takes its cap base from the cache,
    /// so that base equals the stored, encoded size of the history.
    #[tokio::test]
    async fn the_cache_and_the_stored_mark_read_one_byte_measure() {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(&dir, "measure.db");
        rt.set_payload_codecs(crate::codec::PadCodec::codecs())
            .unwrap();
        let exec = rt.start_workflow("works_waits_works", json!(1)).unwrap();
        let blocked = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");

        let plain: u64 = rt
            .load_history(exec)
            .unwrap()
            .iter()
            .map(|event| serde_json::to_string(event).unwrap().len() as u64)
            .sum();
        let summed: i64 = rt
            .conn
            .query_row(
                "SELECT SUM(length(CAST(event_json AS BLOB))) FROM harvest_events \
                  WHERE exec_id = ?1",
                [exec.to_string()],
                |row| row.get(0),
            )
            .unwrap();
        let summed = u64::try_from(summed).unwrap();
        assert!(summed > plain, "the codec grows the stored rows");

        let stored = crate::store::stored_mark(&rt.conn, exec).unwrap();
        assert_eq!(stored.bytes, summed);
        assert_eq!(
            crate::store::load_history_sized(&rt.conn, exec).unwrap().1,
            stored
        );
        assert!(rt.history_cache.holds(exec), "a blocked run stays warm");
        let warm = rt.history_cache.load(&rt.conn, exec).unwrap();
        assert_eq!(warm.mark(), stored, "the warm cache");
        rt.history_cache.clear();
        let cold = rt.history_cache.load(&rt.conn, exec).unwrap();
        assert_eq!(cold.mark(), stored, "the cold load");
    }

    /// The stored form of each event. `WorkflowEvent` has no `PartialEq`.
    fn stored_form(events: &[autumn_harvest::WorkflowEvent]) -> Vec<Value> {
        events
            .iter()
            .map(|event| serde_json::to_value(event).unwrap())
            .collect()
    }

    /// The executor can decline to give the history back. The cycle then
    /// reads the stored events again and puts its planned events on top, so
    /// it goes on with the history that it lent.
    #[tokio::test]
    async fn a_history_that_does_not_come_back_is_read_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(&dir, "declined.db");
        let exec = rt.start_workflow("works_waits_works", json!(1)).unwrap();
        let blocked = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
        rt.send_signal(exec, "go", json!("now")).unwrap();

        // What a cycle holds when it lends its history: the stored events and
        // the planned signal event.
        let mut loaded = rt.history_cache.load(&rt.conn, exec).unwrap();
        let stored = loaded.events.len();
        let ingest = rt.plan_ingest(exec, 0, stored, loaded.bytes).unwrap();
        loaded.events.extend(ingest.events().cloned());
        let lent = stored_form(&loaded.events);
        assert_eq!(lent.len(), stored + 1, "one planned signal event");

        loaded.events.clear();
        rt.take_back_history(exec, &mut loaded, None, &ingest)
            .unwrap();
        assert_eq!(
            stored_form(&loaded.events),
            lent,
            "read again, same history"
        );

        let returned = std::mem::take(&mut loaded.events);
        rt.take_back_history(exec, &mut loaded, Some(returned), &ingest)
            .unwrap();
        assert_eq!(stored_form(&loaded.events), lent, "given back as lent");

        // The cache keeps only the stored events, and the drive still ends.
        rt.history_cache.keep(exec, loaded);
        let done = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(done, RunState::Completed(_)), "{done:?}");
    }

    /// A drive with the cache writes the history that a drive with no cache
    /// writes, and returns the same result.
    #[tokio::test]
    async fn a_drive_with_the_cache_matches_a_drive_without_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut cached = runtime(&dir, "cached.db");
        let mut plain = runtime(&dir, "plain.db");
        plain.set_history_cache_bytes(0);

        let (cached_exec, cached_output) = drive(&mut cached).await;
        let (plain_exec, plain_output) = drive(&mut plain).await;

        assert_eq!(cached_output, plain_output);
        assert_eq!(shape(&cached, cached_exec), shape(&plain, plain_exec));
    }

    /// A fixture that damages a stored event through its own connection is
    /// seen by the next cycle of a warm run. The event is not the last one,
    /// so only the data version can show the change.
    #[tokio::test]
    async fn a_warm_run_sees_an_event_that_another_connection_rewrote() {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = runtime(&dir, "damaged.db");
        let exec = rt
            .start_workflow("works_twice_then_waits", json!(1))
            .unwrap();
        let blocked = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(blocked, RunState::WaitingSignal(_)), "{blocked:?}");
        assert!(rt.history_cache.holds(exec), "the run is warm");

        // Replace the first recorded activity result with another value.
        let mut raw = rusqlite::Connection::open(dir.path().join("damaged.db")).unwrap();
        let changed = crate::append_only::with_guard_off(&mut raw, |tx| {
            tx.execute(
                "UPDATE harvest_events \
                 SET event_json = replace(event_json, '\"step\":1', '\"step\":41') \
                 WHERE exec_id = ?1 AND event_json LIKE '%ActivityCompleted%' \
                   AND event_json LIKE '%\"step\":1%'",
                [exec.to_string()],
            )
        })
        .unwrap();
        assert_eq!(changed, 1, "one stored result changed");

        rt.send_signal(exec, "go", json!("now")).unwrap();
        let done = rt.run_until_blocked(exec).await.unwrap();

        let RunState::Completed(output) = done else {
            panic!("the run must complete: {done:?}");
        };
        assert_eq!(
            output[0],
            json!({"step": 41}),
            "the replay read the rewritten row"
        );
    }
}

// The `#[workflow]` macro references the input param through its expansion.
#[allow(clippy::used_underscore_binding)]
mod empty_queue_tests {
    use autumn_harvest::WorkflowEvent;
    use autumn_harvest::prelude::*;
    use serde_json::{Value, json};

    use crate::runtime::{ActivitySpec, RunState, SqliteRuntime};

    /// A DAG task with no queue schedules its activity on the queue `""`.
    #[workflow]
    async fn no_queue_wf(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
        ctx.execute_activity_raw("act", json!(1), "")
            .await
            .map_err(|e| e.to_string())
    }

    /// Postgres records an empty queue as `default` when the activity has no
    /// default queue, so the histories of the two backends match.
    #[tokio::test]
    async fn an_empty_queue_is_recorded_as_the_default_queue() {
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(&no_queue_wf_info());
        rt.register_activity_raw("act", ActivitySpec::new(1, Ok));
        let exec = rt.start_workflow("no_queue_wf", json!(1)).unwrap();

        let state = rt.run_until_blocked(exec).await.unwrap();

        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let queues: Vec<String> = rt
            .load_history(exec)
            .unwrap()
            .into_iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityScheduled { queue, .. } => Some(queue),
                _ => None,
            })
            .collect();
        assert_eq!(queues, ["default"]);
    }
}

/// A miss of an inbox row is not final. The run can appear later, inside
/// the grace window of the caller. So a second apply of the row reads the
/// file again. An apply that delivered stays final: a third apply changes
/// nothing.
mod inbox_miss_tests {
    use autumn_harvest::ExecutionId;
    use serde_json::json;

    use crate::runtime::SqliteRuntime;
    use crate::{InboxOp, InboxOutcome, SignalAnswer, store};

    fn signal(target: ExecutionId) -> InboxOp {
        InboxOp::Signal {
            target,
            by_id: false,
            signal_name: "go".to_owned(),
            payload: json!("late"),
            key: "relay:caller:1".to_owned(),
        }
    }

    /// The signals staged for `exec`.
    fn signals(rt: &SqliteRuntime, exec: ExecutionId) -> i64 {
        rt.conn
            .query_row(
                "SELECT COUNT(*) FROM harvest_signals WHERE exec_id = ?1",
                [exec.to_string()],
                |row| row.get(0),
            )
            .unwrap()
    }

    #[test]
    fn a_missed_inbox_row_applies_once_its_run_exists() {
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        let target = ExecutionId::new();
        let op = signal(target);

        let first = rt.apply_inbox("row", &op).unwrap();
        assert!(
            matches!(first, InboxOutcome::Signal(SignalAnswer::NotFound)),
            "{first:?}"
        );

        store::insert_execution(&rt.conn, target, "wf", "wf-late", &json!(0)).unwrap();
        let second = rt.apply_inbox("row", &op).unwrap();
        assert!(
            matches!(second, InboxOutcome::Signal(SignalAnswer::Delivered)),
            "a second apply reads the file again: {second:?}"
        );

        let third = rt.apply_inbox("row", &op).unwrap();
        assert!(
            matches!(third, InboxOutcome::Signal(SignalAnswer::Delivered)),
            "{third:?}"
        );
        assert_eq!(signals(&rt, target), 1, "the delivery applies once");
    }
}
