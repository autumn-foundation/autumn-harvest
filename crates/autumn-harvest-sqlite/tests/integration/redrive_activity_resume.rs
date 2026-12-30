//! A redrive of an activity dead letter resumes its run (issue #3095).
//!
//! The quarantine of a remote activity seals the run `FAILED` and closes
//! its open tasks and timers. The redrive reopens the run, so it must open
//! these rows again. Without them the run waits in `RUNNING` for ever.
//!
//! Twin of `redrive_activity_resume_db_tests` in the Postgres suite. The
//! run row drives the workflow here, so no workflow task can be lost.

// The `#[workflow]` macro needs an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;

use autumn_harvest::dlq_model::{RedriveFilter, RedriveOutcome};
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RemoteTask, RunState, SqliteRuntime};
use serde_json::{Value, json};
use uuid::Uuid;

use super::dispatch_support::{T0, TestClock, assert_replays, count, task_column, task_states};
use super::remote_tasks::{far_info, flaky_info, near_info, run_remote, served};

/// Runs [`far`](super::remote_tasks::far) on the market, then `near`.
#[workflow]
async fn two_steps(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let far = ctx
        .execute_activity::<_, i64>(&far_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    ctx.execute_activity::<_, i64>(&near_info(), far)
        .await
        .map_err(|e| e.to_string())
}

/// Runs `far` and `flaky` at the same time.
#[workflow]
async fn fan_out(ctx: &WorkflowContext, n: i64) -> Result<Vec<i64>, String> {
    let (far, flaky) = (far_info(), flaky_info());
    let (first, second) = tokio::join!(
        ctx.execute_activity::<_, i64>(&far, n),
        ctx.execute_activity::<_, i64>(&flaky, n + 1),
    );
    Ok(vec![
        first.map_err(|e| e.to_string())?,
        second.map_err(|e| e.to_string())?,
    ])
}

/// Runs `far` twice at the same time.
#[workflow]
async fn same_name(ctx: &WorkflowContext, n: i64) -> Result<Vec<i64>, String> {
    let far = far_info();
    let (first, second) = tokio::join!(
        ctx.execute_activity::<_, i64>(&far, n),
        ctx.execute_activity::<_, i64>(&far, n + 1),
    );
    Ok(vec![
        first.map_err(|e| e.to_string())?,
        second.map_err(|e| e.to_string())?,
    ])
}

/// Waits for `far` and a timer at the same time.
#[workflow]
async fn with_timer(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let far = far_info();
    let (first, timer) = tokio::join!(
        ctx.execute_activity::<_, i64>(&far, n),
        ctx.timer("tick", 5),
    );
    timer.map_err(|e| e.to_string())?;
    first.map_err(|e| e.to_string())
}

struct Fixture {
    rt: SqliteRuntime,
    path: std::path::PathBuf,
    clock: TestClock,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, path) = served(&dir);
        for info in [
            two_steps_info(),
            fan_out_info(),
            same_name_info(),
            with_timer_info(),
        ] {
            rt.register_workflow(&info);
        }
        let clock = TestClock::install(&mut rt, T0);
        Self {
            rt,
            path,
            clock,
            _dir: dir,
        }
    }

    /// Starts `workflow` and drives it until it waits for its activities.
    async fn waiting_run(&mut self, workflow: &str) -> ExecutionId {
        let exec = self.rt.start_workflow(workflow, json!(1)).unwrap();
        let state = self.rt.run_until_blocked(exec).await.unwrap();
        assert!(!is_closed(&state), "{state:?}");
        exec
    }

    /// Publishes the due tasks, and quarantines the `far` task with the
    /// smallest input. Returns the dead letter and each published task.
    fn quarantine(&mut self, exec: ExecutionId) -> (Uuid, Vec<RemoteTask>) {
        let tasks = self.rt.publish_remote_tasks(16).unwrap();
        let far = tasks
            .iter()
            .filter(|task| task.name == "far")
            .min_by_key(|task| task.input.as_i64())
            .expect("a published far task");
        assert!(
            self.rt
                .quarantine_remote_task(&far.key(), "poison pill")
                .unwrap()
        );
        let letter = self
            .rt
            .list_dead_letters(10, None)
            .unwrap()
            .into_iter()
            .find(|row| row.workflow_exec_id == Some(exec.as_uuid()))
            .expect("the quarantine writes a dead letter");
        (letter.id, tasks)
    }

    fn redrive(&mut self, letter: Uuid) {
        let outcome = self.rt.redrive_dead_letter(letter, None).unwrap();
        assert!(
            matches!(outcome, RedriveOutcome::Redriven(_)),
            "{outcome:?}"
        );
    }

    /// Serves the market until `exec` completes with `output`. The history
    /// then replays on the core.
    async fn completes(&mut self, workflow: &str, exec: ExecutionId, output: &Value) {
        let mut state = self.rt.run_until_blocked(exec).await.unwrap();
        for _ in 0..8 {
            if is_closed(&state) {
                break;
            }
            for task in self.rt.publish_remote_tasks(16).unwrap() {
                let result = run_remote(&task, "worker-b").await;
                assert!(self.rt.apply_remote_result(&result).await.unwrap());
            }
            self.clock.advance(1_000);
            state = self.rt.run_until_blocked(exec).await.unwrap();
        }
        assert!(
            matches!(state, RunState::Completed(ref v) if v == output),
            "the redriven run stalled: {state:?} {:?}",
            task_states(&self.path, exec)
        );
        let handler = match workflow {
            "two_steps" => two_steps_info().handler,
            "fan_out" => fan_out_info().handler,
            "same_name" => same_name_info().handler,
            "with_timer" => with_timer_info().handler,
            other => panic!("no workflow {other}"),
        };
        assert_replays(workflow, handler, self.rt.load_history(exec).unwrap()).await;
    }
}

const fn is_closed(state: &RunState) -> bool {
    matches!(state, RunState::Completed(_) | RunState::Failed(_))
}

/// How many tasks of `exec` are `PENDING`.
fn open_tasks(path: &Path, exec: ExecutionId) -> usize {
    task_states(path, exec)
        .iter()
        .filter(|state| *state == "PENDING")
        .count()
}

#[tokio::test]
async fn a_redriven_activity_resumes_its_run() {
    let mut fx = Fixture::new();
    let exec = fx.waiting_run("two_steps").await;
    let (letter, _) = fx.quarantine(exec);
    let before = fx.rt.load_history(exec).unwrap().len();

    fx.redrive(letter);

    let after = fx.rt.load_history(exec).unwrap();
    assert_eq!(after.len(), before + 1, "{after:#?}");
    assert!(matches!(
        after.last(),
        Some(WorkflowEvent::WorkflowRedriven { .. })
    ));
    fx.completes("two_steps", exec, &json!(3)).await;
}

/// The redriven task counts the start of the dead worker. A guarded write
/// reads that count and does not run again.
#[tokio::test]
async fn a_redriven_activity_counts_its_earlier_start() {
    let mut fx = Fixture::new();
    let exec = fx.waiting_run("two_steps").await;
    let (letter, _) = fx.quarantine(exec);

    fx.redrive(letter);

    let task = fx.rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!((task.attempt, task.reclaims), (0, 1));
}

/// A bulk redrive resumes each run, and no task is due before the slot of
/// its run.
#[tokio::test]
async fn a_spread_bulk_redrive_resumes_each_run_at_its_slot() {
    let mut fx = Fixture::new();
    let mut execs = Vec::new();
    for _ in 0..2 {
        let exec = fx.waiting_run("fan_out").await;
        fx.quarantine(exec);
        execs.push(exec);
    }
    let filter = RedriveFilter {
        queue: Some("remote".to_owned()),
        spread_secs: Some(600),
        ..Default::default()
    };

    let result = fx.rt.redrive_dead_letters(&filter, None).unwrap();

    assert_eq!(result.redriven, 2, "{result:?}");
    let raw = rusqlite::Connection::open(&fx.path).unwrap();
    for &exec in &execs {
        let slot: i64 = raw
            .query_row(
                "SELECT start_at FROM harvest_executions WHERE exec_id = ?1",
                [exec.to_string()],
                |row| row.get(0),
            )
            .unwrap();
        let due: Vec<_> = task_states(&fx.path, exec)
            .into_iter()
            .zip(task_column(&fx.path, exec, "run_at"))
            .filter(|(state, _)| state == "PENDING")
            .map(|(_, run_at)| run_at)
            .collect();
        assert_eq!(due, vec![Some(slot.to_string()); 2]);
    }
    fx.clock.advance(601_000);
    for exec in execs {
        fx.completes("fan_out", exec, &json!([2, 4])).await;
    }
}

/// The sibling was on the market when the quarantine closed the run. It
/// comes back, and the late result of its old claim changes nothing.
#[tokio::test]
async fn a_redrive_brings_back_a_sibling_activity() {
    let mut fx = Fixture::new();
    let exec = fx.waiting_run("fan_out").await;
    let (letter, tasks) = fx.quarantine(exec);
    let sibling = tasks.iter().find(|task| task.name == "flaky").unwrap();
    let late = run_remote(sibling, "worker-a").await;

    fx.redrive(letter);

    assert!(!fx.rt.apply_remote_result(&late).await.unwrap());
    let again = fx.rt.publish_remote_tasks(16).unwrap();
    assert!(!fx.rt.apply_remote_result(&late).await.unwrap());
    for task in &again {
        assert_eq!((task.attempt, task.reclaims), (0, 1), "{task:?}");
        assert!(fx.rt.return_remote_task(&task.key()).unwrap());
    }
    fx.completes("fan_out", exec, &json!([2, 4])).await;
}

/// The total deadline of a sibling moves by the whole time that the run was
/// closed.
#[tokio::test]
async fn a_redriven_sibling_keeps_the_rest_of_its_total_deadline() {
    let mut fx = Fixture::new();
    let exec = fx.waiting_run("fan_out").await;
    let (letter, _) = fx.quarantine(exec);
    let deadline = T0 + 2_000;
    let raw = rusqlite::Connection::open(&fx.path).unwrap();
    // The seal stores the wall time. Put it on the test clock.
    raw.execute(
        "UPDATE harvest_executions SET closed_at = ?2 WHERE exec_id = ?1",
        rusqlite::params![exec.to_string(), T0 * 1_000],
    )
    .unwrap();
    raw.execute(
        "UPDATE harvest_tasks SET schedule_to_close_at = ?2 WHERE exec_id = ?1",
        rusqlite::params![exec.to_string(), deadline],
    )
    .unwrap();
    fx.clock.advance(3_600_000);

    fx.redrive(letter);

    let moved = Some((deadline + 3_600_000).to_string());
    let deadlines = task_column(&fx.path, exec, "schedule_to_close_at");
    assert!(deadlines.contains(&moved), "{deadlines:?}");
}

/// A sibling that waited in the queue comes back too, with no extra start.
#[tokio::test]
async fn a_redrive_brings_back_a_sibling_that_never_ran() {
    let mut fx = Fixture::new();
    let exec = fx.waiting_run("fan_out").await;
    let tasks = fx.rt.publish_remote_tasks(16).unwrap();
    let flaky = tasks.iter().find(|task| task.name == "flaky").unwrap();
    assert!(fx.rt.return_unrun_remote_task(&flaky.key()).unwrap());
    let far = tasks.iter().find(|task| task.name == "far").unwrap();
    let sealed = fx.rt.quarantine_remote_task(&far.key(), "poison pill");
    assert!(sealed.unwrap());
    let letter = fx.rt.list_dead_letters(10, None).unwrap()[0].id;
    assert_eq!(open_tasks(&fx.path, exec), 0);

    fx.redrive(letter);

    assert_eq!(open_tasks(&fx.path, exec), 2);
    fx.completes("fan_out", exec, &json!([2, 4])).await;
}

#[tokio::test]
async fn a_redrive_does_not_repeat_a_settled_sibling() {
    let mut fx = Fixture::new();
    let exec = fx.waiting_run("fan_out").await;
    for _ in 0..2 {
        for task in fx.rt.publish_remote_tasks(16).unwrap() {
            if task.name == "flaky" {
                let result = run_remote(&task, "worker-a").await;
                assert!(fx.rt.apply_remote_result(&result).await.unwrap());
            } else {
                assert!(fx.rt.return_unrun_remote_task(&task.key()).unwrap());
            }
        }
        fx.rt.run_until_blocked(exec).await.unwrap();
    }
    let (letter, _) = fx.quarantine(exec);

    fx.redrive(letter);

    assert_eq!(open_tasks(&fx.path, exec), 1);
    fx.completes("fan_out", exec, &json!([2, 4])).await;
}

#[tokio::test]
async fn a_second_redrive_resumes_the_run_and_repeats_no_row() {
    let mut fx = Fixture::new();
    let exec = fx.waiting_run("fan_out").await;
    let (first, _) = fx.quarantine(exec);
    fx.redrive(first);
    let (second, _) = fx.quarantine(exec);

    fx.redrive(second);

    assert_eq!(open_tasks(&fx.path, exec), 2, "one row for each activity");
    fx.completes("fan_out", exec, &json!([2, 4])).await;
}

#[tokio::test]
async fn a_redrive_tells_two_activities_of_one_name_apart() {
    let mut fx = Fixture::new();
    let exec = fx.waiting_run("same_name").await;
    let (letter, _) = fx.quarantine(exec);

    fx.redrive(letter);

    fx.completes("same_name", exec, &json!([2, 4])).await;
}

#[tokio::test]
async fn a_redrive_keeps_a_timer_of_the_run() {
    let mut fx = Fixture::new();
    let exec = fx.waiting_run("with_timer").await;
    let (letter, _) = fx.quarantine(exec);

    fx.redrive(letter);

    fx.completes("with_timer", exec, &json!(2)).await;
    let history = fx.rt.load_history(exec).unwrap();
    let fired = count(&history, |e| matches!(e, WorkflowEvent::TimerFired { .. }));
    assert_eq!(fired, 1, "{history:#?}");
}
