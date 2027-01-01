//! Batch operations on the `SQLite` backend.
//!
//! Each test mirrors a Postgres test of `batch.rs` and of the
//! `/batch-operations` routes. A batch is a durable job row. The drive pass
//! applies its action to each run that its filter matches, and records the
//! progress in the row. A failure of one run does not stop the batch.

// The `#[workflow]` macro reads its input through an underscore binding.
#![allow(clippy::used_underscore_binding)]

use autumn_harvest::batch::{
    BATCH_EMPTY_FILTER_ERR, BatchAction, BatchFilter, BatchJobStatus, BatchJobView,
    BatchSubmission, DEFAULT_BATCH_CONCURRENCY, ListFilters,
};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{ExecutionId, RunState, SqliteError, SqliteRuntime, StartOptions};
use serde_json::{Value, json};
use uuid::Uuid;

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Waits for `go` and returns its payload.
#[workflow]
async fn onboarding(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for `go` and returns its payload. It is a second type, so a filter
/// on the type leaves it out.
#[workflow]
async fn billing(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&onboarding_info());
    rt.register_workflow(&billing_info());
    rt
}

/// Starts `n` runs of `workflow` and drives each until it waits for `go`.
async fn seed(rt: &mut SqliteRuntime, workflow: &str, n: usize) -> Vec<ExecutionId> {
    let mut ids = Vec::with_capacity(n);
    for i in 0..n {
        let exec = rt
            .start_workflow_with_id(workflow, &format!("{workflow}-{i}"), json!(i))
            .unwrap();
        ids.push(exec);
    }
    rt.run_until_idle().await.unwrap();
    ids
}

fn by_name(name: &str) -> BatchFilter {
    BatchFilter {
        workflow_name: Some(name.to_string()),
        ..BatchFilter::default()
    }
}

fn submission(action: BatchAction, filter: BatchFilter) -> BatchSubmission {
    BatchSubmission {
        action,
        filter,
        signal_name: None,
        signal_payload: None,
        idempotency_key: None,
        created_by: Some("oncall".to_string()),
    }
}

fn job(rt: &SqliteRuntime, id: Uuid) -> BatchJobView {
    rt.batch_job(id).unwrap().expect("the job exists")
}

fn state(path: &std::path::Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT state FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// Sets the stored state of `exec`, as the Postgres tests do.
fn set_state(path: &std::path::Path, exec: ExecutionId, state: &str) {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.execute(
        "UPDATE harvest_executions SET state = ?2 WHERE exec_id = ?1",
        [exec.to_string(), state.to_string()],
    )
    .unwrap();
}

fn job_rows(path: &std::path::Path) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row("SELECT COUNT(*) FROM harvest_batch_jobs", [], |r| r.get(0))
        .unwrap()
}

fn invalid_batch(error: SqliteError) -> String {
    match error {
        SqliteError::InvalidBatch(message) => message,
        other => panic!("expected an invalid batch, got {other:?}"),
    }
}

// ── The executor ─────────────────────────────────────────────────────────────

// Mirrors `batch_cancel_drains_filtered_workflows`.
#[tokio::test]
async fn a_batch_cancel_drains_the_filtered_runs() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let targets = seed(&mut rt, "onboarding", 3).await;
    let others = seed(&mut rt, "billing", 2).await;

    let id = rt
        .submit_batch_job(&submission(BatchAction::Cancel, by_name("onboarding")))
        .unwrap();
    let pending = job(&rt, id);
    assert_eq!(pending.status, "Pending");
    assert_eq!(pending.action, "Cancel");
    assert_eq!(pending.created_by.as_deref(), Some("oncall"));
    assert_eq!(pending.started_at, None);
    rt.run_until_idle().await.unwrap();

    let done = job(&rt, id);
    assert_eq!(done.status, "Completed", "{done:?}");
    assert_eq!(done.total, 3);
    assert_eq!(done.completed, 3);
    assert_eq!(done.failed, 0);
    assert!(done.errors.is_empty(), "{:?}", done.errors);
    assert!(done.started_at.is_some());
    assert!(done.completed_at.is_some());
    for exec in targets {
        assert_eq!(state(&path, exec), "CANCELLED");
    }
    for exec in others {
        assert_eq!(state(&path, exec), "RUNNING");
    }

    // The view has the Postgres wire shape.
    let wire = serde_json::to_value(&done).unwrap();
    let mut keys: Vec<&str> = wire
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "action",
            "completed",
            "completed_at",
            "created_at",
            "created_by",
            "errors",
            "failed",
            "filter",
            "id",
            "signal_name",
            "started_at",
            "status",
            "total",
        ]
    );
    assert_eq!(
        wire["filter"],
        json!({ "states": [], "workflow_name": "onboarding", "search_attrs": [] })
    );
}

// A signal batch delivers the payload to each run. Each run completes, and
// its history replays.
#[tokio::test]
async fn a_batch_signal_reaches_each_run() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let targets = seed(&mut rt, "onboarding", 2).await;

    let mut request = submission(BatchAction::Signal, by_name("onboarding"));
    request.signal_name = Some("go".to_string());
    request.signal_payload = Some(json!({ "ok": true }));
    let id = rt.submit_batch_job(&request).unwrap();
    rt.run_until_idle().await.unwrap();

    let done = job(&rt, id);
    assert_eq!(done.status, "Completed", "{done:?}");
    assert_eq!(done.completed, 2);
    assert_eq!(done.signal_name.as_deref(), Some("go"));
    for exec in targets {
        assert_eq!(state(&path, exec), "COMPLETED");
        let report = WorkflowReplayer::new()
            .register_fn("onboarding", onboarding_info().handler)
            .replay_from_events(rt.load_history(exec).unwrap())
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}

// Mirrors `batch_per_target_failures_dont_abort_run`. A cancel of a
// cancelled run is an idempotent success. A cancel of a completed run fails
// for that run only.
#[tokio::test]
async fn a_failure_of_one_run_does_not_stop_the_batch() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let ids = seed(&mut rt, "onboarding", 4).await;
    set_state(&path, ids[0], "CANCELLED");
    set_state(&path, ids[1], "COMPLETED");

    let mut filter = by_name("onboarding");
    filter.states = vec![
        "RUNNING".to_string(),
        "CANCELLED".to_string(),
        "COMPLETED".to_string(),
    ];
    let id = rt
        .submit_batch_job(&submission(BatchAction::Cancel, filter))
        .unwrap();
    rt.run_until_idle().await.unwrap();

    let done = job(&rt, id);
    assert_eq!(done.status, "Completed", "{done:?}");
    assert_eq!(done.total, 4);
    assert_eq!(done.failed, 1, "{done:?}");
    assert_eq!(done.completed, 3, "{done:?}");
    assert_eq!(done.errors.len(), 1);
    assert_eq!(done.errors[0].execution_id, ids[1].to_string());
}

// Mirrors `batch_terminate_finalizes_non_running_workflows`. With no
// states, terminate picks every run that is not sealed. A terminal run is
// an idempotent success.
#[tokio::test]
async fn a_batch_terminate_finalizes_the_runs_that_cancel_refuses() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let ids = seed(&mut rt, "onboarding", 5).await;
    set_state(&path, ids[1], "FAILED");
    set_state(&path, ids[2], "TIMED_OUT");
    set_state(&path, ids[4], "CANCELLED");

    let id = rt
        .submit_batch_job(&submission(BatchAction::Terminate, by_name("onboarding")))
        .unwrap();
    rt.run_until_idle().await.unwrap();

    let done = job(&rt, id);
    assert_eq!(done.status, "Completed", "{done:?}");
    assert_eq!(done.total, 4, "a cancelled run is not a target");
    assert_eq!(done.completed, 4, "{done:?}");
    assert_eq!(done.failed, 0);
    let mut states: Vec<String> = ids.iter().map(|exec| state(&path, *exec)).collect();
    states.sort();
    assert_eq!(
        states,
        [
            "CANCELLED",
            "FAILED",
            "TERMINATED",
            "TERMINATED",
            "TIMED_OUT"
        ]
    );
}

// Mirrors `batch_resumes_from_partial_progress_cursor`. A run in the
// processed ids is never dispatched again, whatever its state.
#[tokio::test]
async fn a_batch_resumes_from_its_processed_ids() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let ids = seed(&mut rt, "onboarding", 4).await;
    let mut request = submission(BatchAction::Signal, by_name("onboarding"));
    request.signal_name = Some("go".to_string());
    let id = rt.submit_batch_job(&request).unwrap();
    let processed = serde_json::to_string(&[ids[0].to_string()]).unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute(
        "UPDATE harvest_batch_jobs SET status = 'Running', total = 4, completed = 1, \
           processed_ids_json = ?2 WHERE id = ?1",
        [id.to_string(), processed],
    )
    .unwrap();
    drop(raw);

    rt.run_until_idle().await.unwrap();

    let done = job(&rt, id);
    assert_eq!(done.status, "Completed", "{done:?}");
    assert_eq!(done.total, 4);
    assert_eq!(done.completed, 4);
    assert_eq!(
        state(&path, ids[0]),
        "RUNNING",
        "a processed run is skipped"
    );
    for exec in &ids[1..] {
        assert_eq!(state(&path, *exec), "COMPLETED");
    }
}

// One pass dispatches one chunk of a job, so a large batch cannot hold the
// single writer. The next pass goes on from the processed ids.
#[tokio::test]
async fn one_pass_dispatches_one_chunk() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let size = usize::try_from(DEFAULT_BATCH_CONCURRENCY).unwrap() + 3;
    seed(&mut rt, "onboarding", size).await;
    let id = rt
        .submit_batch_job(&submission(BatchAction::Terminate, by_name("onboarding")))
        .unwrap();

    assert!(rt.poll_once().await.unwrap());
    let running = job(&rt, id);
    assert_eq!(running.status, "Running", "{running:?}");
    assert_eq!(running.total, i64::try_from(size).unwrap());
    assert_eq!(running.completed, i64::from(DEFAULT_BATCH_CONCURRENCY));

    rt.run_until_idle().await.unwrap();
    let done = job(&rt, id);
    assert_eq!(done.status, "Completed", "{done:?}");
    assert_eq!(done.completed, i64::try_from(size).unwrap());
}

// A job row is durable, so a job that a closed runtime left open finishes
// after a reopen.
#[tokio::test]
async fn a_job_finishes_after_a_reopen() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let ids = seed(&mut rt, "onboarding", 2).await;
    let id = rt
        .submit_batch_job(&submission(BatchAction::Terminate, by_name("onboarding")))
        .unwrap();
    drop(rt);

    let mut rt = runtime(&path);
    rt.run_until_idle().await.unwrap();

    assert_eq!(job(&rt, id).status, "Completed");
    for exec in ids {
        assert_eq!(state(&path, exec), "TERMINATED");
    }
}

// ── Submission ───────────────────────────────────────────────────────────────

// Mirrors `batch_submission_is_idempotent_under_retry`.
#[tokio::test]
async fn a_submission_is_idempotent_by_its_key() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let mut request = submission(BatchAction::Cancel, by_name("onboarding"));
    request.idempotency_key = Some("retry-1".to_string());

    let first = rt.submit_batch_job(&request).unwrap();
    let second = rt.submit_batch_job(&request).unwrap();

    assert_eq!(first, second);
    assert_eq!(job_rows(&path), 1);
}

// Mirrors `batch_signal_action_requires_signal_name`.
#[tokio::test]
async fn a_signal_batch_needs_a_signal_name() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);

    let error = rt
        .submit_batch_job(&submission(BatchAction::Signal, by_name("onboarding")))
        .unwrap_err();

    assert_eq!(
        invalid_batch(error),
        "Signal batch action requires signal_name"
    );
    assert_eq!(job_rows(&path), 0);
}

// Mirrors `batch_filter_must_have_at_least_one_criterion`.
#[tokio::test]
async fn a_batch_filter_needs_a_criterion() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);

    let error = rt
        .submit_batch_job(&submission(BatchAction::Cancel, BatchFilter::default()))
        .unwrap_err();

    assert_eq!(invalid_batch(error), BATCH_EMPTY_FILTER_ERR);
    assert_eq!(job_rows(&path), 0);
}

// The payload cap of a signal applies at submission, as on the Postgres
// route, so an oversized payload never reaches the job row.
#[tokio::test]
async fn an_oversized_signal_payload_is_refused_at_submission() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let mut request = submission(BatchAction::Signal, by_name("onboarding"));
    request.signal_name = Some("go".to_string());
    request.signal_payload = Some(json!("x".repeat(300 * 1024)));

    let error = rt.submit_batch_job(&request).unwrap_err();

    assert!(
        matches!(
            error,
            SqliteError::PayloadTooLarge {
                kind: "signal_payload",
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(job_rows(&path), 0);
}

// ── Reads ────────────────────────────────────────────────────────────────────

// Mirrors `batch_list_filters_by_status_and_action`.
#[tokio::test]
async fn the_list_filters_by_status_and_action() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    seed(&mut rt, "onboarding", 1).await;
    let cancel = rt
        .submit_batch_job(&submission(BatchAction::Cancel, by_name("onboarding")))
        .unwrap();
    rt.run_until_idle().await.unwrap();
    let terminate = rt
        .submit_batch_job(&submission(BatchAction::Terminate, by_name("billing")))
        .unwrap();

    let all = rt
        .list_batch_jobs(&ListFilters {
            limit: 50,
            ..ListFilters::default()
        })
        .unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].id, terminate.to_string(), "the newest job is first");

    let completed = rt
        .list_batch_jobs(&ListFilters {
            status: Some(BatchJobStatus::Completed),
            limit: 50,
            ..ListFilters::default()
        })
        .unwrap();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].id, cancel.to_string());

    let terminates = rt
        .list_batch_jobs(&ListFilters {
            action: Some(BatchAction::Terminate),
            limit: 50,
            ..ListFilters::default()
        })
        .unwrap();
    assert_eq!(terminates.len(), 1);
    assert_eq!(terminates[0].id, terminate.to_string());

    // A zero limit clamps to one, as on Postgres.
    let one = rt
        .list_batch_jobs(&ListFilters {
            limit: 0,
            ..ListFilters::default()
        })
        .unwrap();
    assert_eq!(one.len(), 1);
}

// An unknown job id reads as none.
#[tokio::test]
async fn an_unknown_job_is_none() {
    let (_dir, path) = temp_db();
    let rt = runtime(&path);
    assert!(rt.batch_job(Uuid::new_v4()).unwrap().is_none());
}

// Mirrors `dry_run_returns_matched_count_and_sample_capped`,
// `dry_run_performs_zero_writes` and
// `dry_run_terminate_default_excludes_terminal`. The count and the sample
// use the filter of the executor, and write nothing.
#[tokio::test]
async fn the_preview_counts_and_samples_the_targets() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let mut ids = seed(&mut rt, "onboarding", 4).await;
    set_state(&path, ids[3], "CANCELLED");
    let mut attrs = serde_json::Map::new();
    attrs.insert("tenant".to_string(), json!("acme"));
    let mut options = StartOptions::new().workflow_id("tagged");
    options.search_attributes = attrs;
    let tagged = rt
        .start_workflow_with_options("billing", json!(0), options)
        .unwrap()
        .exec_id;

    let filter = by_name("onboarding");
    assert_eq!(
        rt.count_batch_targets(BatchAction::Terminate, &filter)
            .unwrap(),
        3
    );
    assert_eq!(
        rt.count_batch_targets(BatchAction::Cancel, &filter)
            .unwrap(),
        3
    );
    let sample = rt
        .sample_batch_targets(BatchAction::Terminate, &filter, 2)
        .unwrap();
    ids.truncate(3);
    ids.sort_by_key(ToString::to_string);
    assert_eq!(sample.len(), 2);
    assert_eq!(sample[0].execution_id, ids[0].to_string());
    assert_eq!(sample[1].execution_id, ids[1].to_string());
    assert_eq!(sample[0].workflow_name, "onboarding");
    assert_eq!(sample[0].state, "RUNNING");

    let by_tenant = BatchFilter {
        search_attrs: vec![json!({ "tenant": "acme" })],
        ..BatchFilter::default()
    };
    let sample = rt
        .sample_batch_targets(BatchAction::Cancel, &by_tenant, 100)
        .unwrap();
    assert_eq!(sample.len(), 1);
    assert_eq!(sample[0].execution_id, tagged.to_string());
    assert_eq!(job_rows(&path), 0, "a preview writes no job");
    let state = rt.run_until_blocked(tagged).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
}

// An open job is due work, so a fleet host wakes the file for it. A done
// job is no wake.
#[tokio::test]
async fn an_open_job_wakes_the_file() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    assert_eq!(rt.next_wake_at().unwrap(), None);
    let before = jiff::Timestamp::now().as_millisecond();

    rt.submit_batch_job(&submission(BatchAction::Cancel, by_name("onboarding")))
        .unwrap();

    let wake = rt
        .next_wake_at()
        .unwrap()
        .expect("an open job wakes the file");
    assert!(wake >= before, "{wake} < {before}");
    assert!(wake <= jiff::Timestamp::now().as_millisecond());
    rt.run_until_idle().await.unwrap();
    assert_eq!(rt.next_wake_at().unwrap(), None);
}

// ── Awaited slots ────────────────────────────────────────────────────────────

/// The control file of a slot fleet takes a job with the slots that must
/// take it too. Each slot that takes the job leaves the list, and the
/// column goes back to empty once no slot is left. A read then knows that
/// a slot missed the job, so the merged status cannot say `Completed`.
#[test]
fn a_job_waits_for_each_slot_until_the_slot_takes_it() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let id = Uuid::new_v4();
    let sub = submission(BatchAction::Cancel, by_name("onboarding"));

    let taken = rt
        .submit_batch_job_awaiting(&sub, id, &[11, 22, 33])
        .unwrap();

    assert_eq!(taken, id);
    let reader = autumn_harvest_sqlite::SqliteReader::open(&path).unwrap();
    assert_eq!(
        reader.batch_jobs_awaiting_shards().unwrap(),
        vec![(id, vec![11, 22, 33])]
    );
    rt.take_batch_shards(id, &[22, 44]).unwrap();
    assert_eq!(
        reader.batch_jobs_awaiting_shards().unwrap(),
        vec![(id, vec![11, 33])]
    );
    rt.take_batch_shards(id, &[11, 33]).unwrap();
    assert_eq!(reader.batch_jobs_awaiting_shards().unwrap(), Vec::new());
    let stored: Option<String> = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT awaiting_shards FROM harvest_batch_jobs WHERE id = ?1",
            [id.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored, None, "no slot left clears the column");
}

/// A plain submission waits for no slot. A retry of the key names the
/// stored job and keeps its stored slots. A take for an unknown job
/// changes nothing.
#[test]
fn a_retry_keeps_the_awaited_slots_of_the_stored_job() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let plain = rt
        .submit_batch_job(&submission(BatchAction::Cancel, by_name("billing")))
        .unwrap();
    let mut keyed = submission(BatchAction::Cancel, by_name("onboarding"));
    keyed.idempotency_key = Some("once".to_string());
    let first = rt
        .submit_batch_job_awaiting(&keyed, Uuid::new_v4(), &[5])
        .unwrap();

    let again = rt
        .submit_batch_job_awaiting(&keyed, Uuid::new_v4(), &[5, 6])
        .unwrap();
    rt.take_batch_shards(Uuid::new_v4(), &[5]).unwrap();

    assert_eq!(again, first);
    let reader = autumn_harvest_sqlite::SqliteReader::open(&path).unwrap();
    let awaiting = reader.batch_jobs_awaiting_shards().unwrap();
    assert_eq!(awaiting, vec![(first, vec![5])]);
    assert!(awaiting.iter().all(|(id, _)| *id != plain));
}
