//! Issue #2471: a retention pass with per-type ages and a dry run.
//!
//! The SQLite plugin maps `RetentionConfig` to a [`PurgePolicy`]. The rule
//! is the Postgres one: a type override wins over the global age, and a type
//! with neither stays.
//!
//! A tenant override wins over both (issue #1977). The tenant tests mirror
//! `retention_overrides_tests.rs` of the core crate. Each history replays on
//! the core `WorkflowReplayer`.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]
// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{PurgePolicy, RunState, SqliteError, SqliteRuntime, StartOptions};
use jiff::Timestamp;
use serde_json::json;

#[workflow]
async fn short(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn long(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Waits for `go`, so the run stays `RUNNING`.
#[workflow]
async fn live(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

const HOUR: Duration = Duration::from_secs(3600);

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&short_info());
    rt.register_workflow(&long_info());
    rt.register_workflow(&live_info());
    rt
}

/// Start `workflow` and drive it to its end.
async fn finish(rt: &mut SqliteRuntime, workflow: &str) -> autumn_harvest::ExecutionId {
    let exec = rt.start_workflow(workflow, json!(1)).unwrap();
    assert!(matches!(
        rt.run_until_blocked(exec).await.unwrap(),
        RunState::Completed(_)
    ));
    exec
}

/// Two hours from now, so a run closed now is two hours old.
fn two_hours_on() -> jiff::Timestamp {
    Timestamp::now() + jiff::SignedDuration::from_hours(2)
}

fn gone(rt: &SqliteRuntime, exec: autumn_harvest::ExecutionId) -> bool {
    matches!(rt.describe(exec), Err(SqliteError::ExecutionNotFound(_)))
}

/// A type override keeps its own age. The global age covers the other types.
#[tokio::test]
async fn a_type_override_wins_over_the_global_age() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("override.db"));
    let short_run = finish(&mut rt, "short").await;
    let long_run = finish(&mut rt, "long").await;
    let live_run = rt.start_workflow("live", json!(1)).unwrap();
    rt.run_until_blocked(live_run).await.unwrap();

    let policy = PurgePolicy::new()
        .max_age(HOUR)
        .override_age("long", 3 * HOUR);
    let report = rt.purge_with_as_of(two_hours_on(), &policy).unwrap();

    assert_eq!(report.removed, 1);
    assert_eq!(report.by_workflow.get("short"), Some(&1));
    assert!(!report.by_workflow.contains_key("long"));
    assert!(!report.dry_run);
    assert!(gone(&rt, short_run));
    assert!(
        !gone(&rt, long_run),
        "its override keeps it for three hours"
    );
    assert!(!gone(&rt, live_run), "a running run never goes");

    // The override also purges on its own, with no global age.
    let only = PurgePolicy::new().override_age("long", HOUR);
    let report = rt.purge_with_as_of(two_hours_on(), &only).unwrap();
    assert_eq!(report.removed, 1);
    assert!(gone(&rt, long_run));
}

/// A type with no override and no global age stays.
#[tokio::test]
async fn a_type_with_no_age_stays() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("none.db"));
    let short_run = finish(&mut rt, "short").await;
    let long_run = finish(&mut rt, "long").await;

    let policy = PurgePolicy::new().override_age("long", HOUR);
    let report = rt.purge_with_as_of(two_hours_on(), &policy).unwrap();
    assert_eq!(report.removed, 1);
    assert!(!gone(&rt, short_run), "no age covers `short`");
    assert!(gone(&rt, long_run));

    let empty = rt
        .purge_with_as_of(two_hours_on(), &PurgePolicy::new())
        .unwrap();
    assert_eq!(empty.removed, 0);
    assert!(!gone(&rt, short_run));
}

/// A dry run counts the runs it would remove, by type, and removes none.
#[tokio::test]
async fn a_dry_run_counts_and_removes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("dry.db"));
    let first = finish(&mut rt, "short").await;
    finish(&mut rt, "short").await;
    let long_run = finish(&mut rt, "long").await;

    let policy = PurgePolicy::new().max_age(HOUR).dry_run(true);
    let report = rt.purge_with_as_of(two_hours_on(), &policy).unwrap();
    assert!(report.dry_run);
    assert_eq!(report.removed, 3);
    assert_eq!(report.by_workflow.get("short"), Some(&2));
    assert_eq!(report.by_workflow.get("long"), Some(&1));
    assert!(!gone(&rt, first) && !gone(&rt, long_run), "nothing goes");
}

/// The window counts on the real clock: a run closed now is inside it.
#[tokio::test]
async fn a_run_inside_the_window_stays() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("window.db"));
    let run = finish(&mut rt, "short").await;
    let report = rt.purge_with(&PurgePolicy::new().max_age(HOUR)).unwrap();
    assert_eq!(report.removed, 0);
    assert!(!gone(&rt, run));
}

/// A batch limit stops a call early. A real purge resumes on the next call,
/// so a caller can yield between calls and still remove every run.
#[tokio::test]
async fn a_batch_limit_splits_a_purge_into_short_calls() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&short_info());
    let total = u64::from(autumn_harvest_sqlite::PURGE_BATCH) * 2 + 10;
    for n in 0..total {
        rt.start_workflow("short", json!(n)).unwrap();
    }
    rt.run_until_idle().await.unwrap();

    let policy = PurgePolicy::new().max_age(HOUR).batch_limit(1);
    let first = rt.purge_with_as_of(two_hours_on(), &policy).unwrap();
    assert_eq!(first.removed, u64::from(autumn_harvest_sqlite::PURGE_BATCH));
    assert!(!first.complete, "the limit stops the call");
    let mut removed = first.removed;
    for _ in 0..5 {
        let next = rt.purge_with_as_of(two_hours_on(), &policy).unwrap();
        removed += next.removed;
        if next.complete {
            break;
        }
    }
    assert_eq!(removed, total, "the calls remove every run");
    let unbounded = rt
        .purge_with_as_of(two_hours_on(), &PurgePolicy::new().max_age(HOUR))
        .unwrap();
    assert_eq!(unbounded.removed, 0);
    assert!(unbounded.complete);
}

/// A batch size bounds the runs of one write transaction, as the Postgres
/// `RetentionConfig::batch_size` does. A one-batch call then removes that
/// many runs.
#[tokio::test]
async fn a_purge_honours_the_configured_batch_size() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&short_info());
    for n in 0..5 {
        rt.start_workflow("short", json!(n)).unwrap();
    }
    rt.run_until_idle().await.unwrap();

    let policy = PurgePolicy::new()
        .max_age(HOUR)
        .batch_size(2)
        .batch_limit(1);
    let first = rt.purge_with_as_of(two_hours_on(), &policy).unwrap();
    assert_eq!(first.removed, 2, "one batch removes two runs");
    assert!(!first.complete, "more runs remain after one batch");

    let rest = PurgePolicy::new().max_age(HOUR).batch_size(2);
    let report = rt.purge_with_as_of(two_hours_on(), &rest).unwrap();
    assert_eq!(report.removed, 3, "the unbounded call removes the rest");
    assert!(report.complete);
}

/// A batch size of zero counts as one, as on Postgres.
#[tokio::test]
async fn a_zero_purge_batch_size_counts_as_one() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&short_info());
    for n in 0..3 {
        rt.start_workflow("short", json!(n)).unwrap();
    }
    rt.run_until_idle().await.unwrap();

    let policy = PurgePolicy::new()
        .max_age(HOUR)
        .batch_size(0)
        .batch_limit(1);
    let first = rt.purge_with_as_of(two_hours_on(), &policy).unwrap();
    assert_eq!(
        first.removed, 1,
        "a zero batch size removes one run a batch"
    );
    assert!(!first.complete);
}

/// A run limit stops a call after it reads that many candidates, as the
/// Postgres tick stops after `batch_size` candidates. The next call starts
/// at the cursor of the call before.
#[tokio::test]
async fn a_run_limit_stops_a_purge_after_its_candidates() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&short_info());
    for n in 0..5 {
        rt.start_workflow("short", json!(n)).unwrap();
    }
    rt.run_until_idle().await.unwrap();

    let policy = PurgePolicy::new().max_age(HOUR).run_limit(3);
    let first = rt.purge_with_as_of(two_hours_on(), &policy).unwrap();
    assert_eq!(
        first.removed, 3,
        "the limit stops the call after three runs"
    );
    assert_eq!(first.scanned, 3);
    assert!(!first.complete, "more runs remain past the limit");

    let next = policy.resume_from(first.next_cursor);
    let rest = rt.purge_with_as_of(two_hours_on(), &next).unwrap();
    assert_eq!(rest.removed, 2, "the next call removes the rest");
    assert_eq!(rest.scanned, 2);
    assert!(rest.complete);
}

/// Start `workflow` with `tenant` as `workflow_id`, and drive it to its end.
///
/// The history replays on the core replayer before the purge.
async fn finish_for(
    rt: &mut SqliteRuntime,
    workflow: &str,
    workflow_id: &str,
    tenant: Option<&str>,
) -> autumn_harvest::ExecutionId {
    let mut options = StartOptions::new();
    options.workflow_id = Some(workflow_id.to_owned());
    if let Some(tenant) = tenant {
        options = options.tenant(tenant);
    }
    let exec = rt
        .start_workflow_with_options(workflow, json!(1), options)
        .unwrap()
        .exec_id;
    assert!(matches!(
        rt.run_until_blocked(exec).await.unwrap(),
        RunState::Completed(_)
    ));
    let info = if workflow == "long" {
        long_info()
    } else {
        short_info()
    };
    let report = WorkflowReplayer::new()
        .register(vec![info])
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{workflow_id} must replay:\n{report}"
    );
    exec
}

/// The workflow ids of the runs that remain, in name order.
fn surviving_ids(rt: &SqliteRuntime, runs: &[(&str, autumn_harvest::ExecutionId)]) -> Vec<String> {
    let mut ids: Vec<String> = runs
        .iter()
        .filter(|(_, exec)| !gone(rt, *exec))
        .map(|(id, _)| (*id).to_owned())
        .collect();
    ids.sort();
    ids
}

/// A tenant override applies to every run of that tenant. It wins over the
/// type override and the global age. Runs of other tenants, and runs with
/// no tenant, keep the type and global ages.
///
/// The runs are two hours old. The tenant override is one hour. The global
/// age is one day, and the type override of `long` is thirty days.
#[tokio::test]
async fn tenant_override_deletes_only_that_tenants_runs() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("tenant.db"));
    let runs = [
        (
            "acme-plain",
            finish_for(&mut rt, "short", "acme-plain", Some("acme")).await,
        ),
        (
            "acme-long",
            finish_for(&mut rt, "long", "acme-long", Some("acme")).await,
        ),
        (
            "globex-plain",
            finish_for(&mut rt, "short", "globex-plain", Some("globex")).await,
        ),
        (
            "none-plain",
            finish_for(&mut rt, "short", "none-plain", None).await,
        ),
    ];

    let policy = PurgePolicy::new()
        .max_age(24 * HOUR)
        .override_age("long", 720 * HOUR)
        .tenant_age("acme", HOUR);
    let report = rt.purge_with_as_of(two_hours_on(), &policy).unwrap();

    assert_eq!(
        surviving_ids(&rt, &runs),
        vec!["globex-plain".to_owned(), "none-plain".to_owned()],
        "both acme runs expire under the tenant override; the others keep the global age"
    );
    assert_eq!(report.removed, 2);
}

/// A tenant override alone turns on history retention. A run of another
/// tenant is never removed, because no global age is set.
#[tokio::test]
async fn tenant_override_only_config_keeps_other_tenants() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("only.db"));
    let runs = [
        (
            "acme-old",
            finish_for(&mut rt, "short", "acme-old", Some("acme")).await,
        ),
        (
            "globex-old",
            finish_for(&mut rt, "short", "globex-old", Some("globex")).await,
        ),
        (
            "none-old",
            finish_for(&mut rt, "short", "none-old", None).await,
        ),
    ];

    let policy = PurgePolicy::new().tenant_age("acme", 24 * HOUR);
    let two_days_on = Timestamp::now() + jiff::SignedDuration::from_hours(48);
    let report = rt.purge_with_as_of(two_days_on, &policy).unwrap();

    assert_eq!(
        surviving_ids(&rt, &runs),
        vec!["globex-old".to_owned(), "none-old".to_owned()]
    );
    assert_eq!(report.removed, 1);
}

/// A tenant override longer than the global age keeps the run. This guards
/// the precedence against a minimum of the ages. A dry run counts the
/// tenant's runs and removes nothing.
#[tokio::test]
async fn longer_tenant_override_keeps_runs_and_dry_run_deletes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("longer.db"));
    let runs = [
        (
            "acme-old",
            finish_for(&mut rt, "short", "acme-old", Some("acme")).await,
        ),
        (
            "none-old",
            finish_for(&mut rt, "short", "none-old", None).await,
        ),
    ];
    let two_days_on = Timestamp::now() + jiff::SignedDuration::from_hours(48);

    let policy = PurgePolicy::new()
        .max_age(24 * HOUR)
        .tenant_age("acme", 720 * HOUR);
    let report = rt.purge_with_as_of(two_days_on, &policy).unwrap();
    assert_eq!(
        surviving_ids(&rt, &runs),
        vec!["acme-old".to_owned()],
        "the 30-day tenant override keeps the acme run past the 1-day global"
    );
    assert_eq!(report.removed, 1);

    let dry = PurgePolicy::new().tenant_age("acme", HOUR).dry_run(true);
    let report = rt.purge_with_as_of(two_days_on, &dry).unwrap();
    assert_eq!(surviving_ids(&rt, &runs), vec!["acme-old".to_owned()]);
    assert_eq!(report.by_workflow.get("short"), Some(&1));
}

/// A batch limit stops a call inside the tenant pass. The next call resumes
/// there. The global pass still keeps the run that its longer age covers.
#[tokio::test]
async fn a_batch_limit_resumes_inside_the_tenant_pass() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&short_info());
    let total = u64::from(autumn_harvest_sqlite::PURGE_BATCH) + 10;
    for n in 0..total {
        let mut options = StartOptions::new().tenant("acme");
        options.workflow_id = Some(format!("acme-{n}"));
        rt.start_workflow_with_options("short", json!(n), options)
            .unwrap();
    }
    let plain = rt.start_workflow("short", json!(-1)).unwrap();
    rt.run_until_idle().await.unwrap();

    let policy = PurgePolicy::new()
        .max_age(3 * HOUR)
        .tenant_age("acme", HOUR)
        .batch_limit(1);
    let first = rt.purge_with_as_of(two_hours_on(), &policy).unwrap();
    assert_eq!(first.removed, u64::from(autumn_harvest_sqlite::PURGE_BATCH));
    assert!(!first.complete, "the limit stops the call");
    let next = rt
        .purge_with_as_of(
            two_hours_on(),
            &policy.clone().resume_from(first.next_cursor),
        )
        .unwrap();
    assert!(next.complete, "{next:?}");
    assert_eq!(next.removed, 10, "the call resumes inside the tenant pass");
    assert!(
        !gone(&rt, plain),
        "the global age keeps the run with no tenant"
    );
}
