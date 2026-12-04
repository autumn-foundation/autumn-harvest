//! The per-shard probe pass.

use diesel_async::{AsyncPgConnection, RunQueryDsl};

use crate::testing::WorkflowReplayer;

use super::{
    CountRow, Finding, FindingClass, LatestEventRow, PendingRef, ReplaySummary, ShardTarget,
    ShardVerifyReport, VerifyOptions, bounded, collect_refs, collect_trigger_fires,
    connect_read_only, probe, redact_dsn, replay_sample, session_candidates_matching_the_scanner,
};

/// Probe every shard-local condition, sample + replay histories, and collect
/// the cross-shard references this shard's history asserts.
pub(super) async fn verify_shard(
    target: &ShardTarget,
    options: &VerifyOptions,
    replayer: &WorkflowReplayer,
) -> (
    ShardVerifyReport,
    Vec<PendingRef>,
    Vec<crate::backup_verify::ResolvedFire>,
) {
    let shard_id = target.shard_id;
    let dsn = redact_dsn(&target.dsn);

    let mut conn = match connect_read_only(&target.dsn).await {
        Ok(c) => c,
        Err(e) => {
            return (
                ShardVerifyReport::unreachable(shard_id, dsn, e),
                Vec::new(),
                Vec::new(),
            );
        }
    };

    let mut findings = Vec::new();
    let mut soft_errors: Vec<String> = Vec::new();
    // A non-positive limit would emit `LIMIT 0`. Every probe then returns
    // no sample rows, every condition reads as absent, and the run exits 0
    // having looked at nothing. Floor it at 1 so a mis-set knob degrades
    // to "one sample per finding", never to a fabricated all-clear.
    // (Exact counts come from `COUNT(*) OVER ()`, so they are unaffected.)
    let limit = options.probe_limit.max(1);
    // Clamp to the same bound the poison-pill reclaimer applies at its own
    // entry point before binding. Else an out-of-range
    // `--worker-stale-secs` makes the report evaluate a threshold that
    // scanner never uses. The report then disagrees with what the running
    // fleet reclaims. `sessions::enforce_broken_sessions` binds unclamped.
    // This code clamps both uniformly. That diverges only for absurd
    // inputs (above a year, or negative). It diverges toward a value that
    // Postgres interval arithmetic can represent.
    let stale = options
        .worker_stale_secs
        .clamp(0, crate::poison_pill::MAX_WORKER_STALE_SECS);

    // ── Reclaimable: what the existing scanners will heal ───────────────
    //
    // Each of these reuses the engine's own selection predicate verbatim.
    // So the scanner's definition of "timed out" never drifts from what
    // this drill reports.
    let reclaimable = reclaimable_probes(limit, stale);
    run_probes(
        &mut conn,
        shard_id,
        reclaimable,
        &mut findings,
        &mut soft_errors,
    )
    .await;

    // ── Incoherent: shard-local invariant breaks ────────────────────────
    let dangling = incoherence_probes(&mut conn, limit, &mut soft_errors).await;
    run_probes(
        &mut conn,
        shard_id,
        dangling,
        &mut findings,
        &mut soft_errors,
    )
    .await;

    // ── Non-terminal population + newest event timestamp ────────────────
    //
    // Both reads feed operator-visible report fields. A swallowed error
    // here is the worst possible failure mode. A count that reads `0` looks
    // like a drained fleet. A `None` timestamp silently disables the
    // cross-shard skew check. So record the error, and the shard is
    // Undetermined rather than falsely clean.
    let (non_terminal, latest_event_at) = read_population(&mut conn, &mut soft_errors).await;

    // ── Cross-shard references asserted by this shard's history ─────────
    let mut refs = Vec::new();
    match collect_refs(&mut conn, shard_id, options.default_shard, limit).await {
        Ok(scan) => {
            refs = scan.refs;
            // A truncated scan did not adjudicate the remainder, so it is
            // Undetermined -- never a silent pass.
            if let Some(note) = scan.truncation {
                soft_errors.push(note);
            }
            if let Some(note) = scan.undecodable {
                soft_errors.push(note);
            }
            if let Some(advisory) = scan.workflow_id_targets {
                findings.push(advisory);
            }
        }
        Err(e) => soft_errors.push(e),
    }

    // ── Completion-trigger fires this shard confirms it delivered ───────
    let trigger_fires = collect_delivered_fires(&mut conn, limit, &mut soft_errors).await;

    // ── Replay a bounded sample of non-terminal histories ───────────────
    let replay = match replay_sample(&mut conn, options, replayer, shard_id).await {
        Ok((summary, mut divergences)) => {
            findings.append(&mut divergences);
            summary
        }
        Err(e) => {
            soft_errors.push(e);
            ReplaySummary::default()
        }
    };

    if !soft_errors.is_empty() {
        // Undetermined, NOT advisory: a probe that could not run found
        // nothing because it did not look. The canonical case is a
        // "restore" that produced an unmigrated database -- every probe
        // errors on a missing table, and every condition reads as absent.
        let n = soft_errors.len() as u64;
        findings.push(Finding::new(
            FindingClass::ProbeFailed,
            Some(shard_id),
            n,
            soft_errors,
        ));
    }

    (
        ShardVerifyReport {
            shard_id,
            dsn,
            reachable: true,
            unreachable_reason: None,
            latest_event_at,
            non_terminal_executions: non_terminal.and_then(|n| u64::try_from(n).ok()),
            replay,
            findings,
        },
        refs,
        trigger_fires,
    )
}

/// The reclaimable probes, each with its SQL and optional stale bind.
///
/// Each one reuses the selection predicate of the scanner that heals it.
fn reclaimable_probes(limit: i64, stale: i64) -> Vec<(FindingClass, String, Option<i64>)> {
    vec![
        (
            FindingClass::DeadWorkerRunningTask,
            bounded(
                crate::poison_pill::orphaned_running_tasks_query(),
                "sub.id::text",
                limit,
            ),
            Some(stale),
        ),
        (
            FindingClass::TimedOutTask,
            bounded(
                &format!(
                    "{} UNION {} UNION {} UNION {}",
                    crate::timeout::heartbeat_timeout_query(),
                    crate::timeout::start_to_close_timeout_query(),
                    crate::timeout::schedule_to_start_timeout_query(),
                    crate::timeout::schedule_to_close_timeout_query(),
                ),
                "sub.id::text",
                limit,
            ),
            None,
        ),
        (
            FindingClass::WorkflowDeadlineExpired,
            // The one predicate reused here that the engine does NOT
            // execute. `workflow_execution_timeout_query` renders `NOW()`
            // illustratively. The real scanner
            // (`enforce_workflow_execution_timeouts`) uses the equivalent
            // Diesel DSL with a Rust-captured `now`. The two are
            // semantically identical, and `timeout.rs` pins the const's
            // shape. But a DSL-only change does not break this reuse. So
            // unlike every sibling probe, this one is faithful by review,
            // not by construction.
            bounded(
                crate::timeout::workflow_execution_timeout_query(),
                "sub.id::text",
                limit,
            ),
            None,
        ),
        (
            FindingClass::ExpiredScheduleClaim,
            bounded(
                "SELECT s.id FROM harvest_schedules s \
                 WHERE s.fire_claim_token IS NOT NULL AND s.fire_claimed_until < NOW()",
                "sub.id::text",
                limit,
            ),
            None,
        ),
        (
            FindingClass::WedgedScheduleClaim,
            bounded(
                "SELECT s.id FROM harvest_schedules s \
                 WHERE s.fire_claim_token IS NOT NULL AND s.fire_claimed_until IS NULL",
                "sub.id::text",
                limit,
            ),
            None,
        ),
        (
            FindingClass::ExpiredSessionLease,
            bounded(
                &session_candidates_matching_the_scanner(),
                "sub.id::text",
                limit,
            ),
            Some(stale),
        ),
        (
            FindingClass::ExpiredMutexLease,
            bounded(crate::mutex::expired_leases_stmt(), "sub.lock_key", limit),
            None,
        ),
        (
            FindingClass::InflightCompletionDelivery,
            bounded(
                "SELECT d.id FROM harvest_completion_deliveries d \
                 WHERE d.state = 'INFLIGHT'",
                "sub.id::text",
                limit,
            ),
            None,
        ),
    ]
}

/// The incoherence probes that apply to the layout of this shard.
///
/// A layout that cannot be read adds a soft error and skips the
/// layout-dependent probes.
async fn incoherence_probes(
    conn: &mut AsyncPgConnection,
    limit: i64,
    soft_errors: &mut Vec<String>,
) -> Vec<(FindingClass, String, Option<i64>)> {
    let mut dangling: Vec<(FindingClass, String)> = vec![(
        FindingClass::DanglingTaskExecution,
        bounded(
            "SELECT t.id FROM harvest_task_queue t \
                 WHERE t.workflow_exec_id IS NOT NULL \
                   AND NOT EXISTS (SELECT 1 FROM harvest_workflow_executions e \
                                   WHERE e.id = t.workflow_exec_id)",
            "sub.id::text",
            limit,
        ),
    )];
    // Issue #958: on the opt-in PARTITIONED layout an orphan event row is
    // the designed steady state, not a torn restore. That layout drops the
    // `harvest_events` foreign key. Its `ON DELETE CASCADE` is the delete
    // storm the partitioning exists to remove. So collecting an execution
    // deliberately leaves its events behind. The partition sweeper reclaims
    // them at whole-partition granularity.
    //
    // Running the probe there reports EVERY healthy partitioned shard as
    // `Incoherent` ("a broken invariant; do not start workers", exit 1).
    // That is permanent and includes the cross-region failover runbook's
    // pre-flight. The invariant is real and worth checking; it just is not
    // an invariant of that layout.
    //
    // A FAILED probe is not "unpartitioned". `detect_layout` errors when the
    // catalog cannot be read, or when `harvest_event_cohort` is missing or
    // has an unexpected body. A restore drill must surface a partitioned
    // shard whose cohort function is damaged. Defaulting to `false` there
    // runs the dangling-event invariant against a partitioned shard. It
    // reports the designed orphans as `Incoherent` ("do not start workers",
    // exit 1) and blocks the restore. It also discards the real catalog
    // error that explains why. So record a soft error and skip the
    // layout-dependent probe.
    let layout = match crate::partition::detect_layout(conn).await {
        Ok(layout) => Some(layout),
        Err(e) => {
            soft_errors.push(format!(
                "could not determine the harvest_events layout, so the \
                 dangling-event invariant was skipped (it does not hold on the \
                 partitioned layout, where orphan event rows are reclaimed by \
                 the partition sweeper), and so was the duplicate-event-id \
                 probe (it applies to the partitioned layout only): {e}"
            ));
            None
        }
    };
    if layout.is_some_and(|l| !l.is_partitioned()) {
        dangling.push((
            FindingClass::DanglingEventExecution,
            bounded(
                "SELECT DISTINCT ev.workflow_exec_id AS id FROM harvest_events ev \
                 WHERE NOT EXISTS (SELECT 1 FROM harvest_workflow_executions e \
                                   WHERE e.id = ev.workflow_exec_id)",
                "sub.id::text",
                limit,
            ),
        ));
    }
    // Issue #1839: on the partitioned layout the unique constraint covers
    // one cohort only. Two in-flight appends of one `event_id` that land
    // in two cohorts both commit. ADR 0004 records the decision to detect
    // this, not to prevent it. The flat layout's constraint makes the
    // state impossible, so the probe runs on the partitioned layout only.
    // Orphan rows of a retained execution wait for the partition sweeper.
    // No run can replay them, so the probe skips them.
    if layout.is_some_and(|l| l.is_partitioned()) {
        dangling.push((
            FindingClass::DuplicateEventId,
            bounded(
                "SELECT DISTINCT dup.workflow_exec_id AS id FROM ( \
                     SELECT ev.workflow_exec_id FROM harvest_events ev \
                      GROUP BY ev.workflow_exec_id, ev.event_id \
                     HAVING COUNT(*) > 1) dup \
                  WHERE EXISTS (SELECT 1 FROM harvest_workflow_executions e \
                                 WHERE e.id = dup.workflow_exec_id)",
                "sub.id::text",
                limit,
            ),
        ));
    }
    dangling
        .into_iter()
        .map(|(class, sql)| (class, sql, None))
        .collect()
}

/// Run each probe and record its finding, or its error as a soft error.
async fn run_probes(
    conn: &mut AsyncPgConnection,
    shard_id: i32,
    probes: Vec<(FindingClass, String, Option<i64>)>,
    findings: &mut Vec<Finding>,
    soft_errors: &mut Vec<String>,
) {
    for (class, sql, bind) in probes {
        match probe(conn, class, shard_id, sql, bind).await {
            Ok(Some(f)) => findings.push(f),
            Ok(None) => {}
            Err(e) => soft_errors.push(e),
        }
    }
}

/// Read the non-terminal execution count and the newest event timestamp.
///
/// A failed read adds a soft error and returns `None` for that value.
async fn read_population(
    conn: &mut AsyncPgConnection,
    soft_errors: &mut Vec<String>,
) -> (Option<i64>, Option<jiff::Timestamp>) {
    let non_terminal: Option<i64> = match diesel::sql_query(
        "SELECT COUNT(*) AS n FROM harvest_workflow_executions \
         WHERE state IN ('RUNNING', 'PAUSED', 'SUSPENDED')",
    )
    .get_result::<CountRow>(conn)
    .await
    {
        Ok(r) => Some(r.n),
        Err(e) => {
            soft_errors.push(format!("non-terminal execution count failed: {e}"));
            None
        }
    };

    let latest_event_at =
        match diesel::sql_query("SELECT MAX(timestamp) AS latest FROM harvest_events")
            .get_result::<LatestEventRow>(conn)
            .await
        {
            Ok(r) => r.latest,
            Err(e) => {
                soft_errors.push(format!("latest event timestamp probe failed: {e}"));
                None
            }
        };
    (non_terminal, latest_event_at)
}

/// Collect the completion-trigger fires this shard confirms it delivered.
///
/// A truncated or undecodable scan, or a failed one, adds a soft error.
async fn collect_delivered_fires(
    conn: &mut AsyncPgConnection,
    limit: i64,
    soft_errors: &mut Vec<String>,
) -> Vec<crate::backup_verify::ResolvedFire> {
    let mut trigger_fires = Vec::new();
    match collect_trigger_fires(conn, limit).await {
        Ok(collected) => {
            trigger_fires = collected.fires;
            if let Some(note) = collected.truncation {
                soft_errors.push(note);
            }
            if let Some(note) = collected.undecodable {
                soft_errors.push(note);
            }
        }
        Err(e) => soft_errors.push(e),
    }
    trigger_fires
}
