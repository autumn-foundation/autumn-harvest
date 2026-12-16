//! The bounded replay of sampled non-terminal histories.

use diesel_async::{AsyncPgConnection, RunQueryDsl};

use crate::testing::WorkflowReplayer;
use crate::types::ExecutionId;

use super::{
    ExecIdRow, Finding, FindingClass, MAX_FINDING_SAMPLES, ReplaySummary, StateRow, VerifyOptions,
};

/// Replay a bounded sample of this shard's non-terminal histories.
/// The bounded per-class sample ids collected during a replay sweep.
struct ReplaySamples {
    divergent: Vec<String>,
    failed: Vec<String>,
    skipped: Vec<String>,
    unreadable: Vec<String>,
}

/// Turn a completed [`ReplaySummary`] plus its samples into findings.
///
/// Split out of `replay_sample` so the sampling/classification half and the
/// finding-construction half stay separately readable.
fn replay_findings(summary: &ReplaySummary, shard_id: i32, samples: ReplaySamples) -> Vec<Finding> {
    let mut findings = Vec::new();
    if summary.divergent > 0 {
        findings.push(Finding::new(
            FindingClass::ReplayDivergence,
            Some(shard_id),
            summary.divergent,
            samples.divergent,
        ));
    }
    if summary.failed > 0 {
        findings.push(Finding::new(
            FindingClass::ReplayWorkflowFailed,
            Some(shard_id),
            summary.failed,
            samples.failed,
        ));
    }
    if summary.skipped_no_handler > 0 {
        findings.push(Finding::new(
            FindingClass::ReplaySkippedNoHandler,
            Some(shard_id),
            summary.skipped_no_handler,
            samples.skipped,
        ));
    }
    if summary.unreadable > 0 {
        findings.push(Finding::new(
            FindingClass::HistoryUnreadable,
            Some(shard_id),
            summary.unreadable,
            samples.unreadable,
        ));
    }
    findings
}

pub(super) async fn replay_sample(
    conn: &mut AsyncPgConnection,
    options: &VerifyOptions,
    replayer: &WorkflowReplayer,
    shard_id: i32,
) -> Result<(ReplaySummary, Vec<Finding>), String> {
    let n = i64::try_from(
        options
            .replay_sample
            .min(crate::backup_verify::MAX_REPLAY_SAMPLE),
    )
    .unwrap_or(0);
    if n == 0 {
        return Ok((ReplaySummary::default(), Vec::new()));
    }
    let rows: Vec<ExecIdRow> = diesel::sql_query(format!(
        "SELECT id FROM harvest_workflow_executions \
             WHERE state IN ('RUNNING', 'PAUSED', 'SUSPENDED') \
             ORDER BY started_at DESC LIMIT {n}"
    ))
    .load(conn)
    .await
    .map_err(|e| format!("replay sampling failed: {e}"))?;

    let mut summary = ReplaySummary::default();
    let mut divergent_samples = Vec::new();
    let mut skipped_samples = Vec::new();
    let mut unreadable_samples = Vec::new();
    let mut failed_samples = Vec::new();

    for row in rows {
        summary.sampled += 1;
        let exec_id = ExecutionId::from_uuid(row.id);

        let name: Option<String> = diesel::sql_query(
            "SELECT workflow_name AS state FROM harvest_workflow_executions WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(row.id)
        .get_result::<StateRow>(conn)
        .await
        .ok()
        .map(|r| r.state);

        match name {
            Some(n) if !replayer.is_workflow_registered(&n) => {
                summary.skipped_no_handler += 1;
                if skipped_samples.len() < MAX_FINDING_SAMPLES {
                    skipped_samples.push(format!("{exec_id} ({n})"));
                }
                continue;
            }
            None => {
                summary.unreadable += 1;
                if unreadable_samples.len() < MAX_FINDING_SAMPLES {
                    unreadable_samples.push(exec_id.to_string());
                }
                continue;
            }
            Some(_) => {}
        }

        // Canary (frontier-tolerant) mode: a parked in-flight run legitimately
        // suspends before consuming its whole recorded history, which strict
        // mode would report as a false `EarlyCompletion` divergence.
        //
        // The FULL status is preserved. A divergent/clean bool counts
        // `WorkflowFailed` as clean. But these samples are *non-terminal*
        // runs, and their recorded history contains no terminal failure. So
        // a replay failure means the deployed handler now errors where the
        // live run did not. The engine's own replay canary (`run_canary`)
        // counts that as `replay_failed`, and so does this check.
        match replayer.replay_canary_from_db(conn, exec_id).await {
            Ok(report) => match report.status {
                crate::testing::ReplayStatus::ReplaySucceeded => summary.clean += 1,
                crate::testing::ReplayStatus::NonDeterminismDetected { .. } => {
                    summary.divergent += 1;
                    if divergent_samples.len() < MAX_FINDING_SAMPLES {
                        divergent_samples.push(exec_id.to_string());
                    }
                }
                crate::testing::ReplayStatus::WorkflowFailed { error, .. } => {
                    summary.failed += 1;
                    if failed_samples.len() < MAX_FINDING_SAMPLES {
                        failed_samples.push(format!("{exec_id}: {error}"));
                    }
                }
            },
            Err(e) => {
                summary.unreadable += 1;
                if unreadable_samples.len() < MAX_FINDING_SAMPLES {
                    // Carry the reason. "unreadable" alone leaves an
                    // operator with nothing to act on. The cause
                    // (undecodable payload vs missing row vs codec) decides
                    // whether the restore or the deployed build is at fault.
                    unreadable_samples.push(format!("{exec_id}: {e}"));
                }
            }
        }
    }

    let findings = replay_findings(
        &summary,
        shard_id,
        ReplaySamples {
            divergent: divergent_samples,
            failed: failed_samples,
            skipped: skipped_samples,
            unreadable: unreadable_samples,
        },
    );
    Ok((summary, findings))
}
