//! The build ramp guard on SQLite.
//!
//! The guard follows `docs/operations/build-ramp-guard.md`. Each pass reads
//! each active ramp of each Harvest file, with the outcome counts of its
//! current step. It merges the files of one ramp generation, and judges
//! the merged counts with `autumn_harvest::ramp_guard::judge`, the Postgres
//! rule. An abort clears the step in each file by a compare-and-swap, and
//! writes one `build_routing.ramp.auto_abort` audit row.
//!
//! In a slot fleet with many hosts, a slot of another host answers the
//! read and the clear through its owner. So each guard judges the counts
//! of every file, as a Postgres guard reads every shard pool. A host that
//! is down fails the read, and the pass judges nothing, as on Postgres.
//!
//! The backend keeps no abort marker and no report ledger:
//!
//! - A clear retires the ids of the ramp in its file. That refuses a late
//!   keyed retry of the request that set the ramp.
//! - A file that fails its clear stays pending in this process. The next
//!   pass clears it again before it judges a new verdict. A restart drops
//!   the pending clears, and the next verdict judges the files that still
//!   ramp.
//! - Each guard that clears a file writes its own audit row. One process
//!   judges each file of a single-file or a slot app, so one row is the
//!   normal case.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::audit::{
    OP_BUILD_RAMP_AUTO_ABORT, SOURCE_API, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_BUILD_ROUTING,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::ramp_guard::{
    AUDIT_ACTOR, AUDIT_ROUTE, BuildOutcomeStats, MAX_READ_TIMEOUT, RampAbort, RampGuardConfig,
    RampSample, abort_summary, judge,
};
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest_sqlite::RampStep;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::api::ApiState;
use super::fanout::ShardFile;
use super::front::Forward;
use super::{HarvestSqlite, HarvestSqliteError};

/// One ramp generation: the queue, the base build, the target build and the
/// stored ramp id. A partial fan-out can leave two ramps of the same builds
/// with different ids, so each id is judged on its own counts.
type Generation = (String, String, String, Option<uuid::Uuid>);

/// The files of the guard and the sinks of its report.
///
/// The plugin reads and clears the Harvest files of [`ApiState`]. A test
/// gives its own files.
pub(super) trait RampFiles {
    /// The ramp steps of each file, by shard. `Err` when a file cannot be
    /// read: the pass then judges nothing.
    async fn read(&mut self) -> Result<Vec<(i32, Vec<RampStep>)>, String>;

    /// Clear the step of one ramp in the file of `shard_id`. `Ok(true)` when
    /// this call cleared it, `Ok(false)` when the file no longer holds that
    /// step.
    async fn abort(&mut self, shard_id: i32, step: &RampStep) -> Result<bool, String>;

    /// Write the audit row and the metric of one abort. `failed` names the
    /// shard of each file that did not clear yet.
    async fn report(&mut self, abort: &RampAbort, failed: &[i32]);
}

/// The clears that an abort still needs.
#[derive(Debug)]
struct Pending {
    /// The abort, until a report of it is written.
    unreported: Option<RampAbort>,
    /// Each file that did not clear, with the step that the verdict judged.
    files: Vec<(i32, RampStep)>,
}

/// The build ramp guard, with the clears that it must still retry.
pub(super) struct Guard {
    config: RampGuardConfig,
    pending: BTreeMap<Generation, Pending>,
}

impl Guard {
    /// A guard with `config` and no pending clear.
    pub(super) const fn new(config: RampGuardConfig) -> Self {
        Self {
            config,
            pending: BTreeMap::new(),
        }
    }

    /// One guard pass over `files`. Returns each abort that this pass
    /// reported.
    ///
    /// The pending clears run first. A generation with a pending clear is
    /// not judged again until its retry ends, so one generation never has
    /// two pending entries.
    pub(super) async fn pass<F: RampFiles>(&mut self, files: &mut F) -> Vec<RampAbort> {
        let mut reported = self.retry_pending(files).await;
        match files.read().await {
            Ok(read) => reported.extend(self.judge_files(files, read).await),
            Err(error) => {
                tracing::warn!(%error, "ramp guard read failed; this pass judges no ramp");
            }
        }
        reported
    }

    /// Clear each pending file again. An abort that no clear reported yet
    /// is reported when a retry clears a file.
    async fn retry_pending<F: RampFiles>(&mut self, files: &mut F) -> Vec<RampAbort> {
        let mut reported = Vec::new();
        let generations: Vec<Generation> = self.pending.keys().cloned().collect();
        for generation in generations {
            let Some(mut pending) = self.pending.remove(&generation) else {
                continue;
            };
            let (cleared, failed) = clear_each(files, std::mem::take(&mut pending.files)).await;
            pending.files = failed;
            if let Some(mut abort) = pending.unreported.take() {
                if cleared > 0 {
                    abort.incomplete = !pending.files.is_empty();
                    report(files, &abort, &pending.files).await;
                    reported.push(abort);
                } else if !pending.files.is_empty() {
                    pending.unreported = Some(abort);
                }
            }
            if !pending.files.is_empty() || pending.unreported.is_some() {
                self.pending.insert(generation, pending);
            }
        }
        reported
    }

    /// Judge each generation of `read`, and abort each failing one.
    ///
    /// The guard reports an abort only when it cleared a file. A clear that
    /// fails defers the report to a retry. A step that another writer
    /// changed first is dropped, so a guard never reports a change that did
    /// not happen.
    async fn judge_files<F: RampFiles>(
        &mut self,
        files: &mut F,
        read: Vec<(i32, Vec<RampStep>)>,
    ) -> Vec<RampAbort> {
        let mut merged: BTreeMap<Generation, Merged> = BTreeMap::new();
        for (shard_id, steps) in read {
            for step in steps {
                let generation = (
                    step.queue_name.clone(),
                    step.base_build_id.clone(),
                    step.target_build_id.clone(),
                    step.ramp_id,
                );
                let entry = merged.entry(generation).or_default();
                entry.ramp_percent = entry.ramp_percent.max(step.ramp_percent);
                entry.base = entry.base.plus(step.base);
                entry.target = entry.target.plus(step.target);
                entry.files.push((shard_id, step));
            }
        }
        let mut reported = Vec::new();
        for (generation, ramp) in merged {
            if self.pending.contains_key(&generation) {
                continue;
            }
            let (queue, base_build_id, target_build_id, _) = &generation;
            let sample = RampSample {
                queue,
                base_build_id,
                target_build_id,
                ramp_percent: ramp.ramp_percent,
                base: ramp.base,
                target: ramp.target,
            };
            let Some(mut abort) = judge(&sample, &self.config) else {
                continue;
            };
            let (cleared, failed) = clear_each(files, ramp.files).await;
            if cleared > 0 {
                abort.incomplete = !failed.is_empty();
                report(files, &abort, &failed).await;
                reported.push(abort);
                if !failed.is_empty() {
                    let pending = Pending {
                        unreported: None,
                        files: failed,
                    };
                    self.pending.insert(generation, pending);
                }
            } else if !failed.is_empty() {
                let pending = Pending {
                    unreported: Some(abort),
                    files: failed,
                };
                self.pending.insert(generation, pending);
            }
        }
        reported
    }
}

/// Clear each of `targets`. Returns the count of the files that this call
/// cleared, and each file whose clear failed.
async fn clear_each<F: RampFiles>(
    files: &mut F,
    targets: Vec<(i32, RampStep)>,
) -> (usize, Vec<(i32, RampStep)>) {
    let mut cleared = 0;
    let mut failed = Vec::new();
    for (shard_id, step) in targets {
        match files.abort(shard_id, &step).await {
            Ok(true) => cleared += 1,
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(
                    shard_id,
                    queue = %step.queue_name,
                    %error,
                    "ramp guard clear failed; the next pass retries it"
                );
                failed.push((shard_id, step));
            }
        }
    }
    (cleared, failed)
}

/// Report `abort`, naming the shard of each file in `failed`.
async fn report<F: RampFiles>(files: &mut F, abort: &RampAbort, failed: &[(i32, RampStep)]) {
    let shards: Vec<i32> = failed.iter().map(|(shard_id, _)| *shard_id).collect();
    files.report(abort, &shards).await;
}

/// The guard read of the ramp steps of one file. The owner of a slot of
/// another host answers it through the inbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadRampSteps {}

/// The outcome counts of one build, as the inbox carries them.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct WireOutcomes {
    started: u64,
    completed: u64,
    failed: u64,
    nd_blocked: u64,
}

impl From<BuildOutcomeStats> for WireOutcomes {
    fn from(stats: BuildOutcomeStats) -> Self {
        Self {
            started: stats.started,
            completed: stats.completed,
            failed: stats.failed,
            nd_blocked: stats.nd_blocked,
        }
    }
}

impl From<WireOutcomes> for BuildOutcomeStats {
    fn from(wire: WireOutcomes) -> Self {
        Self {
            started: wire.started,
            completed: wire.completed,
            failed: wire.failed,
            nd_blocked: wire.nd_blocked,
        }
    }
}

/// One ramp step, as the inbox carries it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireRampStep {
    queue_name: String,
    base_build_id: String,
    target_build_id: String,
    ramp_percent: i32,
    ramp_id: Option<uuid::Uuid>,
    step: jiff::Timestamp,
    base: WireOutcomes,
    target: WireOutcomes,
}

impl From<RampStep> for WireRampStep {
    fn from(step: RampStep) -> Self {
        Self {
            queue_name: step.queue_name,
            base_build_id: step.base_build_id,
            target_build_id: step.target_build_id,
            ramp_percent: step.ramp_percent,
            ramp_id: step.ramp_id,
            step: step.step,
            base: step.base.into(),
            target: step.target.into(),
        }
    }
}

impl From<WireRampStep> for RampStep {
    fn from(wire: WireRampStep) -> Self {
        Self {
            queue_name: wire.queue_name,
            base_build_id: wire.base_build_id,
            target_build_id: wire.target_build_id,
            ramp_percent: wire.ramp_percent,
            ramp_id: wire.ramp_id,
            step: wire.step,
            base: wire.base.into(),
            target: wire.target.into(),
        }
    }
}

impl Forward for ReadRampSteps {
    type Output = Vec<WireRampStep>;
    const READ: bool = true;

    /// A missing slot file holds no ramp.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let steps = file
            .read(autumn_harvest_sqlite::SqliteReader::build_ramp_steps)
            .await?;
        Ok(steps.into_iter().map(WireRampStep::from).collect())
    }
}

/// The merged counts of one generation over each file that holds it.
#[derive(Debug, Default)]
struct Merged {
    ramp_percent: i32,
    base: BuildOutcomeStats,
    target: BuildOutcomeStats,
    files: Vec<(i32, RampStep)>,
}

/// The Harvest files of one app, read and cleared through their handles.
struct StateFiles {
    state: ApiState,
    metrics: Arc<dyn MetricsRecorder>,
    /// The bound of each read, clear and audit write.
    bound: Duration,
    /// The handle of each file of the last read, by shard.
    handles: BTreeMap<i32, HarvestSqlite>,
}

impl RampFiles for StateFiles {
    async fn read(&mut self) -> Result<Vec<(i32, Vec<RampStep>)>, String> {
        let mut handles = BTreeMap::new();
        let mut read = Vec::new();
        // A slot of another host answers through its owner. Its handle
        // then sends the clear of an abort to that owner too.
        let mut each = super::fanout::owner_files(&self.state);
        while let Some(ShardFile { shard_id, file }) = each.next().await {
            let handle = match file {
                Ok(Some(handle)) => handle,
                Ok(None) => continue,
                Err(error) => return Err(format!("shard {shard_id}: {error}")),
            };
            let steps = tokio::time::timeout(self.bound, handle.forward(ReadRampSteps {}))
                .await
                .map_err(|_| format!("shard {shard_id}: the read timed out"))?
                .map_err(|error| format!("shard {shard_id}: {error}"))?;
            handles.insert(shard_id, handle);
            read.push((shard_id, steps.into_iter().map(RampStep::from).collect()));
        }
        self.handles = handles;
        Ok(read)
    }

    async fn abort(&mut self, shard_id: i32, step: &RampStep) -> Result<bool, String> {
        let handle = self
            .handles
            .get(&shard_id)
            .ok_or_else(|| format!("shard {shard_id}: the file is not open"))?;
        let clear = handle.abort_build_ramp(
            &step.queue_name,
            &step.base_build_id,
            &step.target_build_id,
            step.step,
        );
        tokio::time::timeout(self.bound, clear)
            .await
            .map_err(|_| format!("shard {shard_id}: the clear timed out"))?
            .map_err(|error| error.to_string())
    }

    async fn report(&mut self, abort: &RampAbort, failed: &[i32]) {
        tracing::warn!(
            queue = %abort.queue,
            base_build = %abort.base_build_id,
            target_build = %abort.target_build_id,
            reason = abort.reason.as_str(),
            target_rate = abort.target_rate,
            target_lower_bound = abort.target_lower_bound,
            base_rate = abort.base_rate,
            incomplete = abort.incomplete,
            "ramp guard aborted a build ramp"
        );
        self.metrics
            .record_build_ramp_aborted(&abort.queue, abort.reason.as_str());
        let Some(store) = self.state.flags.auth_store() else {
            return;
        };
        let summary = abort_summary(abort, failed);
        let status = if failed.is_empty() {
            STATUS_SUCCEEDED
        } else {
            STATUS_FAILED
        };
        let record = NewAuditRecord {
            actor: AUDIT_ACTOR,
            operation: OP_BUILD_RAMP_AUTO_ABORT,
            target_type: TARGET_BUILD_ROUTING,
            target_id: Some(&abort.queue),
            route_or_command: AUDIT_ROUTE,
            request_id: None,
            idempotency_key: None,
            status,
            error_summary: Some(&summary),
            shard_id: None,
            // The guard runs in the API process, as on Postgres. The actor
            // and the route mark the row as automatic.
            source: SOURCE_API,
        };
        let write = async {
            let mut session = store.session().await?;
            session.insert_audit(&record).await
        };
        match tokio::time::timeout(self.bound, write).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(queue = %abort.queue, %error, "ramp guard audit write failed");
            }
            Err(_) => tracing::warn!(queue = %abort.queue, "ramp guard audit write timed out"),
        }
    }
}

/// Spawn the ramp guard of `state`, or `None` when `config` turns it off.
/// A default app runs no guard and reads no ramp.
pub(super) fn spawn(
    state: ApiState,
    config: RampGuardConfig,
    metrics: Arc<dyn MetricsRecorder>,
) -> Option<(CancellationToken, tokio::task::JoinHandle<()>)> {
    if !config.is_enabled() {
        return None;
    }
    let stop = CancellationToken::new();
    let files = StateFiles {
        state,
        metrics,
        bound: config.interval().min(MAX_READ_TIMEOUT),
        handles: BTreeMap::new(),
    };
    let task = tokio::spawn(run(files, config, stop.clone()));
    Some((stop, task))
}

/// Run one pass each interval until `stop`.
async fn run(mut files: StateFiles, config: RampGuardConfig, stop: CancellationToken) {
    let mut guard = Guard::new(config);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(config.interval()) => {}
        }
        tokio::select! {
            () = stop.cancelled() => return,
            _ = guard.pass(&mut files) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;

    /// One fake file: its shard, its steps and whether its clears fail.
    struct FakeFile {
        shard_id: i32,
        steps: Vec<RampStep>,
        fail_clear: bool,
    }

    #[derive(Default)]
    struct Fake {
        files: Vec<FakeFile>,
        unreadable: bool,
        cleared: Vec<(i32, String)>,
        reports: Vec<(RampAbort, Vec<i32>)>,
    }

    impl Fake {
        fn read_now(&self) -> Result<Vec<(i32, Vec<RampStep>)>, String> {
            if self.unreadable {
                return Err("unreadable".to_owned());
            }
            Ok(self
                .files
                .iter()
                .map(|file| (file.shard_id, file.steps.clone()))
                .collect())
        }

        fn abort_now(&mut self, shard_id: i32, step: &RampStep) -> Result<bool, String> {
            let Some(file) = self.files.iter_mut().find(|file| file.shard_id == shard_id) else {
                return Ok(false);
            };
            if file.fail_clear {
                return Err("busy".to_owned());
            }
            let before = file.steps.len();
            file.steps.retain(|held| held != step);
            let cleared = file.steps.len() < before;
            if cleared {
                self.cleared.push((shard_id, step.queue_name.clone()));
            }
            Ok(cleared)
        }
    }

    // The fake answers at once, so each method returns a ready future.
    impl RampFiles for Fake {
        fn read(&mut self) -> impl Future<Output = Result<Vec<(i32, Vec<RampStep>)>, String>> {
            std::future::ready(self.read_now())
        }

        fn abort(
            &mut self,
            shard_id: i32,
            step: &RampStep,
        ) -> impl Future<Output = Result<bool, String>> {
            std::future::ready(self.abort_now(shard_id, step))
        }

        fn report(&mut self, abort: &RampAbort, failed: &[i32]) -> impl Future<Output = ()> {
            self.reports.push((abort.clone(), failed.to_vec()));
            std::future::ready(())
        }
    }

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_second(secs).expect("time")
    }

    const fn stats(
        started: u64,
        completed: u64,
        failed: u64,
        nd_blocked: u64,
    ) -> BuildOutcomeStats {
        BuildOutcomeStats {
            started,
            completed,
            failed,
            nd_blocked,
        }
    }

    fn step(queue: &str, base: BuildOutcomeStats, target: BuildOutcomeStats) -> RampStep {
        RampStep {
            queue_name: queue.to_owned(),
            base_build_id: "v1".to_owned(),
            target_build_id: "v2".to_owned(),
            ramp_percent: 25,
            ramp_id: Some(uuid::Uuid::from_u128(7)),
            step: at(100),
            base,
            target,
        }
    }

    fn guard() -> Guard {
        Guard::new(RampGuardConfig::new().with_min_samples(10))
    }

    /// The Postgres twin is `guard_merges_pools_clears_each_and_audits_once`.
    #[tokio::test]
    async fn a_failing_target_is_cleared_in_each_file_and_reported_once() {
        let mut fake = Fake {
            files: vec![
                FakeFile {
                    shard_id: 0,
                    steps: vec![step("q", stats(20, 20, 0, 0), stats(20, 5, 15, 0))],
                    fail_clear: false,
                },
                FakeFile {
                    shard_id: 3,
                    steps: vec![step("q", stats(20, 20, 0, 0), stats(20, 5, 15, 0))],
                    fail_clear: false,
                },
            ],
            ..Fake::default()
        };
        let aborts = guard().pass(&mut fake).await;
        assert_eq!(aborts.len(), 1, "{aborts:?}");
        assert_eq!(fake.cleared, [(0, "q".to_owned()), (3, "q".to_owned())]);
        assert_eq!(fake.reports.len(), 1);
        let (abort, failed) = &fake.reports[0];
        assert_eq!(failed, &[] as &[i32]);
        assert_eq!(abort.reason.as_str(), "failure_rate");
        // The verdict merges the counts of both files.
        assert_eq!(abort.target, stats(40, 10, 30, 0));
        assert_eq!(abort.base, stats(40, 40, 0, 0));
    }

    /// The Postgres twin is `nd_blocked_target_runs_abort_on_nd_block_rate`.
    #[tokio::test]
    async fn an_nd_blocking_target_is_aborted_too() {
        let mut fake = Fake {
            files: vec![FakeFile {
                shard_id: 0,
                steps: vec![step("q", stats(30, 30, 0, 0), stats(30, 10, 0, 20))],
                fail_clear: false,
            }],
            ..Fake::default()
        };
        let aborts = guard().pass(&mut fake).await;
        assert_eq!(aborts.len(), 1, "{aborts:?}");
        assert_eq!(aborts[0].reason.as_str(), "nd_block_rate");
    }

    /// The Postgres twins are `healthy_ramp_is_not_aborted` and
    /// `ramp_with_too_few_target_samples_is_not_aborted`.
    #[tokio::test]
    async fn a_healthy_or_thin_ramp_stays() {
        let mut fake = Fake {
            files: vec![FakeFile {
                shard_id: 0,
                steps: vec![
                    step("healthy", stats(30, 30, 0, 0), stats(30, 29, 1, 0)),
                    step("thin", stats(3, 3, 0, 0), stats(3, 0, 3, 0)),
                ],
                fail_clear: false,
            }],
            ..Fake::default()
        };
        let aborts = guard().pass(&mut fake).await;
        assert_eq!(aborts, []);
        assert_eq!(fake.cleared, []);
        assert_eq!(fake.reports, [] as [(RampAbort, Vec<i32>); 0]);
    }

    /// The Postgres guard reads no pool partly either, see `RampGuard::pass`.
    #[tokio::test]
    async fn an_unreadable_file_judges_nothing() {
        let mut fake = Fake {
            files: vec![FakeFile {
                shard_id: 0,
                steps: vec![step("q", stats(20, 20, 0, 0), stats(20, 5, 15, 0))],
                fail_clear: false,
            }],
            unreadable: true,
            ..Fake::default()
        };
        assert_eq!(guard().pass(&mut fake).await, []);
        assert_eq!(fake.cleared, []);
    }

    /// The Postgres twin is `a_pending_clear_blocks_only_its_own_generation`.
    #[tokio::test]
    async fn a_failed_clear_is_retried_and_reported_when_it_clears() {
        let mut fake = Fake {
            files: vec![FakeFile {
                shard_id: 0,
                steps: vec![step("q", stats(20, 20, 0, 0), stats(20, 5, 15, 0))],
                fail_clear: true,
            }],
            ..Fake::default()
        };
        let mut guard = guard();
        assert_eq!(guard.pass(&mut fake).await, [], "no file cleared yet");
        assert!(
            fake.reports.is_empty(),
            "a guard never reports a change that did not happen"
        );
        fake.files[0].fail_clear = false;
        let aborts = guard.pass(&mut fake).await;
        assert_eq!(aborts.len(), 1, "{aborts:?}");
        assert_eq!(fake.cleared, [(0, "q".to_owned())]);
        assert_eq!(fake.reports.len(), 1);
        assert_eq!(
            guard.pass(&mut fake).await,
            [],
            "a done abort is not reported again"
        );
        assert_eq!(fake.reports.len(), 1);
    }

    /// The Postgres twin is `a_failed_report_of_a_partial_abort_is_retried`.
    #[tokio::test]
    async fn a_partial_clear_reports_the_pending_file_and_finishes_it_later() {
        let failing = step("q", stats(20, 20, 0, 0), stats(20, 5, 15, 0));
        let mut fake = Fake {
            files: vec![
                FakeFile {
                    shard_id: 0,
                    steps: vec![failing.clone()],
                    fail_clear: false,
                },
                FakeFile {
                    shard_id: 4,
                    steps: vec![failing],
                    fail_clear: true,
                },
            ],
            ..Fake::default()
        };
        let mut guard = guard();
        let aborts = guard.pass(&mut fake).await;
        assert_eq!(aborts.len(), 1);
        assert!(aborts[0].incomplete, "a file did not clear");
        assert_eq!(fake.reports[0].1, [4]);
        fake.files[1].fail_clear = false;
        assert_eq!(
            guard.pass(&mut fake).await,
            [],
            "the retry writes no second row"
        );
        assert_eq!(fake.cleared, [(0, "q".to_owned()), (4, "q".to_owned())]);
        assert_eq!(fake.reports.len(), 1);
    }

    /// The Postgres twin is `the_marker_tells_a_guard_clear_from_an_operator_clear`.
    #[tokio::test]
    async fn a_step_that_another_writer_changed_is_dropped() {
        let mut fake = Fake {
            files: vec![FakeFile {
                shard_id: 0,
                steps: vec![step("q", stats(20, 20, 0, 0), stats(20, 5, 15, 0))],
                fail_clear: false,
            }],
            ..Fake::default()
        };
        let read = fake.read().await.expect("read");
        // An operator clears the ramp between the read and the clear.
        fake.files[0].steps.clear();
        let mut guard = guard();
        assert_eq!(guard.judge_files(&mut fake, read).await, []);
        assert_eq!(fake.reports, [] as [(RampAbort, Vec<i32>); 0]);
        assert!(guard.pending.is_empty(), "nothing is left to retry");
    }
}
