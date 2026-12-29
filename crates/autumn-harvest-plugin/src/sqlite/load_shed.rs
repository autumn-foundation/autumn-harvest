//! The load shed sampler on SQLite.
//!
//! The sampler follows `docs/operations/load-shedding.md`. Each sample reads
//! the oldest-pending age of each configured queue in each Harvest file. It
//! keeps the maximum age of each queue over the files, and applies the
//! sample with `autumn_harvest::load_shed::apply_sample`, the Postgres rule.
//! Each trip and each clear writes one audit row to the control file.
//!
//! In a slot fleet with many hosts, a slot of another host answers the read
//! through its owner. So each process samples every file, as each Postgres
//! replica samples every shard pool. A host that is down fails the read. The
//! sample then changes no state, as on Postgres.
//!
//! The runtimes of this process check the same shedder at each fresh start
//! of an API route. Starts from inside the engine never shed.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use autumn_harvest::audit::{SOURCE_API, STATUS_SUCCEEDED, TARGET_QUEUE};
use autumn_harvest::load_shed::{
    AUDIT_ACTOR, AUDIT_ROUTE, LoadShedder, ShedTransition, apply_sample, audit_operation,
    audit_summary, log_transition, record_active,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_web::fleet_layout::FleetDbKey;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::api::ApiState;
use super::fanout::ShardFile;
use super::front::Forward;
use super::{HarvestSqlite, HarvestSqliteError};

/// The files of the sampler and the sink of its audit rows.
///
/// The plugin reads the Harvest files of [`ApiState`]. A test gives its own
/// files.
pub(super) trait AgeFiles {
    /// The maximum oldest-pending age of each queue over every file.
    /// `Err` when a file cannot be read: the sample then changes no state.
    async fn read(&mut self, queues: &[String]) -> Result<HashMap<String, f64>, String>;

    /// Write the audit row of one transition.
    async fn audit(&mut self, queue: &str, transition: ShedTransition, age_secs: f64);
}

/// Take one sample for every configured queue and apply it to `shedder`.
///
/// Returns `false` when a file read fails or runs longer than the read
/// timeout, two sample intervals. No state changes then. The active gauge
/// is still written, so it shows 0 once a stale state fails open.
///
/// The audit writes run after the state changes, under one timeout of one
/// sample interval. So a slow audit write cannot leave a partial sample.
pub(super) async fn sample_once<F: AgeFiles>(
    shedder: &LoadShedder,
    files: &mut F,
    metrics: &dyn MetricsRecorder,
) -> bool {
    let config = shedder.config();
    if !config.is_enabled() {
        return true;
    }
    let queues = config.queues();
    let read = tokio::time::timeout(config.read_timeout(), files.read(&queues)).await;
    let ages = match read {
        Ok(Ok(ages)) => ages,
        Ok(Err(error)) => {
            tracing::warn!(%error, "load shed sample failed; shed state unchanged");
            record_active(shedder, &queues, Some(metrics), Instant::now());
            return false;
        }
        Err(_) => {
            tracing::warn!("load shed sample timed out; shed state unchanged");
            record_active(shedder, &queues, Some(metrics), Instant::now());
            return false;
        }
    };
    let transitions = apply_sample(shedder, &queues, &ages, Some(metrics), Instant::now());
    let writes = async {
        for (queue, transition, age_secs) in &transitions {
            log_transition(queue, *transition, *age_secs);
            files.audit(queue, *transition, *age_secs).await;
        }
    };
    if tokio::time::timeout(config.audit_timeout(), writes)
        .await
        .is_err()
    {
        tracing::warn!("load shed audit writes timed out");
    }
    true
}

/// The sampler read of the oldest-pending ages of one file. The owner of a
/// slot of another host answers it through the inbox.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadOldestPendingAges {
    /// The configured queues.
    queues: Vec<String>,
    /// The activities with a circuit breaker. An empty rate bucket does not
    /// hide their tasks, as on Postgres.
    circuit_breaker_activities: Vec<String>,
}

impl Forward for ReadOldestPendingAges {
    type Output = Vec<(String, f64)>;
    const READ: bool = true;

    /// A missing slot file holds no task.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        file.read(move |reader| {
            reader.oldest_pending_ages(
                jiff::Timestamp::now(),
                &self.queues,
                &self.circuit_breaker_activities,
            )
        })
        .await
    }
}

/// Keep the larger age of each queue of `rows` in `ages`.
fn merge_ages(ages: &mut HashMap<String, f64>, rows: Vec<(String, f64)>) {
    for (queue, age_secs) in rows {
        let slot = ages.entry(queue).or_insert(0.0);
        *slot = slot.max(age_secs);
    }
}

/// The tenant files whose driver runs in this process, with per-tenant
/// Harvest. A slot fleet reads its slots through the fan-out, so it gives
/// none here. A front process drives no file.
fn tenant_files(state: &ApiState) -> Vec<(FleetDbKey, HarvestSqlite)> {
    let Some(fleet) = state
        .fleet
        .get()
        .filter(|fleet| fleet.slot_placement().is_none() && !fleet.is_front())
    else {
        return Vec::new();
    };
    fleet
        .running_files()
        .running
        .into_iter()
        .map(|(key, _, handle)| (key, handle))
        .collect()
}

/// The answer to a failed read of the tenant file `key`. A tenant that
/// closed during the sample drops out of it. A tenant that still `running`
/// fails the sample.
fn tenant_failure(
    key: &FleetDbKey,
    error: &HarvestSqliteError,
    running: bool,
) -> Result<(), String> {
    if running {
        return Err(format!("tenant {key}: {error}"));
    }
    tracing::debug!(tenant = %key, %error, "load shed sample skips a closed tenant");
    Ok(())
}

/// The Harvest files of one app, read through their handles.
struct StateFiles {
    state: ApiState,
    /// The activities with a circuit breaker.
    circuit_breaker_activities: Vec<String>,
}

impl AgeFiles for StateFiles {
    async fn read(&mut self, queues: &[String]) -> Result<HashMap<String, f64>, String> {
        let mut ages = HashMap::new();
        // A slot of another host answers through its owner.
        let mut each = super::fanout::owner_files(&self.state);
        while let Some(ShardFile { shard_id, file }) = each.next().await {
            let handle = match file {
                Ok(Some(handle)) => handle,
                Ok(None) => continue,
                Err(error) => return Err(format!("shard {shard_id}: {error}")),
            };
            let read = ReadOldestPendingAges {
                queues: queues.to_vec(),
                circuit_breaker_activities: self.circuit_breaker_activities.clone(),
            };
            let rows = handle
                .forward(read)
                .await
                .map_err(|error| format!("shard {shard_id}: {error}"))?;
            merge_ages(&mut ages, rows);
        }
        // Per-tenant Harvest: each tenant file that this process drives.
        // The fan-out above covers the control file only. A tenant file can
        // close during the sample. Its driver then stops, so the sample
        // leaves it out. A failed read of a tenant that still runs fails
        // the sample, so no state changes.
        for (key, handle) in tenant_files(&self.state) {
            let read = ReadOldestPendingAges {
                queues: queues.to_vec(),
                circuit_breaker_activities: self.circuit_breaker_activities.clone(),
            };
            match handle.forward(read).await {
                Ok(rows) => merge_ages(&mut ages, rows),
                Err(error) => {
                    let running = tenant_files(&self.state)
                        .iter()
                        .any(|(open, _)| *open == key);
                    tenant_failure(&key, &error, running)?;
                }
            }
        }
        Ok(ages)
    }

    async fn audit(&mut self, queue: &str, transition: ShedTransition, age_secs: f64) {
        let Some(store) = self.state.flags.auth_store() else {
            return;
        };
        let summary = audit_summary(age_secs);
        let operation = audit_operation(transition);
        let record = NewAuditRecord {
            actor: AUDIT_ACTOR,
            operation,
            target_type: TARGET_QUEUE,
            target_id: Some(queue),
            route_or_command: AUDIT_ROUTE,
            request_id: None,
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: Some(&summary),
            shard_id: None,
            // The sampler runs in the API process, as on Postgres. The actor
            // and the route mark the row as automatic.
            source: SOURCE_API,
        };
        let write = async {
            let mut session = store.session().await?;
            session.insert_audit(&record).await
        };
        if let Err(error) = write.await {
            tracing::warn!(queue, operation, %error, "load shed audit write failed");
        }
    }
}

/// Spawn the load shed sampler of `state`, or `None` when the shedder has
/// no queue. A default app runs no sampler and reads no task.
pub(super) fn spawn(
    state: ApiState,
    shedder: Arc<LoadShedder>,
    circuit_breaker_activities: Vec<String>,
    metrics: Arc<dyn MetricsRecorder>,
) -> Option<(CancellationToken, tokio::task::JoinHandle<()>)> {
    if !shedder.config().is_enabled() {
        return None;
    }
    let stop = CancellationToken::new();
    let files = StateFiles {
        state,
        circuit_breaker_activities,
    };
    let task = tokio::spawn(run(files, shedder, metrics, stop.clone()));
    Some((stop, task))
}

/// Take one sample each interval until `stop`.
///
/// The first tick fires at once, so a restart reads the backlog before its
/// first interval ends. A missed tick waits one full interval, as on
/// Postgres.
async fn run(
    mut files: StateFiles,
    shedder: Arc<LoadShedder>,
    metrics: Arc<dyn MetricsRecorder>,
    stop: CancellationToken,
) {
    let mut ticker = tokio::time::interval(shedder.config().sample_interval());
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = ticker.tick() => {}
        }
        tokio::select! {
            () = stop.cancelled() => return,
            _ = sample_once(&shedder, &mut files, metrics.as_ref()) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    /// A failed read of a tenant that still runs fails the sample. A
    /// tenant that closed during the sample drops out of it.
    #[test]
    fn only_a_closed_tenant_drops_out_of_a_sample() {
        let key = autumn_web::fleet_layout::FleetDbKey::slot(3).expect("a key");
        let error = super::HarvestSqliteError::Tenant("the read failed".to_owned());
        assert!(super::tenant_failure(&key, &error, true).is_err());
        assert!(super::tenant_failure(&key, &error, false).is_ok());
    }

    use std::sync::Mutex;
    use std::time::Duration;

    use autumn_harvest::load_shed::{LoadShedConfig, LoadShedPolicy};

    use super::*;

    /// A file set with fixed ages, or a failed read, that records each
    /// audit row.
    struct Fake {
        ages: Result<HashMap<String, f64>, String>,
        audits: Vec<(String, ShedTransition, f64)>,
    }

    impl Fake {
        const fn new(ages: Result<HashMap<String, f64>, String>) -> Self {
            Self {
                ages,
                audits: Vec::new(),
            }
        }
    }

    // The trait is async. The fake answers at once.
    #[allow(clippy::unused_async_trait_impl)]
    impl AgeFiles for Fake {
        async fn read(&mut self, _: &[String]) -> Result<HashMap<String, f64>, String> {
            self.ages.clone()
        }

        async fn audit(&mut self, queue: &str, transition: ShedTransition, age_secs: f64) {
            self.audits.push((queue.to_owned(), transition, age_secs));
        }
    }

    /// The gauge values that the sampler writes.
    #[derive(Default)]
    struct Gauges(Mutex<Vec<(String, bool)>>);

    impl MetricsRecorder for Gauges {
        fn record_load_shed_active(&self, queue: &str, active: bool) {
            self.0
                .lock()
                .expect("gauges")
                .push((queue.to_owned(), active));
        }
    }

    fn shedder() -> LoadShedder {
        let policy = LoadShedPolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(10),
            Duration::from_secs(7),
        )
        .expect("policy");
        let shedder = LoadShedder::new();
        shedder.configure(LoadShedConfig::new().queue("payments", policy));
        shedder
    }

    fn ages(age: f64) -> HashMap<String, f64> {
        HashMap::from([("payments".to_owned(), age)])
    }

    #[tokio::test]
    async fn an_old_backlog_trips_and_a_drain_clears_with_one_audit_row_each() {
        let shedder = shedder();
        let gauges = Gauges::default();
        let mut files = Fake::new(Ok(ages(120.0)));
        assert!(sample_once(&shedder, &mut files, &gauges).await);
        assert!(shedder.check("payments", Instant::now()).is_some());
        files.ages = Ok(ages(1.0));
        assert!(sample_once(&shedder, &mut files, &gauges).await);
        assert!(shedder.check("payments", Instant::now()).is_none());
        let transitions: Vec<ShedTransition> = files.audits.iter().map(|a| a.1).collect();
        assert_eq!(
            transitions,
            [ShedTransition::Tripped, ShedTransition::Cleared]
        );
        let gauges = gauges.0.lock().expect("gauges").clone();
        assert_eq!(
            gauges,
            [
                ("payments".to_owned(), true),
                ("payments".to_owned(), false)
            ]
        );
    }

    #[tokio::test]
    async fn a_failed_read_changes_no_state() {
        let shedder = shedder();
        let gauges = Gauges::default();
        let mut files = Fake::new(Ok(ages(120.0)));
        assert!(sample_once(&shedder, &mut files, &gauges).await);
        files.ages = Err("shard 3: down".to_owned());
        assert!(!sample_once(&shedder, &mut files, &gauges).await);
        assert!(
            shedder.check("payments", Instant::now()).is_some(),
            "a failed read must not clear a shedding queue"
        );
        assert_eq!(files.audits.len(), 1, "only the trip writes a row");
    }

    #[tokio::test]
    async fn a_queue_with_no_task_has_age_zero() {
        let shedder = shedder();
        let gauges = Gauges::default();
        let mut files = Fake::new(Ok(HashMap::new()));
        assert!(sample_once(&shedder, &mut files, &gauges).await);
        assert!(shedder.check("payments", Instant::now()).is_none());
        assert_eq!(files.audits.len(), 0);
    }

    #[tokio::test]
    async fn no_policy_reads_nothing() {
        let shedder = LoadShedder::new();
        let gauges = Gauges::default();
        let mut files = Fake::new(Err("must not read".to_owned()));
        assert!(sample_once(&shedder, &mut files, &gauges).await);
        assert_eq!(gauges.0.lock().expect("gauges").len(), 0);
    }

    #[test]
    fn the_merge_keeps_the_oldest_age_of_each_queue() {
        let mut merged = HashMap::new();
        merge_ages(
            &mut merged,
            vec![("a".to_owned(), 5.0), ("b".to_owned(), 9.0)],
        );
        merge_ages(
            &mut merged,
            vec![("a".to_owned(), 7.0), ("b".to_owned(), 1.0)],
        );
        assert_eq!(merged.get("a"), Some(&7.0));
        assert_eq!(merged.get("b"), Some(&9.0));
    }
}
