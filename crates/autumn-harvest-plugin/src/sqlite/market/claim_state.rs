//! The claim state of remote work, for the read routes.
//!
//! A driver marks a task `RUNNING` in its file when it hands the task to
//! the task market. From then on, the file does not say who holds the
//! task. Its market row says that:
//!
//! - `PENDING` or `RETURNED`: no process holds the task. It waits.
//! - `RUNNING` with no admission: a process holds the claim. No body runs
//!   until the file admits the start, so the task still waits.
//! - `RUNNING` with an admission: the claimant runs the body. The registry
//!   row of the claimant says whether it lives.
//! - `DONE` or `QUARANTINED`: an outcome waits for the next driver pass.
//! - No row, or a row of another attempt: the publish is on its way, or a
//!   new publish replaces the row. The task waits.
//!
//! A claimed decision row reads as held, with or without its admission.
//! Only the decision of a run with a concurrency key waits for one.
//!
//! Each read route maps a remote task through [`ClaimStates`]. So no route
//! reads the driver of the file as the claimant of a remote task. A task
//! that waits is backlog and pending demand, as a Postgres `PENDING` row
//! is. A held task is in flight, as a Postgres `RUNNING` row is.
//!
//! [`Pollers`] holds the live rows of the worker registry. Each process of
//! a slot fleet serves the task market of each file. The claim of a market
//! row takes a row of any file whose queue the process serves. So a live
//! row that lists a queue polls that queue on each slot, whichever owner
//! drives the slot.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration;

use autumn_harvest_sqlite::{QueueTaskCounts, RemoteKey, RemoteTaskRow};
use autumn_web::fleet_layout::FleetDbKey;
use diesel::sql_types::{BigInt, Integer, Nullable, Text};
use diesel_async::RunQueryDsl as _;

use super::super::HarvestSqlite;
use super::super::api::ApiState;
use super::super::front::CONTROL_KEY;
use super::super::workers::{OwnedRow, Sighting, Workers};
use crate::queue_coverage::{worker_is_live, worker_lists_queue};

/// The market key of the file of `handle`.
pub(in crate::sqlite) fn key_of(handle: &HarvestSqlite) -> String {
    handle
        .tenant()
        .map_or_else(|| CONTROL_KEY.to_owned(), FleetDbKey::name)
}

/// Who holds one remote task or decision now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::sqlite) enum ClaimState {
    /// No process runs it yet. It is backlog and pending demand.
    Waiting,
    /// The process `claimant` runs it.
    Held {
        /// The worker id of the claimant.
        claimant: String,
        /// Whether the claimant still lives. A `Stopped` or stale row, or
        /// no row, reads as dead.
        live: bool,
    },
    /// An outcome waits for the next pass of the driver of the file.
    Posted,
}

impl ClaimState {
    /// Whether no process runs the work yet.
    pub(in crate::sqlite) const fn waits(&self) -> bool {
        matches!(self, Self::Waiting)
    }
}

/// One market row, as a read route needs it.
#[derive(Debug, Clone, diesel::QueryableByName)]
struct StateRow {
    #[diesel(sql_type = Text)]
    target_key: String,
    #[diesel(sql_type = Text)]
    task_id: String,
    #[diesel(sql_type = BigInt)]
    attempt: i64,
    #[diesel(sql_type = BigInt)]
    reclaims: i64,
    /// `activity` or `decision`.
    #[diesel(sql_type = Text)]
    kind: String,
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = Nullable<Text>)]
    claimant: Option<String>,
    /// `1` when the file admitted the start of a claimed activity.
    #[diesel(sql_type = Integer)]
    admitted: i32,
    #[diesel(sql_type = Text)]
    queue: String,
    /// The publish time in epoch milliseconds.
    #[diesel(sql_type = BigInt)]
    posted_at: i64,
    /// The worker builds that may claim the row, as a JSON array. `None`
    /// lets each build claim it.
    #[diesel(sql_type = Nullable<Text>)]
    builds: Option<String>,
}

impl StateRow {
    /// The builds that may claim the row. `None` lets each build claim it.
    /// The first build is the build that the run requires. A value that
    /// does not parse lets no build claim the row, as the claim reads it.
    fn builds(&self) -> Option<Vec<String>> {
        self.builds
            .as_deref()
            .map(|raw| serde_json::from_str(raw).unwrap_or_default())
    }
}

/// The columns of a [`StateRow`].
const STATE_COLUMNS: &str = "target_key, task_id, attempt, reclaims, kind, state, claimant, \
     CASE WHEN admission IS NULL THEN 0 ELSE 1 END AS admitted, queue, posted_at, builds";

/// The decision that the market holds for one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::sqlite) struct MarketDecision {
    /// The queue of the run.
    pub(in crate::sqlite) queue: String,
    /// When the driver published the decision.
    pub(in crate::sqlite) posted_at: jiff::Timestamp,
    /// Who holds the decision now.
    pub(in crate::sqlite) state: ClaimState,
    /// The builds that may claim the decision. `None` lets each build
    /// claim it.
    pub(in crate::sqlite) builds: Option<Vec<String>>,
}

/// The market rows of a read, with the liveness of each claimant.
#[derive(Debug, Default)]
pub(in crate::sqlite) struct ClaimStates {
    /// Each row, by its file key and its task id.
    rows: HashMap<(String, String), StateRow>,
    /// How each claimant looks to this process.
    sightings: HashMap<String, Sighting>,
}

impl ClaimStates {
    /// The rows of the files `keys`, with the liveness of each claimant at
    /// the stale window `threshold`. No key reads no row.
    ///
    /// # Errors
    ///
    /// A message when the market or the registry read fails.
    pub(in crate::sqlite) async fn of_files(
        workers: &Workers,
        keys: &BTreeSet<String>,
        threshold: Duration,
    ) -> Result<Self, String> {
        if keys.is_empty() {
            return Ok(Self::default());
        }
        let sql = format!(
            "SELECT {STATE_COLUMNS} FROM harvest_fleet_tasks WHERE target_key IN ({})",
            vec!["?"; keys.len()].join(", ")
        );
        let binds: Vec<String> = keys.iter().cloned().collect();
        Self::read(workers, &sql, &binds, threshold).await
    }

    /// The rows of the run `exec`, with the liveness of each claimant at
    /// the stale window `threshold`.
    ///
    /// # Errors
    ///
    /// A message when the market or the registry read fails.
    pub(in crate::sqlite) async fn of_run(
        workers: &Workers,
        exec: &str,
        threshold: Duration,
    ) -> Result<Self, String> {
        let sql = format!("SELECT {STATE_COLUMNS} FROM harvest_fleet_tasks WHERE exec_id = ?");
        Self::read(workers, &sql, &[exec.to_owned()], threshold).await
    }

    /// Run `sql` with the text binds `binds`, then read the sightings of
    /// each claimant. A control database with no market table holds no
    /// remote work, so it reads no row.
    async fn read(
        workers: &Workers,
        sql: &str,
        binds: &[String],
        threshold: Duration,
    ) -> Result<Self, String> {
        let mut query = diesel::sql_query(sql).into_boxed::<autumn_web::db::RuntimeBackend>();
        for bind in binds {
            query = query.bind::<Text, _>(bind.clone());
        }
        let mut conn = workers
            .registry()
            .pool()
            .get()
            .await
            .map_err(|error| format!("task market: no connection: {error}"))?;
        let rows: Vec<StateRow> = match query.load(&mut conn).await {
            Ok(rows) => rows,
            Err(error) if error.to_string().contains("no such table") => Vec::new(),
            Err(error) => return Err(format!("task market read: {error}")),
        };
        drop(conn);
        let claimants: HashSet<String> =
            rows.iter().filter_map(|row| row.claimant.clone()).collect();
        let sightings = if claimants.is_empty() {
            HashMap::new()
        } else {
            workers.sightings(&claimants, threshold).await?
        };
        Ok(Self {
            rows: rows
                .into_iter()
                .map(|row| ((row.target_key.clone(), row.task_id.clone()), row))
                .collect(),
            sightings,
        })
    }

    /// Who holds the remote task `task` of the file `key` now.
    pub(in crate::sqlite) fn of_task(&self, key: &str, task: &RemoteKey) -> ClaimState {
        self.task_row(key, task)
            .map_or(ClaimState::Waiting, |row| self.state_of(row))
    }

    /// The builds that may claim the remote task `task` of the file `key`.
    /// `None` lets each build claim it. A task with no row yet has none:
    /// the publish of its row gives the builds.
    pub(in crate::sqlite) fn builds_of_task(
        &self,
        key: &str,
        task: &RemoteKey,
    ) -> Option<Vec<String>> {
        self.task_row(key, task).and_then(StateRow::builds)
    }

    /// The market row of the remote task `task` of the file `key`, if it
    /// holds the same attempt.
    fn task_row(&self, key: &str, task: &RemoteKey) -> Option<&StateRow> {
        self.rows
            .get(&(key.to_owned(), task.task_id.clone()))
            .filter(|row| {
                row.kind == "activity"
                    && row.attempt == i64::from(task.attempt)
                    && row.reclaims == i64::from(task.reclaims)
            })
    }

    /// The builds that may claim each row of the read, by the build that
    /// the row requires. A row that each build may claim is not in the map.
    ///
    /// The publisher keeps the list of each `PENDING` row current with the
    /// compat pairs, and leaves a held row with the list of its claim. So a
    /// `PENDING` row gives the list of its key. A held row gives it only
    /// when no `PENDING` row requires the same build.
    pub(in crate::sqlite) fn allowed_builds(&self) -> HashMap<String, Vec<String>> {
        let mut allowed = HashMap::new();
        let (pending, held): (Vec<&StateRow>, Vec<&StateRow>) =
            self.rows.values().partition(|row| row.state == "PENDING");
        for row in held.into_iter().chain(pending) {
            if let Some(builds) = row.builds()
                && let Some(required) = builds.first().cloned()
            {
                allowed.insert(required, builds);
            }
        }
        allowed
    }

    /// The newest decision that the market holds for the run of this read.
    pub(in crate::sqlite) fn decision(&self) -> Option<MarketDecision> {
        self.rows
            .values()
            .filter(|row| row.kind == "decision")
            .max_by_key(|row| row.posted_at)
            .map(|row| MarketDecision {
                queue: row.queue.clone(),
                posted_at: jiff::Timestamp::from_millisecond(row.posted_at)
                    .unwrap_or(jiff::Timestamp::UNIX_EPOCH),
                state: self.state_of(row),
                builds: row.builds(),
            })
    }

    /// Whether each claimant of the read lives, by worker id. A claimant
    /// with no registry row is not in the map.
    pub(in crate::sqlite) fn claimants(&self) -> HashMap<String, bool> {
        self.sightings
            .iter()
            .map(|(id, sighting)| (id.clone(), *sighting == Sighting::Live))
            .collect()
    }

    /// The claim state of `row`. The module docs give each rule.
    fn state_of(&self, row: &StateRow) -> ClaimState {
        let runs = row.kind == "decision" || row.admitted != 0;
        match (row.state.as_str(), row.claimant.as_ref()) {
            ("DONE" | "QUARANTINED", _) => ClaimState::Posted,
            ("RUNNING", Some(claimant)) if runs => ClaimState::Held {
                claimant: claimant.clone(),
                live: self.sightings.get(claimant) == Some(&Sighting::Live),
            },
            _ => ClaimState::Waiting,
        }
    }
}

/// The task ids of the market rows that the process `worker_id` holds, in
/// id order, at most `limit`.
///
/// A held row is `RUNNING` with `worker_id` as its claimant: an activity or
/// a decision, admitted or not. The worker detail names each one, as a
/// Postgres worker names each `RUNNING` row that it claimed. A control
/// database with no market table holds no claim.
///
/// # Errors
///
/// A message when the market read fails.
pub(in crate::sqlite) async fn held_by(
    workers: &Workers,
    worker_id: &str,
    limit: u32,
) -> Result<Vec<String>, String> {
    #[derive(diesel::QueryableByName)]
    struct Held {
        #[diesel(sql_type = Text)]
        task_id: String,
    }
    let mut conn = workers
        .registry()
        .pool()
        .get()
        .await
        .map_err(|error| format!("task market: no connection: {error}"))?;
    let rows: Vec<Held> = match diesel::sql_query(HELD_BY_SQL)
        .bind::<Text, _>(worker_id)
        .bind::<BigInt, _>(i64::from(limit))
        .load(&mut conn)
        .await
    {
        Ok(rows) => rows,
        Err(error) if error.to_string().contains("no such table") => Vec::new(),
        Err(error) => return Err(format!("task market read: {error}")),
    };
    Ok(rows.into_iter().map(|row| row.task_id).collect())
}

/// The statement of [`held_by`].
const HELD_BY_SQL: &str = "SELECT task_id FROM harvest_fleet_tasks \
     WHERE claimant = ? AND state = 'RUNNING' ORDER BY task_id LIMIT ?";

/// The activity task counts of one file, with its remote tasks. The owner
/// of a slot of another host sends it through the inbox.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FileCounts {
    /// The market key of the file.
    pub(in crate::sqlite) key: String,
    /// The counts of the file. They leave each remote task out.
    pub(in crate::sqlite) counts: Vec<QueueTaskCounts>,
    /// The remote tasks of the file.
    pub(in crate::sqlite) remote: Vec<RemoteTaskRow>,
}

/// The counts of each file of `files`, with each remote task counted by
/// its market row.
///
/// A task that waits is backlog. A task that a process holds is in flight.
/// So a remote task counts once. With no registry, each remote task waits.
///
/// # Errors
///
/// A message when the market or the registry read fails.
pub(in crate::sqlite) async fn settle_counts(
    workers: Option<&Workers>,
    threshold: Duration,
    files: Vec<FileCounts>,
) -> Result<Vec<QueueTaskCounts>, String> {
    let keys: BTreeSet<String> = files
        .iter()
        .filter(|file| !file.remote.is_empty())
        .map(|file| file.key.clone())
        .collect();
    let states = match workers {
        Some(workers) => ClaimStates::of_files(workers, &keys, threshold).await?,
        None => ClaimStates::default(),
    };
    Ok(settle(&states, files))
}

/// The counts of each file of `files`, with each remote task counted by
/// its claim state in `states`.
fn settle(states: &ClaimStates, files: Vec<FileCounts>) -> Vec<QueueTaskCounts> {
    let mut settled = Vec::new();
    for file in files {
        let mut counts = file.counts;
        for task in &file.remote {
            let index = counts
                .iter()
                .position(|count| count.queue == task.queue)
                .unwrap_or_else(|| {
                    counts.push(QueueTaskCounts {
                        queue: task.queue.clone(),
                        backlog: 0,
                        in_flight: 0,
                        scheduled: 0,
                    });
                    counts.len() - 1
                });
            if states.of_task(&file.key, &task.key).waits() {
                counts[index].backlog += 1;
            } else {
                counts[index].in_flight += 1;
            }
        }
        settled.extend(counts);
    }
    settled
}

/// `claimable` of the file `key` with each remote task of `remote` that a
/// claim may start and that waits in the task market.
///
/// The shard health report and the status summary count the claimable
/// tasks of each queue. A Postgres row of such a task is `PENDING`, so it
/// counts there.
///
/// # Errors
///
/// A message when the market or the registry read fails.
pub(in crate::sqlite) async fn claimable_with_remote(
    state: &ApiState,
    key: &str,
    claimable: Vec<(String, i64)>,
    remote: Vec<RemoteTaskRow>,
) -> Result<Vec<(String, i64)>, String> {
    let remote: Vec<RemoteTaskRow> = remote.into_iter().filter(|task| task.claimable).collect();
    if remote.is_empty() {
        return Ok(claimable);
    }
    let states = match state.workers.get() {
        Some(workers) => {
            ClaimStates::of_files(
                workers,
                &BTreeSet::from([key.to_owned()]),
                state.flags.worker_stale_threshold(),
            )
            .await?
        }
        None => ClaimStates::default(),
    };
    let mut by_queue: std::collections::BTreeMap<String, i64> = claimable.into_iter().collect();
    for task in remote {
        if states.of_task(key, &task.key).waits() {
            *by_queue.entry(task.queue).or_default() += 1;
        }
    }
    Ok(by_queue.into_iter().collect())
}

/// The handler types that one registry row records.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(in crate::sqlite) struct Handlers {
    /// The activity types that the process can run.
    #[serde(default)]
    pub(in crate::sqlite) activities: BTreeSet<String>,
    /// The workflow types that the process can decide.
    #[serde(default)]
    pub(in crate::sqlite) workflows: BTreeSet<String>,
}

impl Handlers {
    /// The handler set of a stored row. A row of an older build, or a value
    /// that does not parse, has none.
    pub(in crate::sqlite) fn of_stored(raw: Option<&str>) -> Option<Self> {
        raw.and_then(|raw| serde_json::from_str(raw).ok())
    }
}

/// One live process, as a poller of the task market.
#[derive(Debug, Clone)]
struct Poller {
    queues: Vec<String>,
    labels: HashMap<String, String>,
    /// `None` counts for each type.
    handlers: Option<Handlers>,
    /// The build of the process. A claim takes a row with builds only when
    /// this build is among them.
    build: String,
}

impl Poller {
    /// Whether the process may claim a row that `builds` may claim, as
    /// the build rule of the claim decides it. `None` lets each build
    /// claim the row.
    fn eligible(&self, builds: Option<&[String]>) -> bool {
        builds.is_none_or(|builds| builds.contains(&self.build))
    }
}

/// The live rows of the worker registry, as pollers of the task market.
#[derive(Debug, Clone, Default)]
pub(in crate::sqlite) struct Pollers {
    rows: Vec<Poller>,
}

impl Pollers {
    /// The live rows of `rows`. A `Stopped` or stale row polls nothing.
    pub(in crate::sqlite) fn of(rows: &[OwnedRow]) -> Self {
        Self {
            rows: rows
                .iter()
                .filter(|owned| worker_is_live(&owned.row))
                .map(|owned| Poller {
                    queues: owned
                        .row
                        .worker
                        .queues
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(serde_json::Value::as_str)
                        .map(str::to_owned)
                        .collect(),
                    labels: autumn_harvest::payload_codec::string_valued_labels(
                        &owned.row.worker.labels,
                    ),
                    handlers: owned.handlers.clone(),
                    build: owned.row.worker.build_id.clone(),
                })
                .collect(),
        }
    }

    /// Whether a live row can run the activity `name` of `queue` with the
    /// `requires` expression `requires`, for a row that `builds` may claim.
    /// One row must meet each rule, as one claim checks them all.
    pub(in crate::sqlite) fn run(
        &self,
        queue: &str,
        name: &str,
        requires: Option<&str>,
        builds: Option<&[String]>,
    ) -> bool {
        self.rows.iter().any(|row| {
            row.queues.iter().any(|listed| listed == queue)
                && row
                    .handlers
                    .as_ref()
                    .is_none_or(|handlers| handlers.activities.contains(name))
                && autumn_harvest_sqlite::labels_meet(requires, &row.labels)
                && row.eligible(builds)
        })
    }

    /// Whether a live row can decide the workflow type `name` of `queue`,
    /// for a decision that `builds` may claim.
    pub(in crate::sqlite) fn decide(
        &self,
        queue: &str,
        name: &str,
        builds: Option<&[String]>,
    ) -> bool {
        self.rows.iter().any(|row| {
            row.queues.iter().any(|listed| listed == queue)
                && row
                    .handlers
                    .as_ref()
                    .is_none_or(|handlers| handlers.workflows.contains(name))
                && row.eligible(builds)
        })
    }
}

/// Whether a live registry row lists `queue`. The coverage report reads it
/// for each slot of a slot fleet.
pub(in crate::sqlite) fn polled(rows: &[OwnedRow], queue: &str) -> bool {
    rows.iter()
        .any(|owned| worker_is_live(&owned.row) && worker_lists_queue(&owned.row, queue))
}

#[cfg(test)]
mod tests;

/// Set the priority of the waiting market row of the task `task_id`, so a
/// `PATCH /tasks/{id}` reaches a task that the market holds. A claimed row
/// keeps its claim, as a running Postgres task does. Returns whether a row
/// changed. A control database with no market table holds no row.
///
/// # Errors
///
/// Returns the text of a failed write.
pub(in crate::sqlite) async fn set_waiting_priority(
    workers: &Workers,
    task_id: &str,
    priority: i32,
) -> Result<bool, String> {
    let mut conn = workers
        .registry()
        .pool()
        .get()
        .await
        .map_err(|error| format!("task market: no connection: {error}"))?;
    let changed = diesel::sql_query(
        "UPDATE harvest_fleet_tasks SET priority = ? \
         WHERE task_id = ? AND kind = 'activity' AND state = 'PENDING'",
    )
    .bind::<BigInt, _>(i64::from(priority))
    .bind::<Text, _>(task_id.to_owned())
    .execute(&mut conn)
    .await;
    match changed {
        Ok(changed) => Ok(changed > 0),
        Err(error) if error.to_string().contains("no such table") => Ok(false),
        Err(error) => Err(format!("task market write: {error}")),
    }
}

/// The fair claim state of each key of `queue` in the task market, smallest
/// lag first, as the Postgres `list_fairness_state` gives it. A control
/// database with no market table holds no state.
///
/// # Errors
///
/// Returns the text of a failed read.
pub(in crate::sqlite) async fn fairness_state(
    workers: &Workers,
    queue: &str,
) -> Result<Vec<autumn_harvest::queue_fairness::FairnessKeyState>, String> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = Text)]
        fairness_key: String,
        #[diesel(sql_type = diesel::sql_types::Double)]
        pass: f64,
        #[diesel(sql_type = diesel::sql_types::Double)]
        last_start: f64,
        #[diesel(sql_type = BigInt)]
        updated_at: i64,
    }
    let mut conn = workers
        .registry()
        .pool()
        .get()
        .await
        .map_err(|error| format!("task market: no connection: {error}"))?;
    let rows: Result<Vec<Row>, _> = diesel::sql_query(
        "SELECT fairness_key, pass, last_start, updated_at FROM harvest_fleet_fairness \
         WHERE queue = ?",
    )
    .bind::<Text, _>(queue.to_owned())
    .load(&mut conn)
    .await;
    let rows = match rows {
        Ok(rows) => rows,
        Err(error) if error.to_string().contains("no such table") => return Ok(Vec::new()),
        Err(error) => return Err(format!("task market read: {error}")),
    };
    let clock = rows
        .iter()
        .map(|row| row.last_start)
        .fold(0.0_f64, f64::max);
    let mut state: Vec<_> = rows
        .into_iter()
        .map(|row| autumn_harvest::queue_fairness::FairnessKeyState {
            queue_name: queue.to_owned(),
            lag: (row.pass - clock).max(0.0),
            fairness_key: row.fairness_key,
            pass: row.pass,
            last_start: row.last_start,
            updated_at: jiff::Timestamp::from_millisecond(row.updated_at).unwrap_or_default(),
        })
        .collect();
    state.sort_by(|a, b| {
        a.lag
            .total_cmp(&b.lag)
            .then_with(|| a.fairness_key.cmp(&b.fairness_key))
    });
    Ok(state)
}
