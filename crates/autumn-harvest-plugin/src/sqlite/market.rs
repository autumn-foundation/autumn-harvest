//! The task market of slot mode, on the control database.
//!
//! A Postgres worker polls only its own queues. Each process of a SQLite
//! fleet serves the queues of its `WorkerConfig::queues` the same way. The
//! driver of a file claims inline only the tasks of those queues, and the
//! session tasks. It hands each other ready activity task to this market:
//!
//! ```text
//! driver pass ──► publish_remote_tasks: the task goes RUNNING (remote)
//!             ──► upsert the market row: PENDING
//! serving process (its queues) ──► claim: RUNNING, claimant = its worker id
//!   run the body ──► heartbeat the row ──► post: DONE with the result
//! driver pass ──► DONE: apply the result, fenced by attempt and reclaims
//!             ──► delete the row
//! ```
//!
//! - Each process with a driver serves the market and sweeps it. A front
//!   process does neither.
//! - A row is keyed by its file and its task. `attempt` and `reclaims` fence
//!   each write. A post, a heartbeat and each sweep write compare them, the
//!   claimant and the state. So a late post of a returned claim changes
//!   nothing, and the new claim wins.
//! - The sweep reads the claimant of each `RUNNING` row in the worker
//!   registry, with the witness of [`super::workers`]. A row whose claimant
//!   is dead gets one crash strike. Under the poison-pill threshold, the row
//!   goes `RETURNED` at once. At the threshold, the row goes `QUARANTINED`
//!   only when two sweeps in a row saw the same dead claim, as on Postgres.
//! - The driver puts a `RETURNED` task back to `PENDING` in its file, with
//!   one more reclaim and the last heartbeat of the dead claimant. The next
//!   publish then upserts the row as `PENDING`. The upsert keeps the crash
//!   strikes of the same attempt.
//! - The driver fails the run of a `QUARANTINED` task as a poison pill, with
//!   a dead letter.
//! - A claim that goes back writes the reason in `return_reason`. A claim
//!   with no body run writes `released` or `late`. A give back at a stop
//!   writes `stopped`.
//! - The market expiry of a claimed task takes the row with a fenced write
//!   and the reason `expired`. The post of the claimant is fenced the same
//!   way, so one of them wins. A claimant whose post finds `expired`
//!   records no attempt and counts no breaker outcome. The driver of the
//!   expiry records them.
//!   With `released`, the driver keeps the start deadline of the task. With
//!   `late`, it drops it, so the publish times the task out.
//! - A remote task with no row after the grace returns to `PENDING` too. A
//!   crash between the publish and the upsert leaves such a task.
//! - The file admits a start before its row takes the admission. A put
//!   back or a sweep can unclaim the row between the two writes. No
//!   claimant then reads the admission, so no body runs. The next sync sees
//!   the admitted task on a `PENDING` row, and the file takes the admission
//!   back. The task goes back to `PENDING` with its slot and its rate token.
//! - A session task never comes here. Its session lives on the driver.
//! - A run of a queue that the driver does not serve sends its decisions
//!   here too, as rows of kind `decision`. A row holds the history, the
//!   planned signals and the tail seq. A serving process that registers the
//!   workflow type runs the cycle with the core executor and posts the
//!   command batch. The driver applies the batch only while the run shows
//!   the same tail seq and the same planned signals. Otherwise it publishes
//!   a fresh decision.
//! - A verdict row goes only once its decision no longer waits. A settle
//!   that fails, or a verdict of a paused run, keeps the decision. The row
//!   then stays `DONE`, and the next sync gives the same verdict again. A
//!   claimed or posted decision row of a restarted driver is adopted, so
//!   the driver publishes no fresh decision of that tail. So a local body
//!   that a claimant ran never runs again.
//! - A claim of a decision of a run with a concurrency key waits for its
//!   driver, as a claimed activity row does. The driver admits the claim
//!   while the key has a free slot. At a full key, it drops the decision,
//!   and the row goes. A pending row holds no slot, as a Postgres `PENDING`
//!   task does. A claim of a decision that carries an admitted local body
//!   waits for its driver too. Any other decision with no key gets its
//!   admission at the publish.
//! - A Postgres claim takes no workflow task of a held queue. The sync
//!   withdraws each pending decision row of a held queue, and its driver
//!   drops the decision. The driver refuses the admission of each claim of
//!   a held queue. So no body runs in the hold. After the release, the next
//!   drive of the run publishes again. A claim that waits for a body
//!   admission only keeps its row and its decision. A decider of an older
//!   build reads no body admission, and its verdict then waits for the
//!   release. A claim that waits goes back to `PENDING` at the grace, and
//!   the next sync withdraws it.
//! - Each commit on the control database wakes the drivers with remote
//!   tasks, and each serving process. The poll interval stays the floor.
//! - The sync times out a remote task past a deadline, as the Postgres
//!   timeout scanner does. A `PENDING` row goes first, by a fenced delete,
//!   so no claim can start the task. Then the start and the total deadline
//!   apply. A claimed row keeps its task until the total deadline. A
//!   serving process reads the deadlines before the body, so a late claim
//!   runs no body. It gives the claim back, and the publish times it out.
//! - A post that fails keeps its result. The serving process retries it,
//!   with a backoff, until the row takes it or the claim is gone.
//! - A drain stops the claims of the process. At the drain deadline, each
//!   claim in flight goes back with no crash strike, and its body stops.
//!   The worker row goes `Stopped` only after that, so the sweep never
//!   returns a claim whose body still runs. A stop gives back each claim
//!   in flight the same way.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use autumn_harvest::activity_progress::ActivityProgressSink;
use autumn_harvest::dlq_model::DeadLetterReason;
use autumn_harvest::info::ActivityHandlerFn;
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::poison_pill::{OrphanClaim, OrphanWitness, ReclaimAction, quarantine_decision};
use autumn_harvest_sqlite::remote_wire;
use autumn_harvest_sqlite::{
    ContextFn, DECIDER_REVISION, DecisionAdmit, RemoteAdmission, RemoteAdmit, RemoteDecision,
    RemoteKey, RemoteResult, RemoteRunning, RemoteTask, RemoteVerdict, SqliteError, SqliteRuntime,
};
use autumn_web::db::RuntimeConnection;
use diesel::sql_types::{BigInt, Double, Integer, Nullable, Text};
use diesel_async::pooled_connection::deadpool::Pool;
use diesel_async::{RunQueryDsl as _, SimpleAsyncConnection as _};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::control_watch::ControlWake;
use super::driver::Command;
use super::fleet::{HarvestFleet, HarvestTenant};
use super::front::CONTROL_KEY;
use super::inbox::Inbox;
use super::progress_relay::ProgressRelay;
use super::workers::{Sighting, Workers};

/// DDL of the market table on the control database.
///
/// Times are epoch milliseconds. `target_key` names the file of the task,
/// as an inbox row does. `task` holds the published task as JSON, and
/// `result` the posted result. Each payload in them is sealed, as
/// `autumn_harvest_sqlite::remote_wire` describes. `claimed_at` is the time
/// of the claim, so each claim of one task has its own witness key.
/// `builds` holds the worker builds that may claim the row as a JSON array.
/// `NULL` lets each build claim it. `exec_id` names the run, so an erasure
/// deletes the rows of its runs. A row of an older build has none.
/// `requires` holds the frozen `requires` expression of an activity. A
/// serving process claims the row only when its labels meet it.
/// `claimant_build` is the build of the claimant. `admission` holds the
/// start that the file of the task admitted, as JSON. A claimed activity
/// row with no admission runs no body yet. `revision` is the lowest wire
/// revision of a decider that may claim a decision row, see
/// `autumn_harvest_sqlite::DECIDER_REVISION`. A row of an older build has
/// none, so each decider may claim it. `priority`, `fairness_key` and
/// `weight` hold the claim order that the file of the task resolved. A row
/// of an older build has priority 0, no key and the default weight.
///
/// `harvest_fleet_fairness` holds the fair claim state of each key of a
/// queue, as the Postgres `harvest_fairness_state` does. `pass` is the
/// virtual time at which the key may start next. `last_start` is the start
/// tag of its last claim.
pub const SCHEMA_SQL: &str = "\
CREATE TABLE IF NOT EXISTS harvest_fleet_tasks (
    target_key    TEXT    NOT NULL,
    task_id       TEXT    NOT NULL,
    attempt       BIGINT  NOT NULL,
    reclaims      BIGINT  NOT NULL,
    name          TEXT    NOT NULL,
    queue         TEXT    NOT NULL,
    task          TEXT    NOT NULL,
    state         TEXT    NOT NULL
                  CHECK (state IN ('PENDING', 'RUNNING', 'DONE', 'RETURNED', 'QUARANTINED')),
    claimant      TEXT,
    claimed_at    BIGINT,
    kind          TEXT    NOT NULL DEFAULT 'activity'
                  CHECK (kind IN ('activity', 'decision')),
    crash_strikes INTEGER NOT NULL DEFAULT 0,
    heartbeat     TEXT,
    result        TEXT,
    error         TEXT,
    posted_at     BIGINT  NOT NULL,
    updated_at    BIGINT  NOT NULL,
    builds        TEXT,
    exec_id       TEXT,
    requires      TEXT,
    claimant_build TEXT,
    admission     TEXT,
    progress      TEXT,
    priority      BIGINT  NOT NULL DEFAULT 0,
    fairness_key  TEXT,
    weight        DOUBLE PRECISION,
    revision      BIGINT,
    return_reason TEXT,
    expired_attempt BIGINT,
    expired_reclaims BIGINT,
    PRIMARY KEY (target_key, task_id)
);
CREATE INDEX IF NOT EXISTS idx_harvest_fleet_tasks_state
    ON harvest_fleet_tasks (state, kind, queue, posted_at);
CREATE TABLE IF NOT EXISTS harvest_fleet_fairness (
    queue         TEXT    NOT NULL,
    fairness_key  TEXT    NOT NULL,
    pass          DOUBLE PRECISION NOT NULL,
    last_start    DOUBLE PRECISION NOT NULL,
    updated_at    BIGINT  NOT NULL,
    PRIMARY KEY (queue, fairness_key)
);";

/// Whether the market table has the column `?`. A table of an older build
/// lacks the later columns.
const HAS_COLUMN_SQL: &str = "SELECT COUNT(*) AS n FROM pragma_table_info('harvest_fleet_tasks') \
     WHERE name = ?";

/// The columns that a later build added, with the DDL of each add.
const ADDED_COLUMNS: [(&str, &str); 13] = [
    (
        "builds",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN builds TEXT",
    ),
    (
        "exec_id",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN exec_id TEXT",
    ),
    (
        "requires",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN requires TEXT",
    ),
    (
        "claimant_build",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN claimant_build TEXT",
    ),
    (
        "admission",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN admission TEXT",
    ),
    (
        "progress",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN progress TEXT",
    ),
    (
        "priority",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN priority BIGINT NOT NULL DEFAULT 0",
    ),
    (
        "fairness_key",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN fairness_key TEXT",
    ),
    (
        "weight",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN weight DOUBLE PRECISION",
    ),
    (
        "revision",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN revision BIGINT",
    ),
    (
        "return_reason",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN return_reason TEXT",
    ),
    (
        "expired_attempt",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN expired_attempt BIGINT",
    ),
    (
        "expired_reclaims",
        "ALTER TABLE harvest_fleet_tasks ADD COLUMN expired_reclaims BIGINT",
    ),
];

/// The index of the erasure delete. It names `exec_id`, so it follows the
/// adds of an older table.
const EXEC_INDEX_SQL: &str = "CREATE INDEX IF NOT EXISTS idx_harvest_fleet_tasks_exec \
     ON harvest_fleet_tasks (exec_id); \
     CREATE INDEX IF NOT EXISTS idx_harvest_fleet_tasks_claim \
     ON harvest_fleet_tasks (state, kind, queue, priority DESC, posted_at, target_key, task_id)";

/// Upsert a published task as `PENDING`. A row of the same attempt keeps
/// its crash strikes. A new attempt starts at none.
const PUBLISH_SQL: &str = "INSERT INTO harvest_fleet_tasks \
     (target_key, task_id, attempt, reclaims, name, queue, kind, task, builds, exec_id, requires, \
      admission, priority, fairness_key, weight, revision, state, posted_at, updated_at) \
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?, ?) \
     ON CONFLICT (target_key, task_id) DO UPDATE SET \
      crash_strikes = CASE WHEN harvest_fleet_tasks.attempt = excluded.attempt \
                      THEN harvest_fleet_tasks.crash_strikes ELSE 0 END, \
      attempt = excluded.attempt, reclaims = excluded.reclaims, name = excluded.name, \
      queue = excluded.queue, kind = excluded.kind, task = excluded.task, state = 'PENDING', \
      builds = excluded.builds, exec_id = excluded.exec_id, requires = excluded.requires, \
      claimant = NULL, claimed_at = NULL, claimant_build = NULL, admission = excluded.admission, \
      revision = excluded.revision, \
      heartbeat = NULL, result = NULL, error = NULL, progress = NULL, return_reason = NULL, \
      priority = excluded.priority, fairness_key = excluded.fairness_key, \
      weight = excluded.weight, \
      posted_at = excluded.posted_at, updated_at = excluded.updated_at";

/// The rows of one file.
const ROWS_SQL: &str = "SELECT target_key, task_id, attempt, reclaims, kind, state, claimant, \
     claimed_at, crash_strikes, heartbeat, result, error, updated_at, builds, claimant_build, \
     admission, progress, priority, return_reason FROM harvest_fleet_tasks WHERE target_key = ?";

/// The claimed rows, for the sweep.
const RUNNING_SQL: &str = "SELECT target_key, task_id, attempt, reclaims, kind, state, claimant, \
     claimed_at, crash_strikes, heartbeat, result, error, updated_at, builds, claimant_build, \
     admission, progress, priority, return_reason FROM harvest_fleet_tasks WHERE state = 'RUNNING'";

/// The decision rows of one file that a driver can adopt: pending, claimed
/// or posted. A claim can take a pending row at any time.
const CLAIMED_DECISIONS_SQL: &str = "SELECT task_id, state, admission FROM harvest_fleet_tasks \
     WHERE target_key = ? AND kind = 'decision' AND state IN ('PENDING', 'RUNNING', 'DONE')";

/// The published task of one decision row.
const DECISION_TASK_SQL: &str = "SELECT task FROM harvest_fleet_tasks \
     WHERE target_key = ? AND task_id = ? AND kind = 'decision'";

/// The files whose rows wait for their driver: a settled row, or a claimed
/// row that waits for its admission.
const SETTLED_KEYS_SQL: &str = "SELECT DISTINCT target_key FROM harvest_fleet_tasks \
     WHERE state IN ('DONE', 'RETURNED', 'QUARANTINED') \
     OR (state = 'RUNNING' AND admission IS NULL)";

/// The admission of a decision that holds a slot of its key, or that needs
/// none. A decider reads only whether the row has one.
const DECISION_ADMITTED: &str = "true";

/// The fence of a claim: file, task, attempt, reclaims, claimant, `RUNNING`.
const FENCE: &str = "target_key = ? AND task_id = ? AND attempt = ? AND reclaims = ? \
     AND claimant = ? AND state = 'RUNNING'";

/// The claim fields of the row of one task: `target_key`, then `task_id`.
const CLAIM_OF_SQL: &str = "SELECT attempt, reclaims, claimant, state, return_reason, \
     expired_attempt, expired_reclaims FROM harvest_fleet_tasks WHERE target_key = ? AND task_id = ?";

/// The most tasks that one pass of a driver publishes.
const PUBLISH_BATCH: usize = 64;

/// The most `PENDING` rows that one page of a claim reads. The claim
/// filters them by the labels and the cost hold of the process, then takes
/// the first fit. A page with no fit makes the claim read the next page.
const CLAIM_PAGE: i64 = 32;

/// The lag of the key of a candidate row: `max(pass - V, 0)`, where `V`
/// is the largest `last_start` of its queue. A key with no state has lag
/// 0. This is `queue_fairness::fair_lag`, as the Postgres
/// `queue::fairness::FAIR_LAG_SQL` computes it.
const FAIR_LAG_SQL: &str = "COALESCE((SELECT max(s.pass - c.v, 0.0) \
     FROM harvest_fleet_fairness s, \
          (SELECT MAX(last_start) AS v FROM harvest_fleet_fairness \
           WHERE queue = harvest_fleet_tasks.queue) c \
     WHERE s.queue = harvest_fleet_tasks.queue \
       AND s.fairness_key = COALESCE(harvest_fleet_tasks.fairness_key, '')), 0.0)";

/// Charge one claim to a key: `?1` queue, `?2` key, `?3` weight, `?4` now.
///
/// A key with no row starts at the clock `V` of its queue. A key with a row
/// starts at `max(pass, V)`. The new `pass` is the start plus
/// `1 / weight`. This is `queue_fairness::FairClock::charge`, as the
/// Postgres `queue::fairness::FAIR_CHARGE_SQL` writes it. The `WHERE` makes
/// the upsert of a `SELECT` parse on SQLite.
const FAIR_CHARGE_SQL: &str = "INSERT INTO harvest_fleet_fairness \
     (queue, fairness_key, pass, last_start, updated_at) \
     SELECT ?1, ?2, c.v + 1.0 / ?3, c.v, ?4 \
     FROM (SELECT COALESCE(MAX(last_start), 0.0) AS v FROM harvest_fleet_fairness \
           WHERE queue = ?1) c WHERE 1 = 1 \
     ON CONFLICT (queue, fairness_key) DO UPDATE \
     SET last_start = max(harvest_fleet_fairness.pass, excluded.last_start), \
         pass = max(harvest_fleet_fairness.pass, excluded.last_start) + 1.0 / ?3, \
         updated_at = excluded.updated_at";

/// Forget the fair claim state of each queue with no `PENDING` row. This is
/// the idle rule of `queue_fairness::FairClock::reset_if_idle`: with no
/// backlog, no key is behind another.
const FAIR_IDLE_SQL: &str = "DELETE FROM harvest_fleet_fairness \
     WHERE NOT EXISTS (SELECT 1 FROM harvest_fleet_tasks t \
                       WHERE t.state = 'PENDING' AND t.queue = harvest_fleet_fairness.queue)";

/// The weight that a row stores. It is the weight that the file resolved.
/// A weight out of the range of an override gives the default weight.
fn claim_weight(weight: f64) -> f64 {
    use autumn_harvest::queue_fairness::{
        DEFAULT_FAIRNESS_WEIGHT, MAX_FAIRNESS_WEIGHT, MIN_FAIRNESS_WEIGHT,
    };
    if weight.is_finite() && (MIN_FAIRNESS_WEIGHT..=MAX_FAIRNESS_WEIGHT).contains(&weight) {
        weight
    } else {
        DEFAULT_FAIRNESS_WEIGHT
    }
}

/// Charge the claim of `candidate` to its key. See [`FAIR_CHARGE_SQL`].
async fn charge_key(conn: &mut RuntimeConnection, candidate: &Candidate) -> Result<(), String> {
    diesel::sql_query(FAIR_CHARGE_SQL)
        .into_boxed::<autumn_web::db::RuntimeBackend>()
        .bind::<Text, _>(candidate.queue.clone())
        .bind::<Text, _>(candidate.fairness_key.clone())
        .bind::<Double, _>(claim_weight(candidate.weight))
        .bind::<BigInt, _>(now_ms())
        .execute(conn)
        .await
        .map_err(|error| format!("task market fair charge: {error}"))?;
    Ok(())
}

/// The build rule of a claim: a row with builds needs the build of the
/// claimant among them. A decision row also needs a decider of its wire
/// revision. The second parameter is the revision of the claimant.
const ELIGIBLE: &str = "(builds IS NULL OR EXISTS (SELECT 1 FROM json_each(builds) WHERE value = ?)) \
     AND COALESCE(revision, 0) <= ?";

/// The poll interval of a serving process, when no commit wakes it.
const POLL: Duration = Duration::from_secs(1);

/// The first wait before a failed post runs again.
const POST_RETRY_FIRST: Duration = Duration::from_millis(100);

/// The longest wait before a failed post runs again.
const POST_RETRY_MAX: Duration = Duration::from_secs(5);

/// The longest wait of a drain for the release of its claims in flight.
const RELEASE_WAIT: Duration = Duration::from_secs(5);

/// How long a `RETURNED` row stays when its task is not running. The row
/// keeps the crash strikes until the next publish of its task.
const RETURNED_KEEP: Duration = Duration::from_secs(600);

/// The shortest grace before a remote task with no row returns.
const MIN_GRACE: Duration = Duration::from_secs(10);

/// What a driver records for a lost remote claim, see
/// [`Market::driver_counts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DriverRecord {
    /// Nothing. The claimant records the attempt and its breaker outcome.
    Nothing,
    /// The attempt metric, at a reclaim. A reclaim reports nothing to a
    /// breaker, so the claimant reports the timeout there.
    Attempt,
    /// The attempt metric and the breaker outcome, at a market expiry.
    AttemptAndBreaker,
}

/// Whether the body of a remote claim owns its attempt metric and its
/// breaker outcome, after the post answered `posted`.
///
/// - A post that took the result owns the attempt.
/// - A give back at a stop that the row took owns it too. The driver
///   returns a `stopped` row and records nothing. It can publish the task
///   again before the body settles, with more reclaims. A read of the row
///   then looks like a sweep, so the body must not read it.
///
/// Any other loss reads the row, see [`Market::driver_counts`].
const fn body_owns(posted: Option<bool>, given_back: bool) -> bool {
    matches!(posted, Some(true)) || given_back
}

/// One row of the market.
#[derive(Debug, Clone, diesel::QueryableByName)]
struct Row {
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
    #[diesel(sql_type = Nullable<BigInt>)]
    claimed_at: Option<i64>,
    #[diesel(sql_type = Integer)]
    crash_strikes: i32,
    #[diesel(sql_type = Nullable<Text>)]
    heartbeat: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    result: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    error: Option<String>,
    #[diesel(sql_type = BigInt)]
    updated_at: i64,
    #[diesel(sql_type = Nullable<Text>)]
    builds: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    claimant_build: Option<String>,
    /// The admitted start of a claimed activity row, as JSON. `None` while
    /// the row waits for its admission.
    #[diesel(sql_type = Nullable<Text>)]
    admission: Option<String>,
    /// The sealed live chunks of the body, as JSON. The driver of the file
    /// hands each new one to its stream hub. See
    /// [`progress_relay`](super::progress_relay).
    #[diesel(sql_type = Nullable<Text>)]
    progress: Option<String>,
    /// The claim priority of the row.
    #[diesel(sql_type = BigInt)]
    priority: i64,
    /// Why a `RETURNED` row went back, see [`ReturnReason`]. `None` on a
    /// row that the sweep returned, or on a row of an older build.
    #[diesel(sql_type = Nullable<Text>)]
    return_reason: Option<String>,
}

/// Why a claim went back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReturnReason {
    /// The claimant read a deadline of the task as passed. Its clock or a
    /// moved deadline can be wrong, so the driver judges the deadlines
    /// again, and an admitted task keeps no start deadline.
    Late,
    /// The claimant stopped, drained or could not run the task. The task
    /// keeps its start deadline, as a Postgres `release_unstarted_claim`
    /// keeps it.
    Released,
    /// The claimant stopped or drained after its admission. Its body ran or
    /// started, and the claimant records the metrics of a body that ended.
    /// So the driver records no attempt for it.
    Stopped,
    /// The market expiry took the claim past its total deadline. The driver
    /// records the timed-out attempt and counts its breaker. A claimant
    /// whose late post finds this reason records nothing, as a Postgres
    /// worker records nothing for a claim that a timeout took.
    Expired,
}

impl ReturnReason {
    /// The stored form of this reason.
    const fn as_str(self) -> &'static str {
        match self {
            Self::Late => "late",
            Self::Released => "released",
            Self::Stopped => "stopped",
            Self::Expired => "expired",
        }
    }
}

impl Row {
    /// Whether this row is a claimed activity whose file did not admit its
    /// start yet. No body runs before the admission.
    fn waits_for_admission(&self) -> bool {
        self.kind == ACTIVITY && self.state == "RUNNING" && self.admission.is_none()
    }

    /// Whether this row is a claimed decision with no admission. Its
    /// claimant decides nothing before the admission, if the decision asks
    /// for one, see `RemoteDecision::needs_admission`. A decision of an
    /// older driver asks for none, see [`Market::awaits_slot`].
    fn waits_for_slot(&self) -> bool {
        self.kind == DECISION && self.state == "RUNNING" && self.admission.is_none()
    }

    /// The fence of this row in its file.
    fn key(&self) -> RemoteKey {
        RemoteKey {
            task_id: self.task_id.clone(),
            attempt: u32::try_from(self.attempt).unwrap_or(u32::MAX),
            reclaims: u32::try_from(self.reclaims).unwrap_or(u32::MAX),
        }
    }
}

/// The claimed task of a row.
#[derive(diesel::QueryableByName)]
struct ClaimedRow {
    #[diesel(sql_type = Text)]
    target_key: String,
    #[diesel(sql_type = Text)]
    task: String,
}

/// One `PENDING` row that a claim may take.
#[derive(diesel::QueryableByName)]
struct Candidate {
    #[diesel(sql_type = Text)]
    target_key: String,
    #[diesel(sql_type = Text)]
    task_id: String,
    #[diesel(sql_type = Text)]
    name: String,
    #[diesel(sql_type = Nullable<Text>)]
    requires: Option<String>,
    /// The queue of the row. The fair charge names it.
    #[diesel(sql_type = Text)]
    queue: String,
    /// The fairness key of the row. The empty key holds the rows with no
    /// key.
    #[diesel(sql_type = Text)]
    fairness_key: String,
    /// The weight of the key, from the file of the row.
    #[diesel(sql_type = Double)]
    weight: f64,
    /// The claim priority of the row.
    #[diesel(sql_type = BigInt)]
    priority: i64,
    /// The fair lag of the key at the read. An unfair claim reads 0.
    #[diesel(sql_type = Double)]
    lag: f64,
    #[diesel(sql_type = BigInt)]
    posted_at: i64,
}

/// The claim fields of a row, as [`CLAIM_OF_SQL`] reads them.
#[derive(diesel::QueryableByName)]
struct ClaimOfRow {
    #[diesel(sql_type = BigInt)]
    attempt: i64,
    #[diesel(sql_type = BigInt)]
    reclaims: i64,
    #[diesel(sql_type = Nullable<Text>)]
    claimant: Option<String>,
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = Nullable<Text>)]
    return_reason: Option<String>,
    /// The attempt and the reclaims of the last claim that the market
    /// expiry took. A publish keeps them, see [`Market::driver_counts`].
    #[diesel(sql_type = Nullable<BigInt>)]
    expired_attempt: Option<i64>,
    #[diesel(sql_type = Nullable<BigInt>)]
    expired_reclaims: Option<i64>,
}

/// The claim order of the last candidate of a page. The next page starts
/// after it, so a claim never sorts the rows of an earlier page again.
struct ClaimCursor {
    priority: i64,
    lag: f64,
    posted_at: i64,
    target_key: String,
    task_id: String,
}

/// The admission column of a claim.
#[derive(diesel::QueryableByName)]
struct AdmissionRow {
    #[diesel(sql_type = Nullable<Text>)]
    admission: Option<String>,
}

/// What the claim of a serving process holds the claimed rows to.
pub struct ClaimFilter<'a> {
    /// The labels of the process. A row whose `requires` they do not meet
    /// stays for another process.
    pub labels: &'a HashMap<String, String>,
    /// The cost hold of the process. A held activity stays for another
    /// process.
    pub cost_hold: Option<&'a autumn_harvest::cost_hold::CostHold>,
}

impl ClaimFilter<'_> {
    /// Whether this process may take `candidate`, with the rules of the
    /// inline claim.
    fn fits(&self, candidate: &Candidate) -> bool {
        autumn_harvest_sqlite::labels_meet(candidate.requires.as_deref(), self.labels)
            && !autumn_harvest_sqlite::cost_holds(self.cost_hold, &candidate.name)
    }
}

/// The file key of a row.
#[derive(diesel::QueryableByName)]
struct KeyRow {
    #[diesel(sql_type = Text)]
    target_key: String,
}

/// One decision row that a driver can adopt.
#[derive(diesel::QueryableByName)]
struct ClaimedDecisionRow {
    #[diesel(sql_type = Text)]
    task_id: String,
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = Nullable<Text>)]
    admission: Option<String>,
}

impl ClaimedDecisionRow {
    /// Whether the decision of this row holds a slot of its key: its claim
    /// was admitted, or its verdict is posted. The driver keeps the slot
    /// of a decision with no slot admission in any state.
    fn holds_slot(&self) -> bool {
        self.state == "DONE" || (self.state == "RUNNING" && self.admission.is_some())
    }
}

/// The published task of a row.
#[derive(diesel::QueryableByName)]
struct TaskRow {
    #[diesel(sql_type = Text)]
    task: String,
}

/// The decision rows that one sync handed to the driver to adopt.
#[derive(Default)]
struct Adopted<'f> {
    /// The task ids of the adopted rows. They are live work of the file.
    rows: Vec<String>,
    /// The ids of the fresh decisions that an adopted row replaced. The
    /// sync publishes none of them.
    replaced: HashSet<&'f str>,
}

/// One activity claim that this process holds.
pub struct Claim {
    target_key: String,
    task: RemoteTask,
    claimant: String,
}

impl Claim {
    /// The fence of this claim.
    fn fence(&self) -> ClaimFence<'_> {
        ClaimFence {
            target_key: &self.target_key,
            key: self.task.key(),
            claimant: &self.claimant,
        }
    }
}

/// One decision claim that this process holds.
struct DecisionClaim {
    target_key: String,
    decision: RemoteDecision,
    claimant: String,
}

impl DecisionClaim {
    /// The fence of this claim.
    fn fence(&self) -> ClaimFence<'_> {
        ClaimFence {
            target_key: &self.target_key,
            key: self.decision.key(),
            claimant: &self.claimant,
        }
    }
}

/// The fence of a claim: its file, its row key and its claimant.
struct ClaimFence<'a> {
    target_key: &'a str,
    key: RemoteKey,
    claimant: &'a str,
}

/// The work that one driver pass hands to the market.
#[derive(Clone, Copy)]
struct Fresh<'a> {
    /// The published activity tasks.
    tasks: &'a [RemoteTask],
    /// The published decisions.
    decisions: &'a [RemoteDecision],
}

/// One row to upsert as `PENDING`.
struct Published<'a> {
    /// The file of the row.
    key: &'a str,
    /// The row key and its fence.
    fence: &'a RemoteKey,
    /// The activity name or the workflow type.
    name: &'a str,
    queue: &'a str,
    /// [`ACTIVITY`] or [`DECISION`].
    kind: &'static str,
    /// The published work as JSON.
    text: String,
    /// The worker builds that may claim the row, as a JSON array. `None`
    /// lets each build claim it.
    builds: Option<String>,
    /// The run of the work.
    exec: String,
    /// The frozen `requires` expression of an activity, if any.
    requires: Option<String>,
    /// The admission at the publish. Only a decision with no concurrency
    /// key has one.
    admission: Option<&'static str>,
    /// The claim order that the file resolved.
    order: &'a autumn_harvest_sqlite::ClaimOrder,
    /// The lowest wire revision of a decider that may claim the row. An
    /// activity row has 0.
    revision: u32,
}

/// The builds of a published row as a JSON array. `None` lets each build
/// claim it.
fn builds_json(builds: Option<&[String]>) -> Result<Option<String>, String> {
    builds
        .map(|builds| serde_json::to_string(builds).map_err(|error| error.to_string()))
        .transpose()
}

/// Make the market table, and add each column that a table of an older
/// build lacks.
async fn make_table(conn: &mut RuntimeConnection) -> Result<(), String> {
    conn.batch_execute(SCHEMA_SQL)
        .await
        .map_err(|error| format!("task market table: {error}"))?;
    for (name, ddl) in ADDED_COLUMNS {
        add_column(conn, name, ddl).await?;
    }
    conn.batch_execute(EXEC_INDEX_SQL)
        .await
        .map_err(|error| format!("task market table: {error}"))
}

/// Add the column `name` with `ddl` when the table lacks it.
///
/// Each process of a fleet opens the shared control database. Another
/// process can add the column between the check and the add. So a failed
/// add is a success when the column is then in place.
async fn add_column(conn: &mut RuntimeConnection, name: &str, ddl: &str) -> Result<(), String> {
    if has_column(conn, name).await? {
        return Ok(());
    }
    let Err(error) = conn.batch_execute(ddl).await else {
        return Ok(());
    };
    if has_column(conn, name).await? {
        Ok(())
    } else {
        Err(format!("task market table: {error}"))
    }
}

/// Whether the market table has the column `name`.
async fn has_column(conn: &mut RuntimeConnection, name: &str) -> Result<bool, String> {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = BigInt)]
        n: i64,
    }
    let found: Vec<Count> = diesel::sql_query(HAS_COLUMN_SQL)
        .into_boxed::<autumn_web::db::RuntimeBackend>()
        .bind::<Text, _>(name.to_owned())
        .load(conn)
        .await
        .map_err(|error| format!("task market table: {error}"))?;
    Ok(found.first().is_some_and(|count| count.n > 0))
}

/// Delete each market row of the runs `runs`, and return the count.
///
/// The erase route calls it after the erasure commits. A row holds the
/// sealed input, history and result of its run, so the rows go at once.
/// A row of an older build names no run, and the next sync of its driver
/// deletes it.
pub(super) async fn forget_runs(
    pool: &Pool<RuntimeConnection>,
    runs: &[String],
) -> Result<usize, String> {
    if runs.is_empty() {
        return Ok(0);
    }
    let mut conn = pool
        .get()
        .await
        .map_err(|error| format!("task market: no connection: {error}"))?;
    make_table(&mut conn).await?;
    let sql = format!(
        "DELETE FROM harvest_fleet_tasks WHERE exec_id IN ({})",
        placeholders(runs.len())
    );
    let mut query = diesel::sql_query(sql).into_boxed::<autumn_web::db::RuntimeBackend>();
    for run in runs {
        query = query.bind::<Text, _>(run.clone());
    }
    query
        .execute(&mut conn)
        .await
        .map_err(|error| format!("task market erase: {error}"))
}

/// The kind of a row of an activity task.
const ACTIVITY: &str = "activity";

/// The kind of a row of a decision cycle.
const DECISION: &str = "decision";

/// The task market of one process.
pub struct Market {
    pool: Pool<RuntimeConnection>,
    /// The table exists. The first call makes it.
    ready: tokio::sync::OnceCell<()>,
    /// `WorkerConfig::queues`: the queues that this process serves.
    served: Vec<String>,
    /// `WorkerConfig::build_id`. A claim takes only a row that this build
    /// may run.
    build: String,
    /// `WorkerConfig::fairness_keys`: the claim turns between the fairness
    /// keys of a queue, and charges the key of each row that it takes.
    fair: bool,
    /// `WorkerConfig::poison_pill_threshold`.
    poison_threshold: i32,
    /// The stale window of a worker: twice the heartbeat interval.
    stale: Duration,
    /// The wait before a remote task with no row returns.
    grace: Duration,
    /// The interval of the heartbeat writes of a claim.
    flush: Duration,
    /// The interval of the sign of life of a decision claim.
    decision_beat: Duration,
    /// The claims that the sweeps saw dead, as the Postgres reclaimer keeps
    /// them.
    witness: Mutex<OrphanWitness>,
    /// The drivers of this process with remote tasks, by file key.
    drivers: Mutex<HashMap<String, mpsc::WeakSender<Command>>>,
    /// The files whose sync is in flight. The flag asks for one more pass.
    syncing: Mutex<HashMap<String, bool>>,
    /// The driver of each file that synced once since its open. A new
    /// driver syncs at its first pass, so the rows that no live work names
    /// go after a restart.
    synced: Mutex<HashMap<String, mpsc::WeakSender<Command>>>,
    /// The files whose settled rows the nudge saw. Their next pass syncs,
    /// though no remote work runs.
    dirty: Mutex<HashSet<String>>,
    /// The inbox, for its wake. The boot fills it.
    inbox: OnceLock<Arc<Inbox>>,
    /// Cancelled when an operator drains this process. It then claims no
    /// new row.
    draining: CancellationToken,
    /// Cancelled at the drain deadline. Each claim in flight then stops its
    /// body and goes back.
    releasing: CancellationToken,
    /// The claims of this process whose work is in flight.
    in_flight: std::sync::atomic::AtomicUsize,
    /// The index of the last live chunk that a driver of this process
    /// relayed, for each claim. A write repeats the chunks of the write
    /// before it, so the relay skips each chunk at or below it.
    relayed: Mutex<HashMap<RelayKey, u64>>,
}

/// The claim of one relayed attempt: file, task, attempt, reclaims,
/// claimant and claim time. A give back returns a row with the same attempt,
/// and the next claim runs the body again from chunk 0. So the claimant and
/// the claim time are part of the key.
type RelayKey = (String, String, i64, i64, Option<String>, Option<i64>);

/// The relay cursor key of the claim that `row` holds.
fn relay_key(row: &Row) -> RelayKey {
    (
        row.target_key.clone(),
        row.task_id.clone(),
        row.attempt,
        row.reclaims,
        row.claimant.clone(),
        row.claimed_at,
    )
}

/// One claim in flight. The count drops when the claim settles.
struct InFlight<'a>(&'a std::sync::atomic::AtomicUsize);

impl<'a> InFlight<'a> {
    /// Count one more claim in flight on `count`.
    fn hold(count: &'a std::sync::atomic::AtomicUsize) -> Self {
        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl std::fmt::Debug for Market {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Market")
            .field("served", &self.served)
            .finish_non_exhaustive()
    }
}

impl Market {
    /// The market of a process on the control database `pool`, with the
    /// worker settings of `config`.
    pub(crate) fn new(
        pool: Pool<RuntimeConnection>,
        config: &autumn_harvest::builder::WorkerConfig,
    ) -> Self {
        let served = if config.queues.is_empty() {
            vec!["default".to_owned()]
        } else {
            config.queues.clone()
        };
        let stale = config.worker_heartbeat_interval.saturating_mul(2);
        Self {
            pool,
            ready: tokio::sync::OnceCell::new(),
            served,
            build: config.build_id.clone(),
            fair: config.fairness_keys,
            poison_threshold: config.poison_pill_threshold,
            stale,
            grace: stale.saturating_mul(2).max(MIN_GRACE),
            flush: config.worker_heartbeat_interval.min(Duration::from_secs(1)),
            decision_beat: autumn_harvest_sqlite::DECISION_BEAT_INTERVAL,
            witness: Mutex::new(OrphanWitness::default()),
            drivers: Mutex::new(HashMap::new()),
            syncing: Mutex::new(HashMap::new()),
            synced: Mutex::new(HashMap::new()),
            dirty: Mutex::new(HashSet::new()),
            inbox: OnceLock::new(),
            draining: CancellationToken::new(),
            releasing: CancellationToken::new(),
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            relayed: Mutex::new(HashMap::new()),
        }
    }

    /// Drain this process: it claims no new row from now on. A claim in
    /// flight runs on until [`release_in_flight`](Self::release_in_flight).
    pub(crate) fn drain(&self) {
        self.draining.cancel();
    }

    /// Whether an operator drains this process.
    fn is_draining(&self) -> bool {
        self.draining.is_cancelled()
    }

    /// The claims of this process whose work is in flight.
    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Stop each claim in flight, and wait for its release.
    ///
    /// The drain calls it at its deadline, before the worker row goes
    /// `Stopped`. Each body stops, and its claim goes back with no crash
    /// strike. A sibling then claims the task at once. The wait ends after
    /// [`RELEASE_WAIT`] at most. A claim that a failed write could not
    /// give back then waits for the sweep, as after a crash.
    pub(crate) async fn release_in_flight(&self) {
        self.drain();
        self.releasing.cancel();
        let start = Instant::now();
        while self.in_flight() > 0 && start.elapsed() < RELEASE_WAIT {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The queues that this process serves.
    pub(crate) fn served(&self) -> &[String] {
        &self.served
    }

    /// Give the market the inbox of the control database, for its wake.
    ///
    /// A task then pokes each driver with remote tasks at each commit on
    /// the control database. It ends when the market or the watcher is
    /// gone.
    pub(crate) fn set_inbox(self: &Arc<Self>, inbox: Arc<Inbox>) {
        let mut wake = inbox.wake();
        if self.inbox.set(inbox).is_err() {
            return;
        }
        let market = Arc::downgrade(self);
        tokio::spawn(async move {
            while wake.next().await {
                let Some(market) = market.upgrade() else {
                    return;
                };
                market.poke_drivers();
            }
        });
    }

    /// A wake at each commit on the control database. With no inbox yet, it
    /// never fires.
    fn wake(&self) -> ControlWake {
        self.inbox
            .get()
            .map_or_else(ControlWake::never, |inbox| inbox.wake())
    }

    /// Make the table once.
    async fn ready(&self) -> Result<(), String> {
        self.ready
            .get_or_try_init(|| async {
                let mut conn = self.conn().await?;
                make_table(&mut conn).await
            })
            .await?;
        Ok(())
    }

    /// A connection of the pool.
    async fn conn(
        &self,
    ) -> Result<diesel_async::pooled_connection::deadpool::Object<RuntimeConnection>, String> {
        self.pool
            .get()
            .await
            .map_err(|error| format!("task market: no connection: {error}"))
    }

    // ── The driver side ──────────────────────────────────────────────────

    /// Publish the ready tasks of the unserved queues of the file of
    /// `runtime`, and settle the remote tasks of the file.
    ///
    /// The publish runs on the driver. The writes to the control database
    /// run on their own task, so a slow control database never holds back
    /// the driver. One sync of a file runs at a time. A pass during a sync
    /// asks for one more pass at its end.
    pub(crate) fn pass(
        self: &Arc<Self>,
        runtime: &mut SqliteRuntime,
        own: &mpsc::WeakSender<Command>,
    ) {
        let key = file_key();
        {
            let mut syncing = self.syncing.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(again) = syncing.get_mut(&key) {
                *again = true;
                return;
            }
        }
        let published = runtime
            .publish_remote_tasks(PUBLISH_BATCH)
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "harvest-sqlite cannot publish its remote tasks");
                Vec::new()
            });
        let decisions = runtime.take_remote_decisions();
        let mut running = match runtime.remote_running_tasks() {
            Ok(running) => running,
            Err(error) => {
                tracing::warn!(%error, "harvest-sqlite cannot read its remote tasks");
                return;
            }
        };
        match runtime.remote_decisions_running() {
            Ok(decisions) => running.extend(decisions),
            Err(error) => {
                tracing::warn!(%error, "harvest-sqlite cannot read its remote decisions");
                return;
            }
        }
        let was_active = {
            let mut drivers = self.drivers.lock().unwrap_or_else(PoisonError::into_inner);
            let was = drivers.contains_key(&key);
            if running.is_empty() {
                drivers.remove(&key);
            } else {
                drivers.insert(key.clone(), own.clone());
            }
            was
        };
        let fresh_driver = self.first_pass_of(&key, own);
        let dirty = self
            .dirty
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&key);
        let idle = published.is_empty() && decisions.is_empty() && running.is_empty();
        // A driver that waits for its first adoption syncs until one ends.
        let adopting = runtime.awaits_decision_adoption();
        if idle && !was_active && !fresh_driver && !dirty && !adopting {
            return;
        }
        self.syncing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.clone(), false);
        let market = Arc::clone(self);
        let own = own.clone();
        tokio::spawn(async move {
            let fresh = Fresh {
                tasks: &published,
                decisions: &decisions,
            };
            if let Err(error) = market.sync(&key, fresh, &running, &own).await {
                tracing::warn!(%error, file = %key, "harvest-sqlite task market sync failed");
            }
            let again = market
                .syncing
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&key)
                .unwrap_or(false);
            if again {
                poke(&own);
            }
        });
    }

    /// Whether `own` is a driver of the file `key` that did not sync yet.
    /// It records `own`, so each driver open syncs once.
    fn first_pass_of(&self, key: &str, own: &mpsc::WeakSender<Command>) -> bool {
        let mut synced = self.synced.lock().unwrap_or_else(PoisonError::into_inner);
        let same = synced
            .get(key)
            .and_then(mpsc::WeakSender::upgrade)
            .zip(own.upgrade())
            .is_some_and(|(seen, current)| seen.same_channel(&current));
        if !same {
            synced.insert(key.to_owned(), own.clone());
        }
        !same
    }

    /// Mark the file `key` for one sync at its next pass.
    fn mark_dirty(&self, key: &str) {
        self.dirty
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.to_owned());
    }

    /// Upsert the tasks and the decisions of `fresh`, then settle each row
    /// of the file `key` against the remote work of `running`. Each row
    /// that no live remote work names goes, with its payloads.
    async fn sync(
        &self,
        key: &str,
        fresh: Fresh<'_>,
        running: &[RemoteRunning],
        own: &mpsc::WeakSender<Command>,
    ) -> Result<(), String> {
        self.ready().await?;
        let adopted = self.adopt_decisions(key, fresh, running, own).await?;
        for task in fresh.tasks {
            self.publish(key, task).await?;
        }
        for decision in fresh.decisions {
            if !adopted.replaced.contains(decision.decision_id.as_str()) {
                self.publish_decision(key, decision).await?;
            }
        }
        let rows = self.rows_of(key).await?;
        // The adoption ended, and each pending decision row gives back the
        // slot of its decision. A run that can move then gets a pass.
        let pending: Vec<RemoteKey> = rows
            .iter()
            .filter(|row| row.kind == DECISION && row.state == "PENDING")
            .map(Row::key)
            .collect();
        let synced = ask_on(own, move |runtime| {
            Ok(runtime.decision_market_synced(&pending))
        })
        .await;
        if synced == Some(true) {
            poke(own);
        }
        let now = now_ms();
        let by_task: HashMap<&str, &Row> =
            rows.iter().map(|row| (row.task_id.as_str(), row)).collect();
        let grace = millis(self.grace);
        for remote in running {
            let row = by_task
                .get(remote.key.task_id.as_str())
                .filter(|row| row.key() == remote.key);
            // The live chunks go first, so a reader gets them before the
            // result that ends the attempt.
            if let Some(row) = row {
                self.relay(row, own).await;
            }
            match row {
                Some(row) if row.waits_for_admission() => self.admit(row, own).await?,
                Some(row) if row.kind == ACTIVITY && row.state == "PENDING" && remote.admitted => {
                    self.revoke(row, own).await;
                }
                Some(row)
                    if row.kind == ACTIVITY
                        && remote.past_deadline(now, row.state != "PENDING") =>
                {
                    self.expire(row, own).await?;
                }
                Some(row) if row.kind == DECISION && row.state == "PENDING" && remote.held => {
                    self.withdraw_held(row, own).await?;
                }
                Some(row) if row.state == "PENDING" => self.refresh_builds(row, remote).await?,
                Some(row) if row.waits_for_slot() => self.admit_decision(row, own).await?,
                Some(row) if row.kind == DECISION && row.state == "RUNNING" => {
                    self.watch_decision(row, own).await?;
                }
                Some(row) => self.settle(row, own).await?,
                None if now.saturating_sub(remote.published_at) > grace => {
                    let key = remote.key.clone();
                    if RemoteDecision::is_decision_id(&key.task_id) {
                        run_on(own, move |runtime| Ok(runtime.return_remote_decision(&key))).await;
                    } else {
                        run_on(own, move |runtime| runtime.return_remote_task(&key)).await;
                    }
                }
                None => {}
            }
        }
        let live: HashSet<&str> = running
            .iter()
            .map(|remote| remote.key.task_id.as_str())
            .chain(adopted.rows.iter().map(String::as_str))
            .collect();
        let keep = millis(RETURNED_KEEP);
        for row in &rows {
            let kept = row.state == "RETURNED" && now.saturating_sub(row.updated_at) <= keep;
            if !live.contains(row.task_id.as_str()) && !kept {
                self.delete(row).await?;
            }
        }
        self.forget_relays(key, &rows);
        Ok(())
    }

    /// Hand the new live chunks of the claimed `row` to its driver `own`.
    /// An activity row holds the chunks of its body. A decision row holds
    /// the chunks of the local activity of its cycle.
    ///
    /// A chunk is best-effort, as on Postgres. A batch that does not parse,
    /// or a driver that is gone, hands over nothing and keeps the cursor.
    async fn relay(&self, row: &Row, own: &mpsc::WeakSender<Command>) {
        // A row that waits for a claim holds no live attempt.
        if !matches!(row.state.as_str(), "RUNNING" | "DONE") {
            return;
        }
        let Some(sealed) = row
            .progress
            .as_deref()
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
        else {
            return;
        };
        let key = relay_key(row);
        let after = self
            .relayed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .copied();
        let last = ask_on(own, move |runtime| {
            Ok(runtime.relay_remote_progress(&sealed, after))
        })
        .await
        .flatten();
        if let Some(last) = last {
            self.relayed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key, last);
        }
    }

    /// Drop the relay cursor of each claim of the file `key` that `rows` no
    /// longer holds as a live claim.
    fn forget_relays(&self, key: &str, rows: &[Row]) {
        let live: HashSet<RelayKey> = rows
            .iter()
            .filter(|row| matches!(row.state.as_str(), "RUNNING" | "DONE"))
            .map(relay_key)
            .collect();
        self.relayed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|relay, _| relay.0 != key || live.contains(relay));
    }

    /// Hand each pending, claimed or posted decision row of the file `key`
    /// that the driver `own` does not hold to it, to adopt.
    ///
    /// A restarted driver holds no decision. Its claimant can have run a
    /// local activity, and a fresh decision would run that body again. A
    /// claim can also take a pending row during the sync. So the driver
    /// adopts the decision of the row. A fresh decision of the same run in
    /// `fresh` is then not published: the driver adopts in its place.
    ///
    /// A run publishes its next decision only after the last one settled or
    /// went. So of the rows of one run, only the last published one can
    /// wait. The older rows are not adopted. Each row that the driver does
    /// not adopt goes at the end of the sync.
    ///
    /// An adopted decision holds a slot of its key when its claim was
    /// admitted or its verdict is posted. Any other claim of it waits for a
    /// new admission.
    async fn adopt_decisions<'f>(
        &self,
        key: &str,
        fresh: Fresh<'f>,
        running: &[RemoteRunning],
        own: &mpsc::WeakSender<Command>,
    ) -> Result<Adopted<'f>, String> {
        let mut adopted = Adopted::default();
        let held: HashSet<&str> = running
            .iter()
            .map(|remote| remote.key.task_id.as_str())
            .collect();
        let mut last: HashMap<autumn_harvest::ExecutionId, (String, RemoteDecision, bool)> =
            HashMap::new();
        for row in self.claimed_decisions(key).await? {
            if held.contains(row.task_id.as_str()) {
                continue;
            }
            let Some(decision) = self.decision_of(key, &row.task_id).await? else {
                continue;
            };
            let newer = last
                .get(&decision.exec_id)
                .is_none_or(|(_, seen, _)| decision.published_at > seen.published_at);
            if newer {
                let holds = row.holds_slot();
                last.insert(decision.exec_id, (row.task_id, decision, holds));
            }
        }
        for (task_id, decision, holds) in last.into_values() {
            let unpublished = fresh
                .decisions
                .iter()
                .find(|other| other.exec_id == decision.exec_id)
                .map(|other| other.decision_id.as_str());
            let replaced = unpublished.map(ToOwned::to_owned);
            let taken = run_on(own, move |runtime| {
                runtime.adopt_remote_decision_with_slot(decision, replaced.as_deref(), holds)
            })
            .await;
            if taken == Some(true) {
                adopted.rows.push(task_id);
                adopted.replaced.extend(unpublished);
            }
        }
        if !adopted.rows.is_empty() {
            // The next pass reads the adopted decisions as live work.
            self.mark_dirty(key);
            poke(own);
        }
        Ok(adopted)
    }

    /// Admit the start of the claimed activity `row` in its file, through
    /// the driver `own`.
    ///
    /// The file applies each gate whose state it holds, as an inline claim
    /// does. An admitted start goes to the row, and the claimant then runs
    /// the body. A held task goes back to `PENDING` in its file and spends
    /// no attempt, so the row goes. A task past a deadline times out, and
    /// the row goes too.
    async fn admit(&self, row: &Row, own: &mpsc::WeakSender<Command>) -> Result<(), String> {
        let key = row.key();
        let build = row.claimant_build.clone().unwrap_or_default();
        let Some(answer) =
            ask_on(own, move |runtime| runtime.admit_remote_start(&key, &build)).await
        else {
            return Ok(());
        };
        match answer {
            RemoteAdmit::Admitted(admission) => {
                let text = serde_json::to_string(&admission).map_err(|error| error.to_string())?;
                if !self.record_admission(row, text).await? {
                    // An unclaim won the row. The next sync takes the
                    // admission back, see `revoke`.
                    poke(own);
                }
                Ok(())
            }
            RemoteAdmit::Withdrawn | RemoteAdmit::Settled => self.delete(row).await,
        }
    }

    /// Take back the admission of the task of the `PENDING` activity `row`
    /// in its file, through the driver `own`.
    ///
    /// The file admits a start before the row takes the admission. An
    /// unclaim can win the row between the two writes. A put back at the end
    /// of the grace wait does that, and so does a sweep of a dead claimant.
    /// No claimant read the admission, so no body runs under it. The file
    /// puts the task back to `PENDING`, and its slot and its rate token go
    /// back. A decision needs no such step: the sync gives back the slot of
    /// each pending decision row.
    async fn revoke(&self, row: &Row, own: &mpsc::WeakSender<Command>) {
        let key = row.key();
        let revoked = run_on(own, move |runtime| runtime.revoke_remote_admission(&key)).await;
        if revoked == Some(true) {
            // The next pass publishes the task again.
            poke(own);
        }
    }

    /// Admit the claimed decision `row` through the driver `own`: the hold
    /// of its queue, then a slot of the concurrency key of its run.
    ///
    /// An admitted claim gets its admission, and its claimant decides it. A
    /// full key, or a held queue of a keyed run, drops the decision in the
    /// driver, so the row goes. The claimant then reads no row, and claims
    /// other work. A held queue of a claim that waits for a body admission
    /// only keeps the row with no admission, see `DecisionAdmit::Held`.
    async fn admit_decision(
        &self,
        row: &Row,
        own: &mpsc::WeakSender<Command>,
    ) -> Result<(), String> {
        let key = row.key();
        match ask_on(own, move |runtime| runtime.admit_remote_decision(&key)).await {
            Some(DecisionAdmit::Admitted) => {
                if !self
                    .record_admission(row, DECISION_ADMITTED.to_owned())
                    .await?
                {
                    // An unclaim won the row. The next sync sees it pending
                    // and gives back the slot of the decision.
                    poke(own);
                }
                Ok(())
            }
            Some(DecisionAdmit::Full | DecisionAdmit::Gone) => self.delete(row).await,
            // The row keeps its claim with no admission. A claimant that
            // waits puts it back at the grace, and the next sync withdraws
            // it. A decider of an older build posts its verdict.
            Some(DecisionAdmit::Held) | None => Ok(()),
        }
    }

    /// Withdraw the pending decision `row` of a held queue, and drop its
    /// decision in the driver `own`.
    ///
    /// A Postgres claim takes no workflow task of a held queue. The market
    /// does not read the holds of a file, so the sync takes the row away. A
    /// claim that took the row first keeps it. A claim that needs an
    /// admission then gets none in the hold. Any other claim runs no body,
    /// and the driver reads its verdict as stale in the hold. The next
    /// drive after the release publishes again.
    async fn withdraw_held(
        &self,
        row: &Row,
        own: &mpsc::WeakSender<Command>,
    ) -> Result<(), String> {
        if self.withdraw(row).await? {
            let key = row.key();
            run_on(own, move |runtime| Ok(runtime.withdraw_held_decision(&key))).await;
        }
        Ok(())
    }

    /// Write the admitted start `text` to the claim of `row`, while the
    /// claim is current and holds no admission. Returns `false` when the
    /// row took no admission: an unclaim won it, or the claim changed.
    async fn record_admission(&self, row: &Row, text: String) -> Result<bool, String> {
        let sql = format!(
            "UPDATE harvest_fleet_tasks SET admission = ?, updated_at = ? \
             WHERE {FENCE} AND admission IS NULL"
        );
        let mut conn = self.conn().await?;
        let changed = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(text)
            .bind::<BigInt, _>(now_ms())
            .bind::<Text, _>(row.target_key.clone())
            .bind::<Text, _>(row.task_id.clone())
            .bind::<BigInt, _>(row.attempt)
            .bind::<BigInt, _>(row.reclaims)
            .bind::<Text, _>(row.claimant.clone().unwrap_or_default())
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market admission: {error}"))?;
        Ok(changed > 0)
    }

    /// Write the builds that may claim the `PENDING` `row` now, and the
    /// priority of its task row, over its snapshot. A compat pair that an
    /// operator adds or removes after the publish then applies to the next
    /// claim. A priority update that races the publish applies too.
    async fn refresh_builds(&self, row: &Row, remote: &RemoteRunning) -> Result<(), String> {
        let builds = builds_json(remote.builds.as_deref())?;
        let priority = remote.priority.map_or(row.priority, i64::from);
        if builds == row.builds && priority == row.priority {
            return Ok(());
        }
        let mut conn = self.conn().await?;
        diesel::sql_query(
            "UPDATE harvest_fleet_tasks SET builds = ?, priority = ? WHERE target_key = ? \
             AND task_id = ? AND attempt = ? AND reclaims = ? AND state = 'PENDING'",
        )
        .into_boxed::<autumn_web::db::RuntimeBackend>()
        .bind::<Nullable<Text>, _>(builds)
        .bind::<BigInt, _>(priority)
        .bind::<Text, _>(row.target_key.clone())
        .bind::<Text, _>(row.task_id.clone())
        .bind::<BigInt, _>(row.attempt)
        .bind::<BigInt, _>(row.reclaims)
        .execute(&mut conn)
        .await
        .map_err(|error| format!("task market builds: {error}"))?;
        Ok(())
    }

    /// Time out the task of the activity `row` past a deadline, through
    /// the driver `own`.
    ///
    /// A `PENDING` row goes first, by a delete fenced on its state. No
    /// claim can then start the task, and its start deadline applies. A
    /// claim that won the race keeps the task. A claimed row keeps its row:
    /// only its total deadline applies, and the next sync deletes the row.
    /// A settled row waits for its settle.
    async fn expire(&self, row: &Row, own: &mpsc::WeakSender<Command>) -> Result<(), String> {
        let claimed = match row.state.as_str() {
            "PENDING" => false,
            "RUNNING" => true,
            _ => return self.settle(row, own).await,
        };
        if !claimed && !self.withdraw(row).await? {
            return Ok(());
        }
        let key = row.key();
        if claimed {
            let asked = key.clone();
            let expires = ask_on(own, move |runtime| {
                runtime.remote_task_expires(&asked, true)
            })
            .await;
            if expires != Some(true) || !self.take_for_expiry(row).await? {
                return Ok(());
            }
            run_on(own, move |runtime| expire_taken(runtime, &key)).await;
            return Ok(());
        }
        run_on(own, move |runtime| {
            runtime.expire_remote_task(&key, claimed)
        })
        .await;
        Ok(())
    }

    /// Settle `row`, whose task is a remote task of its file, through the
    /// driver `own`.
    async fn settle(&self, row: &Row, own: &mpsc::WeakSender<Command>) -> Result<(), String> {
        if row.kind == DECISION {
            return self.settle_decision(row, own).await;
        }
        let key = row.key();
        match row.state.as_str() {
            "DONE" => {
                let Some(result) = row
                    .result
                    .as_deref()
                    .and_then(|text| serde_json::from_str::<RemoteResult>(text).ok())
                else {
                    return self.delete(row).await;
                };
                if apply_on(own, result).await.is_some() {
                    self.delete(row).await?;
                }
            }
            // A returned row with no admission ran no body. Its claimant gave
            // it back before an admission or at a stop, and its token goes
            // back. A row that keeps its admission can have run a body. A
            // release at a stop keeps the start deadline of the task. A late
            // claim, or a claim of an older build, does not.
            "RETURNED" if row.admission.is_none() => {
                if row.return_reason.as_deref() == Some(ReturnReason::Released.as_str()) {
                    run_on(own, move |runtime| {
                        runtime.release_unstarted_remote_task(&key)
                    })
                    .await;
                } else {
                    run_on(own, move |runtime| runtime.return_unrun_remote_task(&key)).await;
                }
            }
            // The market expiry took this claim. The expiry normally ran
            // already, and the fence then stops each write here.
            "RETURNED" if row.return_reason.as_deref() == Some(ReturnReason::Expired.as_str()) => {
                run_on(own, move |runtime| expire_taken(runtime, &key)).await;
            }
            // A live claimant gave the claim back at a stop. It records the
            // metrics of a body that ended. A sweep return has no reason:
            // its claimant died, so the driver records the attempt.
            "RETURNED" => {
                let heartbeat = row
                    .heartbeat
                    .as_deref()
                    .and_then(|text| serde_json::from_str::<Value>(text).ok());
                let stopped = row.return_reason.as_deref() == Some(ReturnReason::Stopped.as_str());
                run_on(own, move |runtime| {
                    if let Some(details) = &heartbeat {
                        runtime.record_remote_heartbeat(&key, details)?;
                    }
                    if stopped {
                        runtime.return_stopped_remote_task(&key)
                    } else {
                        runtime.return_remote_task(&key)
                    }
                })
                .await;
            }
            "QUARANTINED" => {
                let error = row.error.clone().unwrap_or_default();
                if run_on(own, move |runtime| {
                    runtime.quarantine_remote_task(&key, &error)
                })
                .await
                .is_some()
                {
                    self.delete(row).await?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Cut the claimed decision `row` through the driver `own`, when its
    /// claim shows no sign of life for twice its budget.
    ///
    /// The driver judges the beat of the row on its own clock. The withdraw
    /// comes first, fenced on the beat that the driver saw. So a claim that
    /// beat since then stays, and the late verdict of a withdrawn claim
    /// finds no row. The cut then settles with the rule of an inline cut.
    async fn watch_decision(
        &self,
        row: &Row,
        own: &mpsc::WeakSender<Command>,
    ) -> Result<(), String> {
        let key = row.key();
        let probe = key.clone();
        let beat = row.updated_at;
        let stalled = ask_on(own, move |runtime| {
            Ok(runtime.remote_decision_stalled(&probe, beat))
        })
        .await;
        if stalled != Some(true) || !self.withdraw_stalled(row).await? {
            return Ok(());
        }
        tracing::warn!(
            decision = %row.task_id,
            claimant = row.claimant.as_deref().unwrap_or_default(),
            "a remote decision claim stalled; the driver cut it"
        );
        run_on(own, move |runtime| {
            match runtime.cut_stalled_remote_decision(&key) {
                Err(SqliteError::WorkflowTaskTimedOut { .. }) => Ok(true),
                other => other,
            }
        })
        .await;
        Ok(())
    }

    /// Settle the decision `row` through the driver `own`. A verdict goes
    /// to the driver, which applies it only on the tail that it read.
    async fn settle_decision(
        &self,
        row: &Row,
        own: &mpsc::WeakSender<Command>,
    ) -> Result<(), String> {
        let key = row.key();
        match row.state.as_str() {
            "DONE" => {
                let Some(verdict) = row
                    .result
                    .as_deref()
                    .and_then(|text| serde_json::from_str::<RemoteVerdict>(text).ok())
                else {
                    return self.delete(row).await;
                };
                // A verdict whose decision still waits stays for the next
                // sync: its settle failed, or its run is paused.
                if apply_decision_on(own, verdict).await == Some(true) {
                    self.delete(row).await?;
                }
            }
            "RETURNED" => {
                run_on(own, move |runtime| Ok(runtime.return_remote_decision(&key))).await;
            }
            "QUARANTINED" => {
                let error = row.error.clone().unwrap_or_default();
                if run_on(own, move |runtime| {
                    runtime.quarantine_remote_decision(&key, &error)
                })
                .await
                .is_some()
                {
                    self.delete(row).await?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Poke each driver of this process with remote tasks.
    fn poke_drivers(&self) {
        let drivers: Vec<_> = self
            .drivers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        for own in drivers {
            poke(&own);
        }
    }

    // ── The control database ─────────────────────────────────────────────

    /// Upsert `task` of the file `key` as `PENDING`.
    async fn publish(&self, key: &str, task: &RemoteTask) -> Result<(), String> {
        let text = serde_json::to_string(task).map_err(|error| error.to_string())?;
        let row = Published {
            key,
            fence: &task.key(),
            name: &task.name,
            queue: &task.queue,
            kind: ACTIVITY,
            text,
            builds: builds_json(task.builds.as_deref())?,
            exec: task.exec_id.to_string(),
            requires: task.required_capabilities.clone(),
            admission: None,
            order: &task.claim_order,
            revision: 0,
        };
        self.publish_row(row).await
    }

    /// Upsert `decision` of the file `key` as `PENDING`. Its name is the
    /// workflow type, so only a process that registers the type claims it.
    async fn publish_decision(&self, key: &str, decision: &RemoteDecision) -> Result<(), String> {
        let text = serde_json::to_string(decision).map_err(|error| error.to_string())?;
        let row = Published {
            key,
            fence: &decision.key(),
            name: &decision.workflow_name,
            queue: &decision.queue,
            kind: DECISION,
            text,
            builds: builds_json(decision.builds.as_deref())?,
            exec: decision.exec_id.to_string(),
            requires: None,
            admission: (!decision.needs_admission()).then_some(DECISION_ADMITTED),
            order: &decision.claim_order,
            revision: decision.min_revision,
        };
        self.publish_row(row).await
    }

    /// Upsert one published row as `PENDING`.
    async fn publish_row(&self, row: Published<'_>) -> Result<(), String> {
        let now = now_ms();
        let mut conn = self.conn().await?;
        diesel::sql_query(PUBLISH_SQL)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(row.key.to_owned())
            .bind::<Text, _>(row.fence.task_id.clone())
            .bind::<BigInt, _>(i64::from(row.fence.attempt))
            .bind::<BigInt, _>(i64::from(row.fence.reclaims))
            .bind::<Text, _>(row.name.to_owned())
            .bind::<Text, _>(row.queue.to_owned())
            .bind::<Text, _>(row.kind.to_owned())
            .bind::<Text, _>(row.text)
            .bind::<Nullable<Text>, _>(row.builds)
            .bind::<Text, _>(row.exec)
            .bind::<Nullable<Text>, _>(row.requires)
            .bind::<Nullable<Text>, _>(row.admission)
            .bind::<BigInt, _>(i64::from(row.order.priority))
            .bind::<Nullable<Text>, _>(row.order.fairness_key.clone())
            .bind::<Double, _>(claim_weight(row.order.weight))
            .bind::<BigInt, _>(i64::from(row.revision))
            .bind::<BigInt, _>(now)
            .bind::<BigInt, _>(now)
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market publish: {error}"))?;
        Ok(())
    }

    /// The pending, claimed and posted decision rows of the file `key`.
    async fn claimed_decisions(&self, key: &str) -> Result<Vec<ClaimedDecisionRow>, String> {
        let mut conn = self.conn().await?;
        diesel::sql_query(CLAIMED_DECISIONS_SQL)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(key.to_owned())
            .load(&mut conn)
            .await
            .map_err(|error| format!("task market read: {error}"))
    }

    /// The published decision of the row `task_id` of the file `key`.
    /// `None` when the row is gone or holds no decision of this build.
    async fn decision_of(
        &self,
        key: &str,
        task_id: &str,
    ) -> Result<Option<RemoteDecision>, String> {
        let mut conn = self.conn().await?;
        let rows: Vec<TaskRow> = diesel::sql_query(DECISION_TASK_SQL)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(key.to_owned())
            .bind::<Text, _>(task_id.to_owned())
            .load(&mut conn)
            .await
            .map_err(|error| format!("task market read: {error}"))?;
        Ok(rows
            .into_iter()
            .next()
            .and_then(|row| serde_json::from_str(&row.task).ok()))
    }

    /// The rows of the file `key`.
    async fn rows_of(&self, key: &str) -> Result<Vec<Row>, String> {
        let mut conn = self.conn().await?;
        diesel::sql_query(ROWS_SQL)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(key.to_owned())
            .load(&mut conn)
            .await
            .map_err(|error| format!("task market read: {error}"))
    }

    /// Delete `row`, while it is in the state that the read saw.
    async fn delete(&self, row: &Row) -> Result<(), String> {
        self.withdraw(row).await.map(|_| ())
    }

    /// Delete `row`, while it is in the state that the read saw. Returns
    /// `false` when the row changed since the read.
    async fn withdraw(&self, row: &Row) -> Result<bool, String> {
        let mut conn = self.conn().await?;
        let changed = diesel::sql_query(
            "DELETE FROM harvest_fleet_tasks WHERE target_key = ? AND task_id = ? \
             AND attempt = ? AND reclaims = ? AND state = ?",
        )
        .into_boxed::<autumn_web::db::RuntimeBackend>()
        .bind::<Text, _>(row.target_key.clone())
        .bind::<Text, _>(row.task_id.clone())
        .bind::<BigInt, _>(row.attempt)
        .bind::<BigInt, _>(row.reclaims)
        .bind::<Text, _>(row.state.clone())
        .execute(&mut conn)
        .await
        .map_err(|error| format!("task market delete: {error}"))?;
        Ok(changed > 0)
    }

    /// Delete each row of the runs `runs`. See [`forget_runs`].
    #[cfg(test)]
    async fn forget_runs(&self, runs: &[autumn_harvest::ExecutionId]) -> Result<usize, String> {
        let runs: Vec<String> = runs.iter().map(ToString::to_string).collect();
        forget_runs(&self.pool, &runs).await
    }

    /// Claim the oldest `PENDING` activity row of a served queue whose body
    /// is in `names` and that `filter` lets this process take, for
    /// `claimant`.
    async fn claim(
        &self,
        names: &[String],
        claimant: &str,
        filter: &ClaimFilter<'_>,
    ) -> Result<Option<Claim>, String> {
        let fits = |candidate: &Candidate| filter.fits(candidate);
        let Some(row) = self.claim_row(ACTIVITY, names, claimant, &fits).await? else {
            return Ok(None);
        };
        let task: RemoteTask =
            serde_json::from_str(&row.task).map_err(|error| format!("task market row: {error}"))?;
        Ok(Some(Claim {
            target_key: row.target_key,
            task,
            claimant: claimant.to_owned(),
        }))
    }

    /// Claim the oldest `PENDING` decision of a served queue whose workflow
    /// type is in `names`, for `claimant`.
    async fn claim_decision(
        &self,
        names: &[String],
        claimant: &str,
    ) -> Result<Option<DecisionClaim>, String> {
        let Some(row) = self.claim_row(DECISION, names, claimant, &|_| true).await? else {
            return Ok(None);
        };
        let decision: RemoteDecision =
            serde_json::from_str(&row.task).map_err(|error| format!("task market row: {error}"))?;
        Ok(Some(DecisionClaim {
            target_key: row.target_key,
            decision,
            claimant: claimant.to_owned(),
        }))
    }

    /// Claim the first `PENDING` row of `kind` of a served queue whose name
    /// is in `names` and that `fits`, for `claimant`. A row with builds
    /// needs the build of this process among them, as a Postgres claim
    /// needs an eligible build.
    ///
    /// The claim order is the Postgres order: the higher priority first.
    /// With `WorkerConfig::fairness_keys`, the key with the smaller lag
    /// comes next, as [`FAIR_LAG_SQL`] computes it. The publish time breaks
    /// a tie. A fair claim charges the key of the row that it takes.
    ///
    /// The claim reads pages of candidates in claim order, and takes the
    /// first fit by a compare-and-swap on its state. A lost swap tries the
    /// next fit. A page with no fit moves the cursor past its last row. So
    /// rows that this process cannot take never hide a later row that it
    /// can take.
    /// The inline claim gets the same result from its query. The claim
    /// records the build of this process, so the admission of the file
    /// checks it against the compat pairs of now.
    async fn claim_row(
        &self,
        kind: &str,
        names: &[String],
        claimant: &str,
        fits: &(dyn Fn(&Candidate) -> bool + Sync),
    ) -> Result<Option<ClaimedRow>, String> {
        if names.is_empty() || self.served.is_empty() {
            return Ok(None);
        }
        self.ready().await?;
        let mut conn = self.conn().await?;
        let mut after: Option<ClaimCursor> = None;
        loop {
            let mut candidates = self
                .claim_page(&mut conn, kind, names, after.as_ref())
                .await?;
            for candidate in candidates.iter().filter(|candidate| fits(candidate)) {
                if let Some(row) = self.take_candidate(&mut conn, candidate, claimant).await? {
                    // The claim is committed. A failed charge only skews
                    // the fair order, so it never drops the claimed row.
                    if self.fair
                        && let Err(error) = charge_key(&mut conn, candidate).await
                    {
                        tracing::warn!(%error, queue = %candidate.queue, "task market fair charge failed");
                    }
                    return Ok(Some(row));
                }
            }
            let full = i64::try_from(candidates.len()).is_ok_and(|len| len >= CLAIM_PAGE);
            match candidates.pop() {
                Some(last) if full => {
                    after = Some(ClaimCursor {
                        priority: last.priority,
                        lag: last.lag,
                        posted_at: last.posted_at,
                        target_key: last.target_key,
                        task_id: last.task_id,
                    });
                }
                _ => return Ok(None),
            }
        }
    }

    /// One page of `PENDING` rows of `kind` that a claim may take, in
    /// claim order, after the cursor `after`.
    ///
    /// The fair state changes only at a charge, and a charge ends the
    /// claim. So the lag of each row stays the same over the pages of one
    /// claim, and the cursor can hold it.
    async fn claim_page(
        &self,
        conn: &mut RuntimeConnection,
        kind: &str,
        names: &[String],
        after: Option<&ClaimCursor>,
    ) -> Result<Vec<Candidate>, String> {
        let lag = if self.fair { FAIR_LAG_SQL } else { "0.0" };
        let cursor = if after.is_some() {
            format!(
                "AND (priority < ? OR (priority = ? AND ({lag} > ? OR ({lag} = ? \
                 AND (posted_at, target_key, task_id) > (?, ?, ?))))) "
            )
        } else {
            String::new()
        };
        let sql = format!(
            "SELECT target_key, task_id, name, requires, queue, \
             COALESCE(fairness_key, '') AS fairness_key, COALESCE(weight, 1.0) AS weight, \
             priority, posted_at, {lag} AS lag \
             FROM harvest_fleet_tasks \
             WHERE state = 'PENDING' AND kind = ? AND queue IN ({}) AND name IN ({}) \
             AND {ELIGIBLE} {cursor}\
             ORDER BY priority DESC, lag ASC, posted_at, target_key, task_id LIMIT ?",
            placeholders(self.served.len()),
            placeholders(names.len()),
        );
        let mut query = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(kind.to_owned());
        for queue in &self.served {
            query = query.bind::<Text, _>(queue.clone());
        }
        for name in names {
            query = query.bind::<Text, _>(name.clone());
        }
        query = query
            .bind::<Text, _>(self.build.clone())
            .bind::<BigInt, _>(i64::from(DECIDER_REVISION));
        if let Some(cursor) = after {
            query = query
                .bind::<BigInt, _>(cursor.priority)
                .bind::<BigInt, _>(cursor.priority)
                .bind::<Double, _>(cursor.lag)
                .bind::<Double, _>(cursor.lag)
                .bind::<BigInt, _>(cursor.posted_at)
                .bind::<Text, _>(cursor.target_key.clone())
                .bind::<Text, _>(cursor.task_id.clone());
        }
        query
            .bind::<BigInt, _>(CLAIM_PAGE)
            .load(conn)
            .await
            .map_err(|error| format!("task market claim: {error}"))
    }

    /// Take `candidate` for `claimant` by a compare-and-swap on its state.
    /// `None` when another claim took it first.
    async fn take_candidate(
        &self,
        conn: &mut RuntimeConnection,
        candidate: &Candidate,
        claimant: &str,
    ) -> Result<Option<ClaimedRow>, String> {
        let now = now_ms();
        let rows: Vec<ClaimedRow> = diesel::sql_query(format!(
            "UPDATE harvest_fleet_tasks SET state = 'RUNNING', claimant = ?, claimed_at = ?, \
             claimant_build = ?, admission = CASE WHEN kind = 'decision' THEN admission END, \
             heartbeat = NULL, progress = NULL, updated_at = ? \
             WHERE target_key = ? AND task_id = ? AND state = 'PENDING' AND {ELIGIBLE} \
             RETURNING target_key, task"
        ))
        .into_boxed::<autumn_web::db::RuntimeBackend>()
        .bind::<Text, _>(claimant.to_owned())
        .bind::<BigInt, _>(now)
        .bind::<Text, _>(self.build.clone())
        .bind::<BigInt, _>(now)
        .bind::<Text, _>(candidate.target_key.clone())
        .bind::<Text, _>(candidate.task_id.clone())
        .bind::<Text, _>(self.build.clone())
        .bind::<BigInt, _>(i64::from(DECIDER_REVISION))
        .load(conn)
        .await
        .map_err(|error| format!("task market claim: {error}"))?;
        Ok(rows.into_iter().next())
    }

    /// The admitted start of `claim`. `Ok(None)` when the claim is no
    /// longer current. `Ok(Some(None))` while the claim waits for its
    /// admission.
    async fn admission_of(&self, claim: &Claim) -> Result<Option<Option<String>>, String> {
        self.admission_at(&claim.fence()).await
    }

    /// The admission of the claim `fence`, as [`admission_of`](Self::admission_of)
    /// reads it.
    async fn admission_at(&self, fence: &ClaimFence<'_>) -> Result<Option<Option<String>>, String> {
        let sql = format!("SELECT admission FROM harvest_fleet_tasks WHERE {FENCE}");
        let query = diesel::sql_query(sql).into_boxed::<autumn_web::db::RuntimeBackend>();
        let mut conn = self.conn().await?;
        let rows: Vec<AdmissionRow> = fenced(query, fence)
            .load(&mut conn)
            .await
            .map_err(|error| format!("task market read: {error}"))?;
        Ok(rows.into_iter().next().map(|row| row.admission))
    }

    /// Put the claim `fence` back to `PENDING`, while its file did not admit
    /// it. No body ran, so the task keeps its attempt and its crash
    /// strikes. Returns `false` when the claim changed.
    async fn unclaim(&self, fence: &ClaimFence<'_>) -> Result<bool, String> {
        let sql = format!(
            "UPDATE harvest_fleet_tasks SET state = 'PENDING', claimant = NULL, \
             claimed_at = NULL, claimant_build = NULL, progress = NULL, updated_at = ? \
             WHERE {FENCE} AND admission IS NULL"
        );
        let query = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<BigInt, _>(now_ms());
        let mut conn = self.conn().await?;
        let changed = fenced(query, fence)
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market unclaim: {error}"))?;
        Ok(changed > 0)
    }

    /// Write the latest heartbeat of `claim`, sealed with `codecs`.
    /// Returns `false` when the claim is no longer current.
    async fn heartbeat(
        &self,
        claim: &Claim,
        details: &Value,
        codecs: &PayloadCodecs,
    ) -> Result<bool, String> {
        let sealed = remote_wire::seal_heartbeat(codecs, details)
            .map_err(|error| format!("task market heartbeat: {error}"))?;
        let sql =
            format!("UPDATE harvest_fleet_tasks SET heartbeat = ?, updated_at = ? WHERE {FENCE}");
        let query = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(sealed.to_string())
            .bind::<BigInt, _>(now_ms());
        let mut conn = self.conn().await?;
        let changed = fenced(query, &claim.fence())
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market heartbeat: {error}"))?;
        Ok(changed > 0)
    }

    /// Write the live chunks `batch` of the claim `fence`, sealed with
    /// `codecs`. Returns `false` when the claim is no longer current.
    ///
    /// An activity claim writes the chunks of its body. A decision claim
    /// writes the chunks of the local activity of its cycle.
    async fn relay_progress(
        &self,
        fence: &ClaimFence<'_>,
        batch: &[autumn_harvest::activity_progress::ActivityProgress],
        codecs: &PayloadCodecs,
    ) -> Result<bool, String> {
        let sealed = remote_wire::seal_progress(codecs, batch)
            .map_err(|error| format!("task market progress: {error}"))?;
        let sql =
            format!("UPDATE harvest_fleet_tasks SET progress = ?, updated_at = ? WHERE {FENCE}");
        let query = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(sealed.to_string())
            .bind::<BigInt, _>(now_ms());
        let mut conn = self.conn().await?;
        let changed = fenced(query, fence)
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market progress: {error}"))?;
        Ok(changed > 0)
    }

    /// Write a sign of life to the decision claim `claim`. Returns `false`
    /// when the claim is no longer current.
    async fn beat_decision(&self, claim: &DecisionClaim) -> Result<bool, String> {
        let sql = format!("UPDATE harvest_fleet_tasks SET updated_at = ? WHERE {FENCE}");
        let query = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<BigInt, _>(now_ms());
        let mut conn = self.conn().await?;
        let changed = fenced(query, &claim.fence())
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market decision beat: {error}"))?;
        Ok(changed > 0)
    }

    /// Delete the claimed decision `row` while its last write is still the
    /// write that the driver saw. Returns `false` when the claim moved.
    async fn withdraw_stalled(&self, row: &Row) -> Result<bool, String> {
        let claimant = row.claimant.clone().unwrap_or_default();
        let fence = ClaimFence {
            target_key: &row.target_key,
            key: row.key(),
            claimant: &claimant,
        };
        let sql = format!("DELETE FROM harvest_fleet_tasks WHERE updated_at = ? AND {FENCE}");
        let query = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<BigInt, _>(row.updated_at);
        let mut conn = self.conn().await?;
        let changed = fenced(query, &fence)
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market withdraw of a stalled claim: {error}"))?;
        Ok(changed > 0)
    }

    /// Post `result` of `claim` as `DONE`, sealed with `codecs`. Returns
    /// `false` when the claim is no longer current: the late result then
    /// changes nothing.
    async fn post(
        &self,
        claim: &Claim,
        result: &RemoteResult,
        codecs: &PayloadCodecs,
    ) -> Result<bool, String> {
        let sealed = remote_wire::seal_result(codecs, result.clone());
        let text = serde_json::to_string(&sealed).map_err(|error| error.to_string())?;
        self.post_done(&claim.fence(), text).await
    }

    /// Post `verdict` of `claim` as `DONE`. Returns `false` when the claim
    /// is no longer current.
    async fn post_verdict(
        &self,
        claim: &DecisionClaim,
        verdict: &RemoteVerdict,
    ) -> Result<bool, String> {
        let text = serde_json::to_string(verdict).map_err(|error| error.to_string())?;
        self.post_done(&claim.fence(), text).await
    }

    /// Give back the claim `fence` with no crash strike. The row goes
    /// `RETURNED`, with the sealed `heartbeat` of the body if it wrote one.
    /// The driver then puts the task back to `PENDING`, as a Postgres
    /// drain releases a claim. Returns `false` when the claim is no longer
    /// current.
    async fn give_back(
        &self,
        fence: &ClaimFence<'_>,
        heartbeat: Option<String>,
    ) -> Result<bool, String> {
        let sql = format!(
            "UPDATE harvest_fleet_tasks SET state = 'RETURNED', return_reason = 'stopped', \
             heartbeat = COALESCE(?, heartbeat), updated_at = ? WHERE {FENCE}"
        );
        let query = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Nullable<Text>, _>(heartbeat)
            .bind::<BigInt, _>(now_ms());
        let mut conn = self.conn().await?;
        let changed = fenced(query, fence)
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market give back: {error}"))?;
        Ok(changed > 0)
    }

    /// Take the claimed activity `row` from its claimant for the market
    /// expiry. The row goes `RETURNED` with the reason `expired`. Returns
    /// `false` when the claim moved: a post, a give back or a sweep came
    /// first.
    ///
    /// This write and the post of the claimant are fenced on the same row.
    /// So exactly one of them wins. The winner records the attempt metric
    /// and counts the breaker, see [`ReturnReason::Expired`].
    async fn take_for_expiry(&self, row: &Row) -> Result<bool, String> {
        let claimant = row.claimant.clone().unwrap_or_default();
        let fence = ClaimFence {
            target_key: &row.target_key,
            key: row.key(),
            claimant: &claimant,
        };
        let sql = format!(
            "UPDATE harvest_fleet_tasks SET state = 'RETURNED', return_reason = 'expired', \
             expired_attempt = attempt, expired_reclaims = reclaims, updated_at = ? WHERE {FENCE}"
        );
        let query = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<BigInt, _>(now_ms());
        let mut conn = self.conn().await?;
        let changed = fenced(query, &fence)
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market expiry: {error}"))?;
        Ok(changed > 0)
    }

    /// Whether a driver records the attempt of the lost claim `claim`, read
    /// after a failed post.
    ///
    /// - The market expiry took the claim: the row holds the claim,
    ///   `RETURNED` with the reason `expired`. The expiry recorded the
    ///   attempt.
    /// - A sweep returned the claim: the row holds the claim, `RETURNED`
    ///   with no reason, or the row holds the same attempt with more
    ///   reclaims. The reclaim records the attempt when the task has a
    ///   heartbeat or a start-to-close timeout, as the Postgres timeout
    ///   enforcer does.
    ///
    /// Any other loss leaves the attempt to the claimant. A returned row
    /// keeps its reason for [`RETURNED_KEEP`], or until a new publish. The
    /// row keeps the claim that the last expiry took across a publish. A
    /// fallback reclaim or a retry can publish the task again before the
    /// old body settles. The old claim then still reads as an expiry.
    async fn driver_counts(&self, claim: &Claim) -> Result<DriverRecord, String> {
        let fence = claim.fence();
        let mut conn = self.conn().await?;
        let rows: Vec<ClaimOfRow> = diesel::sql_query(CLAIM_OF_SQL)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(fence.target_key.to_owned())
            .bind::<Text, _>(fence.key.task_id.clone())
            .load(&mut conn)
            .await
            .map_err(|error| format!("task market read: {error}"))?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(DriverRecord::Nothing);
        };
        // The expiry counted the breaker of this claim on the driver, also
        // when it fell back to a reclaim. A later publish clears the reason,
        // but it keeps the claim that the expiry took.
        if row.expired_attempt == Some(i64::from(fence.key.attempt))
            && row.expired_reclaims == Some(i64::from(fence.key.reclaims))
        {
            return Ok(DriverRecord::AttemptAndBreaker);
        }
        let reclaim = if autumn_harvest_sqlite::reclaim_records_attempt(&claim.task) {
            DriverRecord::Attempt
        } else {
            DriverRecord::Nothing
        };
        if row.attempt != i64::from(fence.key.attempt) {
            return Ok(DriverRecord::Nothing);
        }
        if row.reclaims > i64::from(fence.key.reclaims) {
            return Ok(reclaim);
        }
        let same = row.reclaims == i64::from(fence.key.reclaims)
            && row.claimant.as_deref() == Some(fence.claimant)
            && row.state == "RETURNED";
        Ok(match (same, row.return_reason.as_deref()) {
            (true, Some(reason)) if reason == ReturnReason::Expired.as_str() => {
                DriverRecord::AttemptAndBreaker
            }
            (true, None) => reclaim,
            (true, Some(_)) | (false, _) => DriverRecord::Nothing,
        })
    }

    /// Give back the claim `fence`, under which no body ran, with no crash
    /// strike. The row goes `RETURNED` with no admission. The driver then
    /// puts the task back to `PENDING` and gives back the rate token of an
    /// admission that the file wrote. Returns `false` when the claim is no
    /// longer current.
    ///
    /// The write clears the admission in the same statement. The driver can
    /// write an admission between the last read of the claimant and this
    /// write, and that admission then goes back too. The row keeps the reason,
    /// so the driver knows whether the task keeps its start deadline.
    async fn give_back_unrun(
        &self,
        fence: &ClaimFence<'_>,
        reason: ReturnReason,
    ) -> Result<bool, String> {
        let sql = format!(
            "UPDATE harvest_fleet_tasks SET state = 'RETURNED', admission = NULL, \
             return_reason = ?, updated_at = ? WHERE {FENCE}"
        );
        let query = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(reason.as_str())
            .bind::<BigInt, _>(now_ms());
        let mut conn = self.conn().await?;
        let changed = fenced(query, fence)
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market give back: {error}"))?;
        Ok(changed > 0)
    }

    /// Post the result `text` of the claim `fence` as `DONE`.
    async fn post_done(&self, fence: &ClaimFence<'_>, text: String) -> Result<bool, String> {
        let sql = format!(
            "UPDATE harvest_fleet_tasks SET state = 'DONE', result = ?, updated_at = ? WHERE {FENCE}"
        );
        let query = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(text)
            .bind::<BigInt, _>(now_ms());
        let mut conn = self.conn().await?;
        let changed = fenced(query, fence)
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market post: {error}"))?;
        Ok(changed > 0)
    }

    /// The claimed rows.
    async fn running_rows(&self) -> Result<Vec<Row>, String> {
        self.ready().await?;
        let mut conn = self.conn().await?;
        diesel::sql_query(RUNNING_SQL)
            .load(&mut conn)
            .await
            .map_err(|error| format!("task market read: {error}"))
    }

    /// The files whose rows wait for their driver.
    async fn settled_keys(&self) -> Result<Vec<String>, String> {
        self.ready().await?;
        let mut conn = self.conn().await?;
        let rows: Vec<KeyRow> = diesel::sql_query(SETTLED_KEYS_SQL)
            .load(&mut conn)
            .await
            .map_err(|error| format!("task market read: {error}"))?;
        Ok(rows.into_iter().map(|row| row.target_key).collect())
    }

    /// Whether `row` is a claim that waits for the admission of its driver.
    /// Only a decision that needs an admission waits: a keyed run or an
    /// admitted local body. A claim of an older driver decides at once.
    async fn awaits_slot(&self, row: &Row) -> Result<bool, String> {
        if !row.waits_for_slot() {
            return Ok(false);
        }
        let decision = self.decision_of(&row.target_key, &row.task_id).await?;
        Ok(decision.is_some_and(|decision| decision.needs_admission()))
    }

    /// Move the claim of `row` to `state`, with one more crash strike and
    /// `error`. Returns `false` when the claim changed since the read.
    async fn strike(&self, row: &Row, state: &str, error: Option<&str>) -> Result<bool, String> {
        let sql = format!(
            "UPDATE harvest_fleet_tasks SET state = ?, crash_strikes = crash_strikes + 1, \
             error = ?, updated_at = ? WHERE {FENCE}"
        );
        let mut conn = self.conn().await?;
        let changed = diesel::sql_query(sql)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(state.to_owned())
            .bind::<Nullable<Text>, _>(error.map(ToOwned::to_owned))
            .bind::<BigInt, _>(now_ms())
            .bind::<Text, _>(row.target_key.clone())
            .bind::<Text, _>(row.task_id.clone())
            .bind::<BigInt, _>(row.attempt)
            .bind::<BigInt, _>(row.reclaims)
            .bind::<Text, _>(row.claimant.clone().unwrap_or_default())
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market sweep: {error}"))?;
        Ok(changed > 0)
    }

    // ── The sweep ────────────────────────────────────────────────────────

    /// Read each claim, and return or quarantine each claim of a dead
    /// claimant. `workers` judges each claimant.
    async fn sweep(&self, workers: &Workers) -> Result<(), String> {
        self.forget_idle_keys().await?;
        let rows = self.running_rows().await?;
        let ids: HashSet<String> = rows.iter().filter_map(|row| row.claimant.clone()).collect();
        let sightings = if ids.is_empty() {
            HashMap::new()
        } else {
            workers.sightings(&ids, self.stale).await?
        };
        self.sweep_rows(rows, &sightings, Instant::now()).await
    }

    /// Forget the fair claim state of each idle queue. See [`FAIR_IDLE_SQL`].
    async fn forget_idle_keys(&self) -> Result<(), String> {
        self.ready().await?;
        let mut conn = self.conn().await?;
        diesel::sql_query(FAIR_IDLE_SQL)
            .execute(&mut conn)
            .await
            .map_err(|error| format!("task market fair state: {error}"))?;
        Ok(())
    }

    /// The sweep over `rows`, with the claimants judged in `sightings`.
    ///
    /// A claimant with no registry row is dead only after one stale window,
    /// so a new process that has not beat yet keeps its claim. Under the
    /// threshold, a claim of a dead claimant returns at once. At the
    /// threshold, it waits until two sweeps in a row saw it, as the Postgres
    /// reclaimer does.
    async fn sweep_rows(
        &self,
        rows: Vec<Row>,
        sightings: &HashMap<String, Sighting>,
        now: Instant,
    ) -> Result<(), String> {
        let orphans: Vec<(Row, OrphanClaim, bool)> = rows
            .into_iter()
            .filter_map(|row| {
                let claimant = row.claimant.clone()?;
                let sighting = sightings
                    .get(&claimant)
                    .copied()
                    .unwrap_or(Sighting::Absent);
                (sighting != Sighting::Live).then(|| {
                    let claim = orphan_claim(&row, claimant);
                    (row, claim, sighting == Sighting::Absent)
                })
            })
            .collect();
        let mut moves = Vec::new();
        {
            let mut witness = self.witness.lock().unwrap_or_else(PoisonError::into_inner);
            witness.observe(orphans.iter().map(|(_, claim, _)| claim.clone()), now);
            for (row, claim, absent) in orphans {
                if absent && !witness.seen_for(&claim, now, self.stale) {
                    continue;
                }
                let strikes = row.crash_strikes.saturating_add(1);
                match quarantine_decision(strikes, self.poison_threshold) {
                    ReclaimAction::Requeue => moves.push((row, claim, None)),
                    ReclaimAction::Quarantine if witness.seen_twice(&claim) => {
                        let error = DeadLetterReason::PoisonPill {
                            crash_strikes: strikes,
                            last_worker_id: Some(claim.worker_id.clone()),
                        }
                        .to_string();
                        moves.push((row, claim, Some(error)));
                    }
                    ReclaimAction::Quarantine => {}
                }
            }
        }
        for (row, claim, error) in moves {
            // No body ran on a claim that waits for its admission. No decision
            // ran on a claim that waits for its slot. So each one goes back to
            // `PENDING` with no crash strike.
            if row.waits_for_admission() || self.awaits_slot(&row).await? {
                let fence = ClaimFence {
                    target_key: &row.target_key,
                    key: row.key(),
                    claimant: &claim.worker_id,
                };
                if self.unclaim(&fence).await? {
                    self.witness
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .forget(&claim);
                }
                continue;
            }
            let state = if error.is_some() {
                "QUARANTINED"
            } else {
                "RETURNED"
            };
            if self.strike(&row, state, error.as_deref()).await? {
                self.witness
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .forget(&claim);
            }
        }
        Ok(())
    }
}

/// The witness key of the claim of `row` by `claimant`.
fn orphan_claim(row: &Row, claimant: String) -> OrphanClaim {
    OrphanClaim {
        // A decision id ends with its own UUID, after the run and the tail.
        task_id: row
            .task_id
            .rsplit(':')
            .next()
            .and_then(|id| uuid::Uuid::parse_str(id).ok())
            .unwrap_or_default(),
        worker_id: claimant,
        crash_strikes: row.crash_strikes,
        attempt: i32::try_from(row.attempt).unwrap_or(i32::MAX),
        started_at: row
            .claimed_at
            .and_then(|ms| jiff::Timestamp::from_millisecond(ms).ok()),
    }
}

/// Bind `fence` after the other binds of `query`.
/// Time out the remote task of `key`, whose claim the market expiry took.
///
/// The claimant can no longer post, so a claim that does not time out goes
/// back with one more reclaim. A pause or a resume between the check and
/// this call can stop the timeout. The row keeps the reason `expired`, so a
/// late body of the claimant records nothing. The fallback reclaim then
/// records the attempt and counts the breaker on the driver, as the expiry
/// does, see `SqliteRuntime::return_expired_remote_task`.
fn expire_taken(
    runtime: &mut SqliteRuntime,
    key: &RemoteKey,
) -> autumn_harvest_sqlite::SqliteResult<bool> {
    Ok(runtime.expire_remote_task(key, true)? || runtime.return_expired_remote_task(key)?)
}

fn fenced<'a>(
    query: diesel::query_builder::BoxedSqlQuery<
        'a,
        autumn_web::db::RuntimeBackend,
        diesel::query_builder::SqlQuery,
    >,
    fence: &ClaimFence<'_>,
) -> diesel::query_builder::BoxedSqlQuery<
    'a,
    autumn_web::db::RuntimeBackend,
    diesel::query_builder::SqlQuery,
> {
    query
        .bind::<Text, _>(fence.target_key.to_owned())
        .bind::<Text, _>(fence.key.task_id.clone())
        .bind::<BigInt, _>(i64::from(fence.key.attempt))
        .bind::<BigInt, _>(i64::from(fence.key.reclaims))
        .bind::<Text, _>(fence.claimant.to_owned())
}

/// `n` bind placeholders, comma separated.
fn placeholders(n: usize) -> String {
    vec!["?"; n].join(", ")
}

/// The key of the file whose driver runs this task.
fn file_key() -> String {
    HarvestTenant::current().map_or_else(|| CONTROL_KEY.to_owned(), |key| key.name())
}

/// The epoch milliseconds now.
fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

/// `duration` in milliseconds.
fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// Wake the driver `own` for one pass.
fn poke(own: &mpsc::WeakSender<Command>) {
    if let Some(sender) = own.upgrade() {
        let job: Box<dyn FnOnce(&mut SqliteRuntime) + Send> = Box::new(|_| {});
        let _ = sender.try_send(Command::Run(job));
    }
}

/// Run `job` on the driver `own`. `None` when the driver is gone or the job
/// failed. A failure logs a warning.
async fn run_on(
    own: &mpsc::WeakSender<Command>,
    job: impl FnOnce(&mut SqliteRuntime) -> autumn_harvest_sqlite::SqliteResult<bool> + Send + 'static,
) -> Option<bool> {
    let sender = own.upgrade()?;
    let (reply, answer) = oneshot::channel();
    let job: Box<dyn FnOnce(&mut SqliteRuntime) + Send> = Box::new(move |runtime| {
        let _ = reply.send(job(runtime));
    });
    sender.send(Command::Run(job)).await.ok()?;
    match answer.await.ok()? {
        Ok(changed) => Some(changed),
        Err(error) => {
            tracing::warn!(%error, "harvest-sqlite cannot settle a remote task");
            None
        }
    }
}

/// Run `job` on the driver `own`, and return its answer. `None` when the
/// driver is gone or the job failed. A failure logs a warning.
async fn ask_on<T: Send + 'static>(
    own: &mpsc::WeakSender<Command>,
    job: impl FnOnce(&mut SqliteRuntime) -> autumn_harvest_sqlite::SqliteResult<T> + Send + 'static,
) -> Option<T> {
    let sender = own.upgrade()?;
    let (reply, answer) = oneshot::channel();
    let job: Box<dyn FnOnce(&mut SqliteRuntime) + Send> = Box::new(move |runtime| {
        let _ = reply.send(job(runtime));
    });
    sender.send(Command::Run(job)).await.ok()?;
    match answer.await.ok()? {
        Ok(value) => Some(value),
        Err(error) => {
            tracing::warn!(%error, "harvest-sqlite cannot admit a remote task");
            None
        }
    }
}

/// Apply `result` on the driver `own`. `None` when the driver is gone or
/// the apply failed.
async fn apply_on(own: &mpsc::WeakSender<Command>, result: RemoteResult) -> Option<bool> {
    let sender = own.upgrade()?;
    let (reply, answer) = oneshot::channel();
    sender
        .send(Command::ApplyRemote { result, reply })
        .await
        .ok()?;
    match answer.await.ok()? {
        Ok(applied) => Some(applied),
        Err(error) => {
            tracing::warn!(%error, "harvest-sqlite cannot apply a remote result");
            None
        }
    }
}

/// Apply `verdict` on the driver `own`. `Some(true)` when its row may go,
/// because its decision no longer waits. `None` when the driver is gone or
/// the apply failed.
async fn apply_decision_on(
    own: &mpsc::WeakSender<Command>,
    verdict: RemoteVerdict,
) -> Option<bool> {
    let sender = own.upgrade()?;
    let (reply, answer) = oneshot::channel();
    sender
        .send(Command::ApplyRemoteDecision {
            verdict: Box::new(verdict),
            reply,
        })
        .await
        .ok()?;
    match answer.await.ok()? {
        Ok(applied) => Some(applied),
        // The cut settled: it counted one strike and changed no event.
        Err(SqliteError::WorkflowTaskTimedOut { .. }) => Some(true),
        Err(error) => {
            tracing::warn!(%error, "harvest-sqlite cannot apply a remote decision");
            None
        }
    }
}

/// Write the waiting live chunks of the claim `fence` to its row on
/// `market`, if any came since the last write. A failed write keeps them for
/// the next flush.
async fn flush_progress(
    market: &Market,
    fence: &ClaimFence<'_>,
    relay: &ProgressRelay,
    codecs: &PayloadCodecs,
) {
    let Some(batch) = relay.pending() else {
        return;
    };
    match market.relay_progress(fence, &batch, codecs).await {
        Ok(_) => relay.sent(&batch),
        Err(error) => {
            tracing::warn!(%error, "harvest-sqlite task market progress write failed");
        }
    }
}

/// Whether `claim` is still current on `market`. A failed read answers
/// `true`, so a slow control database never stops a live body.
///
/// An expiry, a cancel, a reset, a sweep or an erasure can take the claim
/// while its body runs. The body then has no use, and it holds a slot of
/// the serving loop. So each flush of a body reads the fence. A lost
/// claim stops the body, as a Postgres worker cancels a body whose claim it
/// lost.
async fn claim_alive(market: &Market, claim: &Claim) -> bool {
    match market.admission_of(claim).await {
        Ok(current) => current.is_some(),
        Err(error) => {
            tracing::warn!(%error, "harvest-sqlite task market read failed");
            true
        }
    }
}

/// One heartbeat flush of the body of `claim`: its live chunks, then its
/// latest details, or a fence check when no new details came. Answers
/// whether the claim is still current. A lost claim marks `cut` first, see
/// [`mark_cut`].
async fn flush_beat(
    market: Arc<Market>,
    claim: Arc<Claim>,
    relay: Arc<ProgressRelay>,
    latest: Arc<Mutex<Option<Value>>>,
    codecs: Arc<PayloadCodecs>,
    cut: Arc<autumn_harvest_sqlite::CutReport>,
) -> bool {
    flush_progress(&market, &claim.fence(), &relay, &codecs).await;
    let details = latest
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let Some(details) = details else {
        let alive = claim_alive(&market, &claim).await;
        if !alive {
            mark_cut(&market, &claim, &cut).await;
        }
        return alive;
    };
    match market.heartbeat(&claim, &details, &codecs).await {
        Ok(false) => {
            mark_cut(&market, &claim, &cut).await;
            false
        }
        Ok(current) => {
            // A newer beat of the body waits for the next flush.
            let _written = latest
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take_if(|held| *held == details);
            current
        }
        Err(error) => {
            tracing::warn!(%error, "harvest-sqlite task market heartbeat failed");
            true
        }
    }
}

/// Mark `cut` when a driver recorded the attempt of the lost claim
/// `claim`, before the fence check drops its body.
///
/// A sweep can reclaim a task with a heartbeat or a start-to-close timeout.
/// The reclaim records the attempt on the driver, and reports nothing to a
/// breaker, see [`Market::driver_counts`]. The cut body makes no records. So
/// the drop of the body reports the timeout to the breaker of this process,
/// as [`RemoteRecords::hand_over_attempt`] does for a body that ended. An
/// expiry counts the breaker on the driver. Any other loss records nothing
/// for the cut body, and a stop or a drain cut never comes here. A failed
/// read counts as no driver record, as [`Serving::settle_records`] counts
/// it.
///
/// [`RemoteRecords::hand_over_attempt`]: autumn_harvest_sqlite::RemoteRecords::hand_over_attempt
async fn mark_cut(market: &Market, claim: &Claim, cut: &autumn_harvest_sqlite::CutReport) {
    match market.driver_counts(claim).await {
        Ok(DriverRecord::Attempt) => cut.fail_on_cut(),
        Ok(DriverRecord::Nothing | DriverRecord::AttemptAndBreaker) => {}
        Err(error) => {
            tracing::warn!(%error, "harvest-sqlite cannot read a lost task market claim");
        }
    }
}

/// How [`beat_beside`] ends.
struct Beside<T> {
    /// The output of the work. `None` at a halt, or when a beat answers
    /// `false`, as a lost claim does.
    out: Option<T>,
    /// The beat write in flight at the end, if any. It runs on in its task.
    writing: Option<tokio::task::JoinHandle<bool>>,
}

/// Poll `work` to its end, and run `beat` every `every` beside it, until
/// `halt`.
///
/// The ticks run in the task that polls `work`. So a thread that blocks
/// stops the beat too, and the beat stays a sign of life.
///
/// Each beat write runs in its own task, and the next tick waits for it.
/// The time of a slow or hung write never counts against a budget of
/// `work`. The end of `work` or a `halt` never drops a write in flight. The
/// write ends in its task. A dropped `SyncConnectionWrapper` call blocks its
/// thread until the statement ends. On a current-thread runtime, the drop
/// panics.
async fn beat_beside<T, B, BF>(
    work: impl std::future::Future<Output = T>,
    halt: impl std::future::Future<Output = ()>,
    every: Duration,
    mut beat: B,
) -> Beside<T>
where
    B: FnMut() -> BF,
    BF: std::future::Future<Output = bool> + Send + 'static,
{
    let mut ticks = tokio::time::interval(every);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick ends at once, and the claim is fresh.
    ticks.tick().await;
    let mut work = std::pin::pin!(work);
    let mut halt = std::pin::pin!(halt);
    let mut writing: Option<tokio::task::JoinHandle<bool>> = None;
    loop {
        let out = tokio::select! {
            out = &mut work => Some(out),
            () = &mut halt => None,
            alive = async { writing.as_mut()?.await.ok() }, if writing.is_some() => {
                writing = None;
                match alive {
                    Some(false) => None,
                    Some(true) => continue,
                    None => {
                        tracing::warn!("harvest-sqlite beat write task failed");
                        continue;
                    }
                }
            }
            _ = ticks.tick(), if writing.is_none() => {
                writing = Some(tokio::spawn(beat()));
                continue;
            }
        };
        return Beside { out, writing };
    }
}

/// The serving loops of one process: the claims of its queues and the
/// sweep of the market.
pub struct Serving {
    pub market: Arc<Market>,
    pub workers: Arc<Workers>,
    /// The body of each registered activity, by name.
    pub handlers: HashMap<String, ActivityHandlerFn>,
    pub state: autumn_harvest::context::SharedState,
    /// The codecs of this process. A claim decodes the stored input and
    /// checkpoint of its task with them before the body runs.
    pub codecs: autumn_harvest::payload_codec::PayloadCodecs,
    /// The worker id of this process. Each claim names it.
    pub worker_id: String,
    pub fleet: Arc<OnceLock<HarvestFleet>>,
    /// The runtime that decides the claimed decisions, with each workflow
    /// type of the process. `None` claims no decision. The lock keeps
    /// `&Serving` shareable: the run takes the runtime out once.
    pub decider: std::sync::Mutex<Option<SqliteRuntime>>,
    /// `WorkerConfig::labels`. A claim takes only a row whose `requires`
    /// they meet.
    pub labels: HashMap<String, String>,
    /// `WorkerConfig::cost_hold`. A claim leaves each held activity for
    /// another process.
    pub cost_hold: Option<autumn_harvest::cost_hold::CostHold>,
    /// The circuit breakers of this process. In slot mode, each driver of
    /// the process shares them. A remote call asks them first and reports
    /// its outcome to them, as an inline call does.
    pub breakers: Arc<autumn_harvest::circuit_breaker::CircuitBreakerRegistry>,
    /// The engine recorder of this process. Each remote attempt records
    /// its attempt, panic and breaker metrics on it, as a Postgres worker
    /// that runs the body does.
    pub metrics: Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    /// The build of this process, the `build_id` label of each attempt.
    pub worker_build: String,
    /// The outlier window of this process. Each remote attempt counts in
    /// it, as a Postgres worker counts each task that it runs.
    pub task_outcomes: Arc<autumn_harvest::worker_outlier::TaskOutcomeWindow>,
    /// `HarvestBuilder::write_ledger`. A body stages its entries under it,
    /// and the driver stores them with the completion.
    pub write_ledger: Option<Arc<autumn_harvest::write_ledger::WriteLedgerConfig>>,
    /// The declared result cap of each registered activity that declares
    /// one, by name. A result carries the cap of its activity, and the
    /// driver checks the result against it.
    pub result_caps: HashMap<String, u64>,
    /// `WorkerConfig::max_concurrent_activities`: the most activity claims
    /// that this process runs at once, as a Postgres worker runs up to that
    /// many activity tasks. `0` counts as `1`.
    pub slots: usize,
}

impl Serving {
    /// Serve and sweep until `stop`. A claim in flight at the stop goes
    /// back with no crash strike, and its body stops.
    pub(crate) async fn run(self, stop: CancellationToken) {
        let decider = self
            .decider
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        tokio::join!(
            self.serve(&stop),
            self.serve_decisions(decider, &stop),
            self.sweep_loop(&stop)
        );
    }

    /// Claim and decide one decision at a time, as a Postgres worker polls
    /// the workflow tasks of its queues apart from its activity tasks.
    async fn serve_decisions(&self, decider: Option<SqliteRuntime>, stop: &CancellationToken) {
        let Some(mut decider) = decider else {
            return;
        };
        let mut names = decider.workflow_names();
        names.sort_unstable();
        let mut wake = self.market.wake();
        loop {
            if !self.admits(stop).await {
                return;
            }
            match self.market.claim_decision(&names, &self.worker_id).await {
                Ok(Some(claim)) => {
                    let _held = InFlight::hold(&self.market.in_flight);
                    if !self.decision_admitted(&claim, stop).await {
                        continue;
                    }
                    let claim = Arc::new(claim);
                    // The decider runtime runs with no build, because the
                    // claim already matched the build of this process. The
                    // verdict names that build, so the settle can check it
                    // against the compat pairs of now.
                    let verdict =
                        self.decide_beating(&mut decider, &claim, stop)
                            .await
                            .map(|verdict| RemoteVerdict {
                                build: self.market.build.clone(),
                                ..verdict
                            });
                    let posted = match &verdict {
                        Some(verdict) => {
                            self.post_until_settled(stop, || {
                                self.market.post_verdict(&claim, verdict)
                            })
                            .await
                        }
                        None => None,
                    };
                    match posted {
                        Some(true) => {}
                        Some(false) => tracing::debug!(
                            decision = %claim.decision.decision_id,
                            "a remote verdict lost its claim and changes nothing"
                        ),
                        None => {
                            self.give_back(&claim.fence(), None, stop).await;
                        }
                    }
                    continue;
                }
                Ok(None) => {}
                Err(error) => tracing::warn!(%error, "harvest-sqlite decision claim failed"),
            }
            tokio::select! {
                () = stop.cancelled() => return,
                () = self.market.draining.cancelled() => {}
                () = tokio::time::sleep(POLL) => {}
                () = wake.changed() => {}
            }
        }
    }

    /// Decide `claim` on `decider`, and beat the claim until the verdict.
    ///
    /// The beat runs in the task that polls the decision. So a body that
    /// blocks its thread stops the beat too, and the driver cuts the claim.
    /// `None` at a stop, at the drain deadline, or when the claim is gone.
    ///
    /// The stream hub of the run lives on the driver of its file. So the
    /// live chunks of the local activity of the cycle wait in a relay. Each
    /// beat writes them to the row, and the last chunks go before the
    /// verdict, as the chunks of a remote activity go.
    async fn decide_beating(
        &self,
        decider: &mut SqliteRuntime,
        claim: &Arc<DecisionClaim>,
        stop: &CancellationToken,
    ) -> Option<RemoteVerdict> {
        let relay = Arc::new(ProgressRelay::default());
        let decide = self.scoped_to(
            &claim.target_key,
            decider.decide_remote_relaying(
                &claim.decision,
                Some(Arc::clone(&relay) as Arc<dyn ActivityProgressSink>),
            ),
        );
        let halt = self.halted(stop);
        let codecs = Arc::new(self.codecs.clone());
        let beside = beat_beside(decide, halt, self.market.decision_beat, || {
            let market = Arc::clone(&self.market);
            let claim = Arc::clone(claim);
            let relay = Arc::clone(&relay);
            let codecs = Arc::clone(&codecs);
            async move {
                flush_progress(&market, &claim.fence(), &relay, &codecs).await;
                match market.beat_decision(&claim).await {
                    Ok(true) => true,
                    Ok(false) => {
                        tracing::debug!(
                            decision = %claim.decision.decision_id,
                            "a remote decision lost its claim; its body stops"
                        );
                        false
                    }
                    Err(error) => {
                        tracing::warn!(%error, "harvest-sqlite decision beat failed");
                        true
                    }
                }
            }
        })
        .await;
        let verdict = beside.out?;
        // A beat in flight ends first. Its older chunks then never land
        // after the last chunks.
        if let Some(write) = beside.writing {
            let _ = write.await;
        }
        flush_progress(&self.market, &claim.fence(), &relay, &self.codecs).await;
        Some(verdict)
    }

    /// End at `stop` or at the drain deadline.
    async fn halted(&self, stop: &CancellationToken) {
        tokio::select! {
            () = stop.cancelled() => {}
            () = self.market.releasing.cancelled() => {}
        }
    }

    /// Wait for the driver of the file of `claim` to admit it. The driver
    /// checks the hold of its queue, then a slot of the key of its run.
    ///
    /// A Postgres worker runs a workflow task only after its claim passed
    /// the hold and the key gate. A decision with no key and no admitted
    /// local body runs no body, so it needs no admission. `false` when the
    /// claim is gone: the queue was held, the key was full, or the run
    /// closed. A wait past the grace of the market puts the claim back to
    /// `PENDING`, as the wait of an activity admission does. A stop puts it
    /// back too. A failed write at a stop leaves the claim to the sweep,
    /// which puts it back with no crash strike.
    async fn decision_admitted(&self, claim: &DecisionClaim, stop: &CancellationToken) -> bool {
        if !claim.decision.needs_admission() {
            return true;
        }
        let fence = claim.fence();
        let mut wake = self.market.wake();
        let until = Instant::now() + self.market.grace;
        loop {
            match self.market.admission_at(&fence).await {
                Ok(None) => return false,
                Ok(Some(Some(_))) => return true,
                Ok(Some(None)) => {}
                Err(error) => tracing::warn!(%error, "harvest-sqlite task market read failed"),
            }
            if Instant::now() >= until || self.stopping(stop) {
                match self.market.unclaim(&fence).await {
                    Ok(true) => return false,
                    // The driver wrote the admission or took the row first.
                    // The next read tells which.
                    Ok(false) => continue,
                    Err(error) => {
                        tracing::warn!(%error, "harvest-sqlite cannot put back a decision claim");
                        if self.stopping(stop) {
                            return false;
                        }
                    }
                }
            }
            tokio::select! {
                () = stop.cancelled() => {}
                () = self.market.releasing.cancelled() => {}
                () = tokio::time::sleep(POLL) => {}
                () = wake.changed() => {}
            }
        }
    }

    /// Whether this process may claim a new row. A drained process claims
    /// nothing more, so the call waits for `stop` and answers `false`.
    async fn admits(&self, stop: &CancellationToken) -> bool {
        if self.market.is_draining() {
            stop.cancelled().await;
        }
        !stop.is_cancelled()
    }

    /// Claim and run up to [`slots`](Self::slots) activity tasks at once.
    ///
    /// The claims run in the task of this loop, beside each other. A claim
    /// statement and the bodies then take turns, so a slow claim statement
    /// delays a beat, as a slow beat write never does. A full set of slots
    /// claims nothing until one claim ends. A drained process claims nothing
    /// more, and its claims in flight end as their drain rules say. The loop
    /// returns at `stop` once each claim in flight ended.
    async fn serve(&self, stop: &CancellationToken) {
        use futures::StreamExt as _;
        let mut names: Vec<String> = self.handlers.keys().cloned().collect();
        names.sort_unstable();
        let slots = self.slots.max(1);
        let mut wake = self.market.wake();
        let mut running = futures::stream::FuturesUnordered::new();
        loop {
            let open = running.len() < slots && !self.market.is_draining() && !stop.is_cancelled();
            if open {
                let filter = ClaimFilter {
                    labels: &self.labels,
                    cost_hold: self.cost_hold.as_ref(),
                };
                match self.market.claim(&names, &self.worker_id, &filter).await {
                    Ok(Some(claim)) => {
                        running.push(self.run_claim(claim, stop));
                        continue;
                    }
                    Ok(None) => {}
                    Err(error) => tracing::warn!(%error, "harvest-sqlite task market claim failed"),
                }
            }
            if stop.is_cancelled() && running.is_empty() {
                return;
            }
            tokio::select! {
                Some(()) = running.next(), if !running.is_empty() => {}
                () = stop.cancelled(), if !stop.is_cancelled() => {}
                () = self.market.draining.cancelled(), if !self.market.is_draining() => {}
                () = tokio::time::sleep(POLL), if open => {}
                () = wake.changed(), if open => {}
            }
        }
    }

    /// Run the body of `claim`, write its heartbeats, and post its result.
    ///
    /// A task past its start or total deadline runs no body. Its claim
    /// goes back, and the driver times the task out. The body runs only
    /// after the file of the task admits its start. A poll or a slow read
    /// can bring the admission late, so the total deadline is read again
    /// after the wait. The start deadline does not apply then, because the
    /// admission started the task. The driver reads the deadline again
    /// with its own clock. If that clock reads it as not passed, the task
    /// goes out again with no start deadline. A paused run times out
    /// nothing there, so its task waits for the resume. The body runs in the scope of
    /// that file, as an inline attempt of the file runs. A `stop` or a
    /// drain deadline stops the body, and the claim goes back with its last
    /// heartbeat. A post that fails runs again until the claim settles.
    async fn run_claim(&self, claim: Claim, stop: &CancellationToken) {
        let _held = InFlight::hold(&self.market.in_flight);
        let Some(handler) = self.handlers.get(&claim.task.name).copied() else {
            self.give_back_unrun(&claim.fence(), ReturnReason::Released, stop)
                .await;
            return;
        };
        if let Some(bound) = autumn_harvest_sqlite::remote_task_bound(&claim.task, now_ms()) {
            tracing::debug!(
                task_id = %claim.task.task_id,
                %bound,
                "a remote task passed its deadline before its claim and runs no body"
            );
            self.give_back_unrun(&claim.fence(), ReturnReason::Late, stop)
                .await;
            return;
        }
        let Some(admission) = self.admission(&claim, stop).await else {
            return;
        };
        if let Some(bound) = autumn_harvest_sqlite::admitted_task_bound(&claim.task, now_ms()) {
            tracing::debug!(
                task_id = %claim.task.task_id,
                %bound,
                "a remote task passed its total deadline in its admission wait and runs no body"
            );
            self.give_back_unrun(&claim.fence(), ReturnReason::Late, stop)
                .await;
            return;
        }
        let claim = Arc::new(claim);
        let run = self.run_admitted(&claim, handler, &admission, stop);
        self.scoped_to(&claim.target_key, run).await;
    }

    /// Run `future` in the fleet scope of the file `target_key`. A remote
    /// activity body and a remote decision both run there, so user code
    /// sees the tenant of its run, as an inline body does.
    async fn scoped_to<F: std::future::Future>(&self, target_key: &str, future: F) -> F::Output {
        match self.scope_of(target_key) {
            Some(key) => super::fleet::scoped(key, future).await,
            None => future.await,
        }
    }

    /// The fleet key of the file `target_key`, for the scope of a remote
    /// body. `None` for the control file, whose bodies run in no tenant
    /// scope.
    fn scope_of(&self, target_key: &str) -> Option<autumn_web::fleet_layout::FleetDbKey> {
        if target_key == CONTROL_KEY {
            return None;
        }
        let fleet = self.fleet.get()?;
        fleet.database_fleet().key_for_name(target_key).ok()
    }

    /// Wait for the file of `claim` to admit its start.
    ///
    /// `None` when the claim is gone: the file held the task, timed it
    /// out, or took it back. A wait past the grace of the market puts the
    /// claim back to `PENDING`, so a live driver of another process can
    /// admit it.
    async fn admission(&self, claim: &Claim, stop: &CancellationToken) -> Option<RemoteAdmission> {
        let mut wake = self.market.wake();
        let until = Instant::now() + self.market.grace;
        loop {
            match self.market.admission_of(claim).await {
                Ok(None) => return None,
                Ok(Some(Some(text))) => return self.admitted(claim, &text, stop).await,
                Ok(Some(None)) => {}
                Err(error) => tracing::warn!(%error, "harvest-sqlite task market read failed"),
            }
            if Instant::now() >= until || self.stopping(stop) {
                return self.put_back(claim, stop).await;
            }
            tokio::select! {
                () = stop.cancelled() => {}
                () = self.market.releasing.cancelled() => {}
                () = tokio::time::sleep(POLL) => {}
                () = wake.changed() => {}
            }
        }
    }

    /// The admission `text` of `claim`. A damaged admission gives the claim
    /// back, and the answer is `None`.
    async fn admitted(
        &self,
        claim: &Claim,
        text: &str,
        stop: &CancellationToken,
    ) -> Option<RemoteAdmission> {
        match serde_json::from_str(text) {
            Ok(admission) => Some(admission),
            Err(error) => {
                tracing::warn!(%error, "harvest-sqlite task market admission is damaged");
                self.give_back_unrun(&claim.fence(), ReturnReason::Released, stop)
                    .await;
                None
            }
        }
    }

    /// Put `claim` back to `PENDING` at the end of its admission wait.
    ///
    /// The driver can admit the claim after the last read of the wait and
    /// before the unclaim. The unclaim then changes no row, so the wait
    /// reads the admission again. An admitted claim runs its body. At a stop
    /// or a drain deadline, it goes back instead. A failed write runs again
    /// with a backoff. At a stop, a failed write leaves the claim to the
    /// sweep, which puts it back once this worker stops.
    async fn put_back(&self, claim: &Claim, stop: &CancellationToken) -> Option<RemoteAdmission> {
        let mut wait = POST_RETRY_FIRST;
        loop {
            match self.market.unclaim(&claim.fence()).await {
                Ok(true) => return None,
                Ok(false) => match self.market.admission_of(claim).await {
                    Ok(None) => return None,
                    Ok(Some(Some(text))) => {
                        let admission = self.admitted(claim, &text, stop).await?;
                        if !self.stopping(stop) {
                            return Some(admission);
                        }
                        self.give_back_unrun(&claim.fence(), ReturnReason::Released, stop)
                            .await;
                        return None;
                    }
                    Ok(Some(None)) => {}
                    Err(error) => tracing::warn!(%error, "harvest-sqlite task market read failed"),
                },
                Err(error) => tracing::warn!(
                    %error,
                    "harvest-sqlite cannot put back a task market claim; it runs again"
                ),
            }
            if self.stopping(stop) {
                return None;
            }
            tokio::select! {
                () = stop.cancelled() => {}
                () = self.market.releasing.cancelled() => {}
                () = tokio::time::sleep(wait) => {}
            }
            wait = wait.saturating_mul(2).min(POST_RETRY_MAX);
        }
    }

    /// Whether a stop or a drain deadline ends the claims of this process.
    fn stopping(&self, stop: &CancellationToken) -> bool {
        stop.is_cancelled() || self.market.releasing.is_cancelled()
    }

    /// Run the body of the admitted `claim` with `handler`, write its
    /// heartbeats, and post its result.
    async fn run_admitted(
        &self,
        claim: &Arc<Claim>,
        handler: ActivityHandlerFn,
        admission: &RemoteAdmission,
        stop: &CancellationToken,
    ) {
        let latest: Arc<Mutex<Option<Value>>> = Arc::default();
        let mut beat = {
            let latest = Arc::clone(&latest);
            move |details: &Value| {
                *latest.lock().unwrap_or_else(PoisonError::into_inner) = Some(details.clone());
            }
        };
        let body: &ContextFn = &handler;
        // The stream hub of the run lives on the driver of its file. So the
        // live chunks wait here, and each flush writes them to the row.
        let relay = Arc::new(ProgressRelay::default());
        let serve = autumn_harvest_sqlite::RemoteServe {
            codecs: &self.codecs,
            handler: body,
            state: &self.state,
            worker_id: &self.worker_id,
            breakers: &self.breakers,
            admission,
            metrics: &self.metrics,
            worker_build: &self.worker_build,
            task_outcomes: Some(&self.task_outcomes),
            write_ledger: self.write_ledger.as_ref(),
            progress: Some(Arc::clone(&relay) as Arc<dyn ActivityProgressSink>),
            max_result_bytes: self.result_caps.get(&claim.task.name).copied(),
        };
        // A fence check that finds a sweep took the claim marks it before the
        // body drops, see [`mark_cut`].
        let cut = Arc::new(autumn_harvest_sqlite::CutReport::default());
        // The body goes on the heap, so the serving loop keeps a small future.
        let run = Box::pin(autumn_harvest_sqlite::run_remote_task_cuttable(
            &claim.task,
            &serve,
            &mut beat,
            &cut,
        ));
        // A flush keeps its details until its write ends. A stop lets a
        // write in flight end, and the give back then still carries the beat.
        // A failed write leaves them for the next flush or the give back.
        let halt = self.halted(stop);
        let codecs = Arc::new(self.codecs.clone());
        let flushing = beat_beside(run, halt, self.market.flush, || {
            flush_beat(
                Arc::clone(&self.market),
                Arc::clone(claim),
                Arc::clone(&relay),
                Arc::clone(&latest),
                Arc::clone(&codecs),
                Arc::clone(&cut),
            )
        })
        .await;
        let Some((result, records)) = flushing.out else {
            let details = latest.lock().unwrap_or_else(PoisonError::into_inner).take();
            let sealed = details
                .and_then(|details| remote_wire::seal_heartbeat(&self.codecs, &details).ok())
                .map(|sealed| sealed.to_string());
            self.give_back(&claim.fence(), sealed, stop).await;
            return;
        };
        // A flush in flight ends first. Its older chunks then never land
        // after the last chunks.
        if let Some(write) = flushing.writing {
            let _ = write.await;
        }
        // The last chunks go before the result, so the driver relays them
        // before it applies the result.
        flush_progress(&self.market, &claim.fence(), &relay, &self.codecs).await;
        let posted = self
            .post_until_settled(stop, || self.market.post(claim, &result, &self.codecs))
            .await;
        let given_back = match posted {
            Some(true) => false,
            Some(false) => {
                tracing::debug!(
                    task_id = %claim.task.task_id,
                    "a remote result lost its claim and changes nothing"
                );
                false
            }
            None => self.give_back(&claim.fence(), None, stop).await,
        };
        if let Some(records) = records {
            self.settle_records(claim, body_owns(posted, given_back), records)
                .await;
        }
    }

    /// Commit the `records` of the body of `claim`, unless a driver records
    /// the attempt, see [`Market::driver_counts`]. A market expiry recorded
    /// the timed-out attempt and counted its breaker, as the Postgres
    /// timeout enforcer does. A reclaim recorded only the attempt, so the
    /// body reports the timeout to its breaker.
    ///
    /// When the body `owns` the attempt, it commits with no read, see
    /// [`body_owns`]. A failed read counts as no driver record, as the
    /// Postgres worker counts a failed read of its timeout record.
    async fn settle_records(
        &self,
        claim: &Claim,
        owns: bool,
        records: autumn_harvest_sqlite::RemoteRecords<'_>,
    ) {
        let driver = if owns {
            DriverRecord::Nothing
        } else {
            self.market
                .driver_counts(claim)
                .await
                .unwrap_or_else(|error| {
                    tracing::warn!(%error, "harvest-sqlite cannot read a lost task market claim");
                    DriverRecord::Nothing
                })
        };
        match driver {
            DriverRecord::Nothing => records.commit(),
            DriverRecord::Attempt => records.hand_over_attempt(),
            DriverRecord::AttemptAndBreaker => records.discard(),
        }
    }

    /// Run the fenced write `post` until it answers, with a backoff between
    /// the failures.
    ///
    /// A failed post or give back keeps its claim, and nothing else settles
    /// a claim of a live process. So the write runs again until the row
    /// takes it, or the fence shows that the claim is gone. `None` when a
    /// stop or a drain deadline came first.
    async fn post_until_settled<F, Fut>(
        &self,
        stop: &CancellationToken,
        mut post: F,
    ) -> Option<bool>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<bool, String>>,
    {
        let mut wait = POST_RETRY_FIRST;
        loop {
            match post().await {
                Ok(current) => return Some(current),
                Err(error) => {
                    tracing::warn!(%error, "harvest-sqlite task market write failed; it runs again");
                }
            }
            tokio::select! {
                () = stop.cancelled() => return None,
                () = self.market.releasing.cancelled() => return None,
                () = tokio::time::sleep(wait) => {}
            }
            wait = wait.saturating_mul(2).min(POST_RETRY_MAX);
        }
    }

    /// Give back the claim `fence` with no crash strike, with the sealed
    /// `heartbeat`. A failed write runs again, as a failed post does. At a
    /// stop or a drain deadline, a failed write leaves the claim to the
    /// sweep, which returns it once this worker stops. Returns `true` when
    /// the row took the give back.
    async fn give_back(
        &self,
        fence: &ClaimFence<'_>,
        heartbeat: Option<String>,
        stop: &CancellationToken,
    ) -> bool {
        let given = self
            .post_until_settled(stop, || self.market.give_back(fence, heartbeat.clone()))
            .await;
        if given.is_none() {
            tracing::warn!("harvest-sqlite cannot give back a task market claim");
        }
        given == Some(true)
    }

    /// Give back the claim `fence`, under which no body ran, with no crash
    /// strike and the `reason`. The driver then gives back the rate
    /// token of its admission. A failed write runs again, as in
    /// [`Self::give_back`].
    async fn give_back_unrun(
        &self,
        fence: &ClaimFence<'_>,
        reason: ReturnReason,
        stop: &CancellationToken,
    ) {
        let given = self
            .post_until_settled(stop, || self.market.give_back_unrun(fence, reason))
            .await;
        if given.is_none() {
            tracing::warn!("harvest-sqlite cannot give back a task market claim");
        }
    }

    /// Sweep the claims, and wake the driver of each file with settled
    /// rows, at each commit and at least once per stale window.
    async fn sweep_loop(&self, stop: &CancellationToken) {
        let every = (self.market.stale / 2).max(Duration::from_millis(100));
        let mut wake = self.market.wake();
        loop {
            if let Err(error) = self.market.sweep(&self.workers).await {
                tracing::warn!(%error, "harvest-sqlite task market sweep failed");
            }
            self.nudge().await;
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(every) => {}
                () = wake.changed() => {}
            }
        }
    }

    /// Wake the driver of each file with settled rows. A file of an owned
    /// slot that no process drives opens here, so its driver settles them.
    async fn nudge(&self) {
        let keys = match self.market.settled_keys().await {
            Ok(keys) => keys,
            Err(error) => {
                tracing::warn!(%error, "harvest-sqlite task market read failed");
                return;
            }
        };
        let fleet = self.fleet.get();
        for name in keys {
            // A settled row with no live remote work is an orphan. Only a
            // marked pass syncs a driver that lists no remote work, and the
            // sync deletes the row.
            self.market.mark_dirty(&name);
            let driver = self
                .market
                .drivers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&name)
                .cloned();
            if let Some(own) = driver {
                poke(&own);
                continue;
            }
            // A single file has no fleet. Its driver is in `drivers`.
            let Some(fleet) = fleet else {
                continue;
            };
            let files = fleet.database_fleet();
            let Ok(key) = files.key_for_name(&name) else {
                continue;
            };
            if !files.owns(&key) || fleet.sibling_driven(&key) {
                continue;
            }
            if let Ok(Some((file, _))) = fleet.open_existing_tracked(&key).await {
                let _ = file.run(|_| ()).await;
            }
        }
    }
}

pub(super) mod claim_state;

#[cfg(test)]
mod serving_tests;

#[cfg(test)]
mod decision_budget_tests;

#[cfg(test)]
mod sealed_staged_tests;

#[cfg(test)]
mod settle_retry_tests;

#[cfg(test)]
mod decision_slot_tests;

#[cfg(test)]
mod admit_race_tests;

#[cfg(test)]
mod decision_hold_tests;

#[cfg(test)]
mod claim_order_tests;

#[cfg(test)]
mod decision_revision_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// A market on a fresh control database in `dir`, with `threshold`.
    fn market(dir: &std::path::Path, threshold: i32) -> Market {
        let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some(format!("sqlite://{}", dir.join("control.db").display())),
            ..autumn_web::config::DatabaseConfig::default()
        })
        .unwrap()
        .unwrap();
        let config = autumn_harvest::builder::WorkerConfig {
            poison_pill_threshold: threshold,
            queues: vec!["remote".to_owned()],
            ..autumn_harvest::builder::WorkerConfig::default()
        };
        Market::new(pool, &config)
    }

    /// A published task of the `remote` queue.
    fn task() -> RemoteTask {
        RemoteTask {
            task_id: uuid::Uuid::new_v4().to_string(),
            exec_id: autumn_harvest::ExecutionId::new(),
            activity_id: autumn_harvest::ActivityExecId::new(),
            name: "far".to_owned(),
            queue: "remote".to_owned(),
            input: Value::Null,
            attempt: 0,
            reclaims: 0,
            max_attempts: 3,
            retry_policy: None,
            start_to_close_ms: None,
            schedule_to_close_at: None,
            schedule_to_start_at: None,
            heartbeat_timeout_ms: None,
            heartbeat_details: None,
            last_error: None,
            workflow_id: "w".to_owned(),
            workflow_type: "flow".to_owned(),
            tenant: None,
            context_headers: None,
            published_at: 0,
            builds: None,
            required_capabilities: None,
            result_offload_bytes: None,
            claim_order: autumn_harvest_sqlite::ClaimOrder::default(),
        }
    }

    /// The names that a claim of the tests may take.
    /// A claim filter of a process with no labels and no cost hold.
    fn open() -> ClaimFilter<'static> {
        static LABELS: std::sync::LazyLock<HashMap<String, String>> =
            std::sync::LazyLock::new(HashMap::new);
        ClaimFilter {
            labels: &LABELS,
            cost_hold: None,
        }
    }

    fn names() -> Vec<String> {
        vec!["far".to_owned()]
    }

    /// The claimant `id` seen as `sighting`.
    fn seen(id: &str, sighting: Sighting) -> HashMap<String, Sighting> {
        HashMap::from([(id.to_owned(), sighting)])
    }

    /// The state and the crash strikes of the one row of the file `slot-0`.
    async fn state_of(market: &Market) -> (String, i32, Option<String>) {
        let row = market.rows_of("slot-0").await.unwrap().remove(0);
        (row.state, row.crash_strikes, row.error)
    }

    /// Claim the one row for `claimant`, and admit its start as the driver
    /// of its file does. A sweep strikes only a claim whose body can run.
    async fn claim_admitted(market: &Market, claimant: &str) -> Claim {
        let claim = market
            .claim(&names(), claimant, &open())
            .await
            .unwrap()
            .unwrap();
        let row = market.rows_of(&claim.target_key).await.unwrap().remove(0);
        let admission = r#"{"started_at":0,"llm_budget":null}"#.to_owned();
        assert!(market.record_admission(&row, admission).await.unwrap());
        claim
    }

    /// The driver publishes a `stopped` row again, with more reclaims. A
    /// read of the old claim then looks like a sweep of a timed task. So
    /// the body of a taken give back must not read the row, see
    /// [`body_owns`].
    #[tokio::test]
    async fn a_republished_stopped_claim_reads_like_a_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        market.ready().await.unwrap();
        let timed = RemoteTask {
            heartbeat_timeout_ms: Some(1_000),
            ..task()
        };
        market.publish("slot-0", &timed).await.unwrap();
        let claim = claim_admitted(&market, "live").await;
        assert!(market.give_back(&claim.fence(), None).await.unwrap());
        let again = RemoteTask {
            reclaims: timed.reclaims + 1,
            ..timed
        };
        market.publish("slot-0", &again).await.unwrap();
        assert_eq!(
            market.driver_counts(&claim).await.unwrap(),
            DriverRecord::Attempt
        );
        assert!(body_owns(None, true));
    }

    /// The expiry takes a claim. The driver then publishes the task again
    /// before the old body settles. A fallback reclaim publishes it with
    /// one more reclaim, and a retry publishes the next attempt. The driver counted the
    /// breaker of the taken claim either way. So a read of the old claim
    /// still names the expiry, and the body counts nothing a second time.
    #[tokio::test]
    async fn a_republished_expired_claim_still_reads_as_an_expiry() {
        for next in [(0, 1), (1, 0)] {
            let dir = tempfile::tempdir().unwrap();
            let market = market(dir.path(), 3);
            market.ready().await.unwrap();
            let timed = RemoteTask {
                heartbeat_timeout_ms: Some(1_000),
                ..task()
            };
            market.publish("slot-0", &timed).await.unwrap();
            let claim = claim_admitted(&market, "live").await;
            let row = market.rows_of("slot-0").await.unwrap().remove(0);
            assert!(market.take_for_expiry(&row).await.unwrap());
            let again = RemoteTask {
                attempt: timed.attempt + next.0,
                reclaims: timed.reclaims + next.1,
                ..timed
            };
            market.publish("slot-0", &again).await.unwrap();
            assert_eq!(
                market.driver_counts(&claim).await.unwrap(),
                DriverRecord::AttemptAndBreaker,
                "publish {next:?}"
            );
        }
    }

    /// A dead claim that waits for its admission ran no body. The sweep
    /// puts it back to `PENDING` with no crash strike.
    #[tokio::test]
    async fn a_dead_claim_with_no_admission_returns_with_no_strike() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        market.ready().await.unwrap();
        market.publish("slot-0", &task()).await.unwrap();
        market
            .claim(&names(), "dead", &open())
            .await
            .unwrap()
            .unwrap();

        let rows = market.running_rows().await.unwrap();
        market
            .sweep_rows(rows, &seen("dead", Sighting::Dead), Instant::now())
            .await
            .unwrap();
        assert_eq!(state_of(&market).await, ("PENDING".to_owned(), 0, None));
    }

    /// Under the threshold, a claim of a dead claimant returns at once,
    /// with one crash strike. The next publish keeps the strike.
    #[tokio::test]
    async fn a_dead_claim_under_the_threshold_returns_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        market.ready().await.unwrap();
        let published = task();
        market.publish("slot-0", &published).await.unwrap();
        claim_admitted(&market, "dead").await;

        let rows = market.running_rows().await.unwrap();
        market
            .sweep_rows(rows, &seen("dead", Sighting::Dead), Instant::now())
            .await
            .unwrap();
        assert_eq!(state_of(&market).await, ("RETURNED".to_owned(), 1, None));

        let again = RemoteTask {
            reclaims: 1,
            ..published
        };
        market.publish("slot-0", &again).await.unwrap();
        assert_eq!(state_of(&market).await, ("PENDING".to_owned(), 1, None));
    }

    /// At the threshold, the first sweep that sees a dead claim holds it.
    /// The second sweep in a row quarantines it with the poison-pill
    /// reason. Twin of `poison_pill_tests::last_strike_waits_for_a_second_sweep`.
    #[tokio::test]
    async fn the_last_strike_waits_for_a_second_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 1);
        market.ready().await.unwrap();
        market.publish("slot-0", &task()).await.unwrap();
        claim_admitted(&market, "dead").await;
        let dead = seen("dead", Sighting::Dead);

        let rows = market.running_rows().await.unwrap();
        market
            .sweep_rows(rows, &dead, Instant::now())
            .await
            .unwrap();
        assert_eq!(state_of(&market).await, ("RUNNING".to_owned(), 0, None));

        let rows = market.running_rows().await.unwrap();
        market
            .sweep_rows(rows, &dead, Instant::now())
            .await
            .unwrap();
        let (state, strikes, error) = state_of(&market).await;
        assert_eq!((state.as_str(), strikes), ("QUARANTINED", 1));
        let expected = DeadLetterReason::PoisonPill {
            crash_strikes: 1,
            last_worker_id: Some("dead".to_owned()),
        }
        .to_string();
        assert_eq!(error, Some(expected));
    }

    /// A live claimant keeps its claim through any number of sweeps.
    #[tokio::test]
    async fn a_live_claim_is_never_returned() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 1);
        market.ready().await.unwrap();
        market.publish("slot-0", &task()).await.unwrap();
        claim_admitted(&market, "live").await;

        for _ in 0..3 {
            let rows = market.running_rows().await.unwrap();
            market
                .sweep_rows(rows, &seen("live", Sighting::Live), Instant::now())
                .await
                .unwrap();
        }
        assert_eq!(state_of(&market).await, ("RUNNING".to_owned(), 0, None));
    }

    /// A claimant with no registry row keeps its claim for one stale
    /// window, so a process that has not beat yet is not dead.
    #[tokio::test]
    async fn an_absent_claimant_waits_for_one_stale_window() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        market.ready().await.unwrap();
        market.publish("slot-0", &task()).await.unwrap();
        claim_admitted(&market, "new").await;
        let start = Instant::now();

        let rows = market.running_rows().await.unwrap();
        market
            .sweep_rows(rows, &HashMap::new(), start)
            .await
            .unwrap();
        assert_eq!(state_of(&market).await, ("RUNNING".to_owned(), 0, None));

        let later = start + market.stale + Duration::from_millis(1);
        let rows = market.running_rows().await.unwrap();
        market
            .sweep_rows(rows, &HashMap::new(), later)
            .await
            .unwrap();
        assert_eq!(state_of(&market).await, ("RETURNED".to_owned(), 1, None));
    }

    /// A post of a returned claim changes nothing, and the new claim posts.
    #[tokio::test]
    async fn a_stale_post_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        market.ready().await.unwrap();
        let published = task();
        market.publish("slot-0", &published).await.unwrap();
        let first = market.claim(&names(), "a", &open()).await.unwrap().unwrap();
        let rows = market.running_rows().await.unwrap();
        market
            .sweep_rows(rows, &seen("a", Sighting::Dead), Instant::now())
            .await
            .unwrap();
        let again = RemoteTask {
            reclaims: 1,
            ..published
        };
        market.publish("slot-0", &again).await.unwrap();
        let second = market.claim(&names(), "b", &open()).await.unwrap().unwrap();

        let result = |claim: &Claim| RemoteResult {
            task_id: claim.task.task_id.clone(),
            attempt: claim.task.attempt,
            reclaims: claim.task.reclaims,
            worker_id: claim.claimant.clone(),
            outcome: Ok(Value::Null),
            heartbeat: None,
            elapsed_ms: 0,
            silent: false,
            llm_calls: Vec::new(),
            short_circuit: false,
            deferred_until: None,
            staged_writes: Vec::new(),
            result_cap: None,
            past_publish_close: false,
            served_build: String::new(),
        };
        let codecs = PayloadCodecs::default();
        assert!(!market.post(&first, &result(&first), &codecs).await.unwrap());
        assert!(
            !market
                .heartbeat(&first, &Value::Null, &codecs)
                .await
                .unwrap()
        );
        assert!(
            market
                .post(&second, &result(&second), &codecs)
                .await
                .unwrap()
        );
        assert_eq!(state_of(&market).await.0, "DONE");
    }

    /// A claim writes its live chunks under its fence, sealed. A stale
    /// claim writes nothing, and a new publish of the task clears them.
    #[tokio::test]
    async fn a_claim_relays_its_chunks_under_its_fence() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        market.ready().await.unwrap();
        let published = task();
        market.publish("slot-0", &published).await.unwrap();
        let claim = market.claim(&names(), "a", &open()).await.unwrap().unwrap();
        let chunk = autumn_harvest::activity_progress::ActivityProgress {
            execution_id: published.exec_id,
            activity_id: published.activity_id,
            activity_type: published.name.clone(),
            attempt: 1,
            index: 0,
            chunk: serde_json::json!({ "text": "hel" }),
        };
        let codecs = PayloadCodecs::default();
        assert!(
            market
                .relay_progress(&claim.fence(), std::slice::from_ref(&chunk), &codecs)
                .await
                .unwrap()
        );
        let rows = market.rows_of("slot-0").await.unwrap();
        let sealed: Value = serde_json::from_str(rows[0].progress.as_deref().unwrap()).unwrap();
        assert_eq!(
            remote_wire::open_progress(&codecs, &sealed).unwrap(),
            std::slice::from_ref(&chunk)
        );

        let stale = Claim {
            claimant: "b".to_owned(),
            ..claim
        };
        assert!(
            !market
                .relay_progress(&stale.fence(), &[chunk], &codecs)
                .await
                .unwrap()
        );
        market
            .publish(
                "slot-0",
                &RemoteTask {
                    reclaims: 1,
                    ..published
                },
            )
            .await
            .unwrap();
        let rows = market.rows_of("slot-0").await.unwrap();
        assert_eq!(rows[0].progress, None, "a new publish clears the chunks");
    }

    /// A claim takes only a served queue and a registered body.
    #[tokio::test]
    async fn a_claim_takes_only_its_queues_and_its_bodies() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        market.ready().await.unwrap();
        let other = RemoteTask {
            queue: "other".to_owned(),
            ..task()
        };
        market.publish("slot-0", &other).await.unwrap();
        assert!(
            market
                .claim(&names(), "a", &open())
                .await
                .unwrap()
                .is_none()
        );
        market.publish("slot-1", &task()).await.unwrap();
        assert!(
            market
                .claim(&["near".to_owned()], "a", &open())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            market
                .claim(&names(), "a", &open())
                .await
                .unwrap()
                .is_some()
        );
    }

    /// A claim passes over a row whose `requires` the labels of the process
    /// miss, and takes a later row that fits. Twin of the inline claim
    /// rule in `dispatch::gate`.
    #[tokio::test]
    async fn a_claim_passes_over_a_row_that_its_labels_miss() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        market.ready().await.unwrap();
        let gpu = RemoteTask {
            required_capabilities: Some("gpu = true".to_owned()),
            ..task()
        };
        market.publish("slot-0", &gpu).await.unwrap();
        market.publish("slot-1", &task()).await.unwrap();

        let plain = market.claim(&names(), "a", &open()).await.unwrap().unwrap();
        assert_eq!(plain.target_key, "slot-1", "the plain row fits");
        assert!(
            market
                .claim(&names(), "a", &open())
                .await
                .unwrap()
                .is_none()
        );
        let labels = HashMap::from([("gpu".to_owned(), "true".to_owned())]);
        let capable = ClaimFilter {
            labels: &labels,
            cost_hold: None,
        };
        let claim = market
            .claim(&names(), "b", &capable)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.target_key, "slot-0");
    }

    /// More rows than one claim page miss the labels of the process. The
    /// claim reads past them and takes the later row that fits, as the
    /// inline claim filters in its query.
    #[tokio::test]
    async fn a_claim_reads_past_a_full_page_of_rows_that_its_labels_miss() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        market.ready().await.unwrap();
        let held = usize::try_from(CLAIM_PAGE).unwrap() + 8;
        for n in 0..held {
            let gpu = RemoteTask {
                required_capabilities: Some("gpu = true".to_owned()),
                ..task()
            };
            market.publish(&format!("slot-{n:03}"), &gpu).await.unwrap();
        }
        market.publish("slot-plain", &task()).await.unwrap();

        let claim = market.claim(&names(), "a", &open()).await.unwrap();
        assert_eq!(
            claim.map(|claim| claim.target_key).as_deref(),
            Some("slot-plain"),
            "the plain row behind a full page of gpu rows fits"
        );
    }

    /// A row with builds needs the build of the claimant among them. A
    /// worker with no build claims no such row, as on Postgres.
    #[tokio::test]
    async fn a_claim_takes_only_a_row_of_its_build() {
        let dir = tempfile::tempdir().unwrap();
        let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some(format!(
                "sqlite://{}",
                dir.path().join("control.db").display()
            )),
            ..autumn_web::config::DatabaseConfig::default()
        })
        .unwrap()
        .unwrap();
        let of_build = |build: &str| {
            let config = autumn_harvest::builder::WorkerConfig {
                queues: vec!["remote".to_owned()],
                build_id: build.to_owned(),
                ..autumn_harvest::builder::WorkerConfig::default()
            };
            Market::new(pool.clone(), &config)
        };
        let (none, old, new) = (of_build(""), of_build("old"), of_build("new"));
        new.ready().await.unwrap();
        let pinned = RemoteTask {
            builds: Some(vec!["new".to_owned(), "newer".to_owned()]),
            ..task()
        };
        new.publish("slot-0", &pinned).await.unwrap();
        assert!(none.claim(&names(), "a", &open()).await.unwrap().is_none());
        assert!(old.claim(&names(), "a", &open()).await.unwrap().is_none());
        assert!(new.claim(&names(), "a", &open()).await.unwrap().is_some());
        new.publish("slot-1", &task()).await.unwrap();
        assert!(none.claim(&names(), "b", &open()).await.unwrap().is_some());
    }

    /// A codec that flips each byte, so a stored cell holds no plaintext.
    #[derive(Debug)]
    struct FlipCodec;

    impl autumn_harvest::payload_codec::PayloadCodec for FlipCodec {
        fn codec_id(&self) -> &'static str {
            "flip"
        }

        fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
            Ok(raw.iter().map(|byte| !byte).collect())
        }

        fn decode(
            &self,
            encoded: &[u8],
        ) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
            Ok(encoded.iter().map(|byte| !byte).collect())
        }
    }

    /// The flip codecs with column encoding on.
    fn flip_codecs() -> autumn_harvest::payload_codec::PayloadCodecs {
        let mut codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
        codecs.set_default(Arc::new(FlipCodec));
        codecs.set_column_encoding(true);
        codecs
    }

    /// The stored `(heartbeat, result)` of the one row of the file `slot-0`.
    async fn cells_of(market: &Market) -> (Option<String>, Option<String>) {
        let row = market.rows_of("slot-0").await.unwrap().remove(0);
        (row.heartbeat, row.result)
    }

    /// The heartbeat and the result that a serving process writes hold
    /// envelopes, as the file of the run holds them. Twin of
    /// `codec_column_coverage_tests::a_heartbeat_checkpoint_is_ciphertext_and_the_retry_reads_plaintext`.
    #[tokio::test]
    async fn the_market_row_of_an_encrypted_run_holds_no_plaintext() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        market.ready().await.unwrap();
        let codecs = flip_codecs();
        market.publish("slot-0", &task()).await.unwrap();
        let claim = market.claim(&names(), "a", &open()).await.unwrap().unwrap();
        let secret = serde_json::json!({ "ssn": "plain-ssn" });

        assert!(market.heartbeat(&claim, &secret, &codecs).await.unwrap());
        let result = RemoteResult {
            task_id: claim.task.task_id.clone(),
            attempt: claim.task.attempt,
            reclaims: claim.task.reclaims,
            worker_id: claim.claimant.clone(),
            outcome: Ok(secret.clone()),
            heartbeat: Some(secret.clone()),
            elapsed_ms: 0,
            silent: false,
            llm_calls: Vec::new(),
            short_circuit: false,
            deferred_until: None,
            staged_writes: Vec::new(),
            result_cap: None,
            past_publish_close: false,
            served_build: String::new(),
        };
        assert!(market.post(&claim, &result, &codecs).await.unwrap());

        let (heartbeat, posted) = cells_of(&market).await;
        for cell in [heartbeat.unwrap(), posted.clone().unwrap()] {
            assert!(
                !cell.contains("plain-"),
                "a market cell holds plaintext: {cell}"
            );
        }
        let posted: RemoteResult = serde_json::from_str(&posted.unwrap()).unwrap();
        let opened = autumn_harvest_sqlite::remote_wire::open_result(&codecs, posted);
        assert_eq!(opened.outcome, Ok(secret.clone()));
        assert_eq!(opened.heartbeat, Some(secret));
    }

    /// An erasure deletes each market row of the erased runs at once. A row
    /// of another run stays.
    #[tokio::test]
    async fn erasing_a_run_deletes_its_market_rows() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        market.ready().await.unwrap();
        let erased = task();
        let kept = task();
        market.publish("slot-0", &erased).await.unwrap();
        market.publish("slot-1", &kept).await.unwrap();

        let gone = market.forget_runs(&[erased.exec_id]).await.unwrap();
        assert_eq!(gone, 1);
        assert!(market.rows_of("slot-0").await.unwrap().is_empty());
        assert_eq!(market.rows_of("slot-1").await.unwrap().len(), 1);
    }

    /// The open adds the `builds` and `exec_id` columns to a table of an
    /// older build.
    #[tokio::test]
    async fn the_open_adds_the_builds_column() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        let old_schema = SCHEMA_SQL
            .replace("    builds        TEXT,\n", "")
            .replace("    exec_id       TEXT,\n", "");
        assert_ne!(old_schema, SCHEMA_SQL);
        let mut conn = market.conn().await.unwrap();
        conn.batch_execute(&old_schema).await.unwrap();
        assert!(!has_column(&mut conn, "builds").await.unwrap());
        assert!(!has_column(&mut conn, "exec_id").await.unwrap());
        drop(conn);
        market.ready().await.unwrap();
        let mut conn = market.conn().await.unwrap();
        assert!(has_column(&mut conn, "builds").await.unwrap());
        assert!(has_column(&mut conn, "exec_id").await.unwrap());
        market.publish("slot-0", &task()).await.unwrap();
    }

    /// The open adds the `progress` column to a table of an older build.
    #[tokio::test]
    async fn the_open_adds_the_progress_column() {
        let dir = tempfile::tempdir().unwrap();
        let market = market(dir.path(), 3);
        let old_schema = SCHEMA_SQL.replace("    progress      TEXT,\n", "");
        assert_ne!(old_schema, SCHEMA_SQL);
        let mut conn = market.conn().await.unwrap();
        conn.batch_execute(&old_schema).await.unwrap();
        assert!(!has_column(&mut conn, "progress").await.unwrap());
        drop(conn);
        market.ready().await.unwrap();
        let mut conn = market.conn().await.unwrap();
        assert!(has_column(&mut conn, "progress").await.unwrap());
        market.publish("slot-0", &task()).await.unwrap();
    }
}
