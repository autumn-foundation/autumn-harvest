//! Front handles: the writes of a process that does not drive the file.
//!
//! One process drives each Harvest file. The flock on `<file>.lock` elects
//! it. A process with `harvest.worker_enabled = false` drives no file, and
//! a process can meet a file that a sibling drives. Such a process serves
//! the file through a front handle:
//!
//! ```text
//! read  ──► a reader of the file, opened for the call and closed after it
//! write ──► post (front id, file key, op) to the inbox: PENDING
//!           driver of the file, at the wake of the post, each tick or at
//!           its open:
//!             the applied set ──► the op through its own handle
//!             ──► record the answer in the applied set ──► DONE
//!           the front reads the DONE answer at its wake, or withdraws
//!           the row
//! ```
//!
//! - The answer is the answer of the driver handle, error included. So the
//!   route of the front answers as the route of the driver does.
//! - The driver records each answer in the applied set of the file before
//!   the DONE write. A DONE write that a crash loses then applies nothing
//!   again: the next drain answers the stored outcome.
//! - The op and its record are two commits on the driver. A crash between
//!   them can apply the op again at the next drain.
//! - A front that waits past [`DEADLINE`] withdraws its row and answers
//!   `503`. A withdrawn row never applies. The driver claims a row before
//!   it applies it, and a withdraw leaves a claimed row. The front then
//!   waits one more [`DEADLINE`] for the answer of the driver.
//! - A fresh reader for each call reads the file at that path now. So a
//!   read after a restore sees the restored file, never the old inode.
//!
//! # Forwarded writes
//!
//! The first writes of a front each have an op and an answer of their own.
//! These are a start, a signal, a cancel, an update and the dead-letter
//! calls. Every later write takes one generic op, [`FrontOp::Write`], with one generic
//! answer, [`FrontAnswer::Wrote`]. The op holds a [`FrontWrite`], a typed
//! enum with one variant for each write. Each variant implements
//! [`Forward`]:
//!
//! - [`Forward::apply`] is the one copy of the write. A driver handle calls
//!   it in [`HarvestSqlite::forward`]. The driver of the file calls it for
//!   the op of a front. So the validation, the errors and the effect are
//!   those of the driver. The route writes its audit row from that answer
//!   in each process, so the rows match too.
//! - The op lists the JSON pointers of its payload fields in `erase`. The
//!   answer lists those of its output. An erasure tombstones each listed
//!   field, so it needs no table of write kinds, also for the row of a
//!   newer build.
//! - The op passes the claim and the withdraw of every front row. The
//!   driver records its answer in the applied set, so a lost DONE write
//!   never applies it twice.
//! - A write with [`Forward::READ`] only reads, such as a read of the
//!   circuit breakers in the memory of the driver. The driver answers it
//!   as a query, off the serial drain, and records no applied row.
//! - A driver of an older build does not know a new write kind. Its drain
//!   answers at once with a `503` that names the op and the kind, such as
//!   `write:put_completion_trigger`. So the front never waits for its
//!   deadline.
//! - A new write adds one variant and one [`Forward`] impl. It adds no op,
//!   no answer and no branch in [`apply`]. The row holds the fields of the
//!   write, the kind, the pointers and the tag, so it stays small.
//!
//! One variant of [`FrontOp`] for each write would repeat the dispatch, the
//! erasure, the absent answer and the run of the answer for each write.
//! Those copies drift apart.

use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_harvest::completion_callback::DeliveryRedriveOutcome;
use autumn_harvest::completion_trigger::{CompletionTrigger, CompletionTriggerView};
use autumn_harvest::dlq_model::{BulkDlqFilter, BulkDlqResult, RedriveFilter, RedriveResult};
use autumn_harvest::error::HarvestResult;
use autumn_harvest::info::SchemaViolation;
use autumn_harvest::quota::QuotaResource;
use autumn_harvest::types::ExternalActivityToken;
use autumn_harvest::{ExecutionId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    Admission, AdmittedUpdate, DeadLetterSelection, FieldVisit, InboxField, InboxOutcome,
    SignalDelivery, SignalWithStartOutcome, SqliteError, StartOptions, StartOutcome,
    UpdateWithStartOutcome, erase_field, visit_fields, visit_listed,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::driver::{
    Admitted, Command, RoutedSignal, RoutedUpdate, SignalWithStartParams, Started, StopAck,
    UpdateWithStartParams,
};
use super::forwarded;
use super::handle::{ByKeySignal, HarvestSqlite, HarvestSqliteError};
use super::inbox::Inbox;

/// The inbox key of the control file. A fleet key name holds a colon, so
/// no fleet file shares it.
///
/// Each volume has its own control file, but each host drains the shared
/// control database. So a control file with a file path takes the key of
/// [`control_key_of`]. A driver also drains this key, for the rows of a
/// process that runs an older build.
pub const CONTROL_KEY: &str = "control";

/// The inbox key of the control file at `path`: `control/` and the volume
/// id of that file.
///
/// The id lives in the file `<path>.inbox-key` beside the control file,
/// at its canonical path. So two paths of one file share the id.
/// The first process of the volume writes it. Each later process of that
/// volume reads the same id. Another volume writes its own id, so no host
/// applies a row of the control file of another host.
///
/// # Errors
///
/// Returns a message when the file cannot be read or written.
pub fn control_key_of(path: &std::path::Path) -> Result<String, String> {
    let path = canonical_file(path);
    let mut name = path.as_os_str().to_owned();
    name.push(".inbox-key");
    let key_file = std::path::PathBuf::from(name);
    let read = |file: &std::path::Path| {
        std::fs::read_to_string(file)
            .map(|text| text.trim().to_owned())
            .map_err(|error| format!("cannot read {}: {error}", file.display()))
    };
    if key_file.exists() {
        return read(&key_file);
    }
    let key = format!("{CONTROL_KEY}/{}", uuid::Uuid::new_v4());
    let mut staged = key_file.as_os_str().to_owned();
    staged.push(format!(".{}", uuid::Uuid::new_v4()));
    let staged = std::path::PathBuf::from(staged);
    std::fs::write(&staged, &key)
        .map_err(|error| format!("cannot write {}: {error}", staged.display()))?;
    // A hard link never replaces a file. So when two processes start at
    // once, the first link wins, and both read its id.
    let linked = std::fs::hard_link(&staged, &key_file);
    let _ = std::fs::remove_file(&staged);
    match linked {
        Ok(()) => Ok(key),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => read(&key_file),
        Err(error) => Err(format!("cannot write {}: {error}", key_file.display())),
    }
}

/// The canonical path of `path`, as the writer lock reads it. Two paths of
/// one file then name one key file. A file that does not exist yet
/// resolves through its directory. A path that does not resolve stays as
/// it is.
fn canonical_file(path: &std::path::Path) -> std::path::PathBuf {
    if let Ok(canonical) = std::fs::canonicalize(path) {
        return canonical;
    }
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => {
            let parent = if parent.as_os_str().is_empty() {
                std::path::Path::new(".")
            } else {
                parent
            };
            std::fs::canonicalize(parent).map_or_else(|_| path.to_path_buf(), |dir| dir.join(name))
        }
        _ => path.to_path_buf(),
    }
}

/// How long a front waits for the answer of the driver.
const DEADLINE: Duration = Duration::from_secs(10);

/// How often a front reads the inbox for its answer with no wake. Each
/// commit on the control database wakes the front before that.
const POLL: Duration = Duration::from_millis(250);

/// The seconds of the `Retry-After` header of a front that timed out.
pub const RETRY_AFTER_SECS: u64 = 1;

/// How a front start runs on the driver.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StartMode {
    /// `HarvestSqlite::start_with_state`.
    Start,
    /// `HarvestSqlite::admit_with_state`.
    Admit,
    /// `HarvestSqlite::start_once`.
    Once,
}

/// The fields of [`StartOptions`] on the wire.
///
/// Each conversion names every field of its source. So a new start option
/// does not compile until it crosses the wire, and a front start never
/// drops an option.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireStartOptions {
    workflow_id: Option<String>,
    reuse_policy: WorkflowIdReusePolicy,
    memo: Option<Value>,
    search_attributes: serde_json::Map<String, Value>,
    tenant: Option<String>,
    completion_callbacks: Option<Value>,
    context_headers: Option<std::collections::HashMap<String, String>>,
    /// A row of an older build has no queue. It reads as `None`, which is
    /// the queue that the older build started.
    #[serde(default)]
    queue: Option<String>,
    /// A row of an older build has no source. It reads as `None`, which
    /// stores no source, as the older build did.
    #[serde(default)]
    start_source: Option<autumn_harvest::StartSource>,
    /// A row of an older build has no reference. It reads as `None`, which
    /// stores no reference, as the older build did.
    #[serde(default)]
    start_source_ref: Option<String>,
    /// A row of an older build has no key. It reads as `None`, which is
    /// the keyless start that the older build ran.
    #[serde(default)]
    idempotency_key: Option<String>,
    /// A row of an older build has no flag. It reads as `false`, which
    /// sheds no start, as the older build did.
    #[serde(default)]
    load_shed: bool,
    /// A row of an older build has no priority. It reads as `None`, the
    /// default priority that the older build ran.
    #[serde(default)]
    priority: Option<autumn_harvest::types::Priority>,
    /// A row of an older build has no key. It reads as `None`, so the run
    /// reads its quota key, as the older build did.
    #[serde(default)]
    fairness_key: Option<String>,
}

impl From<StartOptions> for WireStartOptions {
    fn from(options: StartOptions) -> Self {
        let StartOptions {
            workflow_id,
            reuse_policy,
            memo,
            search_attributes,
            tenant,
            completion_callbacks,
            context_headers,
            queue,
            start_source,
            start_source_ref,
            idempotency_key,
            load_shed,
            priority,
            fairness_key,
        } = options;
        Self {
            workflow_id,
            reuse_policy,
            memo,
            search_attributes,
            tenant,
            completion_callbacks,
            context_headers,
            queue,
            start_source,
            start_source_ref,
            idempotency_key,
            load_shed,
            priority,
            fairness_key,
        }
    }
}

impl From<WireStartOptions> for StartOptions {
    fn from(wire: WireStartOptions) -> Self {
        let WireStartOptions {
            workflow_id,
            reuse_policy,
            memo,
            search_attributes,
            tenant,
            completion_callbacks,
            context_headers,
            queue,
            start_source,
            start_source_ref,
            idempotency_key,
            load_shed,
            priority,
            fairness_key,
        } = wire;
        Self {
            workflow_id,
            reuse_policy,
            memo,
            search_attributes,
            tenant,
            completion_callbacks,
            context_headers,
            queue,
            start_source,
            start_source_ref,
            idempotency_key,
            load_shed,
            priority,
            fairness_key,
        }
    }
}

/// The two bulk calls on the dead letters of a file.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeadLetterBulk {
    /// `SqliteRuntime::bulk_replay_dead_letters`.
    Replay,
    /// `SqliteRuntime::bulk_discard_dead_letters`.
    Discard,
}

/// The fields of [`DeadLetterSelection`] on the wire.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireSelection {
    filter: BulkDlqFilter,
    dead_letter_id: Option<uuid::Uuid>,
    task_type: Option<String>,
}

impl From<DeadLetterSelection> for WireSelection {
    fn from(selection: DeadLetterSelection) -> Self {
        let DeadLetterSelection {
            filter,
            dead_letter_id,
            task_type,
        } = selection;
        Self {
            filter,
            dead_letter_id,
            task_type,
        }
    }
}

impl From<WireSelection> for DeadLetterSelection {
    fn from(wire: WireSelection) -> Self {
        let WireSelection {
            filter,
            dead_letter_id,
            task_type,
        } = wire;
        Self {
            filter,
            dead_letter_id,
            task_type,
        }
    }
}

/// A write that a front sends to the driver of its file.
///
/// The module doc explains the design. Each impl is the one copy of its
/// write: the driver handle runs it, and the driver of the file runs it for
/// a front.
pub trait Forward: Serialize + DeserializeOwned + Into<FrontWrite> + Send + 'static {
    /// The answer of the driver.
    type Output: Serialize + DeserializeOwned + Send + 'static;

    /// Whether the write can create the file of its run, as a start can.
    const CREATES_FILE: bool = false;

    /// Whether the write only reads. A read changes no file, so the driver
    /// records no applied row for it, as for a query.
    const READ: bool = false;

    /// The JSON pointers of the payload fields of the op, from its root.
    const PAYLOAD: &'static [&'static str] = &[];

    /// The JSON pointers of the payload fields of the answer, from its
    /// root.
    const OUTPUT_PAYLOAD: &'static [&'static str] = &[];

    /// Whether no erasure of one run finds the row. The write can name many
    /// runs, as a batch does, or hold a payload of no run, as a schedule
    /// does. The front removes the row of such a write once it holds the
    /// answer, as it does for a read.
    const MANY_RUNS: bool = false;

    /// The JSON pointers of the payload fields of this op, from its root.
    /// The default is [`Self::PAYLOAD`]. A write with a list of payloads
    /// names one pointer for each item.
    fn payload(&self) -> Vec<String> {
        pointers(Self::PAYLOAD)
    }

    /// The run that the write names before its answer, if any.
    fn exec(&self) -> Option<ExecutionId> {
        None
    }

    /// What finds the run of the write after a refusal. The default is the
    /// run that the write names. The driver reads it before the apply,
    /// because the apply takes the write.
    fn reach(&self) -> Reach {
        Reach::Run(self.exec())
    }

    /// The run that `output` names, if any. An erasure of that run finds
    /// the inbox row.
    fn output_exec(_output: &Self::Output) -> Option<ExecutionId> {
        None
    }

    /// The answer of the write in a file that does not exist.
    ///
    /// # Errors
    ///
    /// The default refuses: the run of the write is unknown, or the file
    /// is missing.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Err(self.exec().map_or_else(
            || HarvestSqliteError::Remote {
                status: 503,
                message: "the file of the write is missing".to_owned(),
            },
            |exec| HarvestSqliteError::Sqlite(SqliteError::ExecutionNotFound(exec)),
        ))
    }

    /// Run the write on the driver handle `file`.
    fn apply(
        self,
        file: &HarvestSqlite,
    ) -> impl Future<Output = Result<Self::Output, HarvestSqliteError>> + Send;
}

/// What finds the run of a refused write on the driver.
///
/// A refused write can still leave its payload in the inbox row. The row
/// must name the run that the write reached, so an erasure of the run
/// tombstones the payload. Some writes name no run before their answer.
/// The driver then finds the run by the key or the token of the write.
#[derive(Debug, Clone)]
pub enum Reach {
    /// The run that the write names, if any.
    Run(Option<ExecutionId>),
    /// The newest run of the key `(workflow_name, workflow_id)`.
    Key {
        workflow_name: String,
        workflow_id: String,
    },
    /// The run of an external token.
    Token(ExternalActivityToken),
}

impl Reach {
    /// The run that a refused write reached, as the file `file` holds it
    /// after the refusal. A failed read names no run.
    async fn resolve(self, file: &HarvestSqlite) -> Option<ExecutionId> {
        let found = match self {
            Self::Run(exec) => return exec,
            Self::Key {
                workflow_name,
                workflow_id,
            } => {
                file.run(move |runtime| runtime.newest_run_of_key(&workflow_name, &workflow_id))
                    .await
            }
            Self::Token(token) => {
                file.run(move |runtime| forwarded::token_exec(runtime, token))
                    .await
            }
        };
        found.ok().and_then(Result::ok).flatten()
    }
}

/// The generic answer of the write `W`: its output, or its refusal.
/// `exec` is the run that the write names before its answer. `refused`
/// is the run that a refusal reached.
fn wrote<W: Forward>(
    exec: Option<ExecutionId>,
    result: Result<W::Output, HarvestSqliteError>,
    refused: Option<ExecutionId>,
) -> FrontAnswer {
    let output = match result {
        Ok(output) => output,
        Err(error) => return FrontAnswer::refused(WireError::of(error), refused),
    };
    match serde_json::to_value(&output) {
        Ok(value) => FrontAnswer::Wrote {
            exec: W::output_exec(&output).or(exec),
            output: value,
            erase: pointers(W::OUTPUT_PAYLOAD),
        },
        Err(error) => FrontAnswer::Refused(WireError::Status {
            status: 500,
            message: format!("the answer of a front write has no JSON form: {error}"),
            refusal: None,
        }),
    }
}

/// Run the write `write` on the driver handle `file`, and return its
/// answer. A refusal names the run that the write reached.
///
/// The apply and the read of the run go on the heap. Each write has a
/// future of its own size, and the drain holds the largest one.
async fn applied<W: Forward>(write: W, file: &HarvestSqlite) -> FrontAnswer {
    let (exec, reach) = (write.exec(), write.reach());
    match Box::pin(write.apply(file)).await {
        Ok(output) => wrote::<W>(exec, Ok(output), None),
        Err(error) => {
            let refused = Box::pin(reach.resolve(file)).await;
            wrote::<W>(exec, Err(error), refused)
        }
    }
}

/// The owned form of the JSON pointers `listed`.
fn pointers(listed: &[&str]) -> Vec<String> {
    listed.iter().map(|pointer| (*pointer).to_owned()).collect()
}

/// Declare [`FrontWrite`], with one variant for each [`Forward`] type, and
/// its dispatch.
macro_rules! front_writes {
    ($($(#[$doc:meta])* $variant:ident($write:ty)),+ $(,)?) => {
        /// The writes that a front sends with [`FrontOp::Write`].
        ///
        /// The tag is `kind`. A kind that the driver does not know gets a
        /// `503` that names it.
        #[derive(Debug, Clone, Serialize, Deserialize)]
        #[serde(tag = "kind", rename_all = "snake_case")]
        pub enum FrontWrite {
            $($(#[$doc])* $variant($write)),+
        }

        $(impl From<$write> for FrontWrite {
            fn from(write: $write) -> Self {
                Self::$variant(write)
            }
        })+

        impl FrontWrite {
            /// The run that the write names before its answer.
            fn exec(&self) -> Option<ExecutionId> {
                match self {
                    $(Self::$variant(write) => write.exec()),+
                }
            }

            /// Whether the write can create the file of its run.
            const fn creates_file(&self) -> bool {
                match self {
                    $(Self::$variant(_) => <$write as Forward>::CREATES_FILE),+
                }
            }

            /// Whether the write only reads.
            const fn is_read(&self) -> bool {
                match self {
                    $(Self::$variant(_) => <$write as Forward>::READ),+
                }
            }

            /// Whether the write can name many runs.
            const fn many_runs(&self) -> bool {
                match self {
                    $(Self::$variant(_) => <$write as Forward>::MANY_RUNS),+
                }
            }

            /// The answer of the write in a file that does not exist.
            fn absent(&self) -> FrontAnswer {
                match self {
                    $(Self::$variant(write) => {
                        wrote::<$write>(write.exec(), write.absent(), None)
                    }),+
                }
            }

            /// Run the write on the driver handle `file`. A refusal names
            /// the run that the write reached.
            async fn apply(self, file: &HarvestSqlite) -> FrontAnswer {
                match self {
                    $(Self::$variant(write) => applied(write, file).await),+
                }
            }
        }
    };
}

front_writes! {
    /// The read of a committed start key, before the checks of a start.
    ReplayStart(forwarded::ReplayStart),
    /// `POST /workflows/{workflow_name}/signal-with-start`, the webhook
    /// and connector triggers, the compensation route and the agent API.
    SignalWithStart(SignalWithStartParams),
    /// `POST /workflows/{workflow_name}/update-with-start`.
    UpdateWithStart(UpdateWithStartParams),
    /// `POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive`.
    RedriveCompletionDelivery(RedriveCompletionDelivery),
    /// `POST /admin/completion-triggers`.
    PutCompletionTrigger(PutCompletionTrigger),
    /// `POST /admin/completion-triggers`, for each file of a fan-out.
    ReplaceCompletionTrigger(ReplaceCompletionTrigger),
    /// The restore of a fan-out of `POST /admin/completion-triggers` that
    /// failed on a later file.
    RestoreCompletionTrigger(RestoreCompletionTrigger),
    /// `POST /workflows/{id}/pause` and its by-id form.
    PauseWorkflow(forwarded::PauseWorkflow),
    /// `POST /workflows/{id}/resume` and its by-id form.
    ResumeWorkflow(forwarded::ResumeWorkflow),
    /// `POST /workflows/{id}/legal-hold`.
    SetLegalHold(forwarded::SetLegalHold),
    /// `POST /workflows/{id}/legal-hold/release`.
    ReleaseLegalHold(forwarded::ReleaseLegalHold),
    /// `POST /admin/queues/{queue_name}/pause`, for each file.
    PauseQueue(forwarded::PauseQueue),
    /// `POST /admin/queues/{queue_name}/resume`, for each file.
    ResumeQueue(forwarded::ResumeQueue),
    /// `POST /activities/{activity_name}/pause`, for each file.
    PauseActivity(forwarded::PauseActivity),
    /// `POST /activities/{activity_name}/resume`, for each file.
    ResumeActivity(forwarded::ResumeActivity),
    /// `POST /admin/queues/{queue_name}/fairness/{fairness_key}`.
    SetFairnessWeight(forwarded::SetFairnessWeight),
    /// `DELETE /admin/queues/{queue_name}/fairness/{fairness_key}`.
    ClearFairnessWeight(forwarded::ClearFairnessWeight),
    /// `PATCH /tasks/{id}`, for each file.
    SetTaskPriority(forwarded::SetTaskPriority),
    /// `POST /admin/build-routing/policies`, for each file.
    SetBuildPolicy(forwarded::SetBuildPolicy),
    /// `POST /admin/build-routing/ramp`, for each file.
    SetBuildRamp(forwarded::SetBuildRamp),
    /// `DELETE /admin/build-routing/ramp/{queue_name}`, for each file.
    ClearBuildRamp(forwarded::ClearBuildRamp),
    /// The ramp guard clear of one ramp step, for each file.
    AbortBuildRamp(forwarded::AbortBuildRamp),
    /// The ramp guard read of the ramp steps, for each file.
    ReadRampSteps(super::ramp_guard::ReadRampSteps),
    /// A fleet read of one file, for a slot of another host.
    ReadFile(super::owned_reads::ReadFile),
    /// The load shed sampler read of the oldest-pending ages, for each file.
    ReadOldestPendingAges(super::load_shed::ReadOldestPendingAges),
    /// `POST /admin/build-routing/compat`, for each file.
    DeclareBuildCompat(forwarded::DeclareBuildCompat),
    /// `DELETE /admin/build-routing/compat/{build_id}/{compat_with}`, for
    /// each file.
    RevokeBuildCompat(forwarded::RevokeBuildCompat),
    /// `POST /workflows/{id}/activities/{activity_exec_id}/retry-now`.
    RetryActivityNow(forwarded::RetryActivityNow),
    /// `POST /workflows/{id}/activities/{activity_exec_id}/fail-now`.
    FailActivityNow(forwarded::FailActivityNow),
    /// `POST /activities/external/{token}/complete` and `/fail`.
    SettleExternal(forwarded::SettleExternal),
    /// `POST /activities/external/{token}/heartbeat`.
    BeatExternal(forwarded::BeatExternal),
    /// `POST /admin/start-throttle/{workflow_name}/override`.
    SetThrottleOverride(forwarded::SetThrottleOverride),
    /// `DELETE /admin/start-throttle/{workflow_name}/override`.
    ClearThrottleOverride(forwarded::ClearThrottleOverride),
    /// `POST /admin/rate-limits/{key}`.
    SetRateLimit(forwarded::SetRateLimit),
    /// `POST /admin/rate-limits/{activity_name}/override`.
    SetRateLimitOverride(forwarded::SetRateLimitOverride),
    /// `DELETE /admin/rate-limits/{activity_name}/override`.
    ClearRateLimitOverride(forwarded::ClearRateLimitOverride),
    /// `GET /admin/circuits` and `GET /admin/circuits/{activity_name}`.
    ReadCircuits(forwarded::ReadCircuits),
    /// `POST /admin/circuits/{activity_name}/force-open` and `/force-close`.
    ForceCircuit(forwarded::ForceCircuit),
    /// `POST /admin/gates`.
    CreateGate(forwarded::CreateGate),
    /// `DELETE /admin/gates/{id}`.
    LiftGate(forwarded::LiftGate),
    /// The schedule queue of a completion trigger target, in the default
    /// slot file of another host.
    ScheduleQueue(forwarded::ScheduleQueue),
    /// `POST /calendars`.
    CreateCalendar(forwarded::CreateCalendar),
    /// `PUT /calendars/{name}`.
    ReplaceCalendar(forwarded::ReplaceCalendar),
    /// `DELETE /calendars/{name}`.
    DeleteCalendar(forwarded::DeleteCalendar),
    /// The check of `PUT /calendars/{name}` on each file.
    LacksCalendar(forwarded::LacksCalendar),
    /// The lookup of `POST /dead-letters/{id}/replay` on each file.
    HoldsDeadLetter(super::dead_letters::HoldsDeadLetter),
    /// The count of a bulk dead-letter call on each file.
    CountBulkMatches(super::dead_letters::CountBulkMatches),
    /// The count of `POST /dlq/redrive` on each file.
    CountRedriveMatches(super::dead_letters::CountRedriveMatches),
    /// One batch of a run-defaults job on one file.
    TypeDefaultsBatch(super::type_defaults::TypeDefaultsBatch),
    /// `POST /workflows/batch_reset`.
    BatchReset(super::batch::BatchReset),
    /// `POST /workflows/batch_start`, or one slot group of it.
    BatchStart(super::batch::BatchStart),
    /// The checks of a slot-mode batch start on the control file.
    BatchStartRejections(super::batch::BatchStartRejections),
    /// `POST /batch-operations`, or its copy for one slot file.
    SubmitBatchJob(super::batch::SubmitBatchJob),
    /// The check of a retry of a slot-mode batch job on the control file.
    BatchJobMatches(super::batch::BatchJobMatches),
    /// The slots that took a slot-mode batch job, on the control file.
    TakeBatchShards(super::batch::TakeBatchShards),
    /// The slot-mode batch jobs that still wait for a slot, on the control
    /// file.
    AwaitingBatchJobs(super::batch::AwaitingBatchJobs),
    /// `GET /batch-operations/{id}`, for each file of the fleet.
    ReadBatchJob(super::batch::ReadBatchJob),
    /// `GET /batch-operations`, for each file of the fleet.
    ListBatchJobs(super::batch::ListBatchJobs),
    /// The dry run of `POST /batch-operations`, for each file of the fleet.
    PreviewBatchTargets(super::batch::PreviewBatchTargets),
    /// The canary runs of one slot file, for `GET /admin/canary`.
    ReadCanaryRuns(super::canary::ReadCanaryRuns),
    /// `POST /workflows/{id}/reset`, its dry run and a DAG run retry.
    ResetRun(super::reset::ResetRun),
    /// `POST /workflows/{id}/fork`.
    ForkRun(super::fork_rerun::ForkRun),
    /// `POST /workflows/{id}/rerun`.
    RerunRun(super::fork_rerun::RerunRun),
    /// `PATCH /dags/{dag_name}`, the override fields.
    DagOverride(super::dags::DagOverride),
    /// `PATCH /dags/{dag_name}`, the `paused` field.
    SetDagPaused(super::dags::SetDagPaused),
    /// `POST /dags/{dag_name}/trigger` and the MCP `start_{dag}` tool.
    TriggerDag(super::dags::TriggerDag),
    /// `PATCH /workflows/{id}/triage`.
    AnnotateWorkflow(super::triage::AnnotateWorkflow),
    /// `POST /workflows/{id}/erase-payloads`.
    EraseWorkflow(super::triage::EraseWorkflow),
    /// The erasure of one trigger target key in the file of its slot.
    EraseTriggerTarget(super::erase_fleet::EraseTriggerTarget),
    /// The erasure of one child in the file of its slot.
    EraseCrossSlotChild(super::erase_fleet::EraseCrossSlotChild),
    /// The scrub of the relay copy of a child spec, in the file of the parent.
    ScrubCrossSlotChildSpec(super::erase_fleet::ScrubCrossSlotChildSpec),
    /// `GET /admin/schedules/decisions`, for each file of the fleet.
    ReadScheduleDecisions(super::schedule_history::ReadScheduleDecisions),
    /// The routing read of the build policies, for each file.
    ReadBuildPolicies(super::build_routing::ReadBuildPolicies),
    /// The compat read of the build pairs, for each file.
    ReadBuildCompat(super::build_routing::ReadBuildCompat),
    /// The reachability read of each build, for each file.
    ReadBuildReachability(super::build_routing::ReadBuildReachability),
    /// The retired-ramp check of a keyed ramp, for each file.
    ReadRampRetired(super::build_routing::ReadRampRetired),
    /// `GET /workflows/summaries`, for each file of the fleet.
    ReadSummaries(super::reads::ReadSummaries),
    /// `GET /admin/queues/scaling`, for each file of the fleet.
    ReadQueueCounts(super::queues::ReadQueueCounts),
    /// `GET /admin/debounce`, for each file of the fleet.
    ReadHeldDebounces(super::admission::ReadAdmission<super::admission::HeldDebounces>),
    /// `GET /batches/pending`, for each file of the fleet.
    ReadHeldBatches(super::admission::ReadAdmission<super::admission::HeldBatches>),
    /// `GET /admin/start-throttle`, for each file of the fleet.
    ReadThrottleBacklogs(super::admission::ReadAdmission<super::admission::ThrottleBacklogs>),
    /// `GET /admin/concurrency`, for each file of the fleet.
    ReadConcurrencyUsages(super::admission::ReadAdmission<super::admission::ConcurrencyUsages>),
    /// `GET /admin/quotas`, for each file of the fleet.
    ReadQuotaUsages(super::admission::ReadAdmission<super::admission::QuotaUsages>),
    /// `GET /workflows/count`, for each file of the fleet.
    ReadCounts(super::reads::ReadCounts),
    /// `GET /admin/queues/paused`, for each file of the fleet.
    ReadPausedQueues(super::pause::ReadPausedQueues),
    /// `GET /dead-letters`, for each file of the fleet.
    ReadDeadLetters(super::dead_letters::ReadDeadLetters),
    /// One level of a lineage read, in each file of the fleet.
    ReadLineageLevel(super::lineage_reads::ReadLineageLevel),
    /// The probe of the unexpanded leaves of a tree read, in each file.
    ProbeLineage(super::lineage_reads::ProbeLineage),
    /// The parents of one file with a child that retention demoted into a
    /// summary row.
    ProbeSummaryChildren(super::lineage_reads::ProbeSummaryChildren),
    /// One more window of the relay rows of a children page, in one file.
    ReadPendingStarts(super::lineage_reads::ReadPendingStarts),
    /// The runs that one file holds of the unlisted relay children of a
    /// tree level.
    ProbeExecutions(super::lineage_reads::ProbeExecutions),
    /// The runs that one file holds of the unlisted relay children of a
    /// children page.
    ReadHeldChildren(super::lineage_reads::ReadHeldChildren),
    /// `POST /admin/schedules/workflow`.
    CreateSchedule(super::ops::CreateSchedule),
    /// `PATCH /admin/schedules/{id}`.
    PatchSchedule(super::ops::PatchSchedule),
    /// `POST /admin/schedules/{id}/pause` and `/resume`.
    SetSchedulePaused(super::ops::SetSchedulePaused),
    /// `DELETE /admin/schedules/{id}`.
    DeleteSchedule(super::ops::DeleteSchedule),
    /// `POST /admin/schedules/{id}/trigger`.
    TriggerSchedule(super::ops::TriggerSchedule),
    /// `POST /admin/schedules/{id}/backfill`.
    BackfillSchedule(super::schedule_backfill::BackfillSchedule),
    /// `POST /admin/retention/run-now`.
    RetentionRunNow(super::ops::RetentionRunNow),
}

impl Forward for SignalWithStartParams {
    type Output = Started<SignalWithStartOutcome>;
    const CREATES_FILE: bool = true;
    const PAYLOAD: &'static [&'static str] = &["/write/input", "/write/signal_payload"];

    fn reach(&self) -> Reach {
        Reach::Key {
            workflow_name: self.workflow_name.clone(),
            workflow_id: self.workflow_id.clone(),
        }
    }

    fn output_exec(output: &Self::Output) -> Option<ExecutionId> {
        Some(output.outcome.exec_id)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        HarvestSqlite::lift(
            file.call(|reply| Command::SignalWithStart {
                request: self,
                reply,
            })
            .await?,
        )
    }
}

impl Forward for UpdateWithStartParams {
    type Output = UpdateWithStartOutcome;
    const CREATES_FILE: bool = true;
    const PAYLOAD: &'static [&'static str] = &["/write/input", "/write/update_input"];
    const OUTPUT_PAYLOAD: &'static [&'static str] = &["/output/result/Ok"];

    fn reach(&self) -> Reach {
        Reach::Key {
            workflow_name: self.workflow_name.clone(),
            workflow_id: self.workflow_id.clone(),
        }
    }

    fn output_exec(output: &Self::Output) -> Option<ExecutionId> {
        Some(output.exec_id)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        HarvestSqlite::lift(
            file.call(|reply| Command::UpdateWithStart {
                request: self,
                reply,
            })
            .await?,
        )
    }
}

/// The redrive of the failed completion delivery `delivery` of the run
/// `exec`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedriveCompletionDelivery {
    pub exec: ExecutionId,
    pub delivery: uuid::Uuid,
}

/// The outcome of a [`RedriveCompletionDelivery`] on the wire.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum WireRedrive {
    Redriven,
    NotFound,
    NotFailed { current_state: String },
}

impl From<DeliveryRedriveOutcome> for WireRedrive {
    fn from(outcome: DeliveryRedriveOutcome) -> Self {
        match outcome {
            DeliveryRedriveOutcome::Redriven => Self::Redriven,
            DeliveryRedriveOutcome::NotFound => Self::NotFound,
            DeliveryRedriveOutcome::NotFailed { current_state } => {
                Self::NotFailed { current_state }
            }
        }
    }
}

impl From<WireRedrive> for DeliveryRedriveOutcome {
    fn from(wire: WireRedrive) -> Self {
        match wire {
            WireRedrive::Redriven => Self::Redriven,
            WireRedrive::NotFound => Self::NotFound,
            WireRedrive::NotFailed { current_state } => Self::NotFailed { current_state },
        }
    }
}

impl Forward for RedriveCompletionDelivery {
    type Output = WireRedrive;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    /// A file that does not exist holds no delivery.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(WireRedrive::NotFound)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { exec, delivery } = self;
        file.run(move |runtime| runtime.redrive_completion_delivery(exec, delivery))
            .await?
            .map(WireRedrive::from)
            .map_err(HarvestSqliteError::from)
    }
}

/// The upsert of a runtime completion trigger.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PutCompletionTrigger {
    pub trigger: CompletionTrigger,
}

impl Forward for PutCompletionTrigger {
    type Output = CompletionTriggerView;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { trigger } = self;
        file.run(move |runtime| runtime.put_completion_trigger(&trigger))
            .await?
            .map_err(HarvestSqliteError::Sqlite)
    }
}

/// The replace of a runtime completion trigger in one file of a fan-out.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplaceCompletionTrigger {
    pub trigger: CompletionTrigger,
}

/// The answer of a [`ReplaceCompletionTrigger`]: the stored row, and the
/// row that the write replaced. `None` is a new row.
///
/// `not_durable` is the reason when the write committed but did not reach
/// the replica (`ship_before_ack`). The fan-out then undoes it too.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplacedTrigger {
    pub stored: CompletionTriggerView,
    pub prior: Option<CompletionTriggerView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_durable: Option<String>,
}

impl Forward for ReplaceCompletionTrigger {
    type Output = ReplacedTrigger;
    // A run that lands in a new slot file later must fire the trigger, as a
    // hold must hold it there.
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { trigger } = self;
        let (replaced, durable) = file
            .run_keeping(move |runtime| runtime.replace_completion_trigger(&trigger))
            .await?;
        let (stored, prior) = replaced.map_err(HarvestSqliteError::Sqlite)?;
        Ok(ReplacedTrigger {
            stored,
            prior,
            not_durable: durable.err().map(|error| match error {
                HarvestSqliteError::NotDurable { reason, .. } => reason,
                other => other.to_string(),
            }),
        })
    }
}

/// Put back the trigger `id` of one file as `prior` held it. `None`
/// deletes the route row that the failed fan-out added.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestoreCompletionTrigger {
    pub id: uuid::Uuid,
    pub prior: Option<CompletionTriggerView>,
}

impl Forward for RestoreCompletionTrigger {
    type Output = ();

    // A missing file holds no row, so it has nothing to restore.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { id, prior } = self;
        file.run(move |runtime| runtime.restore_completion_trigger(id, prior.as_ref()))
            .await?
            .map_err(HarvestSqliteError::Sqlite)
    }
}

/// The name of the front op `op` in its JSON form, as a refusal names it.
/// A generic write adds its kind, such as `write:put_completion_trigger`.
pub fn op_name(op: &Value) -> Option<String> {
    let front = op.get("front")?.as_str()?;
    match op.pointer("/write/kind").and_then(Value::as_str) {
        Some(kind) if front == "write" => Some(format!("{front}:{kind}")),
        _ => Some(front.to_owned()),
    }
}

/// One write of a front, as an inbox row holds it.
///
/// The tag is `front`, not `op`. So a row of a front never parses as a
/// relay op, and a relay row never parses as a front op.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "front", rename_all = "snake_case")]
pub enum FrontOp {
    Start {
        workflow_name: String,
        input: Value,
        options: WireStartOptions,
        mode: StartMode,
    },
    Signal {
        exec: ExecutionId,
        name: String,
        payload: Value,
        idempotency_key: Option<String>,
    },
    Cancel {
        exec: ExecutionId,
        reason: String,
    },
    Terminate {
        exec: ExecutionId,
        reason: String,
    },
    Update {
        exec: ExecutionId,
        name: String,
        input: Value,
    },
    ReplayDeadLetter {
        id: uuid::Uuid,
    },
    BulkDeadLetters {
        selection: WireSelection,
        call: DeadLetterBulk,
    },
    RedriveDeadLetters {
        filter: RedriveFilter,
        reason: Option<String>,
    },
    /// A signal to the run of a business key. The driver resolves the key
    /// and delivers the signal in one command.
    SignalByKey {
        workflow_name: String,
        workflow_id: String,
        name: String,
        payload: Value,
        idempotency_key: Option<String>,
    },
    /// A query of the run. It only reads, so it holds no applied row.
    Query {
        exec: ExecutionId,
        name: String,
        args: Value,
    },
    /// The query names of the run. It only reads, as a query does.
    QueryNames {
        exec: ExecutionId,
    },
    /// A generic write. `erase` lists the JSON pointers of its payload
    /// fields, from the root of the op.
    Write {
        write: FrontWrite,
        #[serde(default)]
        erase: Vec<String>,
    },
}

impl FrontOp {
    /// The generic op of the write `write`.
    pub fn write<W: Forward>(write: W) -> Self {
        let erase = write.payload();
        Self::Write {
            write: write.into(),
            erase,
        }
    }

    /// Whether the front removes the row once it holds the answer: a read,
    /// or a write that no erasure of one run finds.
    const fn leaves_no_row(&self) -> bool {
        match self {
            Self::Write { write, .. } => write.is_read() || write.many_runs(),
            other => other.is_read(),
        }
    }

    /// Whether the op can create the file of its run. A start can. Every
    /// other op names a run, which a missing file does not hold.
    pub const fn creates_file(&self) -> bool {
        match self {
            Self::Start { .. } => true,
            Self::Write { write, .. } => write.creates_file(),
            _ => false,
        }
    }

    /// The run that the op names. A start names none before its answer. A
    /// dead-letter op names rows, not one run.
    pub fn exec(&self) -> Option<ExecutionId> {
        match self {
            Self::Signal { exec, .. }
            | Self::Cancel { exec, .. }
            | Self::Terminate { exec, .. }
            | Self::Update { exec, .. }
            | Self::Query { exec, .. }
            | Self::QueryNames { exec } => Some(*exec),
            Self::Write { write, .. } => write.exec(),
            Self::Start { .. }
            | Self::SignalByKey { .. }
            | Self::ReplayDeadLetter { .. }
            | Self::BulkDeadLetters { .. }
            | Self::RedriveDeadLetters { .. } => None,
        }
    }

    /// Whether the op only reads. A read changes no file, so the driver
    /// records no applied row for it, and the front removes its row once
    /// it reads the answer. A second apply of a read only reads again.
    pub const fn is_read(&self) -> bool {
        match self {
            Self::Query { .. } | Self::QueryNames { .. } => true,
            Self::Write { write, .. } => write.is_read(),
            _ => false,
        }
    }

    /// Tombstone each payload field that the JSON form `op` of a front op
    /// holds. Returns how many fields changed.
    ///
    /// A start holds its input, its memo and its search attributes. The
    /// erasure of a run tombstones the same three columns, and clears the
    /// context headers. A signal holds its payload, and an update its
    /// input. The tag, the run, the names and the reasons stay, so the op
    /// still parses. A signal by key holds its payload, and a query its
    /// args. A generic write lists its payload fields in `erase`.
    pub fn erase_json(op: &mut Value) -> usize {
        Self::visit_json(op, &mut erase_field).unwrap_or_default()
    }

    /// Call `visit` on each payload field that the JSON form `op` of a
    /// front op holds, as [`erase_json`](Self::erase_json) reads them.
    /// Returns how many fields `visit` changed.
    ///
    /// The input of a start takes the event rule, as its started event
    /// does. Its memo and its context headers take the column rule. Its
    /// search attributes stay in clear, as the file keeps them.
    ///
    /// # Errors
    ///
    /// Returns the first error of `visit`.
    pub fn visit_json(op: &mut Value, visit: &mut FieldVisit<'_>) -> HarvestResult<usize> {
        match op.get("front").and_then(Value::as_str) {
            Some("start") => {
                let mut changed = visit_fields(op, &["input"], InboxField::Event, visit)?;
                if let Some(options) = op.get_mut("options") {
                    changed += visit_fields(options, &["memo"], InboxField::Column, visit)?;
                    if options["search_attributes"]
                        .as_object()
                        .is_some_and(|attributes| !attributes.is_empty())
                    {
                        changed += visit_fields(
                            options,
                            &["search_attributes"],
                            InboxField::Clear,
                            visit,
                        )?;
                    }
                    changed +=
                        visit_fields(options, &["context_headers"], InboxField::Headers, visit)?;
                }
                Ok(changed)
            }
            Some("signal" | "signal_by_key") => {
                visit_fields(op, &["payload"], InboxField::Event, visit)
            }
            Some("update") => visit_fields(op, &["input"], InboxField::Event, visit),
            Some("query") => visit_fields(op, &["args"], InboxField::Event, visit),
            Some("write") => visit_listed(op, "erase", visit),
            _ => Ok(0),
        }
    }

    /// The answer of the op in a file that does not exist.
    pub fn absent(&self) -> FrontAnswer {
        match self {
            Self::Signal { exec, .. }
            | Self::Cancel { exec, .. }
            | Self::Terminate { exec, .. }
            | Self::Update { exec, .. }
            | Self::Query { exec, .. }
            | Self::QueryNames { exec } => {
                FrontAnswer::Refused(WireError::ExecutionNotFound { exec: *exec })
            }
            Self::Start { .. } => FrontAnswer::Refused(WireError::Status {
                status: 503,
                message: "the file of the start is missing".to_owned(),
                refusal: None,
            }),
            Self::SignalByKey {
                workflow_name,
                workflow_id,
                ..
            } => FrontAnswer::SignalByKey {
                resolved: None,
                delivery: Err(WireError::of(HarvestSqliteError::Sqlite(
                    SqliteError::WorkflowIdNotFound {
                        workflow_name: workflow_name.clone(),
                        workflow_id: workflow_id.clone(),
                    },
                ))),
            },
            Self::ReplayDeadLetter { id } => FrontAnswer::Refused(WireError::of(
                HarvestSqliteError::Sqlite(SqliteError::DeadLetterNotFound(*id)),
            )),
            Self::BulkDeadLetters { selection, .. } => FrontAnswer::DeadLetterBulk {
                result: BulkDlqResult {
                    matched: 0,
                    acted_on: 0,
                    skipped: 0,
                    ids: Vec::new(),
                    dry_run: selection.filter.dry_run,
                    failures: Vec::new(),
                },
            },
            Self::Write { write, .. } => write.absent(),
            Self::RedriveDeadLetters { filter, .. } => FrontAnswer::DeadLetterRedrive {
                result: RedriveResult {
                    matched: 0,
                    redriven: 0,
                    skipped: 0,
                    failed: 0,
                    ids: Vec::new(),
                    dry_run: filter.dry_run,
                    failures: Vec::new(),
                },
            },
        }
    }
}

/// The state that a write left, as the driver reads it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireStarted {
    exec: ExecutionId,
    state: String,
    workflow_id: Option<String>,
}

/// The delivery of a signal by key on the wire.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct WireDelivery {
    exec_id: ExecutionId,
    delivered: bool,
}

/// What the driver answered to a [`FrontOp`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "answer", rename_all = "snake_case")]
pub enum FrontAnswer {
    Started {
        outcome: StartOutcome,
        state: String,
        workflow_id: Option<String>,
    },
    Admitted {
        admission: Admission,
        started: Option<WireStarted>,
    },
    Signal {
        exec: ExecutionId,
        delivered: bool,
    },
    /// The answer of a signal by key: the run that the key resolved to,
    /// and the delivery or its refusal.
    SignalByKey {
        resolved: Option<ExecutionId>,
        delivery: Result<WireDelivery, WireError>,
    },
    Stop {
        exec: ExecutionId,
        state: String,
        reason: String,
        newly: bool,
    },
    Update {
        exec: ExecutionId,
        update: AdmittedUpdate,
    },
    DeadLetterReplayed {
        task_id: uuid::Uuid,
    },
    DeadLetterBulk {
        result: BulkDlqResult,
    },
    DeadLetterRedrive {
        result: RedriveResult,
    },
    /// The answer of a query. The erasure of the run tombstones `result`.
    Query {
        exec: ExecutionId,
        result: Value,
    },
    QueryNames {
        exec: ExecutionId,
        names: Vec<String>,
    },
    /// The answer of a generic write: its output in JSON. `exec` names the
    /// run of the write. `erase` lists the JSON pointers of the payload
    /// fields of the answer, from its root.
    Wrote {
        exec: Option<ExecutionId>,
        output: Value,
        erase: Vec<String>,
    },
    Refused(WireError),
    /// The refusal of a generic write that reached the run `exec`. The
    /// row can hold a payload of that run, so the answer names it.
    WriteRefused {
        exec: ExecutionId,
        error: WireError,
    },
}

impl FrontAnswer {
    /// The answer to a front op whose payload does not open under the
    /// codecs of the driver. The front then gets a refusal, not a wait to
    /// its deadline. The text names no codec message.
    pub fn unopened_op(front: &str) -> Self {
        Self::Refused(WireError::Status {
            status: 500,
            message: format!(
                "the driver of the file cannot open the payload of the front op '{front}' with \
                 its payload codecs; check that each process holds the same codec keys"
            ),
            refusal: None,
        })
    }

    /// The answer to a front op that this build does not know: the op of
    /// a newer front. The newer front then gets a refusal, not a wait to
    /// its deadline.
    pub fn unknown_op(front: &str) -> Self {
        Self::Refused(WireError::Status {
            status: 503,
            message: format!(
                "the driver of the file runs an older build that does not know the front op \
                 '{front}'; retry after the upgrade"
            ),
            refusal: None,
        })
    }

    /// The refusal `error` of a generic write, with the run `exec` that it
    /// reached.
    const fn refused(error: WireError, exec: Option<ExecutionId>) -> Self {
        match exec {
            Some(exec) => Self::WriteRefused { exec, error },
            None => Self::Refused(error),
        }
    }

    /// The run that the answer names: the run that a start created or
    /// returned, or the run that a write reached, refused or not. Another
    /// refusal and a start that a debounce, a batch or a throttle holds
    /// name none.
    pub const fn exec(&self) -> Option<ExecutionId> {
        match self {
            Self::Started { outcome, .. }
            | Self::Admitted {
                admission: Admission::Started(outcome),
                ..
            } => Some(outcome.exec_id),
            Self::Admitted {
                started: Some(started),
                ..
            } => Some(started.exec),
            Self::Signal { exec, .. }
            | Self::Stop { exec, .. }
            | Self::Update { exec, .. }
            | Self::Query { exec, .. }
            | Self::QueryNames { exec, .. }
            | Self::WriteRefused { exec, .. } => Some(*exec),
            // The run that took the signal holds its payload.
            Self::SignalByKey {
                delivery: Ok(delivery),
                ..
            } => Some(delivery.exec_id),
            Self::SignalByKey { resolved, .. } | Self::Wrote { exec: resolved, .. } => *resolved,
            Self::Admitted { .. }
            | Self::DeadLetterReplayed { .. }
            | Self::DeadLetterBulk { .. }
            | Self::DeadLetterRedrive { .. }
            | Self::Refused(_) => None,
        }
    }
}

/// A refusal of the driver on the wire.
///
/// The variants that a route reads by kind keep their fields, so the front
/// route answers their Postgres body. Every other refusal keeps the status
/// and the text of its HTTP form. A refusal with a body of its own also
/// keeps its fields in `refusal`, so the front rebuilds the same error.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "snake_case")]
pub enum WireError {
    AlreadyExists {
        existing_exec_id: ExecutionId,
        existing_state: String,
    },
    ExecutionNotFound {
        exec: ExecutionId,
    },
    WorkflowNotRunning {
        execution_id: ExecutionId,
        state: String,
    },
    InvalidAdmission {
        message: String,
    },
    AdmissionBlocked {
        gate_id: uuid::Uuid,
        reason: String,
    },
    DrivenElsewhere {
        key: String,
    },
    Status {
        status: u16,
        message: String,
        /// The [`Refusal`] of a structured error, as JSON. An older build
        /// skips the field and reads the status and the text. A kind that
        /// this build does not know falls back to them too.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refusal: Option<Value>,
    },
}

/// A schema violation on the wire.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireViolation {
    message: String,
    field_path: Option<String>,
}

impl WireViolation {
    fn all_of(violations: &[SchemaViolation]) -> Vec<Self> {
        violations
            .iter()
            .map(|violation| Self {
                message: violation.message.clone(),
                field_path: violation.field_path.clone(),
            })
            .collect()
    }

    fn into_all(violations: Vec<Self>) -> Vec<SchemaViolation> {
        violations
            .into_iter()
            .map(|violation| SchemaViolation {
                message: violation.message,
                field_path: violation.field_path,
            })
            .collect()
    }
}

/// The fields of a refusal that a route renders with a body, a status or
/// an audit summary of its own.
///
/// Each kind rebuilds the error of the driver, so the response helpers of
/// the front render the body of the driver. An error with only a status
/// and a text needs no kind here.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Refusal {
    /// A write that committed on the owner but did not reach its replica.
    /// The front keeps the `Retry-After` of the owner.
    NotDurable {
        key: String,
        reason: String,
    },
    InvalidInput {
        violations: Vec<WireViolation>,
    },
    InvalidSignal {
        violations: Vec<WireViolation>,
    },
    UpdateInputInvalid {
        execution_id: ExecutionId,
        name: String,
        violations: Vec<WireViolation>,
    },
    QuotaExceeded {
        workflow_name: String,
        key: String,
        resource: QuotaResource,
        limit: u64,
        current: u64,
    },
    LoadShed {
        queue: String,
        oldest_pending_age_secs: u64,
        retry_after_secs: u64,
    },
    UpdateRejected {
        execution_id: ExecutionId,
        name: String,
        reason: String,
    },
    UpdateHandlerNotFound {
        execution_id: ExecutionId,
        name: String,
    },
    UpdateTimedOut {
        execution_id: ExecutionId,
        name: String,
    },
    WorkflowPaused {
        execution_id: ExecutionId,
    },
    UpdateBuildIncompatible {
        execution_id: ExecutionId,
        assigned_build: String,
        worker_build: String,
    },
    DeferrableStart {
        workflow: String,
        feature: String,
    },
    DeadLetterNotFound {
        id: uuid::Uuid,
    },
    DeadLetterRefused {
        text: String,
    },
    StaticCompletionTrigger {
        id: uuid::Uuid,
    },
    ExternalTaskNotFound {
        token: autumn_harvest::types::ExternalActivityToken,
    },
    InvalidGate {
        text: String,
    },
    GateLimitReached {
        limit: usize,
    },
    FairnessCapReached {
        text: String,
    },
    InvalidBatch {
        text: String,
    },
    BatchTooLarge {
        text: String,
    },
    PayloadTooLarge {
        payload: String,
        observed_bytes: u64,
        cap_bytes: u64,
    },
    Rerun {
        text: String,
    },
    InvalidSchedule {
        text: String,
    },
    ScheduleNotFound {
        name: String,
    },
    Unsupported {
        text: String,
    },
    BuildRoutingConflict {
        text: String,
    },
}

/// The features that can defer a start. The error holds a static name.
const DEFERRING_FEATURES: [&str; 3] = ["debounce", "throttle", "batch"];

/// The ingress boundaries of a payload cap. The error holds a static name.
const PAYLOAD_KINDS: [&str; 4] = ["workflow_input", "signal_payload", "memo", "quota_key"];

impl Refusal {
    /// The fields of `error`, or `None` for an error with no body of its
    /// own.
    #[allow(
        clippy::too_many_lines,
        reason = "one flat arm for each refusal that crosses the wire"
    )]
    fn of(error: &HarvestSqliteError) -> Option<Self> {
        let error = match error {
            HarvestSqliteError::InvalidInput(violations) => {
                return Some(Self::InvalidInput {
                    violations: WireViolation::all_of(violations),
                });
            }
            HarvestSqliteError::InvalidSignal(violations) => {
                return Some(Self::InvalidSignal {
                    violations: WireViolation::all_of(violations),
                });
            }
            HarvestSqliteError::NotDurable { key, reason } => {
                return Some(Self::NotDurable {
                    key: key.clone(),
                    reason: reason.clone(),
                });
            }
            HarvestSqliteError::Sqlite(error) => error,
            _ => return None,
        };
        Some(match error {
            SqliteError::UpdateInputInvalid {
                execution_id,
                name,
                violations,
            } => Self::UpdateInputInvalid {
                execution_id: *execution_id,
                name: name.clone(),
                violations: WireViolation::all_of(violations),
            },
            SqliteError::QuotaExceeded {
                workflow_name,
                key,
                resource,
                limit,
                current,
            } => Self::QuotaExceeded {
                workflow_name: workflow_name.clone(),
                key: key.clone(),
                resource: *resource,
                limit: *limit,
                current: *current,
            },
            SqliteError::LoadShed {
                queue,
                oldest_pending_age_secs,
                retry_after_secs,
            } => Self::LoadShed {
                queue: queue.clone(),
                oldest_pending_age_secs: *oldest_pending_age_secs,
                retry_after_secs: *retry_after_secs,
            },
            SqliteError::UpdateRejected {
                execution_id,
                name,
                reason,
            } => Self::UpdateRejected {
                execution_id: *execution_id,
                name: name.clone(),
                reason: reason.clone(),
            },
            SqliteError::UpdateHandlerNotFound { execution_id, name } => {
                Self::UpdateHandlerNotFound {
                    execution_id: *execution_id,
                    name: name.clone(),
                }
            }
            SqliteError::UpdateTimedOut { execution_id, name } => Self::UpdateTimedOut {
                execution_id: *execution_id,
                name: name.clone(),
            },
            SqliteError::WorkflowPaused { execution_id } => Self::WorkflowPaused {
                execution_id: *execution_id,
            },
            SqliteError::UpdateBuildIncompatible {
                execution_id,
                assigned_build,
                worker_build,
            } => Self::UpdateBuildIncompatible {
                execution_id: *execution_id,
                assigned_build: assigned_build.clone(),
                worker_build: worker_build.clone(),
            },
            SqliteError::DeferrableStart { workflow, feature } => Self::DeferrableStart {
                workflow: workflow.clone(),
                feature: (*feature).to_owned(),
            },
            SqliteError::DeadLetterNotFound(id) => Self::DeadLetterNotFound { id: *id },
            SqliteError::DeadLetterRefused(text) => Self::DeadLetterRefused { text: text.clone() },
            SqliteError::StaticCompletionTrigger(id) => Self::StaticCompletionTrigger { id: *id },
            SqliteError::ExternalTaskNotFound(token) => {
                Self::ExternalTaskNotFound { token: *token }
            }
            SqliteError::InvalidGate(text) => Self::InvalidGate { text: text.clone() },
            SqliteError::GateLimitReached { limit } => Self::GateLimitReached { limit: *limit },
            SqliteError::FairnessCapReached(text) => {
                Self::FairnessCapReached { text: text.clone() }
            }
            SqliteError::InvalidBatch(text) => Self::InvalidBatch { text: text.clone() },
            SqliteError::BatchTooLarge(text) => Self::BatchTooLarge { text: text.clone() },
            SqliteError::PayloadTooLarge {
                kind,
                observed_bytes,
                cap_bytes,
            } => Self::PayloadTooLarge {
                payload: (*kind).to_owned(),
                observed_bytes: *observed_bytes,
                cap_bytes: *cap_bytes,
            },
            SqliteError::Rerun(text) => Self::Rerun { text: text.clone() },
            SqliteError::InvalidSchedule(text) => Self::InvalidSchedule { text: text.clone() },
            SqliteError::ScheduleNotFound(name) => Self::ScheduleNotFound { name: name.clone() },
            SqliteError::Unsupported(text) => Self::Unsupported { text: text.clone() },
            SqliteError::BuildRoutingConflict(text) => {
                Self::BuildRoutingConflict { text: text.clone() }
            }
            _ => return None,
        })
    }

    /// The error that the fields rebuild, or `None` for a feature name
    /// that this build does not know.
    #[allow(
        clippy::too_many_lines,
        reason = "one flat arm for each refusal that crosses the wire"
    )]
    fn into_error(self) -> Option<HarvestSqliteError> {
        let error = match self {
            Self::NotDurable { key, reason } => {
                return Some(HarvestSqliteError::NotDurable { key, reason });
            }
            Self::InvalidInput { violations } => {
                return Some(HarvestSqliteError::InvalidInput(WireViolation::into_all(
                    violations,
                )));
            }
            Self::InvalidSignal { violations } => {
                return Some(HarvestSqliteError::InvalidSignal(WireViolation::into_all(
                    violations,
                )));
            }
            Self::UpdateInputInvalid {
                execution_id,
                name,
                violations,
            } => SqliteError::UpdateInputInvalid {
                execution_id,
                name,
                violations: WireViolation::into_all(violations),
            },
            Self::QuotaExceeded {
                workflow_name,
                key,
                resource,
                limit,
                current,
            } => SqliteError::QuotaExceeded {
                workflow_name,
                key,
                resource,
                limit,
                current,
            },
            Self::LoadShed {
                queue,
                oldest_pending_age_secs,
                retry_after_secs,
            } => SqliteError::LoadShed {
                queue,
                oldest_pending_age_secs,
                retry_after_secs,
            },
            Self::UpdateRejected {
                execution_id,
                name,
                reason,
            } => SqliteError::UpdateRejected {
                execution_id,
                name,
                reason,
            },
            Self::UpdateHandlerNotFound { execution_id, name } => {
                SqliteError::UpdateHandlerNotFound { execution_id, name }
            }
            Self::UpdateTimedOut { execution_id, name } => {
                SqliteError::UpdateTimedOut { execution_id, name }
            }
            Self::WorkflowPaused { execution_id } => SqliteError::WorkflowPaused { execution_id },
            Self::UpdateBuildIncompatible {
                execution_id,
                assigned_build,
                worker_build,
            } => SqliteError::UpdateBuildIncompatible {
                execution_id,
                assigned_build,
                worker_build,
            },
            Self::DeferrableStart { workflow, feature } => SqliteError::DeferrableStart {
                workflow,
                feature: DEFERRING_FEATURES
                    .into_iter()
                    .find(|known| *known == feature)?,
            },
            Self::DeadLetterNotFound { id } => SqliteError::DeadLetterNotFound(id),
            Self::DeadLetterRefused { text } => SqliteError::DeadLetterRefused(text),
            Self::StaticCompletionTrigger { id } => SqliteError::StaticCompletionTrigger(id),
            Self::ExternalTaskNotFound { token } => SqliteError::ExternalTaskNotFound(token),
            Self::InvalidGate { text } => SqliteError::InvalidGate(text),
            Self::GateLimitReached { limit } => SqliteError::GateLimitReached { limit },
            Self::FairnessCapReached { text } => SqliteError::FairnessCapReached(text),
            Self::InvalidBatch { text } => SqliteError::InvalidBatch(text),
            Self::BatchTooLarge { text } => SqliteError::BatchTooLarge(text),
            Self::PayloadTooLarge {
                payload,
                observed_bytes,
                cap_bytes,
            } => SqliteError::PayloadTooLarge {
                kind: PAYLOAD_KINDS.into_iter().find(|known| *known == payload)?,
                observed_bytes,
                cap_bytes,
            },
            Self::Rerun { text } => SqliteError::Rerun(text),
            Self::InvalidSchedule { text } => SqliteError::InvalidSchedule(text),
            Self::ScheduleNotFound { name } => SqliteError::ScheduleNotFound(name),
            Self::Unsupported { text } => SqliteError::Unsupported(text),
            Self::BuildRoutingConflict { text } => SqliteError::BuildRoutingConflict(text),
        };
        Some(HarvestSqliteError::Sqlite(error))
    }
}

impl WireError {
    /// The wire form of `error`.
    fn of(error: HarvestSqliteError) -> Self {
        match error {
            HarvestSqliteError::Sqlite(SqliteError::AlreadyExists {
                existing_exec_id,
                existing_state,
            }) => Self::AlreadyExists {
                existing_exec_id,
                existing_state,
            },
            HarvestSqliteError::Sqlite(SqliteError::ExecutionNotFound(exec)) => {
                Self::ExecutionNotFound { exec }
            }
            HarvestSqliteError::Sqlite(SqliteError::WorkflowNotRunning {
                execution_id,
                state,
            }) => Self::WorkflowNotRunning {
                execution_id,
                state,
            },
            HarvestSqliteError::Sqlite(SqliteError::InvalidAdmission(message)) => {
                Self::InvalidAdmission { message }
            }
            HarvestSqliteError::Sqlite(SqliteError::AdmissionBlocked { gate_id, reason }) => {
                Self::AdmissionBlocked { gate_id, reason }
            }
            HarvestSqliteError::DrivenElsewhere { key, .. } => Self::DrivenElsewhere { key },
            other => {
                let message = other.to_string();
                let refusal = Refusal::of(&other).and_then(|refusal| {
                    serde_json::to_value(refusal)
                        .inspect_err(|error| tracing::warn!(%error, "a refusal has no JSON form"))
                        .ok()
                });
                let status = super::api::map_error(other).status().as_u16();
                Self::Status {
                    status,
                    message,
                    refusal,
                }
            }
        }
    }

    /// The error that the front handle returns.
    fn into_error(self) -> HarvestSqliteError {
        match self {
            Self::AlreadyExists {
                existing_exec_id,
                existing_state,
            } => HarvestSqliteError::Sqlite(SqliteError::AlreadyExists {
                existing_exec_id,
                existing_state,
            }),
            Self::ExecutionNotFound { exec } => {
                HarvestSqliteError::Sqlite(SqliteError::ExecutionNotFound(exec))
            }
            Self::WorkflowNotRunning {
                execution_id,
                state,
            } => HarvestSqliteError::Sqlite(SqliteError::WorkflowNotRunning {
                execution_id,
                state,
            }),
            Self::InvalidAdmission { message } => {
                HarvestSqliteError::Sqlite(SqliteError::InvalidAdmission(message))
            }
            Self::AdmissionBlocked { gate_id, reason } => {
                HarvestSqliteError::Sqlite(SqliteError::AdmissionBlocked { gate_id, reason })
            }
            // The driver of the file answered it, so the file moved to
            // another driver. A retry reaches that driver.
            Self::DrivenElsewhere { key } => {
                HarvestSqliteError::DrivenElsewhere { key, retry: true }
            }
            Self::Status {
                status,
                message,
                refusal,
            } => refusal
                .and_then(|refusal| serde_json::from_value::<Refusal>(refusal).ok())
                .and_then(Refusal::into_error)
                .unwrap_or(HarvestSqliteError::Remote { status, message }),
        }
    }
}

/// The front of one file: the inbox and the key of the file.
pub struct Front {
    inbox: Arc<Inbox>,
    /// The inbox key: a fleet key name, or [`CONTROL_KEY`].
    key: String,
    /// The routing slot of the key, so an owner reads the rows of its
    /// slot ranges only.
    routing_slot: i64,
    /// Whether the file belongs to another host. A read then goes to its
    /// owner. Any other front file is on this volume, so a read reads it
    /// here, also when no driver runs it.
    elsewhere: bool,
}

impl std::fmt::Debug for Front {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Front")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl Front {
    /// Mark the file as a file of another host.
    #[must_use]
    pub const fn of_another_host(mut self) -> Self {
        self.elsewhere = true;
        self
    }

    /// Whether the file belongs to another host.
    pub const fn is_of_another_host(&self) -> bool {
        self.elsewhere
    }

    pub const fn new(inbox: Arc<Inbox>, key: String, routing_slot: i64) -> Self {
        Self {
            elsewhere: false,
            inbox,
            key,
            routing_slot,
        }
    }

    /// The inbox key of the file.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Post `op`, and wait for the answer of the driver.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestSqliteError::FrontTimeout`] when no driver takes
    /// the write in time. Returns [`HarvestSqliteError::FrontUnanswered`]
    /// when a driver took it but gave no answer in time. Returns
    /// [`HarvestSqliteError::Remote`] when the inbox fails.
    async fn call(&self, op: FrontOp) -> Result<FrontAnswer, HarvestSqliteError> {
        let id = format!("front:{}", uuid::Uuid::new_v4());
        let answer = self.exchange(&id, &op).await;
        // A read leaves no row once the front holds its answer, and neither
        // does a write of many runs. The prune removes a row that this
        // delete misses.
        if op.leaves_no_row()
            && answer.is_ok()
            && let Err(error) = self.inbox.discard(&id).await
        {
            tracing::warn!(%error, delivery_id = %id, "cannot remove the row of a front read");
        }
        answer
    }

    /// Post `op` as the row `id`, and wait for the answer of the driver.
    async fn exchange(&self, id: &str, op: &FrontOp) -> Result<FrontAnswer, HarvestSqliteError> {
        // The wake comes first, so the DONE write of a fast driver is never
        // lost between a read and a wait.
        let mut wake = self.inbox.wake();
        self.inbox
            .post_front(id, &self.key, self.routing_slot, op)
            .await
            .map_err(inbox_error)?;
        if let Some(answer) = self.wait_answer(id, &mut wake).await? {
            return Ok(answer);
        }
        if self.inbox.withdraw(id).await.map_err(inbox_error)? {
            // No driver claimed the row. A fan-out skips the other slots of
            // this owner, so it waits one deadline for that owner, not one
            // for each slot.
            self.inbox.note_silent(self.routing_slot);
            return Err(HarvestSqliteError::FrontTimeout {
                key: self.key.clone(),
            });
        }
        // The driver marked the row DONE, or claimed it, before the
        // withdraw. A claimed row applies, so its answer follows.
        self.wait_answer(id, &mut wake)
            .await?
            .ok_or_else(|| HarvestSqliteError::FrontUnanswered {
                key: self.key.clone(),
            })
    }

    /// Wait up to [`DEADLINE`] for the answer of the row `id`. Returns
    /// `None` when the row holds no answer at the deadline.
    async fn wait_answer(
        &self,
        id: &str,
        wake: &mut super::control_watch::ControlWake,
    ) -> Result<Option<FrontAnswer>, HarvestSqliteError> {
        let deadline = Instant::now() + DEADLINE;
        loop {
            if let Some(answer) = self.answer(id).await? {
                return Ok(Some(answer));
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            tokio::select! {
                () = tokio::time::sleep(POLL) => {}
                () = wake.changed() => {}
            }
        }
    }

    /// The answer of the row `id` once it is DONE.
    async fn answer(&self, id: &str) -> Result<Option<FrontAnswer>, HarvestSqliteError> {
        match self.inbox.outcome(id).await.map_err(inbox_error)? {
            None => Ok(None),
            Some(InboxOutcome::Front(value)) => serde_json::from_value(value)
                .map(Some)
                .map_err(|error| inbox_error(format!("a front answer: {error}"))),
            Some(other) => Err(inbox_error(format!(
                "the inbox row {id} holds another answer: {other:?}"
            ))),
        }
    }

    pub async fn start(
        &self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
        mode: StartMode,
    ) -> Result<FrontAnswer, HarvestSqliteError> {
        self.call(FrontOp::Start {
            workflow_name: workflow_name.to_owned(),
            input,
            options: options.into(),
            mode,
        })
        .await
    }

    pub async fn started(
        &self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
        mode: StartMode,
    ) -> Result<Started<StartOutcome>, HarvestSqliteError> {
        match self.start(workflow_name, input, options, mode).await? {
            FrontAnswer::Started {
                outcome,
                state,
                workflow_id,
            } => Ok(Started {
                outcome,
                state,
                workflow_id,
            }),
            other => Err(unexpected(&other)),
        }
    }

    pub async fn admitted(
        &self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
    ) -> Result<Admitted, HarvestSqliteError> {
        match self
            .start(workflow_name, input, options, StartMode::Admit)
            .await?
        {
            FrontAnswer::Admitted { admission, started } => Ok(Admitted {
                admission,
                started: started.map(
                    |WireStarted {
                         exec,
                         state,
                         workflow_id,
                     }| Started {
                        outcome: exec,
                        state,
                        workflow_id,
                    },
                ),
            }),
            other => Err(unexpected(&other)),
        }
    }

    pub async fn signal(
        &self,
        exec: ExecutionId,
        name: String,
        payload: Value,
        idempotency_key: Option<String>,
    ) -> Result<RoutedSignal, HarvestSqliteError> {
        let op = FrontOp::Signal {
            exec,
            name,
            payload,
            idempotency_key,
        };
        match self.call(op).await? {
            FrontAnswer::Signal { exec, delivered } => Ok(RoutedSignal { exec, delivered }),
            other => Err(unexpected(&other)),
        }
    }

    pub async fn signal_by_key(
        &self,
        workflow_name: String,
        workflow_id: String,
        name: String,
        payload: Value,
        idempotency_key: Option<String>,
    ) -> Result<ByKeySignal, HarvestSqliteError> {
        let op = FrontOp::SignalByKey {
            workflow_name,
            workflow_id,
            name,
            payload,
            idempotency_key,
        };
        match self.call(op).await? {
            FrontAnswer::SignalByKey { resolved, delivery } => Ok(ByKeySignal {
                resolved,
                delivery: delivery
                    .map(|WireDelivery { exec_id, delivered }| SignalDelivery {
                        exec_id,
                        delivered,
                    })
                    .map_err(WireError::into_error),
            }),
            other => Err(unexpected(&other)),
        }
    }

    pub async fn stop(
        &self,
        exec: ExecutionId,
        reason: String,
        terminate: bool,
    ) -> Result<StopAck, HarvestSqliteError> {
        let op = if terminate {
            FrontOp::Terminate { exec, reason }
        } else {
            FrontOp::Cancel { exec, reason }
        };
        match self.call(op).await? {
            FrontAnswer::Stop {
                exec,
                state,
                reason,
                newly,
            } => Ok(StopAck {
                exec,
                state,
                reason,
                newly,
            }),
            other => Err(unexpected(&other)),
        }
    }

    pub async fn update(
        &self,
        exec: ExecutionId,
        name: String,
        input: Value,
    ) -> Result<RoutedUpdate, HarvestSqliteError> {
        match self.call(FrontOp::Update { exec, name, input }).await? {
            FrontAnswer::Update { exec, update } => Ok(RoutedUpdate { exec, update }),
            other => Err(unexpected(&other)),
        }
    }

    pub async fn replay_dead_letter(
        &self,
        id: uuid::Uuid,
    ) -> Result<uuid::Uuid, HarvestSqliteError> {
        match self.call(FrontOp::ReplayDeadLetter { id }).await? {
            FrontAnswer::DeadLetterReplayed { task_id } => Ok(task_id),
            other => Err(unexpected(&other)),
        }
    }

    pub async fn bulk_dead_letters(
        &self,
        selection: DeadLetterSelection,
        call: DeadLetterBulk,
    ) -> Result<BulkDlqResult, HarvestSqliteError> {
        let op = FrontOp::BulkDeadLetters {
            selection: selection.into(),
            call,
        };
        match self.call(op).await? {
            FrontAnswer::DeadLetterBulk { result } => Ok(result),
            other => Err(unexpected(&other)),
        }
    }

    pub async fn redrive_dead_letters(
        &self,
        filter: RedriveFilter,
        reason: Option<String>,
    ) -> Result<RedriveResult, HarvestSqliteError> {
        match self
            .call(FrontOp::RedriveDeadLetters { filter, reason })
            .await?
        {
            FrontAnswer::DeadLetterRedrive { result } => Ok(result),
            other => Err(unexpected(&other)),
        }
    }

    pub async fn query(
        &self,
        exec: ExecutionId,
        name: String,
        args: Value,
    ) -> Result<Value, HarvestSqliteError> {
        match self.call(FrontOp::Query { exec, name, args }).await? {
            FrontAnswer::Query { result, .. } => Ok(result),
            other => Err(unexpected(&other)),
        }
    }

    /// Send the generic write `write` to the driver, and read its output.
    pub async fn write<W: Forward>(&self, write: W) -> Result<W::Output, HarvestSqliteError> {
        match self.call(FrontOp::write(write)).await? {
            FrontAnswer::Wrote { output, .. } => serde_json::from_value(output)
                .map_err(|error| inbox_error(format!("a front write answer: {error}"))),
            other => Err(unexpected(&other)),
        }
    }

    pub async fn query_names(&self, exec: ExecutionId) -> Result<Vec<String>, HarvestSqliteError> {
        match self.call(FrontOp::QueryNames { exec }).await? {
            FrontAnswer::QueryNames { names, .. } => Ok(names),
            other => Err(unexpected(&other)),
        }
    }
}

/// The error of an answer of the wrong kind. A refusal is its own error.
fn unexpected(answer: &FrontAnswer) -> HarvestSqliteError {
    if let FrontAnswer::Refused(error) | FrontAnswer::WriteRefused { error, .. } = answer {
        return error.clone().into_error();
    }
    inbox_error(format!("the driver answered another op: {answer:?}"))
}

/// The error of a failed inbox call.
const fn inbox_error(message: String) -> HarvestSqliteError {
    HarvestSqliteError::Remote {
        status: 503,
        message,
    }
}

/// Apply `op` through the driver handle `file`, and return its answer.
///
/// The driver of the file calls it. Each op takes the path of the same call
/// of a driving process, so the answer is the answer of that call.
pub async fn apply(file: &HarvestSqlite, op: FrontOp) -> FrontAnswer {
    let answer = match op {
        FrontOp::Start {
            workflow_name,
            input,
            options,
            mode,
        } => start_on(file, &workflow_name, input, options.into(), mode).await,
        FrontOp::Signal {
            exec,
            name,
            payload,
            idempotency_key,
        } => file
            .signal_routed(exec, &name, payload, idempotency_key)
            .await
            .map(|RoutedSignal { exec, delivered }| FrontAnswer::Signal { exec, delivered }),
        FrontOp::SignalByKey {
            workflow_name,
            workflow_id,
            name,
            payload,
            idempotency_key,
        } => file
            .signal_by_key(
                &workflow_name,
                &workflow_id,
                &name,
                payload,
                idempotency_key,
            )
            .await
            .map(
                |ByKeySignal { resolved, delivery }| FrontAnswer::SignalByKey {
                    resolved,
                    delivery: delivery
                        .map(|SignalDelivery { exec_id, delivered }| WireDelivery {
                            exec_id,
                            delivered,
                        })
                        .map_err(WireError::of),
                },
            ),
        FrontOp::Cancel { exec, reason } => file.cancel(exec, &reason).await.map(stopped),
        FrontOp::Terminate { exec, reason } => file.terminate(exec, &reason).await.map(stopped),
        FrontOp::Update { exec, name, input } => file
            .update_routed(exec, &name, input)
            .await
            .map(|RoutedUpdate { exec, update }| FrontAnswer::Update { exec, update }),
        FrontOp::ReplayDeadLetter { id } => file
            .replay_dead_letter(id)
            .await
            .map(|task_id| FrontAnswer::DeadLetterReplayed { task_id }),
        FrontOp::BulkDeadLetters { selection, call } => file
            .bulk_dead_letters(selection.into(), call)
            .await
            .map(|result| FrontAnswer::DeadLetterBulk { result }),
        FrontOp::RedriveDeadLetters { filter, reason } => file
            .redrive_dead_letters(filter, reason)
            .await
            .map(|result| FrontAnswer::DeadLetterRedrive { result }),
        FrontOp::Query { exec, name, args } => file
            .query(exec, &name, args)
            .await
            .map(|result| FrontAnswer::Query { exec, result }),
        FrontOp::QueryNames { exec } => file
            .query_names(exec)
            .await
            .map(|names| FrontAnswer::QueryNames { exec, names }),
        FrontOp::Write { write, .. } => Ok(write.apply(file).await),
    };
    answer.unwrap_or_else(|error| FrontAnswer::Refused(WireError::of(error)))
}

/// Run a start of `mode` on the driver handle `file`.
async fn start_on(
    file: &HarvestSqlite,
    workflow_name: &str,
    input: Value,
    options: StartOptions,
    mode: StartMode,
) -> Result<FrontAnswer, HarvestSqliteError> {
    match mode {
        StartMode::Start => file
            .start_with_state(workflow_name, input, options)
            .await
            .map(
                |Started {
                     outcome,
                     state,
                     workflow_id,
                 }| FrontAnswer::Started {
                    outcome,
                    state,
                    workflow_id,
                },
            ),
        StartMode::Once => file
            .start_once(workflow_name, input, options)
            .await
            .map(|outcome| FrontAnswer::Started {
                outcome,
                state: String::new(),
                workflow_id: None,
            }),
        StartMode::Admit => file
            .admit_with_state(workflow_name, input, options)
            .await
            .map(|Admitted { admission, started }| FrontAnswer::Admitted {
                admission,
                started: started.map(
                    |Started {
                         outcome,
                         state,
                         workflow_id,
                     }| WireStarted {
                        exec: outcome,
                        state,
                        workflow_id,
                    },
                ),
            }),
    }
}

/// The answer of a cancel or a terminate.
fn stopped(ack: StopAck) -> FrontAnswer {
    let StopAck {
        exec,
        state,
        reason,
        newly,
    } = ack;
    FrontAnswer::Stop {
        exec,
        state,
        reason,
        newly,
    }
}

#[cfg(test)]
mod tests {
    // The `#[workflow]` macro needs an `async fn`, and reads an
    // underscore-named input.
    #![allow(clippy::unused_async, clippy::used_underscore_binding)]

    use autumn_harvest::prelude::*;
    use serde_json::json;
    use tokio_util::sync::CancellationToken;

    use super::super::driver::{Driver, Registry, Retention, SignalWithStartParams};
    use super::super::handle::Catalog;
    use super::super::inbox::ControlInbox;
    use super::*;

    // Each process of one volume reads one key. Another volume has its own.
    #[test]
    fn each_volume_has_its_own_control_key() {
        let dir = tempfile::tempdir().unwrap();
        let one = dir.path().join("one.harvest.db");
        let two = dir.path().join("two.harvest.db");
        let first = control_key_of(&one).unwrap();
        assert!(first.starts_with("control/"), "{first}");
        assert!(!first.contains(':'), "no fleet key name shares it: {first}");
        assert_eq!(control_key_of(&one).unwrap(), first);
        assert_ne!(control_key_of(&two).unwrap(), first);
        let leftovers = std::fs::read_dir(dir.path()).unwrap().count();
        assert_eq!(leftovers, 2, "one key file per volume, no staged file");
    }

    /// Two paths of one control file share its key, as they share its
    /// writer lock. So a front that names a symlink reaches the driver.
    #[cfg(unix)]
    #[test]
    fn a_symlink_of_the_control_file_shares_its_key() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real.harvest.db");
        std::fs::write(&real, b"").unwrap();
        let alias = dir.path().join("alias.harvest.db");
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        let linked = dir.path().join("linked");
        std::os::unix::fs::symlink(dir.path(), &linked).unwrap();
        let key = control_key_of(&real).unwrap();
        assert_eq!(control_key_of(&alias).unwrap(), key);
        assert_eq!(
            control_key_of(&linked.join("real.harvest.db")).unwrap(),
            key
        );
        let missing = dir.path().join("new.harvest.db");
        assert_eq!(
            control_key_of(&linked.join("new.harvest.db")).unwrap(),
            control_key_of(&missing).unwrap(),
            "a file that does not exist yet resolves through its directory"
        );
    }

    /// Answers the query `stage`, echoes the args of `echo`, and parks.
    #[workflow]
    async fn queried(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
        ctx.register_query("stage", || json!("parked"));
        ctx.register_query_handler::<Value, Value, _>("echo", |args: &Value| Ok(args.clone()));
        ctx.wait_for_signal("go")
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    /// A driver handle of a fresh control file in `dir`, and its driver.
    fn driven(dir: &std::path::Path) -> (HarvestSqlite, Driver) {
        let registry = Registry {
            workflows: vec![queried_info()],
            ..Registry::empty()
        };
        let path = dir.join("control.harvest.db");
        let runtime = Driver::open(&path, &registry).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let driver = Driver::start(
            runtime,
            Duration::from_millis(20),
            Arc::clone(&retention),
            None,
        );
        let reader = autumn_harvest_sqlite::SqliteReader::open(&path).expect("a reader");
        let harvest = HarvestSqlite::new(
            driver.sender.clone(),
            reader,
            path,
            Arc::new(Catalog::of(&registry)),
            retention,
            Arc::clone(&driver.hub),
        );
        (harvest, driver)
    }

    /// The rows of the inbox in `dir`.
    fn inbox_rows(dir: &std::path::Path) -> i64 {
        rusqlite::Connection::open(dir.join("control.db"))
            .unwrap()
            .query_row("SELECT COUNT(*) FROM harvest_fleet_inbox", [], |row| {
                row.get(0)
            })
            .unwrap()
    }

    /// A query of a front crosses the inbox to the driver and back. The
    /// answer is the answer of the driver handle, refusal included. The
    /// query writes nothing: the file records no applied row, and the
    /// inbox keeps no row once the front reads its answer.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_front_query_round_trips_and_leaves_no_record() {
        let dir = tempfile::tempdir().unwrap();
        let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some(format!(
                "sqlite://{}",
                dir.path().join("control.db").display()
            )),
            ..autumn_web::config::DatabaseConfig::default()
        })
        .expect("pool")
        .expect("a url gives a pool");
        let inbox = Arc::new(
            Inbox::open(pool, Duration::from_secs(40))
                .await
                .expect("the inbox table"),
        );
        let (harvest, driver) = driven(dir.path());
        let exec = harvest
            .run(|runtime| runtime.start_workflow("queried", json!(0)))
            .await
            .expect("the driver")
            .expect("a start");
        let deadline = Instant::now() + Duration::from_secs(10);
        while harvest.query(exec, "stage", Value::Null).await.is_err() {
            assert!(Instant::now() < deadline, "the query never answers");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let stop = CancellationToken::new();
        let task = ControlInbox::new(harvest.clone(), Arc::clone(&inbox))
            .spawn(Duration::from_millis(20), stop.clone());
        let front = Front::new(Arc::clone(&inbox), CONTROL_KEY.to_owned(), -1);
        let op = |json: Value| serde_json::from_value::<FrontOp>(json).expect("a front op");

        let echoed = front
            .call(op(json!({
                "front": "query", "exec": exec, "name": "echo", "args": { "n": 7 },
            })))
            .await
            .expect("the answer");
        let echoed = serde_json::to_value(echoed).unwrap();
        assert_eq!(echoed["answer"], "query", "{echoed}");
        assert_eq!(echoed["result"], json!({ "n": 7 }), "{echoed}");

        let names = front
            .call(op(json!({ "front": "query_names", "exec": exec })))
            .await
            .expect("the answer");
        let names = serde_json::to_value(names).unwrap();
        assert_eq!(names["names"], json!(["echo", "stage"]), "{names}");

        let refused = front
            .call(op(json!({
                "front": "query", "exec": exec, "name": "nope", "args": null,
            })))
            .await
            .expect("the answer");
        let FrontAnswer::Refused(refused) = refused else {
            panic!("not a refusal: {refused:?}");
        };
        let expected = harvest
            .query(exec, "nope", Value::Null)
            .await
            .expect_err("no handler");
        assert_eq!(
            format!("{:?}", refused.into_error()),
            format!(
                "{:?}",
                HarvestSqliteError::Remote {
                    status: 404,
                    message: expected.to_string(),
                }
            )
        );

        let applied = harvest
            .run(|runtime| runtime.inbox_applied_before(i64::MAX, 100))
            .await
            .expect("the driver")
            .expect("the read");
        assert_eq!(applied, [] as [String; 0], "a query records no applied row");
        assert_eq!(inbox_rows(dir.path()), 0, "a query keeps no inbox row");
        stop.cancel();
        task.await.expect("the control loop");
        driver.shutdown().await;
    }

    fn violations() -> Vec<SchemaViolation> {
        vec![
            SchemaViolation {
                message: "42 is not of type \"object\"".to_owned(),
                field_path: None,
            },
            SchemaViolation {
                message: "is required".to_owned(),
                field_path: Some("/name".to_owned()),
            },
        ]
    }

    /// Each refusal that a route renders with its own fields, status or
    /// audit summary.
    fn structured(exec: ExecutionId, gate_id: uuid::Uuid) -> Vec<HarvestSqliteError> {
        let sqlite = HarvestSqliteError::Sqlite;
        let mut errors = vec![
            HarvestSqliteError::InvalidInput(violations()),
            HarvestSqliteError::InvalidSignal(violations()),
            HarvestSqliteError::NotDurable {
                key: "tenant-a".to_owned(),
                reason: "the replica is down".to_owned(),
            },
            sqlite(SqliteError::UpdateInputInvalid {
                execution_id: exec,
                name: "rename".to_owned(),
                violations: violations(),
            }),
            sqlite(SqliteError::QuotaExceeded {
                workflow_name: "capped".to_owned(),
                key: "t1".to_owned(),
                resource: QuotaResource::ActiveExecutions,
                limit: 1,
                current: 1,
            }),
            sqlite(SqliteError::LoadShed {
                queue: "payments".to_owned(),
                oldest_pending_age_secs: 90,
                retry_after_secs: 7,
            }),
            sqlite(SqliteError::UpdateRejected {
                execution_id: exec,
                name: "rename".to_owned(),
                reason: "too long".to_owned(),
            }),
            sqlite(SqliteError::UpdateHandlerNotFound {
                execution_id: exec,
                name: "nope".to_owned(),
            }),
            sqlite(SqliteError::UpdateTimedOut {
                execution_id: exec,
                name: "slow".to_owned(),
            }),
            sqlite(SqliteError::WorkflowPaused { execution_id: exec }),
            sqlite(SqliteError::AlreadyExists {
                existing_exec_id: exec,
                existing_state: "RUNNING".to_owned(),
            }),
            sqlite(SqliteError::ExecutionNotFound(exec)),
            sqlite(SqliteError::WorkflowNotRunning {
                execution_id: exec,
                state: "COMPLETED".to_owned(),
            }),
            sqlite(SqliteError::InvalidAdmission("two policies".to_owned())),
            sqlite(SqliteError::AdmissionBlocked {
                gate_id,
                reason: "closed".to_owned(),
            }),
            // A driver answers it when the file moved, so a retry can
            // succeed on each side of the wire.
            HarvestSqliteError::DrivenElsewhere {
                key: "slot:1".to_owned(),
                retry: true,
            },
            sqlite(SqliteError::DeadLetterNotFound(gate_id)),
            sqlite(SqliteError::StaticCompletionTrigger(gate_id)),
            sqlite(SqliteError::DeadLetterRefused(
                "owning execution is COMPLETED".to_owned(),
            )),
            sqlite(SqliteError::ExternalTaskNotFound(
                autumn_harvest::types::ExternalActivityToken::from_uuid(gate_id),
            )),
            sqlite(SqliteError::InvalidGate(
                "reason must not be blank".to_owned(),
            )),
            sqlite(SqliteError::GateLimitReached { limit: 64 }),
            sqlite(SqliteError::FairnessCapReached(
                "queue has 64 keys".to_owned(),
            )),
            sqlite(SqliteError::InvalidBatch("no items".to_owned())),
            sqlite(SqliteError::BatchTooLarge("over 1000 items".to_owned())),
            sqlite(SqliteError::Rerun("not terminal".to_owned())),
            sqlite(SqliteError::InvalidSchedule("bad cron".to_owned())),
            sqlite(SqliteError::ScheduleNotFound("gone".to_owned())),
            sqlite(SqliteError::Unsupported("not on SQLite".to_owned())),
        ];
        for kind in PAYLOAD_KINDS {
            errors.push(sqlite(SqliteError::PayloadTooLarge {
                kind,
                observed_bytes: 9,
                cap_bytes: 8,
            }));
        }
        for feature in ["debounce", "throttle", "batch"] {
            errors.push(sqlite(SqliteError::DeferrableStart {
                workflow: "held".to_owned(),
                feature,
            }));
        }
        errors
    }

    /// `error` as a front reads it: its wire form, through JSON.
    fn crossed(error: HarvestSqliteError) -> HarvestSqliteError {
        let json = serde_json::to_string(&FrontAnswer::Refused(WireError::of(error))).unwrap();
        match serde_json::from_str(&json).unwrap() {
            FrontAnswer::Refused(wire) => wire.into_error(),
            other => panic!("not a refusal: {other:?}"),
        }
    }

    #[test]
    fn each_structured_refusal_crosses_the_wire_with_its_fields() {
        let (exec, gate) = (ExecutionId::new(), uuid::Uuid::new_v4());
        let sent = structured(exec, gate);
        let read: Vec<HarvestSqliteError> =
            structured(exec, gate).into_iter().map(crossed).collect();
        assert_eq!(read.len(), sent.len());
        for (sent, read) in sent.iter().zip(&read) {
            assert_eq!(format!("{read:?}"), format!("{sent:?}"));
        }
    }

    /// The refusal of an older build: no `refusal` field.
    #[derive(Debug, Deserialize)]
    #[serde(tag = "error", rename_all = "snake_case")]
    enum OlderWireError {
        Status { status: u16, message: String },
    }

    #[test]
    fn an_older_build_reads_a_structured_refusal_as_its_status_and_text() {
        let error = HarvestSqliteError::InvalidSignal(violations());
        let text = error.to_string();
        let json = serde_json::to_value(WireError::of(error)).unwrap();
        assert!(json["refusal"].is_object(), "{json}");
        let OlderWireError::Status { status, message } = serde_json::from_value(json).unwrap();
        assert_eq!((status, message), (400, text));
    }

    #[test]
    fn an_unknown_refusal_kind_falls_back_to_the_status_and_text() {
        let remote = |refusal: Value| {
            let wire = WireError::Status {
                status: 429,
                message: "refused".to_owned(),
                refusal: Some(refusal),
            };
            matches!(
                wire.into_error(),
                HarvestSqliteError::Remote { status: 429, ref message } if message == "refused"
            )
        };
        assert!(remote(serde_json::json!({ "kind": "from_a_newer_build" })));
        assert!(remote(serde_json::json!({
            "kind": "deferrable_start",
            "workflow": "held",
            "feature": "from_a_newer_build",
        })));
    }

    /// The erasure of an applied update answer in the SQLite crate reads
    /// one path of this shape: `update.result.Ok`. The answer still parses
    /// after the erasure, and keeps its run and its update id.
    #[test]
    fn the_erasure_of_an_update_answer_finds_its_output() {
        let exec = ExecutionId::new();
        let json = json!({
            "answer": "update",
            "exec": exec,
            "update": {
                "update_id": autumn_harvest::UpdateId::new(),
                "result": { "Ok": { "secret": "update" } },
            },
        });
        let answer: FrontAnswer = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(answer.exec(), Some(exec));
        let value = serde_json::to_value(&answer).unwrap();
        assert_eq!(value, json, "the wire shape of an update answer");
        let mut outcome = serde_json::to_value(InboxOutcome::Front(value)).unwrap();
        assert_eq!(InboxOutcome::erase_json(&mut outcome), 1);
        let InboxOutcome::Front(value) = serde_json::from_value(outcome).unwrap() else {
            panic!("not a front answer");
        };
        assert!(!value.to_string().contains("secret"), "{value}");
        let FrontAnswer::Update { exec: read, update } = serde_json::from_value(value).unwrap()
        else {
            panic!("not an update answer");
        };
        assert_eq!(read, exec);
        assert_eq!(update.result, Ok(json!({ "_harvest_erased": true })));
    }

    /// The erasure of a query answer in the SQLite crate reads the path
    /// `result`. The answer still parses after the erasure, and keeps its
    /// run.
    #[test]
    fn the_erasure_of_a_query_answer_finds_its_result() {
        let exec = ExecutionId::new();
        let answer = FrontAnswer::Query {
            exec,
            result: json!({ "secret": "query" }),
        };
        let value = serde_json::to_value(&answer).unwrap();
        assert_eq!(
            value,
            json!({ "answer": "query", "exec": exec, "result": { "secret": "query" } }),
            "the wire shape of a query answer"
        );
        let mut outcome = serde_json::to_value(InboxOutcome::Front(value)).unwrap();
        assert_eq!(InboxOutcome::erase_json(&mut outcome), 1);
        assert_eq!(InboxOutcome::erase_json(&mut outcome), 0, "a second pass");
        let InboxOutcome::Front(value) = serde_json::from_value(outcome).unwrap() else {
            panic!("not a front answer");
        };
        assert!(!value.to_string().contains("secret"), "{value}");
        let read: FrontAnswer = serde_json::from_value(value).unwrap();
        assert_eq!(read.exec(), Some(exec));
    }

    /// A drain answers a front op of a newer build with a refusal. The
    /// front then answers at once, not at its deadline.
    #[test]
    fn an_unknown_front_op_gets_a_refusal() {
        let FrontAnswer::Refused(refusal) = FrontAnswer::unknown_op("from_a_newer_build") else {
            panic!("not a refusal");
        };
        let json = serde_json::to_string(&FrontAnswer::Refused(refusal)).unwrap();
        let FrontAnswer::Refused(read) = serde_json::from_str(&json).unwrap() else {
            panic!("not a refusal: {json}");
        };
        match read.into_error() {
            HarvestSqliteError::Remote { status, message } => {
                assert_eq!(status, 503);
                assert!(message.contains("from_a_newer_build"), "{message}");
            }
            other => panic!("not a remote refusal: {other:?}"),
        }
    }

    /// The erasure form of a front start keeps the op readable. Its input,
    /// memo and search attributes are tombstones, and its context headers
    /// are gone. A signal loses its payload, and an update its input.
    #[test]
    fn the_erasure_form_of_a_front_op_keeps_the_op_readable() {
        let mut options = StartOptions::new();
        options.workflow_id = Some("order-1".to_owned());
        options.memo = Some(json!({ "secret": "memo" }));
        options
            .search_attributes
            .insert("customer".to_owned(), json!("secret"));
        options.context_headers = Some([("trace".to_owned(), "secret".to_owned())].into());
        let start = FrontOp::Start {
            workflow_name: "order".to_owned(),
            input: json!({ "secret": "input" }),
            options: options.into(),
            mode: StartMode::Start,
        };
        let exec = ExecutionId::new();
        let ops = [
            (start, 4),
            (
                FrontOp::Signal {
                    exec,
                    name: "go".to_owned(),
                    payload: json!("secret"),
                    idempotency_key: Some("k".to_owned()),
                },
                1,
            ),
            (
                FrontOp::Update {
                    exec,
                    name: "rename".to_owned(),
                    input: json!("secret"),
                },
                1,
            ),
            (
                FrontOp::Cancel {
                    exec,
                    reason: "operator".to_owned(),
                },
                0,
            ),
            (
                FrontOp::Query {
                    exec,
                    name: "echo".to_owned(),
                    args: json!({ "secret": "args" }),
                },
                1,
            ),
            (
                FrontOp::SignalByKey {
                    workflow_name: "order".to_owned(),
                    workflow_id: "order-1".to_owned(),
                    name: "go".to_owned(),
                    payload: json!({ "secret": "payload" }),
                    idempotency_key: None,
                },
                1,
            ),
        ];
        for (op, fields) in ops {
            let mut json = serde_json::to_value(&op).unwrap();
            assert_eq!(FrontOp::erase_json(&mut json), fields, "{json}");
            assert_eq!(FrontOp::erase_json(&mut json), 0, "a second pass: {json}");
            assert!(!json.to_string().contains("secret"), "{json}");
            let read: FrontOp = serde_json::from_value(json).unwrap();
            assert_eq!(read.exec(), op.exec());
        }
    }

    #[test]
    fn a_refusal_with_no_structured_body_keeps_its_status_and_text() {
        let error = HarvestSqliteError::Sqlite(SqliteError::InvalidFilter("bad".to_owned()));
        let text = error.to_string();
        match crossed(error) {
            HarvestSqliteError::Remote { status, message } => {
                assert_eq!((status, message), (400, text));
            }
            other => panic!("not a remote refusal: {other:?}"),
        }
    }

    /// Each field of a start crosses the wire. Each field has a value that
    /// is not its default, so a dropped field reads back as its default.
    #[test]
    fn a_front_start_keeps_each_start_option() {
        let sent = StartOptions::new()
            .workflow_id("order-7")
            .reuse_policy(WorkflowIdReusePolicy::RejectDuplicate)
            .memo(json!({ "note": "kept" }))
            .search_attribute("region", json!("eu"))
            .tenant("acme")
            .completion_callbacks(json!([{ "url": "https://example.test/done" }]))
            .context_headers([("trace".to_owned(), "t-1".to_owned())].into())
            .queue("bulk")
            .start_source(autumn_harvest::StartSource::Api)
            .start_source_ref("ref-1")
            .idempotency_key("key-1")
            .shed_on_load()
            .priority(autumn_harvest::types::Priority::High)
            .fairness_key("acme");
        let op = FrontOp::Start {
            workflow_name: "flow".to_owned(),
            input: Value::Null,
            options: sent.clone().into(),
            mode: StartMode::Admit,
        };
        let json = serde_json::to_string(&op).unwrap();
        let FrontOp::Start { options, .. } = serde_json::from_str(&json).unwrap() else {
            panic!("not a start: {json}");
        };
        let StartOptions {
            workflow_id,
            reuse_policy,
            memo,
            search_attributes,
            tenant,
            completion_callbacks,
            context_headers,
            queue,
            start_source,
            start_source_ref,
            idempotency_key,
            load_shed,
            priority,
            fairness_key,
        } = options.into();
        assert_eq!(workflow_id, sent.workflow_id);
        assert_eq!(reuse_policy, sent.reuse_policy);
        assert_eq!(memo, sent.memo);
        assert_eq!(search_attributes, sent.search_attributes);
        assert_eq!(tenant, sent.tenant);
        assert_eq!(completion_callbacks, sent.completion_callbacks);
        assert_eq!(context_headers, sent.context_headers);
        assert_eq!(queue, sent.queue);
        assert_eq!(start_source, sent.start_source);
        assert_eq!(start_source_ref, sent.start_source_ref);
        assert_eq!(idempotency_key, sent.idempotency_key);
        assert_eq!(load_shed, sent.load_shed);
        assert_eq!(priority, sent.priority);
        assert_eq!(fairness_key, sent.fairness_key);
    }

    /// Stands in for the durable agent: it takes one entity op and ends.
    #[workflow]
    async fn agent(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
        ctx.wait_for_signal(autumn_harvest::entity::ENTITY_OP_SIGNAL)
            .await
            .map_err(|error| error.to_string())
    }

    /// The registry of [`Served`]: the query workflow and the agent stand-in.
    fn served_registry() -> Registry {
        Registry {
            workflows: vec![queried_info(), agent_info()],
            ..Registry::empty()
        }
    }

    /// A driver of a control file, its inbox drain, and a front handle of
    /// the same file whose writes go through the inbox.
    struct Served {
        harvest: HarvestSqlite,
        front: HarvestSqlite,
        inbox: Arc<Inbox>,
        driver: Driver,
        stop: CancellationToken,
        task: tokio::task::JoinHandle<()>,
    }

    impl Served {
        async fn start(dir: &std::path::Path) -> Self {
            let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
                url: Some(format!("sqlite://{}", dir.join("control.db").display())),
                ..autumn_web::config::DatabaseConfig::default()
            })
            .expect("pool")
            .expect("a url gives a pool");
            let inbox = Arc::new(
                Inbox::open(pool, Duration::from_secs(40))
                    .await
                    .expect("the inbox table"),
            );
            let registry = served_registry();
            let path = dir.join("control.harvest.db");
            let runtime = Driver::open(&path, &registry).expect("open");
            let retention = Arc::new(Retention::new(&registry.retention));
            let driver = Driver::start(
                runtime,
                Duration::from_millis(20),
                Arc::clone(&retention),
                None,
            );
            let catalog = Arc::new(Catalog::of(&registry));
            let reader = autumn_harvest_sqlite::SqliteReader::open(&path).expect("a reader");
            let harvest = HarvestSqlite::new(
                driver.sender.clone(),
                reader,
                path.clone(),
                Arc::clone(&catalog),
                Arc::clone(&retention),
                Arc::clone(&driver.hub),
            );
            let front = HarvestSqlite::front(
                path,
                catalog,
                registry.codecs,
                registry.payload_offloader,
                retention,
                Front::new(Arc::clone(&inbox), CONTROL_KEY.to_owned(), -1),
            );
            let stop = CancellationToken::new();
            let task = ControlInbox::new(harvest.clone(), Arc::clone(&inbox))
                .spawn(Duration::from_millis(20), stop.clone());
            Self {
                harvest,
                front,
                inbox,
                driver,
                stop,
                task,
            }
        }

        /// The start source and its reference of the run `exec`.
        fn start_source_of(&self, exec: ExecutionId) -> (Option<String>, Option<String>) {
            rusqlite::Connection::open(self.harvest.path())
                .unwrap()
                .query_row(
                    "SELECT start_source, start_source_ref FROM harvest_executions \
                     WHERE exec_id = ?1",
                    [exec.to_string()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap()
        }

        async fn stop(self) {
            self.stop.cancel();
            self.task.await.expect("the control loop");
            self.driver.shutdown().await;
        }
    }

    /// A webhook or a connector starts a run with signal-with-start on a
    /// front. The driver starts the run, and the run keeps the start source
    /// and the reference of the trigger, as on the driver process.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_front_signal_with_start_keeps_the_start_source_of_a_trigger() {
        let dir = tempfile::tempdir().unwrap();
        let served = Served::start(dir.path()).await;
        let started = served
            .front
            .signal_with_start_state(SignalWithStartParams {
                workflow_name: "queried".to_owned(),
                workflow_id: "hooked".to_owned(),
                input: json!(0),
                reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
                signal_name: "go".to_owned(),
                signal_payload: json!({ "delivery": 7 }),
                idempotency_key: None,
                queue: None,
                start_source: Some(autumn_harvest::StartSource::Webhook),
                start_source_ref: Some("delivery-7".to_owned()),
                load_shed: false,
            })
            .await
            .expect("the front signal-with-start");
        assert!(started.outcome.started_fresh, "{started:?}");
        assert!(started.outcome.signal_delivered, "{started:?}");
        assert_eq!(
            served.start_source_of(started.outcome.exec_id),
            (Some("webhook".to_owned()), Some("delivery-7".to_owned()))
        );
        served.stop().await;
    }

    /// An update-with-start names no run before its answer. The driver
    /// refuses it on a paused run that the key reached. The inbox row
    /// still names that run, so its erasure tombstones the payloads of the
    /// row.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_keyed_write_keeps_the_run_that_its_key_reached() {
        let dir = tempfile::tempdir().unwrap();
        let served = Served::start(dir.path()).await;
        let exec = served
            .harvest
            .start("agent", json!(0), StartOptions::new().workflow_id("held"))
            .await
            .expect("the start")
            .exec_id;
        served
            .harvest
            .pause_workflow(exec, None, "operator")
            .await
            .expect("the pause");
        let refused = served
            .front
            .update_with_start(UpdateWithStartParams {
                workflow_name: "agent".to_owned(),
                workflow_id: "held".to_owned(),
                input: json!({ "secret": "start-input" }),
                reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
                update_name: "add".to_owned(),
                update_input: json!({ "secret": "update-input" }),
                update_id: autumn_harvest::UpdateId::new(),
                idempotency_key: None,
                queue: None,
                load_shed: false,
            })
            .await
            .expect_err("a paused run refuses the update");
        assert!(
            refused.to_string().contains("paused"),
            "the refusal of the paused run: {refused}"
        );

        served
            .inbox
            .erase_outcomes(&[exec.to_string()])
            .await
            .expect("the erasure of the inbox copies");
        let ops: Vec<String> = {
            let conn = rusqlite::Connection::open(dir.path().join("control.db")).unwrap();
            let mut statement = conn.prepare("SELECT op FROM harvest_fleet_inbox").unwrap();
            statement
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        };
        assert_eq!(ops.len(), 1, "{ops:?}");
        assert!(
            ops.iter().all(|op| !op.contains("secret")),
            "the inbox keeps a payload of the erased run: {ops:?}"
        );
        served.stop().await;
    }

    /// `agent::send` on a front with no run of the agent starts the run
    /// through the driver, and stages the op there.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_agent_send_on_a_front_starts_the_agent_run() {
        let dir = tempfile::tempdir().unwrap();
        let served = Served::start(dir.path()).await;
        let id = autumn_harvest_agent::AgentId::new("helper", "one").expect("an agent id");
        let message: autumn_harvest_agent::UserMessage =
            serde_json::from_value(json!({ "text": "hello" })).expect("a message");
        let op = autumn_harvest_agent::AgentOp::UserMessage(message);
        let sent = super::super::agent::send(&served.front, &id, &op, None)
            .await
            .expect("the front send");
        assert!(sent.started_fresh, "{sent:?}");
        assert!(sent.signal_delivered, "{sent:?}");
        let described = served
            .harvest
            .describe(sent.exec_id)
            .await
            .expect("the run of the agent");
        assert_eq!(
            described.summary.workflow_id.into_value().as_deref(),
            Some(id.as_str())
        );
        served.stop().await;
    }

    /// The erasure of a generic write tombstones each payload field that
    /// its op and its answer list. The op still parses, and a second
    /// erasure changes nothing.
    #[test]
    fn the_erasure_of_a_generic_write_finds_its_listed_payloads() {
        let op = FrontOp::write(UpdateWithStartParams {
            workflow_name: "flow".to_owned(),
            workflow_id: "key".to_owned(),
            input: json!({ "secret": 1 }),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            update_name: "add".to_owned(),
            update_input: json!({ "secret": 2 }),
            update_id: autumn_harvest::UpdateId::new(),
            idempotency_key: None,
            queue: None,
            load_shed: false,
        });
        let mut row = serde_json::to_value(&op).unwrap();
        assert_eq!(FrontOp::erase_json(&mut row), 2, "{row}");
        for field in ["input", "update_input"] {
            assert!(
                autumn_harvest::erase::is_erasure_tombstone(&row["write"][field]),
                "{field}: {row}"
            );
        }
        assert_eq!(row["write"]["update_name"], "add", "{row}");
        serde_json::from_value::<FrontOp>(row.clone()).expect("the op still parses");
        assert_eq!(FrontOp::erase_json(&mut row), 0, "{row}");

        let exec = ExecutionId::new();
        let outcome: UpdateWithStartOutcome = serde_json::from_value(json!({
            "exec_id": exec,
            "state": "RUNNING",
            "started_fresh": true,
            "update_id": autumn_harvest::UpdateId::new(),
            "update_admitted": true,
            "result": { "Ok": { "secret": 3 } },
        }))
        .expect("an outcome");
        let answer = wrote::<UpdateWithStartParams>(None, Ok(outcome), None);
        assert_eq!(answer.exec(), Some(exec), "the answer names its run");
        let mut stored =
            serde_json::to_value(InboxOutcome::Front(serde_json::to_value(answer).unwrap()))
                .unwrap();
        assert_eq!(InboxOutcome::erase_json(&mut stored), 1, "{stored}");
        assert!(
            autumn_harvest::erase::is_erasure_tombstone(&stored["value"]["output"]["result"]["Ok"]),
            "{stored}"
        );
        assert_eq!(stored["value"]["output"]["state"], "RUNNING", "{stored}");
    }

    /// The settle of an external token lists its output as a payload. The
    /// erasure keeps the token and the kind of the settle.
    #[test]
    fn the_erasure_of_a_token_settle_finds_its_output() {
        let token = autumn_harvest::types::ExternalActivityToken::new();
        let op = FrontOp::write(forwarded::SettleExternal {
            token,
            settle: forwarded::Settle::Complete {
                output: json!({ "secret": 1 }),
            },
        });
        assert!(!op.is_read(), "a settle writes");
        let mut row = serde_json::to_value(&op).unwrap();
        assert_eq!(FrontOp::erase_json(&mut row), 1, "{row}");
        assert!(
            autumn_harvest::erase::is_erasure_tombstone(&row["write"]["settle"]["output"]),
            "{row}"
        );
        assert_eq!(row["write"]["settle"]["settle"], "complete", "{row}");
        serde_json::from_value::<FrontOp>(row).expect("the op still parses");
    }

    /// Each write parses back as the same write. A field named `kind` would
    /// hide the tag of the write, so the driver could not read the row.
    #[test]
    fn a_forwarded_write_parses_back_as_itself() {
        use super::super::type_defaults::{JobKind, TypeDefaultsBatch};
        let ops = [
            FrontOp::write(TypeDefaultsBatch {
                name: "flow".to_owned(),
                job: JobKind::ActivityCaps {
                    code_cap: 3,
                    cap: 2,
                },
                control: None,
            }),
            FrontOp::write(forwarded::PauseQueue {
                queue: "default".to_owned(),
                reason: "maintenance".to_owned(),
                actor: "ops".to_owned(),
            }),
            FrontOp::write(forwarded::CreateGate {
                scope_kind: "workflow_name".to_owned(),
                scope_value: Some("flow".to_owned()),
                reason: "freeze".to_owned(),
                message: None,
                actor: "ops".to_owned(),
                expires_at: None,
            }),
        ];
        for op in ops {
            let row = serde_json::to_value(&op).unwrap();
            let read: FrontOp = serde_json::from_value(row.clone()).expect("the row parses");
            assert_eq!(serde_json::to_value(&read).unwrap(), row);
        }
    }

    /// A read of the circuit breakers is a read. The driver answers it off
    /// the serial drain and records no applied row.
    #[test]
    fn a_circuit_read_is_a_read_and_a_force_is_a_write() {
        let read = FrontOp::write(forwarded::ReadCircuits { activity: None });
        assert!(read.is_read());
        let force = FrontOp::write(forwarded::ForceCircuit {
            activity: "step".to_owned(),
            open: true,
        });
        assert!(!force.is_read());
    }

    /// A write kind of a newer build does not parse here. The drain names
    /// the op and the kind in its refusal, so the front reads which write
    /// the driver does not know.
    #[test]
    fn an_unknown_write_kind_is_refused_by_its_name() {
        let row = json!({
            "front": "write",
            "write": { "kind": "from_a_newer_build", "exec": ExecutionId::new() },
            "erase": [],
        });
        assert!(serde_json::from_value::<FrontOp>(row.clone()).is_err());
        let name = op_name(&row).expect("a front op");
        assert_eq!(name, "write:from_a_newer_build");
        let FrontAnswer::Refused(WireError::Status {
            status, message, ..
        }) = FrontAnswer::unknown_op(&name)
        else {
            panic!("not a status refusal");
        };
        assert_eq!(status, 503);
        assert!(message.contains("write:from_a_newer_build"), "{message}");
        assert_eq!(
            op_name(&json!({ "front": "signal" })).as_deref(),
            Some("signal")
        );
    }

    /// A driver that claims a write and then gives no answer leaves the
    /// front with `FrontUnanswered`, not `FrontTimeout`. The claim stops
    /// the withdraw, so the front waits a second time, then gives up.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_claimed_write_with_no_answer_is_unanswered() {
        let dir = tempfile::tempdir().unwrap();
        let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some(format!(
                "sqlite://{}",
                dir.path().join("control.db").display()
            )),
            ..autumn_web::config::DatabaseConfig::default()
        })
        .expect("pool")
        .expect("a url gives a pool");
        let inbox = Arc::new(
            Inbox::open(pool, Duration::from_secs(40))
                .await
                .expect("the inbox table"),
        );
        let front = Front::new(Arc::clone(&inbox), CONTROL_KEY.to_owned(), -1);
        let claimer = {
            let inbox = Arc::clone(&inbox);
            let control = dir.path().join("control.db");
            tokio::spawn(async move {
                let id = loop {
                    let posted: Option<String> =
                        rusqlite::Connection::open(&control).ok().and_then(|conn| {
                            conn.query_row(
                                "SELECT delivery_id FROM harvest_fleet_inbox",
                                [],
                                |row| row.get(0),
                            )
                            .ok()
                        });
                    if let Some(id) = posted {
                        break id;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                };
                assert!(inbox.claim(&id).await.expect("the claim"), "a pending row");
            })
        };
        let started = Instant::now();
        let error = front
            .call(FrontOp::Terminate {
                exec: ExecutionId::new(),
                reason: "stop".to_owned(),
            })
            .await
            .expect_err("no driver answers");
        claimer.await.expect("the claimer");
        assert!(
            matches!(error, HarvestSqliteError::FrontUnanswered { ref key } if key == CONTROL_KEY),
            "{error:?}"
        );
        assert!(started.elapsed() >= DEADLINE * 2, "the front waits twice");
        assert_eq!(inbox_rows(dir.path()), 1, "the claimed row stays");
    }

    /// A batch start lists the input and the search attributes of each
    /// item, and a write of many runs leaves no row.
    #[test]
    fn a_batch_start_lists_the_payload_of_each_item() {
        let item = autumn_harvest::batch_start::BatchStartItem {
            workflow_name: "flow".to_owned(),
            workflow_id: None,
            input: Some(json!({ "secret": 1 })),
            search_attributes: Some(json!({ "customer": "c-1" })),
            idempotency_key: None,
            context_headers: None,
            priority: None,
            fairness_key: None,
        };
        let request: autumn_harvest_sqlite::BatchStartRequest = serde_json::from_value(json!({
            "items": [item.clone(), item],
            "atomic": false,
        }))
        .unwrap();
        let op = FrontOp::write(super::super::batch::BatchStart { request, at: None });
        assert!(op.leaves_no_row());
        let FrontOp::Write { erase, .. } = &op else {
            panic!("not a write: {op:?}");
        };
        assert_eq!(
            erase,
            &[
                "/write/request/items/0/input",
                "/write/request/items/0/search_attributes",
                "/write/request/items/1/input",
                "/write/request/items/1/search_attributes",
            ]
        );
        let mut row = serde_json::to_value(&op).unwrap();
        assert_eq!(FrontOp::erase_json(&mut row), 4, "{row}");
        assert!(
            autumn_harvest::erase::is_erasure_tombstone(
                &row["write"]["request"]["items"][0]["input"]
            ),
            "{row}"
        );
    }
}
