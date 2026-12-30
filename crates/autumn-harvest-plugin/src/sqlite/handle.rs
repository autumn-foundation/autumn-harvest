//! [`HarvestSqlite`], the app-facing client of the SQLite backend (issue
//! #2467).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use autumn_harvest::activity_pause::{ActivityPauseOutcome, ActivityResumeOutcome};
use autumn_harvest::build_routing::{BuildCompatEntry, BuildPolicy, BuildReachability};
use autumn_harvest::info::{SchemaViolation, WorkflowInfo};
use autumn_harvest::queue_fairness::FairnessWeight;
use autumn_harvest::queue_pause::{PauseOutcome, PausedQueue, ResumeOutcome};
use autumn_harvest::{ExecutionId, WorkflowEvent, WorkflowResult, WorkflowResultState};
use autumn_harvest_sqlite::{
    Admission, ExecutionDescription, ExecutionFilter, ExecutionPage, ExecutionSummary,
    HistoryFilter, HistoryPage, PausedWorkflowExecution, ResumedWorkflowExecution, SignalDelivery,
    SignalWithStartOutcome, SqliteError, SqliteReader, StartOptions, StartOutcome,
    UpdateWithStartOutcome,
};
use autumn_web::AppState;
use autumn_web::error::AutumnError;
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::reexports::axum;
use autumn_web::sharding::ShardLease;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use super::driver::{
    Admitted, Command, KeyedSignal, MAX_CHAIN_HOPS, MAX_RETRY_HOPS, Retention, RoutedSignal,
    RoutedUpdate, SignalWithStartParams, Started, StopAck, UpdateWithStartParams,
};
use super::stream_hub::{
    ChangeSubscription, DurableSubscription, EventSubscription, ProgressSubscription, StreamHub,
};

/// Why a [`HarvestSqlite`] call failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HarvestSqliteError {
    /// The backend refused the call or failed to run it.
    #[error(transparent)]
    Sqlite(#[from] SqliteError),
    /// The driver task has stopped, for example during shutdown.
    #[error("the Harvest SQLite driver has stopped")]
    Stopped,
    /// A read task failed before it returned a result.
    #[error("the Harvest SQLite read failed: {0}")]
    Read(String),
    /// The input breaks the workflow's registered `input_schema`. The
    /// Postgres start path refuses it the same way (issue #373).
    #[error("input validation failed: {}", describe_violations(.0))]
    InvalidInput(Vec<SchemaViolation>),
    /// The payload breaks the `arg_schema` of the signal's declarative
    /// `#[signal]` handler. The Postgres signal paths refuse it the same way
    /// (issue #610).
    #[error("signal payload validation failed: {}", describe_violations(.0))]
    InvalidSignal(Vec<SchemaViolation>),
    /// The fleet refused the tenant key or the open (issue #2472).
    #[error(transparent)]
    Fleet(#[from] autumn_web::db::fleet::FleetError),
    /// The tenant's Harvest cannot serve the call (issue #2472).
    #[error("tenant Harvest: {0}")]
    Tenant(String),
    /// A sibling process on this volume drives the Harvest file of the key
    /// (issue #2948). The flock on `<file>.lock` elects one driver for each
    /// file. Retry later, or send the call to the sibling.
    #[error("{key}: another process on this volume drives its Harvest file{}", later(*retry))]
    DrivenElsewhere {
        /// The name of the fleet key.
        key: String,
        /// Whether a retry can succeed. An open finds the lock of a
        /// sibling, and the lock can move. A driver that refused a front
        /// write has lost the file, and a retry reaches the new driver. A
        /// front handle that does not forward the call meets the same
        /// sibling on each retry.
        retry: bool,
    },
    /// No driver answered a write of a front handle in time.
    /// The write never applies. Retry later.
    #[error("{key}: no driver of its Harvest file answered the write in time; retry later")]
    FrontTimeout {
        /// The inbox key of the file.
        key: String,
    },
    /// The driver of the file claimed a write of a front handle, but gave
    /// no answer in time. The write can still apply, so a blind retry can
    /// apply it twice.
    #[error(
        "{key}: the driver of its Harvest file took the write but gave no answer in time; \
         the write can still apply"
    )]
    FrontUnanswered {
        /// The inbox key of the file.
        key: String,
    },
    /// The write committed in the local file, but its WAL frames did not
    /// reach the replica. A takeover can lose it, so the call answers
    /// `503`. Retry later. See `TenantReplica::ship_before_ack`.
    #[error("{key}: the write is not in the replica yet ({reason}); retry later")]
    NotDurable {
        /// The name of the fleet key.
        key: String,
        /// Why the ship failed.
        reason: String,
    },
    /// The driver of the file refused a write of a front handle. The
    /// status and the text are those of the refusal on the driver.
    #[error("{message}")]
    Remote {
        /// The HTTP status of the refusal.
        status: u16,
        /// The text of the refusal.
        message: String,
    },
}

/// The end of the text of [`HarvestSqliteError::DrivenElsewhere`].
const fn later(retry: bool) -> &'static str {
    if retry {
        "; retry later"
    } else {
        "; this process does not send this call to it"
    }
}

fn describe_violations(violations: &[SchemaViolation]) -> String {
    violations
        .iter()
        .map(|violation| {
            violation.field_path.as_ref().map_or_else(
                || violation.message.clone(),
                |path| format!("{path}: {}", violation.message),
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// A signal by business key, with the run that the key resolved to.
///
/// The driver resolves the key and delivers the signal in one command.
/// The refusal is lifted, as each write lifts it. A front gets the same
/// value from the driver of the file.
#[derive(Debug)]
pub struct ByKeySignal {
    /// The run that the key resolved to: the running run of the key, or
    /// else the newest, as on Postgres. `None` when the key has no run.
    pub resolved: Option<ExecutionId>,
    /// The delivery, or the refusal.
    pub delivery: Result<SignalDelivery, HarvestSqliteError>,
}

/// The client of the plugin's SQLite backend.
///
/// The plugin builds one at startup when it runs on SQLite. It is cheap to
/// clone. Get it in a handler as an extractor, or with
/// `state.extension::<HarvestSqlite>()`.
///
/// Writes go to the driver task, one at a time. Reads (`describe`, `list`,
/// `history`) use a read-only connection, so a long activity does not block
/// them.
///
/// ```rust,ignore
/// use autumn_harvest_plugin::sqlite::HarvestSqlite;
///
/// #[post("/orders")]
/// async fn create(harvest: HarvestSqlite) -> AutumnResult<String> {
///     let started = harvest
///         .start("process_order", serde_json::json!({"item": "widget"}), Default::default())
///         .await?;
///     Ok(started.exec_id.to_string())
/// }
/// ```
#[derive(Clone)]
pub struct HarvestSqlite {
    inner: Arc<Inner>,
    /// A tenant handle that a caller holds keeps its tenant open. The
    /// fleet's own copy has none (issue #2472).
    lease: Option<ShardLease>,
}

/// How a handle reads its file.
enum Reads {
    /// One read-only connection, which the driver of this process keeps
    /// fresh.
    Shared(Arc<Mutex<SqliteReader>>),
    /// A new reader for each call, with these codecs and this payload
    /// store. A front handle reads this way, so a read after a restore sees
    /// the restored file.
    PerCall(
        autumn_harvest::payload_codec::PayloadCodecs,
        Option<Arc<autumn_harvest::payload_store::PayloadOffloader>>,
    ),
}

struct Inner {
    /// The driver's runtime holds `AppState`, and `AppState` holds this
    /// handle. So the driver stops on an explicit shutdown, never by a dropped
    /// sender: the plugin's shutdown hook, or [`HarvestSqlite::shutdown`].
    sender: mpsc::Sender<Command>,
    reads: Reads,
    /// The front of a file that another process drives. Each write goes
    /// through the inbox then. `None` on a handle of a driver here.
    front: Option<Arc<super::front::Front>>,
    path: PathBuf,
    workflows: Vec<String>,
    /// The registered definitions, for their input schemas. A stored DAG
    /// name resolves to its trampoline definition.
    infos: autumn_harvest::workflow_table::WorkflowTable<WorkflowInfo>,
    /// The registered definitions that the read routes need (issue #2468).
    catalog: Arc<Catalog>,
    /// The fleet tenant of this Harvest. `None` for the control Harvest.
    tenant: Option<FleetDbKey>,
    /// The slot that the schedule ids of this file name. `None` on the
    /// default slot, on a tenant file and on the control file. See
    /// [`autumn_harvest_sqlite::schedule_key`].
    schedule_slot: Option<autumn_harvest::types::ShardId>,
    /// The retention of this file, which its driver runs (issue #2471).
    retention: Arc<Retention>,
    /// The write fence of a tenant file. `None` for the control Harvest.
    fence: Option<Arc<super::fence::FleetWriteFence>>,
    /// The stream hub of the file, which its driver feeds.
    hub: Arc<StreamHub>,
    /// The ship that each driver call waits for before it answers, when the
    /// replica of the file ships before the acknowledgement. `None` ships on
    /// the sync interval.
    durable: Option<Arc<dyn Fn() -> Result<(), String> + Send + Sync>>,
}

impl std::fmt::Debug for HarvestSqlite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HarvestSqlite")
            .field("path", &self.inner.path)
            .field("tenant", &self.inner.tenant)
            .finish_non_exhaustive()
    }
}

impl HarvestSqlite {
    pub(crate) fn new(
        sender: mpsc::Sender<Command>,
        reader: SqliteReader,
        path: PathBuf,
        catalog: Arc<Catalog>,
        retention: Arc<Retention>,
        hub: Arc<StreamHub>,
    ) -> Self {
        Self::with_reads(
            sender,
            Reads::Shared(Arc::new(Mutex::new(reader))),
            path,
            catalog,
            retention,
            hub,
        )
    }

    /// A front handle of the file at `path`, which another process drives.
    ///
    /// Each read opens a reader of the file for the call. Each write in
    /// [`super::front`] goes through the inbox to the driver of the file.
    /// Every other write answers [`HarvestSqliteError::DrivenElsewhere`].
    pub(crate) fn front(
        path: PathBuf,
        catalog: Arc<Catalog>,
        codecs: autumn_harvest::payload_codec::PayloadCodecs,
        offloader: Option<Arc<autumn_harvest::payload_store::PayloadOffloader>>,
        retention: Arc<Retention>,
        front: super::front::Front,
    ) -> Self {
        // No task reads the channel, so each other command fails at once.
        let (sender, _) = mpsc::channel(1);
        let mut handle = Self::with_reads(
            sender,
            Reads::PerCall(codecs, offloader),
            path,
            catalog,
            retention,
            Arc::new(StreamHub::default()),
        );
        if let Some(inner) = Arc::get_mut(&mut handle.inner) {
            inner.front = Some(Arc::new(front));
        }
        handle
    }

    /// Mark this front handle as the handle of a file of another host. A
    /// read of the fan-out then goes to its owner. Any other handle stays
    /// as it is.
    #[must_use]
    pub(crate) fn of_another_host(mut self) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner)
            && let Some(front) = inner.front.take()
        {
            inner.front = Some(match Arc::try_unwrap(front) {
                Ok(front) => Arc::new(front.of_another_host()),
                Err(shared) => shared,
            });
        }
        self
    }

    /// Whether this is the front handle of a file of another host.
    pub(crate) fn is_of_another_host(&self) -> bool {
        self.inner
            .front
            .as_ref()
            .is_some_and(|front| front.is_of_another_host())
    }

    fn with_reads(
        sender: mpsc::Sender<Command>,
        reads: Reads,
        path: PathBuf,
        catalog: Arc<Catalog>,
        retention: Arc<Retention>,
        hub: Arc<StreamHub>,
    ) -> Self {
        let mut workflows: Vec<String> = catalog
            .workflows
            .iter()
            .map(|info| info.name.to_owned())
            .collect();
        workflows.sort();
        workflows.dedup();
        let infos: autumn_harvest::workflow_table::WorkflowTable<WorkflowInfo> = catalog
            .workflows
            .iter()
            .map(|info| (info.name.to_owned(), info.clone()))
            .collect();
        Self {
            inner: Arc::new(Inner {
                sender,
                reads,
                front: None,
                path,
                workflows,
                infos,
                catalog,
                tenant: None,
                schedule_slot: None,
                retention,
                fence: None,
                hub,
                durable: None,
            }),
            lease: None,
        }
    }

    /// Whether this is a front handle: another process drives the file.
    pub(crate) fn is_front(&self) -> bool {
        self.inner.front.is_some()
    }

    /// Mark a new handle as the Harvest of fleet tenant `key`.
    pub(crate) fn for_tenant(mut self, key: FleetDbKey) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.tenant = Some(key);
        }
        self
    }

    /// Mark a new handle as a slot file off the default slot. Its schedule
    /// ids then name `slot`.
    pub(crate) fn with_schedule_slot(
        mut self,
        slot: Option<autumn_harvest::types::ShardId>,
    ) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.schedule_slot = slot;
        }
        self
    }

    /// Mark a new handle as served behind `fence`. A call that the stopped
    /// driver of a tripped fence leaves unanswered returns
    /// [`SqliteError::Fenced`].
    pub(crate) fn fenced_by(mut self, fence: Arc<super::fence::FleetWriteFence>) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.fence = Some(fence);
        }
        self
    }

    /// The error of a call that the driver left unanswered: `Fenced` behind
    /// a tripped fence, else `Stopped`.
    fn unanswered(&self) -> HarvestSqliteError {
        if let Some(front) = &self.inner.front {
            return HarvestSqliteError::DrivenElsewhere {
                key: front.key().to_owned(),
                retry: false,
            };
        }
        match &self.inner.fence {
            Some(fence) if fence.tripped() => super::fence::fenced(
                "this host no longer holds the slot of the tenant; the driver stopped",
            ),
            _ => HarvestSqliteError::Stopped,
        }
    }

    /// Follow the live progress chunks of `exec` in this process.
    ///
    /// Each workflow chunk of a committed cycle comes, then each activity
    /// chunk as its attempt sends it. Nothing is stored, so a chunk sent
    /// before the call never comes. The Postgres equivalent is `LISTEN` on
    /// the progress channel of the run. A run that another process drives
    /// sends nothing here.
    #[must_use]
    pub fn subscribe_progress(&self, exec: ExecutionId) -> ProgressSubscription {
        self.inner.hub.subscribe_progress(exec)
    }

    /// Follow the durable stream wakes of `exec` in this process.
    ///
    /// A wake comes after a committed cycle offered durable chunks. Read the
    /// stored chunks again when it comes. Wakes that come before a wait
    /// merge into one.
    #[must_use]
    pub fn subscribe_durable(&self, exec: ExecutionId) -> DurableSubscription {
        self.inner.hub.subscribe_durable(exec)
    }

    /// Follow the event wakes of `exec` in this process.
    ///
    /// A wake comes after a committed write appended events to the run, or
    /// changed its triage tags or search attributes. Read the events again
    /// when it comes. Wakes that come before a wait merge into one. The
    /// Postgres equivalent is `LISTEN` on the events channel.
    #[must_use]
    pub fn subscribe_events(&self, exec: ExecutionId) -> EventSubscription {
        self.inner.hub.subscribe_events(exec)
    }

    /// Follow the changes of every run of this file in this process.
    ///
    /// The Postgres equivalent is `LISTEN` on the events channel of each
    /// shard, as the change stream does.
    pub(crate) fn subscribe_changes(&self) -> ChangeSubscription {
        self.inner.hub.subscribe_changes()
    }

    /// Note the changes of every run of this file on `signal`, which the
    /// files of a fleet share. See [`StreamHub::subscribe_changes_into`].
    pub(crate) fn subscribe_changes_into(
        &self,
        signal: Arc<crate::stream_core::WorkflowChangeSignal>,
        end: super::stream_hub::ChangeEnd,
    ) -> ChangeSubscription {
        self.inner.hub.subscribe_changes_into(signal, end)
    }

    /// A copy that keeps its tenant database open while it lives.
    pub(crate) fn with_lease(mut self, lease: ShardLease) -> Self {
        self.lease = Some(lease);
        self
    }

    /// The fleet tenant of this Harvest, or `None` for the control Harvest.
    #[must_use]
    pub fn tenant(&self) -> Option<&FleetDbKey> {
        self.inner.tenant.as_ref()
    }

    /// The slot that the schedule ids of this file name, if any.
    pub(crate) fn schedule_slot(&self) -> Option<autumn_harvest::types::ShardId> {
        self.inner.schedule_slot
    }

    /// The id of the schedule of `workflow_name` in this file.
    ///
    /// Each slot file of an `all_writable_shards` schedule holds its own
    /// row. Off the default slot, its id names the slot, so a by-id route
    /// reaches one row.
    #[must_use]
    pub fn schedule_id(&self, workflow_name: &str) -> uuid::Uuid {
        autumn_harvest_sqlite::schedule_id_on(workflow_name, self.inner.schedule_slot)
    }

    /// The Harvest database file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    /// Check `input` against the `input_schema` of `workflow_name`.
    ///
    /// A workflow with no schema, or an unknown name, passes. `start` and
    /// `signal_with_start` call this first.
    ///
    /// # Errors
    ///
    /// Returns every violation of the schema.
    pub fn validate_input(
        &self,
        workflow_name: &str,
        input: &Value,
    ) -> Result<(), Vec<SchemaViolation>> {
        self.inner
            .infos
            .get(workflow_name)
            .map_or(Ok(()), |info| info.validate_input(input))
    }

    /// The registered workflow names, sorted.
    #[must_use]
    pub fn workflow_names(&self) -> &[String] {
        &self.inner.workflows
    }

    /// The registered workflow definition of `name`, if any.
    #[must_use]
    pub fn workflow_info(&self, name: &str) -> Option<&WorkflowInfo> {
        self.inner.infos.get(name)
    }

    /// Whether a registered handler serves the workflow type `name`. A
    /// stored DAG name is served by its trampoline.
    #[must_use]
    pub fn serves_workflow(&self, name: &str) -> bool {
        self.inner.infos.contains_key(name)
    }

    pub(super) async fn call<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<T>) -> Command,
    ) -> Result<T, HarvestSqliteError> {
        let (answer, durable) = self.call_keeping(command).await?;
        durable?;
        Ok(answer)
    }

    /// As [`call`](Self::call), but a failed ship to the replica comes back
    /// beside the answer. The write committed in the local file, so a caller
    /// that must undo it gets what it needs.
    async fn call_keeping<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<T>) -> Command,
    ) -> Result<(T, Result<(), HarvestSqliteError>), HarvestSqliteError> {
        let (reply, response) = oneshot::channel();
        self.inner
            .sender
            .send(command(reply))
            .await
            .map_err(|_| self.unanswered())?;
        let answer = response.await.map_err(|_| self.unanswered())?;
        Ok((answer, self.await_replica().await))
    }

    /// Wait until the replica holds each frame that the driver committed, when
    /// the file ships before the acknowledgement. Each driver call waits for
    /// it before it answers, so the caller never sees a write that a takeover
    /// can lose.
    async fn await_replica(&self) -> Result<(), HarvestSqliteError> {
        let Some(durable) = self.inner.durable.clone() else {
            return Ok(());
        };
        let key = self
            .inner
            .tenant
            .as_ref()
            .map_or_else(|| self.inner.path.display().to_string(), FleetDbKey::name);
        tokio::task::spawn_blocking(move || durable())
            .await
            .map_err(|error| error.to_string())
            .and_then(|shipped| shipped)
            .map_err(|reason| HarvestSqliteError::NotDurable { key, reason })
    }

    /// Mark a new handle as one whose driver calls wait for `ship` before
    /// they answer. See `TenantReplica::ship_before_ack`.
    pub(crate) fn durable_by(
        mut self,
        ship: Arc<dyn Fn() -> Result<(), String> + Send + Sync>,
    ) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.durable = Some(ship);
        }
        self
    }

    /// A runtime reply, with a schema refusal lifted to its own variant.
    pub(super) fn lift<T>(reply: Result<T, SqliteError>) -> Result<T, HarvestSqliteError> {
        reply.map_err(|error| match error {
            SqliteError::SignalPayloadInvalid { violations, .. } => {
                HarvestSqliteError::InvalidSignal(violations)
            }
            SqliteError::WorkflowInputInvalid { violations, .. } => {
                HarvestSqliteError::InvalidInput(violations)
            }
            other => HarvestSqliteError::Sqlite(other),
        })
    }

    /// The registered definitions that the read routes need.
    pub(crate) fn catalog(&self) -> &Catalog {
        &self.inner.catalog
    }

    /// The retention of this file (issue #2471).
    pub(crate) fn retention(&self) -> &Arc<Retention> {
        &self.inner.retention
    }

    /// Run `job` on the driver task, in turn with every other write (issue
    /// #2471). The admin routes change schedules through it.
    pub(crate) async fn run<T: Send + 'static>(
        &self,
        job: impl FnOnce(&mut autumn_harvest_sqlite::SqliteRuntime) -> T + Send + 'static,
    ) -> Result<T, HarvestSqliteError> {
        self.call(|reply| {
            Command::Run(Box::new(move |runtime| {
                let _ = reply.send(job(runtime));
            }))
        })
        .await
    }

    /// As [`run`](Self::run), but a failed ship to the replica comes back
    /// beside the result of `job`, which committed in the local file.
    pub(crate) async fn run_keeping<T: Send + 'static>(
        &self,
        job: impl FnOnce(&mut autumn_harvest_sqlite::SqliteRuntime) -> T + Send + 'static,
    ) -> Result<(T, Result<(), HarvestSqliteError>), HarvestSqliteError> {
        self.call_keeping(|reply| {
            Command::Run(Box::new(move |runtime| {
                let _ = reply.send(job(runtime));
            }))
        })
        .await
    }

    /// Wait until the driver is idle: a pass after this call made no
    /// progress. A wake sweep runs a woken tenant with it.
    pub(crate) async fn settle(&self) -> Result<(), HarvestSqliteError> {
        self.call(|reply| Command::Settle { reply }).await
    }

    /// Run `read` on the read-only connection, off the async runtime.
    pub(crate) async fn read<T: Send + 'static>(
        &self,
        read: impl FnOnce(&SqliteReader) -> Result<T, SqliteError> + Send + 'static,
    ) -> Result<T, HarvestSqliteError> {
        let reader = match &self.inner.reads {
            Reads::Shared(reader) => Ok(Arc::clone(reader)),
            Reads::PerCall(codecs, offloader) => {
                Err((self.inner.path.clone(), codecs.clone(), offloader.clone()))
            }
        };
        tokio::task::spawn_blocking(move || match reader {
            Ok(reader) => {
                let reader = reader.lock().unwrap_or_else(PoisonError::into_inner);
                read(&reader)
            }
            Err((path, codecs, offloader)) => {
                let reader = SqliteReader::open(&path)?;
                reader.set_payload_store(codecs, offloader)?;
                read(&reader)
            }
        })
        .await
        .map_err(|error| HarvestSqliteError::Read(error.to_string()))?
        .map_err(HarvestSqliteError::from)
    }

    /// Stop the driver and release the writer lock on the Harvest file.
    ///
    /// The driver finishes the command or pass in flight first. It returns
    /// once the lock is free, so another runtime can open the file. Every
    /// later call returns [`HarvestSqliteError::Stopped`]. The plugin's
    /// shutdown hook does the same, so an app does not need to call this.
    ///
    /// The fleet owns the driver of a tenant Harvest. Close the tenant
    /// database to stop it.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestSqliteError::Stopped`] when the driver had already
    /// stopped, and [`HarvestSqliteError::Tenant`] for a tenant Harvest.
    pub async fn shutdown(&self) -> Result<(), HarvestSqliteError> {
        if self.inner.front.is_some() {
            return Ok(());
        }
        if let Some(key) = &self.inner.tenant {
            return Err(HarvestSqliteError::Tenant(format!(
                "the fleet owns the driver of {key}: close the tenant database to stop it"
            )));
        }
        self.call(|reply| Command::Shutdown { reply: Some(reply) })
            .await
    }

    /// Start a run of `workflow_name`.
    ///
    /// A start that a debounce, a batch or a throttle can hold is refused.
    /// Use [`admit`](Self::admit) for it.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal, such as an unknown workflow, a
    /// rejected reuse policy or [`SqliteError::DeferrableStart`], or
    /// [`HarvestSqliteError::Stopped`].
    pub async fn start(
        &self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
    ) -> Result<StartOutcome, HarvestSqliteError> {
        Ok(self
            .start_with_state(workflow_name, input, options)
            .await?
            .outcome)
    }

    /// [`start`](Self::start), and the state of the run right after it.
    pub(crate) async fn start_with_state(
        &self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
    ) -> Result<Started<StartOutcome>, HarvestSqliteError> {
        if let Some(front) = &self.inner.front {
            // The driver of the file checks a keyed input after its claim
            // read, so the front sends a keyed start unchecked.
            if options.idempotency_key.is_none() {
                self.validate_input(workflow_name, &input)
                    .map_err(HarvestSqliteError::InvalidInput)?;
            }
            return front
                .started(
                    workflow_name,
                    input,
                    options,
                    super::front::StartMode::Start,
                )
                .await;
        }
        if let Some(started) = self.replayed_start(workflow_name, &options).await? {
            return Ok(started);
        }
        self.validate_input(workflow_name, &input)
            .map_err(HarvestSqliteError::InvalidInput)?;
        let workflow_name = workflow_name.to_owned();
        Ok(self
            .call(|reply| Command::Start {
                workflow_name,
                input,
                options,
                reply,
            })
            .await??)
    }

    /// Start a run of `workflow_name`, or hold it under the admission
    /// options of its type, as
    /// [`SqliteRuntime::admit_start`](autumn_harvest_sqlite::SqliteRuntime::admit_start)
    /// does. The driver fires a held start when it is due.
    ///
    /// # Errors
    ///
    /// Returns the refusals of [`start`](Self::start), except
    /// [`SqliteError::DeferrableStart`], or
    /// [`SqliteError::InvalidAdmission`] for options that conflict.
    pub async fn admit(
        &self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
    ) -> Result<Admission, HarvestSqliteError> {
        Ok(self
            .admit_with_state(workflow_name, input, options)
            .await?
            .admission)
    }

    /// [`admit`](Self::admit), and the state of a run that it started. The
    /// start route and the triggers use it.
    pub(crate) async fn admit_with_state(
        &self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
    ) -> Result<Admitted, HarvestSqliteError> {
        if let Some(front) = &self.inner.front {
            // As in `start_with_state`, the driver checks a keyed input.
            if options.idempotency_key.is_none() {
                self.validate_input(workflow_name, &input)
                    .map_err(HarvestSqliteError::InvalidInput)?;
            }
            return front.admitted(workflow_name, input, options).await;
        }
        if let Some(started) = self.replayed_start(workflow_name, &options).await? {
            return Ok(Admitted::replayed(started));
        }
        self.validate_input(workflow_name, &input)
            .map_err(HarvestSqliteError::InvalidInput)?;
        let workflow_name = workflow_name.to_owned();
        Ok(self
            .call(|reply| Command::Admit {
                workflow_name,
                input,
                options,
                reply,
            })
            .await??)
    }

    /// The run of a live claim of the key in `options`, for a retry of a
    /// committed keyed start. `None` for a start with no key.
    ///
    /// A retry creates no new work, so it skips the checks of a fresh
    /// start: the input schema, the input cap and the admission options.
    /// The Postgres start route reads its claim first for the same reason.
    /// A claim on a run of another tenant is a miss. On a front, the driver
    /// of the file answers the read.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the read, or [`HarvestSqliteError::Stopped`].
    pub(crate) async fn replayed_start(
        &self,
        workflow_name: &str,
        options: &StartOptions,
    ) -> Result<Option<Started<StartOutcome>>, HarvestSqliteError> {
        let Some(key) = options.idempotency_key.clone() else {
            return Ok(None);
        };
        self.forward(super::forwarded::ReplayStart {
            workflow_name: workflow_name.to_owned(),
            key,
            tenant: options.tenant.clone(),
        })
        .await
    }

    /// Return the newest run of the key in `options`, in any state, or else
    /// start one. The outbox relay starts each row with this (issue #2470).
    ///
    /// The runtime checks the input schema of a fresh run only. A row whose
    /// run already exists is marked delivered, whatever its input.
    pub(crate) async fn start_once(
        &self,
        workflow_name: &str,
        input: Value,
        options: StartOptions,
    ) -> Result<StartOutcome, HarvestSqliteError> {
        if let Some(front) = &self.inner.front {
            return front
                .started(workflow_name, input, options, super::front::StartMode::Once)
                .await
                .map(|started| started.outcome);
        }
        let workflow_name = workflow_name.to_owned();
        Self::lift(
            self.call(|reply| Command::StartOnce {
                workflow_name,
                input,
                options,
                reply,
            })
            .await?,
        )
    }

    /// Start a run and signal it, or signal the run that exists, in one
    /// transaction.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn signal_with_start(
        &self,
        request: SignalWithStartParams,
    ) -> Result<SignalWithStartOutcome, HarvestSqliteError> {
        Ok(self.signal_with_start_state(request).await?.outcome)
    }

    /// [`signal_with_start`](Self::signal_with_start), and the state of the
    /// run right after it.
    pub(crate) async fn signal_with_start_state(
        &self,
        request: SignalWithStartParams,
    ) -> Result<Started<SignalWithStartOutcome>, HarvestSqliteError> {
        // The runtime checks the start input only when it creates a run, and
        // the signal only after the key probe, as Postgres does (issue
        // #2467). So an attach needs no input, and a delivered keyed retry
        // stays a duplicate.
        self.forward(request).await
    }

    /// Start a run of the key, or attach to its live run, and admit one
    /// update in the same call.
    ///
    /// The handler runs in the call, so the outcome carries its result. A
    /// fresh start and its update commit together.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`]. A
    /// start input that fails the schema is
    /// [`HarvestSqliteError::InvalidInput`].
    pub(crate) async fn update_with_start(
        &self,
        request: UpdateWithStartParams,
    ) -> Result<UpdateWithStartOutcome, HarvestSqliteError> {
        self.forward(request).await
    }

    /// Run the write `write` on the driver of the file.
    ///
    /// A driver handle runs it here. A front handle sends it through the
    /// inbox, and the driver of the file runs the same
    /// [`Forward::apply`](super::front::Forward::apply). So each process
    /// answers the write as the driver does.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the write, or an error of the inbox.
    pub(crate) async fn forward<W: super::front::Forward>(
        &self,
        write: W,
    ) -> Result<W::Output, HarvestSqliteError> {
        if let Some(front) = &self.inner.front {
            return front.write(write).await;
        }
        write.apply(self).await
    }

    /// Signal one run. Returns `false` when the idempotency key was already
    /// delivered.
    ///
    /// A signal to a `FAILED` run with a live retry reaches the retry, as on
    /// Postgres (issue #843). [`signal_routed`](Self::signal_routed) names
    /// the run that took it.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal, such as a terminal run, or
    /// [`HarvestSqliteError::Stopped`].
    pub async fn signal(
        &self,
        exec: ExecutionId,
        name: &str,
        payload: Value,
        idempotency_key: Option<String>,
    ) -> Result<bool, HarvestSqliteError> {
        Ok(self
            .signal_routed(exec, name, payload, idempotency_key)
            .await?
            .delivered)
    }

    /// [`signal`](Self::signal), and name the run that took the signal.
    ///
    /// # Errors
    ///
    /// The errors of [`signal`](Self::signal).
    pub async fn signal_routed(
        &self,
        exec: ExecutionId,
        name: &str,
        payload: Value,
        idempotency_key: Option<String>,
    ) -> Result<RoutedSignal, HarvestSqliteError> {
        let name = name.to_owned();
        if let Some(front) = &self.inner.front {
            return front.signal(exec, name, payload, idempotency_key).await;
        }
        Self::lift(
            self.call(|reply| Command::Signal {
                exec,
                name,
                payload,
                idempotency_key,
                reply,
            })
            .await?,
        )
    }

    /// Signal the running run of a `(workflow_name, workflow_id)` key.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn signal_by_workflow_id(
        &self,
        workflow_name: &str,
        workflow_id: &str,
        name: &str,
        payload: Value,
        idempotency_key: Option<String>,
    ) -> Result<SignalDelivery, HarvestSqliteError> {
        self.signal_by_key(workflow_name, workflow_id, name, payload, idempotency_key)
            .await?
            .delivery
    }

    /// [`signal_by_workflow_id`](Self::signal_by_workflow_id), with the run
    /// that the key resolved to in the same driver command.
    ///
    /// A front handle sends the call to the driver of the file. The driver
    /// then resolves the key and delivers the signal in one command.
    pub(crate) async fn signal_by_key(
        &self,
        workflow_name: &str,
        workflow_id: &str,
        name: &str,
        payload: Value,
        idempotency_key: Option<String>,
    ) -> Result<ByKeySignal, HarvestSqliteError> {
        let (workflow_name, workflow_id, name) = (
            workflow_name.to_owned(),
            workflow_id.to_owned(),
            name.to_owned(),
        );
        if let Some(front) = &self.inner.front {
            return front
                .signal_by_key(workflow_name, workflow_id, name, payload, idempotency_key)
                .await;
        }
        let KeyedSignal { resolved, delivery } = self
            .call(|reply| Command::SignalByWorkflowId {
                workflow_name,
                workflow_id,
                name,
                payload,
                idempotency_key,
                reply,
            })
            .await?;
        Ok(ByKeySignal {
            resolved,
            delivery: Self::lift(delivery),
        })
    }

    /// Ask a run to cancel. The next drive replays it with the reason set.
    ///
    /// A cancelled run and a repeat request answer with `newly: false`. A
    /// `FAILED` run with a live retry hands the request to the retry.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal, such as a run that ended another way,
    /// or [`HarvestSqliteError::Stopped`].
    pub async fn cancel(
        &self,
        exec: ExecutionId,
        reason: &str,
    ) -> Result<StopAck, HarvestSqliteError> {
        let reason = reason.to_owned();
        if let Some(front) = &self.inner.front {
            return front.stop(exec, reason, false).await;
        }
        Ok(self
            .call(|reply| Command::Cancel {
                exec,
                reason,
                reply,
            })
            .await??)
    }

    /// End a run `TERMINATED` at once.
    ///
    /// A terminal run answers with `newly: false`. A `FAILED` run with a live
    /// retry hands the request to the retry.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn terminate(
        &self,
        exec: ExecutionId,
        reason: &str,
    ) -> Result<StopAck, HarvestSqliteError> {
        let reason = reason.to_owned();
        if let Some(front) = &self.inner.front {
            return front.stop(exec, reason, true).await;
        }
        Ok(self
            .call(|reply| Command::Terminate {
                exec,
                reason,
                reply,
            })
            .await??)
    }

    /// Destroy the write ledger digest key of `exec` (issue #3075).
    ///
    /// An erasure destroys the key of each run that it erases. This call
    /// destroys the key of one run on its own. It runs
    /// `SqliteRuntime::destroy_write_ledger_key` on the driver task. No
    /// ledger row changes, so the keyed chain still verifies. The delete
    /// zeroes the freed page, so the live file and the root cannot
    /// recompute an old digest of the run. A fleet replica or a restore from
    /// before the call keeps the sealed key until that copy expires.
    ///
    /// Returns `true` when a live key was deleted.
    ///
    /// # Errors
    ///
    /// Returns the store error, or [`HarvestSqliteError::Stopped`].
    pub async fn destroy_write_ledger_key(
        &self,
        exec: ExecutionId,
    ) -> Result<bool, HarvestSqliteError> {
        Ok(self
            .run(move |runtime| runtime.destroy_write_ledger_key(exec))
            .await??)
    }

    /// Pause a run, as `SqliteRuntime::pause_workflow` does.
    ///
    /// A paused run runs no cycle until a resume. A repeat call answers with
    /// `newly_paused: false` and the first provenance. A `FAILED` run with a
    /// live retry hands the call to the retry, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal, such as a terminal run or a reason
    /// that is too long, or [`HarvestSqliteError::Stopped`].
    pub async fn pause_workflow(
        &self,
        exec: ExecutionId,
        reason: Option<&str>,
        actor: &str,
    ) -> Result<PausedWorkflowExecution, HarvestSqliteError> {
        self.forward(super::forwarded::PauseWorkflow {
            exec,
            reason: reason.map(ToOwned::to_owned),
            actor: actor.to_owned(),
        })
        .await
    }

    /// Resume a paused run, as `SqliteRuntime::resume_workflow` does.
    ///
    /// A run that is not paused answers with `newly_resumed: false` and its
    /// state. A `FAILED` run with a live retry hands the call to the retry,
    /// as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn resume_workflow(
        &self,
        exec: ExecutionId,
        actor: &str,
    ) -> Result<ResumedWorkflowExecution, HarvestSqliteError> {
        self.forward(super::forwarded::ResumeWorkflow {
            exec,
            actor: actor.to_owned(),
        })
        .await
    }

    /// Hold the tasks of the activity type `activity_name`, as
    /// `SqliteRuntime::pause_activity` does.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal, such as a bad name, or
    /// [`HarvestSqliteError::Stopped`].
    pub async fn pause_activity(
        &self,
        activity_name: &str,
        reason: &str,
        paused_by: &str,
    ) -> Result<ActivityPauseOutcome, HarvestSqliteError> {
        self.forward(super::forwarded::PauseActivity {
            activity: activity_name.to_owned(),
            reason: reason.to_owned(),
            paused_by: paused_by.to_owned(),
        })
        .await
    }

    /// Release the hold on the activity type `activity_name`, as
    /// `SqliteRuntime::resume_activity` does.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn resume_activity(
        &self,
        activity_name: &str,
    ) -> Result<ActivityResumeOutcome, HarvestSqliteError> {
        self.forward(super::forwarded::ResumeActivity {
            activity: activity_name.to_owned(),
        })
        .await
    }

    /// Hold the activity tasks of the queue `queue_name`, as
    /// `SqliteRuntime::pause_queue` does.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal, such as a bad name or a blank reason,
    /// or [`HarvestSqliteError::Stopped`].
    pub async fn pause_queue(
        &self,
        queue_name: &str,
        reason: &str,
        actor: &str,
    ) -> Result<PauseOutcome, HarvestSqliteError> {
        self.forward(super::forwarded::PauseQueue {
            queue: queue_name.to_owned(),
            reason: reason.to_owned(),
            actor: actor.to_owned(),
        })
        .await
    }

    /// Release the hold on the queue `queue_name`, as
    /// `SqliteRuntime::resume_queue` does.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn resume_queue(
        &self,
        queue_name: &str,
        actor: &str,
    ) -> Result<ResumeOutcome, HarvestSqliteError> {
        self.forward(super::forwarded::ResumeQueue {
            queue: queue_name.to_owned(),
            actor: actor.to_owned(),
        })
        .await
    }

    /// Set the weight of `fairness_key` in `queue_name`, as
    /// `SqliteRuntime::set_fairness_weight` does.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal, such as a bad weight or a queue at
    /// the cap, or [`HarvestSqliteError::Stopped`].
    pub async fn set_fairness_weight(
        &self,
        queue_name: &str,
        fairness_key: &str,
        weight: f64,
        actor: &str,
    ) -> Result<FairnessWeight, HarvestSqliteError> {
        self.forward(super::forwarded::SetFairnessWeight {
            queue: queue_name.to_owned(),
            key: fairness_key.to_owned(),
            weight,
            actor: actor.to_owned(),
        })
        .await
    }

    /// Set the priority of the task `task_id`, as
    /// `SqliteRuntime::set_task_priority` does.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn set_task_priority(
        &self,
        task_id: &str,
        priority: autumn_harvest::types::Priority,
    ) -> Result<autumn_harvest_sqlite::TaskPriorityWrite, HarvestSqliteError> {
        self.forward(super::forwarded::SetTaskPriority {
            task_id: task_id.to_owned(),
            priority,
        })
        .await
    }

    /// Remove the weight override of `fairness_key` in `queue_name`, as
    /// `SqliteRuntime::clear_fairness_weight` does. Returns `true` when an
    /// override went.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn clear_fairness_weight(
        &self,
        queue_name: &str,
        fairness_key: &str,
    ) -> Result<bool, HarvestSqliteError> {
        self.forward(super::forwarded::ClearFairnessWeight {
            queue: queue_name.to_owned(),
            key: fairness_key.to_owned(),
        })
        .await
    }

    /// Each weight override of `queue_name`, by key. The reader serves it,
    /// so a front handle reads the overrides that the driver stores.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub async fn list_fairness_weights(
        &self,
        queue_name: &str,
    ) -> Result<Vec<FairnessWeight>, HarvestSqliteError> {
        let queue = queue_name.to_owned();
        self.read(move |reader| reader.list_fairness_weights(&queue))
            .await
    }

    /// The build policy of each queue of this file. The reader serves it.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub async fn list_build_policies(&self) -> Result<Vec<BuildPolicy>, HarvestSqliteError> {
        self.read(SqliteReader::list_build_policies).await
    }

    /// The compat pairs of this file. The reader serves it.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub async fn list_build_compat(&self) -> Result<Vec<BuildCompatEntry>, HarvestSqliteError> {
        self.read(SqliteReader::list_build_compat).await
    }

    /// The open runs and the pending tasks of each build of this file. The
    /// worker counts are zero. The caller reads them from the registry.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub async fn build_reachability(&self) -> Result<Vec<BuildReachability>, HarvestSqliteError> {
        self.read(SqliteReader::build_reachability).await
    }

    /// Whether a write on this file retired the keyed ramp of `queue_name`
    /// to `target_build_id` with the request id `ramp_id`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub async fn ramp_retired(
        &self,
        queue_name: &str,
        target_build_id: &str,
        ramp_id: uuid::Uuid,
    ) -> Result<bool, HarvestSqliteError> {
        let (queue, target) = (queue_name.to_owned(), target_build_id.to_owned());
        self.read(move |reader| reader.build_ramp_retired(&queue, &target, ramp_id))
            .await
    }

    /// Set the base build of `queue_name`, as
    /// `SqliteRuntime::set_build_policy` does.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn set_build_policy(
        &self,
        queue_name: &str,
        build_id: &str,
        deployment_name: Option<&str>,
        ramp_id: uuid::Uuid,
    ) -> Result<BuildPolicy, HarvestSqliteError> {
        self.forward(super::forwarded::SetBuildPolicy {
            queue: queue_name.to_owned(),
            build: build_id.to_owned(),
            deployment: deployment_name.map(str::to_owned),
            ramp_id,
        })
        .await
    }

    /// Ramp the new starts of `queue_name`, as
    /// `SqliteRuntime::set_build_ramp` does.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn set_build_ramp(
        &self,
        queue_name: &str,
        target_build_id: &str,
        percent: i32,
        ramp_id: uuid::Uuid,
    ) -> Result<BuildPolicy, HarvestSqliteError> {
        self.forward(super::forwarded::SetBuildRamp {
            queue: queue_name.to_owned(),
            target: target_build_id.to_owned(),
            percent,
            ramp_id,
        })
        .await
    }

    /// End the ramp of `queue_name`, as `SqliteRuntime::clear_build_ramp`
    /// does. `None` when the queue has no policy.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn clear_build_ramp(
        &self,
        queue_name: &str,
    ) -> Result<Option<BuildPolicy>, HarvestSqliteError> {
        self.forward(super::forwarded::ClearBuildRamp {
            queue: queue_name.to_owned(),
        })
        .await
    }

    /// Clear the ramp of `queue_name` when it still ramps `base` to
    /// `target` at `step`, as `SqliteRuntime::abort_build_ramp` does.
    /// Returns `true` when this call cleared it.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn abort_build_ramp(
        &self,
        queue_name: &str,
        base: &str,
        target: &str,
        step: jiff::Timestamp,
    ) -> Result<bool, HarvestSqliteError> {
        self.forward(super::forwarded::AbortBuildRamp {
            queue: queue_name.to_owned(),
            base: base.to_owned(),
            target: target.to_owned(),
            step,
        })
        .await
    }

    /// Declare a compat pair, as `SqliteRuntime::declare_build_compat`
    /// does.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn declare_build_compat(
        &self,
        build_id: &str,
        compatible_with: &str,
    ) -> Result<BuildCompatEntry, HarvestSqliteError> {
        self.forward(super::forwarded::DeclareBuildCompat {
            build: build_id.to_owned(),
            with: compatible_with.to_owned(),
        })
        .await
    }

    /// Revoke a compat pair, as `SqliteRuntime::revoke_build_compat` does.
    /// Returns `true` when a pair went.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn revoke_build_compat(
        &self,
        build_id: &str,
        compatible_with: &str,
    ) -> Result<bool, HarvestSqliteError> {
        self.forward(super::forwarded::RevokeBuildCompat {
            build: build_id.to_owned(),
            with: compatible_with.to_owned(),
        })
        .await
    }

    /// Every held queue with its held backlog, oldest hold first.
    ///
    /// The reader serves it, so a front handle reads the holds that the
    /// driver of the file stores.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub async fn list_paused_queues(&self) -> Result<Vec<PausedQueue>, HarvestSqliteError> {
        self.read(SqliteReader::list_paused_queues).await
    }

    /// Call a query handler. The replay runs on this task, not the driver.
    ///
    /// A front handle sends the query to the driver of the file. The
    /// replay needs the workflow code and the state of a runtime, which
    /// only the driver holds.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub async fn query(
        &self,
        exec: ExecutionId,
        name: &str,
        args: Value,
    ) -> Result<Value, HarvestSqliteError> {
        let name = name.to_owned();
        if let Some(front) = &self.inner.front {
            return front.query(exec, name, args).await;
        }
        let replay = self
            .call(|reply| Command::Query {
                exec,
                name,
                args,
                reply,
            })
            .await?;
        Ok(replay.await?)
    }

    /// List the query handler names of the live attempt of `exec`, sorted.
    /// The replay runs on this task, not the driver.
    ///
    /// A front handle sends the call to the driver of the file, as a query
    /// goes. The list holds the names that the body registers, so it needs
    /// a replay too.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`].
    pub(crate) async fn query_names(
        &self,
        exec: ExecutionId,
    ) -> Result<Vec<String>, HarvestSqliteError> {
        if let Some(front) = &self.inner.front {
            return front.query_names(exec).await;
        }
        let replay = self
            .run(move |runtime| {
                super::driver::live_attempt(runtime, exec)
                    .map(move |exec| runtime.query_names(exec))
            })
            .await??;
        Ok(replay.await?)
    }

    /// Run an update handler and return its result.
    ///
    /// # Errors
    ///
    /// Returns the backend's refusal or [`HarvestSqliteError::Stopped`]. A
    /// handler error is [`SqliteError::UpdateFailed`].
    pub async fn update(
        &self,
        exec: ExecutionId,
        name: &str,
        input: Value,
    ) -> Result<Value, HarvestSqliteError> {
        let routed = self.update_routed(exec, name, input).await?;
        routed.update.result.map_err(|error| {
            HarvestSqliteError::Sqlite(SqliteError::UpdateFailed {
                execution_id: routed.exec,
                name: name.to_owned(),
                error,
            })
        })
    }

    /// [`update`](Self::update), and return the update id and the run that
    /// took it. A handler error is in the result, because history holds the
    /// admission.
    ///
    /// # Errors
    ///
    /// The errors of [`update`](Self::update), except
    /// [`SqliteError::UpdateFailed`].
    pub async fn update_routed(
        &self,
        exec: ExecutionId,
        name: &str,
        input: Value,
    ) -> Result<RoutedUpdate, HarvestSqliteError> {
        let name = name.to_owned();
        if let Some(front) = &self.inner.front {
            return front.update(exec, name, input).await;
        }
        Ok(self
            .call(|reply| Command::Update {
                exec,
                name,
                input,
                reply,
            })
            .await??)
    }

    /// Replay the dead letter `id` of this file, as
    /// `SqliteRuntime::replay_dead_letter` does. Returns the id that the
    /// replay answers as its task id.
    ///
    /// A front handle sends the replay to the driver of the file.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the runtime, such as
    /// [`SqliteError::DeadLetterNotFound`] for a row that this file does
    /// not hold.
    pub(crate) async fn replay_dead_letter(
        &self,
        id: uuid::Uuid,
    ) -> Result<uuid::Uuid, HarvestSqliteError> {
        if let Some(front) = &self.inner.front {
            return front.replay_dead_letter(id).await;
        }
        Self::lift(
            self.run(move |runtime| runtime.replay_dead_letter(id))
                .await?,
        )
    }

    /// Replay or discard the dead letters of this file that `selection`
    /// matches. A front handle sends the call to the driver of the file.
    ///
    /// # Errors
    ///
    /// Returns a persistence error of the selection. Each row error is in
    /// the result.
    pub(crate) async fn bulk_dead_letters(
        &self,
        selection: autumn_harvest_sqlite::DeadLetterSelection,
        call: super::front::DeadLetterBulk,
    ) -> Result<autumn_harvest::dlq_model::BulkDlqResult, HarvestSqliteError> {
        if let Some(front) = &self.inner.front {
            return front.bulk_dead_letters(selection, call).await;
        }
        Self::lift(
            self.run(move |runtime| match call {
                super::front::DeadLetterBulk::Replay => {
                    runtime.bulk_replay_dead_letters(&selection)
                }
                super::front::DeadLetterBulk::Discard => {
                    runtime.bulk_discard_dead_letters(&selection)
                }
            })
            .await?,
        )
    }

    /// Redrive the dead letters of this file that `filter` matches. A front
    /// handle sends the redrive to the driver of the file.
    ///
    /// # Errors
    ///
    /// Returns a persistence error of the selection. Each row error is in
    /// the result.
    pub(crate) async fn redrive_dead_letters(
        &self,
        filter: autumn_harvest::dlq_model::RedriveFilter,
        reason: Option<String>,
    ) -> Result<autumn_harvest::dlq_model::RedriveResult, HarvestSqliteError> {
        if let Some(front) = &self.inner.front {
            return front.redrive_dead_letters(filter, reason).await;
        }
        Self::lift(
            self.run(move |runtime| runtime.redrive_dead_letters(&filter, reason.as_deref()))
                .await?,
        )
    }

    /// Read one run with its payloads.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, or a
    /// read error.
    pub async fn describe(
        &self,
        exec: ExecutionId,
    ) -> Result<ExecutionDescription, HarvestSqliteError> {
        self.read(move |reader| reader.describe(exec)).await
    }

    /// The verified tenant of one run, or `None` for a run with no tenant
    /// (issue #1977).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, or a
    /// read error.
    pub async fn run_tenant(
        &self,
        exec: ExecutionId,
    ) -> Result<Option<String>, HarvestSqliteError> {
        self.read(move |reader| reader.run_tenant(exec)).await
    }

    /// One page of runs, newest first.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::InvalidFilter`] for a bad filter, or a read
    /// error.
    pub async fn list(&self, filter: ExecutionFilter) -> Result<ExecutionPage, HarvestSqliteError> {
        self.read(move |reader| reader.list_executions(&filter))
            .await
    }

    /// Each open run of `query` that made no progress, with its reason.
    ///
    /// # Errors
    ///
    /// Returns a read error.
    pub async fn stalled(
        &self,
        query: autumn_harvest_sqlite::StalledQuery,
    ) -> Result<Vec<autumn_harvest_sqlite::StalledRun>, HarvestSqliteError> {
        self.read(move |reader| reader.stalled(&query)).await
    }

    /// Each live run of `query` with a large history, the largest first.
    ///
    /// # Errors
    ///
    /// Returns a read error.
    pub async fn history_bloat(
        &self,
        query: autumn_harvest_sqlite::BloatQuery,
    ) -> Result<Vec<autumn_harvest_sqlite::BloatRun>, HarvestSqliteError> {
        self.read(move |reader| reader.history_bloat(&query)).await
    }

    /// The event history of one run, oldest first.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, or a
    /// read error.
    pub async fn history(
        &self,
        exec: ExecutionId,
    ) -> Result<Vec<WorkflowEvent>, HarvestSqliteError> {
        self.read(move |reader| reader.load_history(exec)).await
    }

    /// One page of the event history of one run, oldest first (issue
    /// #2489).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, or a
    /// read error.
    pub async fn history_page(
        &self,
        exec: ExecutionId,
        filter: HistoryFilter,
    ) -> Result<HistoryPage, HarvestSqliteError> {
        self.read(move |reader| reader.history_page(exec, &filter))
            .await
    }

    /// The parent run of `exec`, if it is a child run.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, or a
    /// read error.
    pub async fn parent(
        &self,
        exec: ExecutionId,
    ) -> Result<Option<ExecutionId>, HarvestSqliteError> {
        self.read(move |reader| reader.parent(exec)).await
    }

    /// The result of the logical run that `exec` starts (issue #2489).
    ///
    /// The read follows the `continue_as_new` chain and the workflow retry
    /// chain to the last run, as `GET /workflows/{id}/result` does on
    /// Postgres. A run that is not terminal reads
    /// [`WorkflowResultState::Running`]. The output comes decoded with the
    /// codecs of the handle.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id,
    /// [`SqliteError::RetryChainTooDeep`] for a retry chain past its bound,
    /// or a read error. An output that the codecs cannot decode is a read
    /// error too.
    pub async fn result(&self, exec: ExecutionId) -> Result<WorkflowResult, HarvestSqliteError> {
        self.read(move |reader| {
            let (row, _, _) = last_run_of_chain(reader, exec)?;
            let mut result = compact_result(&row);
            // A client reads plaintext, as the Postgres `WorkflowHandle`
            // decodes with its own codecs. The route keeps the stored form.
            if let Some(output) = result.output.as_mut() {
                *output = reader.decode_column(output)?;
            }
            Ok(result)
        })
        .await
    }

    /// [`result`](Self::result), with the last run that the walk reached.
    pub(crate) async fn chain_result(
        &self,
        exec: ExecutionId,
    ) -> Result<ChainResult, HarvestSqliteError> {
        self.read(move |reader| {
            let (row, last, exhausted) = last_run_of_chain(reader, exec)?;
            Ok(ChainResult {
                result: compact_result(&row),
                last,
                exhausted,
            })
        })
        .await
    }

    /// The run that a by-id route acts on: the running run of the key, or
    /// else the newest run, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::WorkflowIdNotFound`] when the key has no run,
    /// or a read error.
    pub async fn resolve_by_id(
        &self,
        workflow_name: &str,
        workflow_id: &str,
    ) -> Result<ExecutionId, HarvestSqliteError> {
        let (workflow_name, workflow_id) = (workflow_name.to_owned(), workflow_id.to_owned());
        self.read(move |reader| {
            let key = ExecutionFilter::new()
                .workflow_name(workflow_name.clone())
                .workflow_id(workflow_id.clone())
                .limit(1);
            for filter in [key.clone().state("RUNNING").state("PAUSED"), key] {
                let page = reader.list_executions(&filter)?;
                if let Some(exec) = page
                    .executions
                    .first()
                    .and_then(ExecutionSummary::execution_id)
                {
                    return Ok(exec);
                }
            }
            Err(SqliteError::WorkflowIdNotFound {
                workflow_name,
                workflow_id,
            })
        })
        .await
    }

    /// The run that holds the key `(workflow_name, workflow_id)` in this
    /// file, and its state. See `SqliteReader::key_holder`.
    ///
    /// # Errors
    ///
    /// Returns a read error.
    pub(crate) async fn key_holder(
        &self,
        workflow_name: &str,
        workflow_id: &str,
    ) -> Result<Option<(ExecutionId, String)>, HarvestSqliteError> {
        let (workflow_name, workflow_id) = (workflow_name.to_owned(), workflow_id.to_owned());
        self.read(move |reader| reader.key_holder(&workflow_name, &workflow_id))
            .await
    }

    /// The run of a by-id route in this file, as a candidate of a fan-out
    /// over many files. `None` when the file holds no run of the key.
    ///
    /// It picks the run as [`resolve_by_id`](Self::resolve_by_id) does. The
    /// fan-out then ranks the candidates of every file with
    /// `select_resolved_run`, as the Postgres fan-out ranks its shards.
    ///
    /// # Errors
    ///
    /// Returns a read error.
    pub(crate) async fn resolved_run(
        &self,
        workflow_name: &str,
        workflow_id: &str,
    ) -> Result<Option<autumn_harvest::shard_rules::ResolvedRun>, HarvestSqliteError> {
        let (workflow_name, workflow_id) = (workflow_name.to_owned(), workflow_id.to_owned());
        self.read(move |reader| {
            let key = ExecutionFilter::new()
                .workflow_name(workflow_name)
                .workflow_id(workflow_id)
                .limit(1);
            for filter in [key.clone().state("RUNNING").state("PAUSED"), key] {
                let page = reader.list_executions(&filter)?;
                let Some(run) = page.executions.into_iter().next() else {
                    continue;
                };
                let (Some(exec_id), Some(state), Some(started_at)) = (
                    run.execution_id(),
                    run.state.into_value(),
                    run.started_at.into_value(),
                ) else {
                    return Err(SqliteError::Corrupt(
                        "a run row of the by-id key is unreadable".to_owned(),
                    ));
                };
                return Ok(Some(autumn_harvest::shard_rules::ResolvedRun {
                    exec_id,
                    state,
                    started_at,
                }));
            }
            Ok(None)
        })
        .await
    }

    /// Check that the Harvest file answers a read.
    ///
    /// The check opens its own read-only connection. A busy shared reader,
    /// for example under many `/result` long polls, then cannot fail it.
    ///
    /// # Errors
    ///
    /// Returns the open or read error.
    pub async fn ping(&self) -> Result<(), HarvestSqliteError> {
        let path = self.inner.path.clone();
        tokio::task::spawn_blocking(move || {
            SqliteReader::open(&path)?.list_executions(&ExecutionFilter::new().limit(1))
        })
        .await
        .map_err(|error| HarvestSqliteError::Read(error.to_string()))?
        .map(|_| ())
        .map_err(HarvestSqliteError::from)
    }
}

/// The queue of an activity that names none.
pub(super) const DEFAULT_QUEUE: &str = "default";

/// The registered definitions that the read routes need (issue #2468).
///
/// The interface route lists the handlers. The awaitables route replays a
/// run with them, as the drive does.
pub struct Catalog {
    /// The `#[workflow]` definitions.
    pub workflows: Vec<WorkflowInfo>,
    /// The `#[dag]` definitions (issue #2934).
    pub dags: Vec<autumn_harvest::DagInfo>,
    /// The declared attempt cap of each `#[activity]`, by name.
    attempt_caps: HashMap<String, u32>,
    /// The declared `(max_input_bytes, max_result_bytes)` of each
    /// `#[activity]` that declares one, by name. The stack route reads them.
    payload_caps: HashMap<String, (Option<u64>, Option<u64>)>,
    /// Each `#[activity]` by name: its default queue and whether it is
    /// local. The activity pause route refuses a local activity.
    pub activities: std::collections::BTreeMap<String, crate::api::ActivityCatalogEntry>,
    /// The code defaults of each `#[activity]`, by name. The activity
    /// defaults routes read them.
    pub activity_defaults: std::collections::BTreeMap<String, ActivityCode>,
    /// The declared rate limit of each `#[activity]` that has one, by name.
    /// The pacing override routes read it.
    pub rate_limits: std::collections::BTreeMap<String, DeclaredRateLimit>,
    /// The declarative `#[signal]` handlers.
    pub signals: Vec<autumn_harvest::SignalHandlerInfo>,
    /// The declarative `#[query]` handlers.
    pub queries: Vec<autumn_harvest::QueryHandlerInfo>,
    /// The declarative `#[update]` handlers.
    pub updates: Vec<autumn_harvest::UpdateHandlerInfo>,
    /// The workflow names of the code schedules (issue #2471). A `PATCH`
    /// of one sets an override. A `PATCH` of another schedule edits it.
    pub code_schedules: std::collections::BTreeSet<String>,
    /// The run-default cache of every start of this app. The run-defaults
    /// route writes a committed change through to it.
    pub run_defaults: Arc<autumn_harvest::run_defaults::RunDefaultsCache>,
    /// The control database that holds the overrides and the route
    /// completion triggers, when the fleet has ownership on. The defaults
    /// and trigger routes write it there. See
    /// [`Registry::fleet_store`](super::driver::Registry::fleet_store).
    pub fleet_store: Option<std::path::PathBuf>,
    /// The fleet ceiling on the workflow `max_attempts` of a new run.
    pub max_workflow_attempts: Option<u32>,
    /// The worker id of the driver. A session member runs only on the host
    /// that its session pins.
    pub worker_id: String,
    /// The labels of the driver. A row runs only when they meet its
    /// requirements.
    pub worker_labels: HashMap<String, String>,
    /// The `requires` of each `#[activity]` that declares one, by name.
    pub requirements: HashMap<String, String>,
    /// The activities that a circuit breaker of the driver tracks, sorted.
    /// A local activity runs inline, so no breaker tracks it.
    pub breaker_tracked: Vec<String>,
    /// The configuration that `GET /admin/config` reports.
    pub effective_config:
        Option<std::sync::Arc<autumn_harvest::effective_config::EffectiveConfigView>>,
    /// The payload store of the driver, behind its offloader. A read route
    /// that replays or derives from payloads reads each reference back
    /// through it, as the Postgres routes use the offloader of the registry.
    pub payload_offloader: Option<Arc<autumn_harvest::payload_store::PayloadOffloader>>,
    /// The metrics recorder of the driver. A route that records an engine
    /// metric records it here, as a Postgres route records it on the
    /// recorder of its registry.
    pub metrics: Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    /// The app state of a replay.
    ///
    /// The state holds `AppState`, and `AppState` holds this handle. A weak
    /// link breaks that cycle. The driver's runtime holds the strong link,
    /// so a replay after a shutdown gets an empty state.
    state: std::sync::Weak<autumn_harvest::context::SharedStateMap>,
}

/// The code defaults of one `#[activity]`.
#[derive(Debug, Clone)]
pub struct ActivityCode {
    /// The values that the definition declares.
    pub defaults: autumn_harvest::activity_defaults::ActivityDefaults,
    /// Whether the activity runs local, inline on the workflow task.
    pub local: bool,
    /// The concurrency key that its task rows store, if it has a code cap.
    pub key: Option<String>,
}

impl ActivityCode {
    fn of(info: &autumn_harvest::info::ActivityInfo) -> Self {
        let (defaults, local) = crate::activity_defaults_api::code_values_of(info);
        Self {
            defaults,
            local,
            key: autumn_harvest::activity_defaults::concurrency_key(info).map(str::to_owned),
        }
    }
}

impl Catalog {
    /// Another activity that shares the concurrency key of `activity_name`,
    /// as [`key_sharer`](autumn_harvest::activity_defaults::key_sharer)
    /// finds it on Postgres.
    pub fn key_sharer(&self, activity_name: &str) -> Option<&str> {
        autumn_harvest::activity_defaults::key_sharer_by_key(
            self.activity_defaults
                .iter()
                .map(|(name, code)| (name.as_str(), code.key.as_deref())),
            activity_name,
        )
    }

    /// The catalog of the definitions in `registry`.
    pub fn of(registry: &super::driver::Registry) -> Self {
        Self {
            workflows: registry.workflows.clone(),
            dags: registry.dags.clone(),
            attempt_caps: registry
                .activities
                .iter()
                .map(|info| {
                    let cap = info
                        .default_retry_policy
                        .as_ref()
                        .map_or(1, |policy| policy.max_attempts.max(1));
                    (info.name.to_owned(), cap)
                })
                .collect(),
            payload_caps: registry
                .activities
                .iter()
                .filter(|info| info.max_input_bytes.is_some() || info.max_result_bytes.is_some())
                .map(|info| {
                    let caps = (info.max_input_bytes, info.max_result_bytes);
                    (info.name.to_owned(), caps)
                })
                .collect(),
            activities: registry
                .activities
                .iter()
                .map(|info| {
                    let entry = crate::api::ActivityCatalogEntry {
                        queue_name: info.default_queue.unwrap_or(DEFAULT_QUEUE),
                        is_local: info.is_local,
                    };
                    (info.name.to_owned(), entry)
                })
                .collect(),
            activity_defaults: registry
                .activities
                .iter()
                .map(|info| (info.name.to_owned(), ActivityCode::of(info)))
                .collect(),
            rate_limits: registry
                .activities
                .iter()
                .filter_map(|info| {
                    let rps = info.rate_limit_rps?;
                    let declared = DeclaredRateLimit {
                        refill_rate: rps,
                        burst: info.rate_limit_burst.unwrap_or(rps),
                        key: info.rate_limit_key.unwrap_or(info.name).to_owned(),
                        key_expr: info.rate_limit_key_expr,
                    };
                    Some((info.name.to_owned(), declared))
                })
                .collect(),
            signals: registry.signals.clone(),
            queries: registry.queries.clone(),
            updates: registry.updates.clone(),
            code_schedules: registry
                .schedules
                .iter()
                .map(|schedule| schedule.workflow_name.clone())
                .collect(),
            run_defaults: Arc::clone(&registry.run_defaults),
            fleet_store: registry.fleet_store.clone(),
            max_workflow_attempts: registry.run_ceilings.max_workflow_attempts,
            worker_id: registry.worker_id.clone(),
            worker_labels: registry.worker_labels.clone(),
            requirements: registry
                .activities
                .iter()
                .filter_map(|info| Some((info.name.to_owned(), info.requires?.to_owned())))
                .collect(),
            breaker_tracked: {
                let mut tracked: Vec<String> = registry
                    .activities
                    .iter()
                    .filter(|info| info.circuit_breaker.is_some() && !info.is_local)
                    .map(|info| info.name.to_owned())
                    .collect();
                tracked.sort();
                tracked.dedup();
                tracked
            },
            effective_config: registry.effective_config.clone(),
            payload_offloader: registry.payload_offloader.clone(),
            metrics: Arc::clone(&registry.metrics),
            state: Arc::downgrade(&registry.state),
        }
    }

    /// The attempt cap that a claim gives the activity `name`, as the
    /// worker resolves it. An unknown activity gets one attempt.
    pub fn max_attempts(&self, name: &str) -> i32 {
        let max = self.attempt_caps.get(name).copied().unwrap_or(1);
        i32::try_from(max).unwrap_or(i32::MAX)
    }

    /// The input cap of the activity `name`, as the Postgres stack resolves
    /// it with `activity_input_cap`. A declared cap raises the global cap.
    pub fn input_cap(&self, name: &str) -> u64 {
        autumn_harvest::builder::raised_payload_cap(
            self.payload_caps.get(name).and_then(|caps| caps.0),
            autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
        )
    }

    /// The result cap of the activity `name`, as the Postgres stack resolves
    /// it with `activity_result_cap`. A checkpoint meets this cap.
    pub fn result_cap(&self, name: &str) -> u64 {
        autumn_harvest::builder::raised_payload_cap(
            self.payload_caps.get(name).and_then(|caps| caps.1),
            autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES,
        )
    }

    /// The app state of a replay, or an empty one once the driver stopped.
    pub fn state(&self) -> autumn_harvest::context::SharedState {
        self.state
            .upgrade()
            .unwrap_or_else(autumn_harvest::context::empty_shared_state)
    }
}

/// The declared rate limit of one activity, as the Postgres override routes
/// resolve it from the registry.
pub struct DeclaredRateLimit {
    /// The declared refill rate, in tokens per second.
    pub refill_rate: f64,
    /// The declared burst. It is the rate when the activity declares none.
    pub burst: f64,
    /// The static bucket key: `rate_limit_key`, or the activity name.
    pub key: String,
    /// The key expression of a dynamic per-key limit.
    pub key_expr: Option<&'static str>,
}

/// The result of a chain walk (issue #2489).
pub struct ChainResult {
    /// The compact result of the last run that the walk reached.
    pub result: WorkflowResult,
    /// That run. A long poll resumes the walk from it.
    pub last: ExecutionId,
    /// `true` when the walk stopped at [`MAX_CHAIN_HOPS`] continue-as-new
    /// hops with more chain left.
    pub exhausted: bool,
}

/// The last run of the chain that `exec` starts, that run's id, and whether
/// the walk ran out of hops.
///
/// A `CONTINUED_AS_NEW` run hands over to its successor. A `FAILED` run hands
/// over to its workflow retry. The budgets follow Postgres: at most
/// [`MAX_CHAIN_HOPS`] continue-as-new hops, and at most [`MAX_RETRY_HOPS`]
/// retry hops in one retry walk. A successor row that is gone ends the walk
/// at the run before it.
fn last_run_of_chain(
    reader: &SqliteReader,
    exec: ExecutionId,
) -> Result<(ExecutionDescription, ExecutionId, bool), SqliteError> {
    let mut row = reader.describe(exec)?;
    let mut current = exec;
    let mut continued = 0_usize;
    let mut retried = 0_usize;
    loop {
        let Some(next) = reader.successor(current)? else {
            return Ok((row, current, false));
        };
        if row.summary.state.value().map(String::as_str) == Some("FAILED") {
            retried += 1;
            if retried > MAX_RETRY_HOPS {
                return Err(SqliteError::RetryChainTooDeep {
                    exec_id: exec,
                    max_depth: MAX_RETRY_HOPS,
                });
            }
        } else {
            if continued == MAX_CHAIN_HOPS {
                return Ok((row, current, true));
            }
            continued += 1;
            retried = 0;
        }
        match reader.describe(next) {
            Ok(next_row) => {
                row = next_row;
                current = next;
            }
            Err(SqliteError::ExecutionNotFound(_)) => return Ok((row, current, false)),
            Err(error) => return Err(error),
        }
    }
}

/// The compact Postgres result form of one run. It mirrors
/// `WorkflowResult::from_execution`.
fn compact_result(row: &ExecutionDescription) -> WorkflowResult {
    let state = WorkflowResultState::from_execution_state(
        row.summary.state.value().map_or("", String::as_str),
    );
    let completed_at = row.summary.closed_at.value().copied();
    let output = || {
        row.output_json
            .value()
            .and_then(|text| serde_json::from_str(text).ok())
    };
    match state {
        WorkflowResultState::Running => WorkflowResult::running(),
        WorkflowResultState::Completed | WorkflowResultState::ContinuedAsNew => WorkflowResult {
            state,
            output: output(),
            error: None,
            completed_at,
        },
        WorkflowResultState::Failed
        | WorkflowResultState::Cancelled
        | WorkflowResultState::TimedOut
        | WorkflowResultState::Terminated => WorkflowResult {
            state,
            output: None,
            error: row.error.value().cloned(),
            completed_at,
        },
    }
}

impl axum::extract::FromRequestParts<AppState> for HarvestSqlite {
    type Rejection = AutumnError;

    fn from_request_parts(
        _parts: &mut axum::http::request::Parts,
        state: &AppState,
    ) -> impl std::future::Future<Output = Result<Self, Self::Rejection>> + Send {
        // A host that shares the control file reads the control cell. The
        // extension of a stopped driver stays in the app state.
        let handle = state.extension::<super::SharedControl>().map_or_else(
            || state.extension::<Self>().map(|handle| (*handle).clone()),
            |shared| shared.0.driver(),
        );
        std::future::ready(handle.ok_or_else(|| {
            AutumnError::service_unavailable_msg("the Harvest SQLite backend is not running yet")
        }))
    }
}

impl Admitted {
    /// The admission of a keyed retry that [`HarvestSqlite::replayed_start`]
    /// answered. The start route answers it as a deduplicated start.
    pub(crate) fn replayed(started: Started<StartOutcome>) -> Self {
        let Started {
            outcome,
            state,
            workflow_id,
        } = started;
        Self {
            admission: Admission::Started(outcome),
            started: Some(Started {
                outcome: outcome.exec_id,
                state,
                workflow_id,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    // The `#[workflow]` macro needs an `async fn`.
    #![allow(clippy::unused_async)]

    use super::*;
    use autumn_harvest::prelude::*;
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};

    /// Continues as new until its input reaches the stop value.
    #[workflow]
    async fn counts(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
        if n < STOP {
            ctx.continue_as_new(serde_json::json!(n + 1))
                .await
                .map_err(|error| error.to_string())?;
        }
        Ok(n)
    }

    /// Two hops past the bound of a `/result` walk.
    const STOP: i64 = 130;

    #[tokio::test]
    async fn a_result_walk_stops_at_the_continue_as_new_bound() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let mut runtime = SqliteRuntime::open(&path).unwrap();
        runtime.register_workflow(&counts_info());
        let first = runtime
            .start_workflow("counts", serde_json::json!(0))
            .unwrap();
        let mut runs = vec![first];
        loop {
            match runtime
                .run_until_blocked(runs[runs.len() - 1])
                .await
                .unwrap()
            {
                RunState::ContinuedAsNew(next) => runs.push(next),
                RunState::Completed(_) => break,
                other => panic!("unexpected {other:?}"),
            }
        }
        let reader = SqliteReader::open(&path).unwrap();

        let (row, last, exhausted) = last_run_of_chain(&reader, first).unwrap();
        assert!(exhausted, "the chain is longer than the bound");
        assert_eq!(last, runs[MAX_CHAIN_HOPS]);
        assert_eq!(
            compact_result(&row).state,
            WorkflowResultState::ContinuedAsNew
        );

        // A walk that starts inside the bound reaches the end.
        let (row, last, exhausted) = last_run_of_chain(&reader, runs[10]).unwrap();
        assert!(!exhausted);
        assert_eq!(last, runs[runs.len() - 1]);
        assert_eq!(compact_result(&row).output, Some(serde_json::json!(STOP)));
    }
}
