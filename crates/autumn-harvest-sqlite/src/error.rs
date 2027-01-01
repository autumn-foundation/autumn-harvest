//! Typed error surface for the `SQLite` backend.

use autumn_harvest::{ExecutionId, ExternalActivityToken};

/// Errors surfaced by [`SqliteRuntime`](crate::SqliteRuntime) and its
/// persistence layer.
#[derive(Debug, thiserror::Error)]
pub enum SqliteError {
    /// A `rusqlite` / `SQLite`-level error.
    #[error("sqlite error: {0}")]
    Sqlite(#[source] rusqlite::Error),

    /// Another runtime holds the single-writer lock on this database file
    /// (issue #1834).
    ///
    /// The holder is another process, or another runtime in this process. The
    /// open fails before it changes the file. The lock dies with its holder,
    /// so retry after that runtime drops or its process exits.
    #[error(
        "database is open in another process or runtime: the single-writer lock {} is held",
        path.display()
    )]
    DatabaseLocked {
        /// The lock file next to the database.
        path: std::path::PathBuf,
    },

    /// The write fence of this file refused a commit, or a fenced open.
    ///
    /// Another host may own the slot of the file now. The commit rolled
    /// back, so it changed nothing. A fenced runtime refuses each later
    /// commit too. Open the file again under a held epoch. See
    /// [`fence`](crate::fence).
    #[error("the write fence refused the write: {detail}")]
    Fenced {
        /// Why the fence refused.
        detail: String,
    },

    /// No minted workflow id hashed to the slot of the file.
    ///
    /// The mint tries many ids, so this is very rare. The start changed
    /// nothing, and a retry mints new ids. An id of another slot is never
    /// kept: a later start that names it would miss this run.
    #[error("could not place a new workflow id on slot {slot} after {attempts} attempts")]
    MintExhausted {
        /// The slot of the file.
        slot: i32,
        /// The ids that the mint tried.
        attempts: u32,
    },

    /// The file holds the identity of another slot or key name.
    ///
    /// A fleet copied or moved the file to the path of another slot. The
    /// claim changed nothing. See [`shard_identity`](crate::shard_identity).
    #[error(
        "the file belongs to slot {stored_slot} ({stored_key}), not to slot {claimed_slot} \
         ({claimed_key})"
    )]
    ShardMismatch {
        /// The slot that the file stores.
        stored_slot: i32,
        /// The key name that the file stores.
        stored_key: String,
        /// The slot of the refused claim.
        claimed_slot: i32,
        /// The key name of the refused claim.
        claimed_key: String,
    },

    /// A claim names a slot that no execution id can encode.
    #[error("invalid configuration: shard slot {slot} is outside 0 to 65534")]
    InvalidShardSlot {
        /// The refused slot.
        slot: i32,
    },

    /// A file-system error on a path this backend manages, such as the
    /// single-writer lock file (issue #1834).
    #[error("i/o error on {}: {source}", path.display())]
    Io {
        /// The path the operation used.
        path: std::path::PathBuf,
        /// The underlying error.
        #[source]
        source: std::io::Error,
    },

    /// The files that share the payload store cannot all be read. The orphan
    /// sweep and the purge release then delete nothing.
    #[error(transparent)]
    PayloadScope(#[from] crate::PayloadScopeError),

    /// A JSON (de)serialization error while reading or writing a payload.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    /// A workflow name with no registered handler.
    ///
    /// A drive also returns it when a workflow starts a child whose name has
    /// no handler (issue #2026). The cycle rolls back, and the parent stays
    /// `RUNNING`.
    #[error("unknown workflow: {0}")]
    UnknownWorkflow(String),

    /// An activity name a workflow scheduled that has no registered body.
    #[error("unregistered activity: {0}")]
    UnregisteredActivity(String),

    /// A referenced execution id does not exist in this database.
    ///
    /// Every public accessor that takes an `ExecutionId` returns this for an
    /// unknown id (issue #1735). A list read never returns an empty list for
    /// an unknown id.
    #[error("execution not found: {0}")]
    ExecutionNotFound(ExecutionId),

    /// No external activity holds this token in this database.
    ///
    /// A settle or a deadline extension of an unknown token returns it, as
    /// Postgres returns `NotFound`.
    #[error("external task not found: {0}")]
    ExternalTaskNotFound(ExternalActivityToken),

    /// A settle or a deadline extension would reach a history cap.
    ///
    /// The call writes no event. It seals the run `FAILED` with the cap
    /// reason, as a drive that reaches the cap does. The token then becomes
    /// `CANCELLED`.
    #[error("external task {token} reached a history cap: {reason}")]
    ExternalHistoryCapReached {
        /// The token of the external activity.
        token: ExternalActivityToken,
        /// The cap that the write would reach.
        reason: crate::HistoryCapReason,
    },

    /// No activity task of this run has this id.
    ///
    /// A retry-now or a fail-now of an unknown task, or of a task of another
    /// run, returns it, as Postgres returns `NotFound`. The management API
    /// answers `404`.
    #[error("activity task {task_id} not found for workflow {execution_id}")]
    ActivityTaskNotFound {
        /// The run that the call named.
        execution_id: ExecutionId,
        /// The task id that the call named.
        task_id: uuid::Uuid,
    },

    /// The state of an activity task refuses a retry-now or a fail-now.
    ///
    /// The message is the Postgres message of the same refusal. The
    /// management API answers `409`.
    #[error("{0}")]
    ActivityTaskConflict(String),

    /// A deadline extension targeted a token that is no longer `PENDING`.
    #[error("external task {token} is already terminal ({state}); cannot extend its deadline")]
    ExternalTaskNotPending {
        /// The token of the external activity.
        token: ExternalActivityToken,
        /// The stored state of the token.
        state: crate::ExternalTaskState,
    },

    /// A signal, update, cancel or terminate targeted an execution in a
    /// terminal state (`COMPLETED`, `FAILED`, `CANCELLED`, `TERMINATED` or
    /// `CONTINUED_AS_NEW`).
    ///
    /// [`send_signal`](crate::SqliteRuntime::send_signal) mirrors the Postgres
    /// rejection of a signal to a terminal target. No drive consumes a row
    /// staged for a sealed run, so the wakeup would be lost silently.
    /// [`send_signal_by_workflow_id`](crate::SqliteRuntime::send_signal_by_workflow_id)
    /// returns it when the newest run of the key is terminal (issue #2028). `update`
    /// also returns it (issue #2025), and so do
    /// [`cancel`](crate::SqliteRuntime::cancel) and
    /// [`terminate`](crate::SqliteRuntime::terminate) (issue #2021). An unknown
    /// id is [`ExecutionNotFound`](Self::ExecutionNotFound). This variant is
    /// only for a stored, terminal run.
    #[error(
        "workflow execution {execution_id} is not running (state: {state}); cannot accept the request"
    )]
    WorkflowNotRunning {
        /// The terminal execution the request targeted.
        execution_id: ExecutionId,
        /// Its current terminal state, for example `COMPLETED` or `CANCELLED`.
        state: String,
    },

    /// No dead letter has this id.
    ///
    /// The text is the Postgres `NotFound` text of a dead letter, so both
    /// backends answer with the same words.
    #[error("workflow execution not found: dead-letter {0}")]
    DeadLetterNotFound(uuid::Uuid),

    /// A redrive refused a dead letter. The text is the Postgres `Config`
    /// text of the same refusal.
    #[error("{0}")]
    DeadLetterRefused(String),

    /// A reset refused its source or its reset point.
    ///
    /// The inner error is the Postgres `WorkflowResetError`, so the text and
    /// the management API status match the Postgres reset. The refusal writes
    /// nothing.
    #[error(transparent)]
    Reset(#[from] autumn_harvest::reset_plan::WorkflowResetError),

    /// A fork refused its source or its request.
    ///
    /// The inner error is the Postgres `WorkflowForkError`, so the text
    /// matches the Postgres fork. The refusal writes nothing. The box keeps
    /// this error small.
    #[error(transparent)]
    Fork(Box<autumn_harvest::fork_plan::WorkflowForkError>),

    /// A rerun refused its source.
    ///
    /// The text is the Postgres text from [`autumn_harvest::rerun_plan`],
    /// such as the refusal of a live source. Postgres answers it with `409`.
    /// The refusal writes nothing.
    #[error("{0}")]
    Rerun(String),

    /// A live fork or a rerun refused the stored completion-callback
    /// targets of its source.
    ///
    /// The new run sends the targets that it copies. So the copy checks
    /// them against the live SSRF policy first, as the Postgres routes do.
    /// A value that does not decode is `Malformed`, and Postgres answers it
    /// with `400`. A refused target is `Rejected`, and Postgres answers it
    /// with `422`. The refusal writes nothing.
    #[error("the stored completion callbacks of {exec_id} fail the check: {error}")]
    StoredCallbackTargets {
        /// The source run.
        exec_id: ExecutionId,
        /// The refusal of the targets.
        error: autumn_harvest::completion_callback::CallbackTargetsError,
    },

    /// An erasure refused its target run.
    ///
    /// The run is not terminal, or it is under an active legal hold. The
    /// text is the text of the Postgres `HarvestError::Config`, and the
    /// management API answers `409`. The refusal writes nothing.
    #[error("invalid configuration: {0}")]
    EraseRefused(String),

    /// A batch request that Postgres refuses with `400`.
    ///
    /// The text is the Postgres text, such as the refusal of an empty filter
    /// or of a cohort over the cap. The refusal writes nothing.
    #[error("{0}")]
    InvalidBatch(String),

    /// A batch start with more items than the Postgres cap.
    ///
    /// The text is the Postgres text. The management API answers `413`, as
    /// on Postgres. The refusal writes nothing.
    #[error("{0}")]
    BatchTooLarge(String),

    /// An update reached a `PAUSED` run.
    ///
    /// An update can change the state of a workflow, so a pause refuses it
    /// and does not queue it. The text is the text of the Postgres
    /// `WorkflowPaused`, and the management API answers `409`. The call
    /// writes no event.
    #[error("workflow paused: {execution_id}")]
    WorkflowPaused {
        /// The paused execution.
        execution_id: ExecutionId,
    },

    /// An update reached a run whose build the worker build of this driver
    /// may not run.
    ///
    /// A Postgres update runs its handler in a workflow task, which only a
    /// worker of a compatible build claims. This driver runs each handler
    /// in its own process. So it refuses the update, and no handler of
    /// another build records a result in the history of the run. The call
    /// writes no event, and the management API answers `409`. A retry
    /// passes once the driver runs a compatible build, or once an operator
    /// declares a compat pair for its build.
    #[error(
        "execution {execution_id} runs build {assigned_build:?}, which worker build \
         {worker_build:?} may not run; the update was not admitted"
    )]
    UpdateBuildIncompatible {
        /// The execution the update targeted.
        execution_id: ExecutionId,
        /// The build that the run is pinned to.
        assigned_build: String,
        /// The worker build of the driver.
        worker_build: String,
    },

    /// A pause reached a run with a pending cancel.
    ///
    /// A paused run runs no cycle, so the cancel could never end the run.
    /// Postgres refuses this pause too. The management API answers `409`.
    #[error("workflow execution {execution_id} has a pending cancel, so the run cannot be paused")]
    PauseRefused {
        /// The run that the pause targeted.
        execution_id: ExecutionId,
        /// The reason of the pending cancel.
        reason: String,
    },

    /// A pause reason is longer than `limit` characters.
    ///
    /// The text is the Postgres text. The management API answers `400`.
    #[error("pause reason exceeds {limit} characters")]
    PauseReasonTooLong {
        /// The largest reason, in characters.
        limit: usize,
    },

    /// An activity hold or a queue hold has a name or a reason that Postgres
    /// refuses.
    ///
    /// A name is blank, has surrounding whitespace or is over 255 bytes. A
    /// queue reason is blank. The text is the text of the Postgres
    /// `HarvestError::Config`, and the management API answers `400`. The
    /// call stores nothing.
    #[error("invalid configuration: {0}")]
    InvalidPause(String),

    /// A new fairness weight override names a queue that already holds the
    /// Postgres cap of overrides.
    ///
    /// The text is the Postgres refusal, and the management API answers
    /// `409`. The call stores nothing.
    #[error("invalid configuration: {0}")]
    FairnessCapReached(String),

    /// A build routing write conflicts with the stored state. Examples are
    /// a ramp on a queue with no base policy, and a keyed retry that a later
    /// write superseded.
    ///
    /// The text is the Postgres refusal, and the management API answers
    /// `409`. The call stores nothing.
    #[error("invalid configuration: {0}")]
    BuildRoutingConflict(String),

    /// The workflow has no update handler with this name (issue #2025).
    ///
    /// The call writes no event.
    #[error("execution {execution_id} has no update handler named {name:?}")]
    UpdateHandlerNotFound {
        /// The execution the update targeted.
        execution_id: ExecutionId,
        /// The update name.
        name: String,
    },

    /// The input fails the arg schema of a declarative `#[update]` handler
    /// (issue #2025).
    ///
    /// It keeps each violation, as the core
    /// [`HarvestError::InputValidationFailed`](autumn_harvest::HarvestError::InputValidationFailed)
    /// does. The call writes no event.
    #[error(
        "update {name:?} to execution {execution_id} has an invalid input: {}",
        violations.iter().map(|v| v.message.as_str()).collect::<Vec<_>>().join("; ")
    )]
    UpdateInputInvalid {
        /// The execution the update targeted.
        execution_id: ExecutionId,
        /// The update name.
        name: String,
        /// Each way the input fails the schema.
        violations: Vec<autumn_harvest::info::SchemaViolation>,
    },

    /// The validator rejects the update, or panics (issue #2025).
    ///
    /// The call writes no event.
    #[error("update {name:?} to execution {execution_id} was rejected: {reason}")]
    UpdateRejected {
        /// The execution the update targeted.
        execution_id: ExecutionId,
        /// The update name.
        name: String,
        /// Why the update was rejected.
        reason: String,
    },

    /// The update handler returns an error or panics (issue #2025).
    ///
    /// The runtime admitted the update. History holds `UpdateAdmitted` and
    /// a `WorkflowEvent::UpdateFailed` with this error.
    #[error("update {name:?} to execution {execution_id} failed: {error}")]
    UpdateFailed {
        /// The execution the update targeted.
        execution_id: ExecutionId,
        /// The update name.
        name: String,
        /// The handler error.
        error: String,
    },

    /// The update would reach a history cap, so the run fails at the cap
    /// (issues #2025 and #2023).
    ///
    /// The call writes no update event. It seals the run `FAILED` with the
    /// cap reason, as a drive that reaches the cap does.
    #[error("update {name:?} to execution {execution_id} reached a history cap: {reason}")]
    UpdateHistoryCapReached {
        /// The execution the update targeted. It is now `FAILED`.
        execution_id: ExecutionId,
        /// The update name.
        name: String,
        /// The cap that the update would reach.
        reason: crate::HistoryCapReason,
    },

    /// The update handler did not finish within its time limit (issue #2025).
    ///
    /// The limit is 5 seconds. A handler that awaits a durable command, such
    /// as an activity or a timer, never finishes on this backend. The call
    /// writes no event.
    #[error("update {name:?} to execution {execution_id} did not finish within its time limit")]
    UpdateTimedOut {
        /// The execution the update targeted.
        execution_id: ExecutionId,
        /// The update name.
        name: String,
    },

    /// A decision cycle failed the workflow **task**, not the run
    /// (issue #1797). The handler waited too long on a future that is not a
    /// Harvest future. Nothing was persisted and the run stays `RUNNING`, so
    /// a later drive retries it.
    ///
    /// `update` also returns this variant when the replay that rebuilds the
    /// update handlers does not settle (issue #2025). Retry the update.
    #[error("workflow task for execution {execution_id} failed and can be retried: {details}")]
    TaskFailed {
        /// The execution whose task failed.
        execution_id: ExecutionId,
        /// Why the task failed.
        details: String,
    },

    /// A workflow emitted a [`WorkflowCommand`](autumn_harvest::WorkflowCommand)
    /// outside the single-writer backend's supported subset (continue-as-new,
    /// local activities, updates, …).
    ///
    /// The run is terminal (issue #1834). The drive that returns this error
    /// first rolls back the cycle. It then seals the run `FAILED` with a typed
    /// `WorkflowFailed` event, whose `error_type` is
    /// [`UNSUPPORTED_FEATURE_ERROR_TYPE`](crate::UNSUPPORTED_FEATURE_ERROR_TYPE).
    /// A later drive returns [`RunState::Failed`](crate::RunState::Failed).
    #[error("unsupported workflow command for the sqlite backend: {0}")]
    Unsupported(String),

    /// A caller-supplied payload exceeded its configured byte cap at an ingress
    /// boundary (issue #252).
    ///
    /// Mirrors the
    /// [`HarvestError::PayloadTooLarge`](autumn_harvest::HarvestError::PayloadTooLarge)
    /// rejection of the Postgres path. The oversized payload is refused BEFORE it
    /// is persisted. So an unbounded workflow input or signal payload never enters
    /// `harvest_events`. It would bloat history, and this backend would accept a
    /// payload that other backends reject. `kind` names the boundary
    /// (`"workflow_input"` / `"signal_payload"`). `observed_bytes`/`cap_bytes`
    /// mirror the fields of the core error.
    ///
    /// An oversized activity *result* does NOT use this variant. It becomes a
    /// non-retryable `PayloadTooLarge` `ActivityFailed` event, as in the Postgres
    /// worker. The workflow observes the failure, and the run continues.
    #[error(
        "payload too large: {kind} exceeded cap of {cap_bytes} bytes \
         (observed {observed_bytes} bytes)"
    )]
    PayloadTooLarge {
        /// The ingress boundary that was violated (`"workflow_input"` /
        /// `"signal_payload"`).
        kind: &'static str,
        /// Actual serialized byte length of the rejected payload.
        observed_bytes: u64,
        /// The configured cap (bytes) at that boundary.
        cap_bytes: u64,
    },

    /// A run that a decision cycle starts has a quota key over its cap.
    ///
    /// A child, or the successor of a cross-type continue-as-new, gets this
    /// error. The cycle rolls back, and the run of the cycle fails with its
    /// text. The text is the Postgres
    /// [`HarvestError::PayloadTooLarge`](autumn_harvest::HarvestError::PayloadTooLarge)
    /// text of the `QuotaKey` kind, so it names the type of the refused run.
    /// A start through the API still returns [`Self::PayloadTooLarge`].
    #[error("{}", quota_key_text(workflow_type, *observed_bytes, *cap_bytes))]
    QuotaKeyRefused {
        /// The type of the refused run.
        workflow_type: String,
        /// The byte length of the resolved key.
        observed_bytes: u64,
        /// The cap of the key, in bytes.
        cap_bytes: u64,
    },

    /// A caller-supplied payload nests deeper than
    /// [`MAX_PAYLOAD_DEPTH`](crate::MAX_PAYLOAD_DEPTH) at an ingress boundary
    /// (issue #2157).
    ///
    /// `serde_json` writes any depth but refuses to read past 128 levels. The
    /// payload is refused before it is stored, so a later drive never fails on
    /// a value it cannot read back. `kind` names the boundary
    /// (`"workflow_input"`, `"memo"`, `"signal_payload"` or `"update_input"`).
    ///
    /// A deep activity result does not use this variant (issue #2216). It
    /// becomes a non-retryable `PayloadTooDeep` activity failure, so the
    /// workflow sees the failure.
    ///
    /// A deep value from workflow code does not use this variant (issue
    /// #2224). The context returns `HarvestError::PayloadTooDeep` instead.
    #[error("payload too deep: {kind} nests more than {cap_depth} levels")]
    PayloadTooDeep {
        /// The ingress boundary that was violated.
        kind: &'static str,
        /// The deepest nesting that ingress accepts.
        cap_depth: usize,
    },

    /// A start would pass a quota cap of its workflow type.
    ///
    /// The runtime writes no run. `current` is the usage before this start.
    /// This mirrors
    /// [`HarvestError::QuotaExceeded`](autumn_harvest::HarvestError::QuotaExceeded).
    #[error(
        "quota exceeded for workflow '{workflow_name}' key '{key}': \
         {resource} at {current}/{limit}"
    )]
    QuotaExceeded {
        /// The workflow type of the refused start.
        workflow_name: String,
        /// The resolved quota key.
        key: String,
        /// The stock that reached its cap.
        resource: autumn_harvest::quota::QuotaResource,
        /// The cap.
        limit: u64,
        /// The usage before this start.
        current: u64,
    },

    /// A child of this run belongs to another slot file, and this runtime
    /// has no fleet to relay it there.
    ///
    /// The cycle writes nothing. The run waits a short backoff, then the
    /// cycle runs again. This mirrors
    /// [`HarvestError::ShardUnavailable`](autumn_harvest::HarvestError::ShardUnavailable).
    #[error("shard {shard} is unavailable: {reason}")]
    ShardUnavailable {
        /// The slot of the child.
        shard: i32,
        /// Why the slot cannot take the child now.
        reason: String,
    },

    /// A plain start of a workflow whose debounce, throttle or batch policy
    /// can defer it.
    ///
    /// Use [`admit_start`](crate::SqliteRuntime::admit_start). It returns the
    /// deferral. The typed Postgres client refuses the same start.
    #[error(
        "workflow '{workflow}' has a {feature} policy that can defer this start; \
         use admit_start"
    )]
    DeferrableStart {
        /// The workflow type.
        workflow: String,
        /// The policy that can defer the start: `debounce`, `throttle` or
        /// `batch`.
        feature: &'static str,
    },

    /// An admission that its policies refuse, such as a key over its byte cap
    /// or a debounce and a batch on one type.
    #[error("invalid admission: {0}")]
    InvalidAdmission(String),

    /// An active admission gate matches a start that would create a run.
    ///
    /// The text is the text of the Postgres `HarvestError::AdmissionBlocked`.
    /// The refused start writes no run and no event.
    #[error("admission blocked by gate {gate_id}: {reason}")]
    AdmissionBlocked {
        /// The id of the gate that matched.
        gate_id: uuid::Uuid,
        /// The reason that the operator gave the gate.
        reason: String,
    },

    /// Load shedding refused a start that would create a run, because its
    /// queue has an old backlog.
    ///
    /// The text is the text of the Postgres `HarvestError::LoadShed`. Only a
    /// caller that can act on `Retry-After` gets it, such as the start
    /// route. The refused start writes no run, event or task row. See
    /// `docs/operations/load-shedding.md`.
    #[error(
        "load shed on queue '{queue}': oldest pending task is {oldest_pending_age_secs}s old; \
         retry after {retry_after_secs}s"
    )]
    LoadShed {
        /// The shed queue.
        queue: String,
        /// The last sampled age of the oldest claimable task, in seconds.
        oldest_pending_age_secs: u64,
        /// The delay the caller waits before a retry, in seconds.
        retry_after_secs: u64,
    },

    /// A gate that cannot be created, such as one with an empty reason.
    #[error("{0}")]
    InvalidGate(String),

    /// A route write names a static completion trigger. The builder owns
    /// it, so the write changes nothing. The text is the core refusal.
    #[error("{}", autumn_harvest::completion_trigger::TriggerRequestError::StaticTrigger(*.0))]
    StaticCompletionTrigger(uuid::Uuid),

    /// The active gates reach their cap, so no gate can be added.
    #[error("cannot create admission gate: active gate limit of {limit} reached")]
    GateLimitReached {
        /// The cap: [`MAX_ACTIVE_GATES`](autumn_harvest::admission_gate::MAX_ACTIVE_GATES).
        limit: usize,
    },

    /// A start carrying the [`RejectDuplicate`](autumn_harvest::WorkflowIdReusePolicy::RejectDuplicate)
    /// reuse policy collided with an existing, non-sealed execution for the same
    /// `(workflow_name, workflow_id)` key (issue #1068).
    ///
    /// Mirrors [`HarvestError::AlreadyExists`](autumn_harvest::HarvestError::AlreadyExists)
    /// on the Postgres core start path. The second request is refused. It does
    /// not attach a signal or silently return the prior, so the caller decides
    /// what to do. A prior in a SEALED state (`CONTINUED_AS_NEW`/`TERMINATED`) is
    /// invisible to the reuse check and never triggers this. That matches the
    /// core uniqueness index, which excludes those states.
    #[error(
        "workflow execution already exists for this (workflow_name, workflow_id) key: \
         {existing_exec_id} (state: {existing_state})"
    )]
    AlreadyExists {
        /// The existing (non-sealed) execution the start collided with.
        existing_exec_id: ExecutionId,
        /// Its current state — `RUNNING`, `COMPLETED`, or `FAILED`.
        existing_state: String,
    },

    /// A start with a tenant met a prior run of another tenant (issue #1977).
    ///
    /// The start changes nothing. It does not attach to, cancel, replace or
    /// seal the prior run. A run with no tenant counts as another tenant.
    /// The error names no execution, so a caller learns only that the id is
    /// in use. It mirrors
    /// [`HarvestError::TenantConflict`](autumn_harvest::HarvestError::TenantConflict).
    #[error("workflow id {workflow_name}/{workflow_id} is in use by a run of another tenant")]
    TenantConflict {
        /// The workflow type of the start.
        workflow_name: String,
        /// The business key of the start.
        workflow_id: String,
    },

    /// The tenant of a start breaks a rule of
    /// [`validate_tenant`](autumn_harvest::tenant::validate_tenant) (issue
    /// #1977). The text is the text of the Postgres `HarvestError::Config`.
    #[error("{0}")]
    InvalidTenant(String),

    /// The fairness key of a start breaks a rule of
    /// [`validate_fairness_key`](autumn_harvest::queue_fairness::validate_fairness_key).
    /// The text is the text of the Postgres `HarvestError::Config`.
    #[error("{0}")]
    InvalidFairnessKey(String),

    /// No run exists for this `(workflow_name, workflow_id)` key (issue
    /// #2028). [`send_signal_by_workflow_id`](crate::SqliteRuntime::send_signal_by_workflow_id)
    /// returns it.
    #[error("no workflow run for ({workflow_name}, {workflow_id})")]
    WorkflowIdNotFound {
        /// The workflow type of the request.
        workflow_name: String,
        /// The business id of the request.
        workflow_id: String,
    },

    /// A call that addresses a run by its business id has a blank id (issue
    /// #2028). A blank id has no reuse key, so it matches no run.
    #[error("the workflow_id must not be blank")]
    BlankWorkflowId,

    /// A signal broke a rule of its name. A `harvest.promise:` signal must
    /// carry a [`PromiseSettlement`](autumn_harvest::durable_promise::PromiseSettlement)
    /// (issue #1985).
    #[error("invalid signal: {0}")]
    InvalidSignal(String),

    /// A signal payload breaks the `arg_schema` of the workflow's declarative
    /// `#[signal]` handler (issue #2467). The check runs after the committed
    /// key probe, so a retry of a delivered keyed signal is still a duplicate.
    #[error("signal payload validation failed for signal `{signal}`")]
    SignalPayloadInvalid {
        /// The signal name.
        signal: String,
        /// Every violation of the schema.
        violations: Vec<autumn_harvest::info::SchemaViolation>,
    },

    /// The input of a run that this call would create breaks the workflow's
    /// `input_schema` (issue #2467). A signal-with-start that attaches to a
    /// run discards its input, so it is not checked.
    #[error("input validation failed for workflow `{workflow}`")]
    WorkflowInputInvalid {
        /// The workflow type.
        workflow: String,
        /// Every violation of the schema.
        violations: Vec<autumn_harvest::info::SchemaViolation>,
    },

    /// A search attribute at start, or in a list filter, is not a JSON
    /// primitive (issue #2027).
    #[error("invalid search attribute: {0}")]
    InvalidSearchAttribute(String),

    /// A list filter has more terms than
    /// [`MAX_FILTER_TERMS`](crate::MAX_FILTER_TERMS) allows (issue #2027).
    #[error("invalid filter: {0}")]
    InvalidFilter(String),

    /// A schedule has an invalid cron expression, timezone or interval
    /// (issue #2031).
    #[error("invalid schedule: {0}")]
    InvalidSchedule(String),

    /// No `#[dag]` of this name is registered (issue #2934).
    #[error("unknown DAG: {0}")]
    UnknownDag(String),

    /// A DAG trigger was refused, as on Postgres (issue #2934). The DAG
    /// schedule is paused, or at its `max_active_runs`.
    #[error("DAG '{dag}' trigger rejected: {reason}")]
    DagTriggerRejected {
        /// The DAG name.
        dag: String,
        /// Why the trigger was refused.
        reason: String,
    },

    /// No schedule exists for this workflow name (issue #2031).
    #[error("schedule not found: {0}")]
    ScheduleNotFound(String),

    /// No calendar has this name, as the Postgres `NotFound` of a calendar.
    #[error("calendar '{0}' not found")]
    CalendarNotFound(String),

    /// A calendar of this name exists already, as on Postgres.
    #[error("calendar '{0}' already exists")]
    CalendarExists(String),

    /// The calendar is built in, so a delete is refused, as on Postgres.
    #[error(
        "built-in calendar '{0}' cannot be deleted; create a custom calendar with the same name          to shadow it"
    )]
    BuiltInCalendar(String),

    /// A value stored in `SQLite` could not be parsed back into its Rust type.
    #[error("corrupt stored value: {0}")]
    Corrupt(String),

    /// A change of the stored TLS key exchange policy breaks a rule of the
    /// change, such as a blank actor. It holds the Postgres text.
    #[error("{0}")]
    InvalidTlsPolicy(String),

    /// A change of a run-default override breaks a rule of the change, such
    /// as a zero duration. It holds the Postgres text.
    #[error("{0}")]
    InvalidRunDefault(String),

    /// A change of an activity default override breaks a rule of the change,
    /// such as a zero timeout. It holds the Postgres text.
    #[error("{0}")]
    InvalidActivityDefault(String),

    /// A write ledger entry, or a stored ledger row, breaks a ledger rule
    /// (issue #3072). A refused batch writes no row.
    #[error(transparent)]
    WriteLedger(#[from] autumn_harvest::write_ledger::WriteLedgerError),

    /// A walk of a workflow retry chain passed its bound (issue #2489).
    ///
    /// Postgres refuses the same walk with `RetryChainMaxDepthExceeded`. The
    /// walk fails closed, so a write never lands on a failed run while its
    /// live retry runs on.
    #[error("the retry chain of execution {exec_id} is deeper than {max_depth} runs")]
    RetryChainTooDeep {
        /// The execution whose retry chain the walk followed.
        exec_id: ExecutionId,
        /// The bound that the walk passed.
        max_depth: usize,
    },

    /// The engine detected a replay **non-determinism** divergence.
    ///
    /// The current workflow code produced a command stream that disagrees with
    /// the recorded history (workflow-code drift across a deploy). This is
    /// **non-terminal**, as in the issue #603 semantics of the Postgres engine.
    /// The divergent decision cycle is **discarded**. Nothing is appended to
    /// history, and no bookkeeping command is persisted. The execution stays
    /// `RUNNING` and resumable. A fixed or rolled-back build can then re-drive the
    /// **unchanged** history to completion. The run is never sealed `FAILED`, and
    /// the bad build never poisons its history.
    ///
    /// This backend surfaces the divergence to the caller instead of sealing it,
    /// so the operator fixes/rolls back the code and re-drives. The full
    /// automatic block-with-backoff of the Postgres engine (issue #603) is a
    /// documented follow-up; a discard-and-surface is the minimal correct
    /// behavior for the single-writer runtime.
    ///
    /// `update` also returns this variant when the replay that rebuilds the
    /// update handlers diverges (issue #2025). The call writes no event.
    #[error(
        "execution {execution_id} hit a replay non-determinism divergence \
         (discarded; resumable after a workflow code fix/rollback): {details}"
    )]
    NonDeterministic {
        /// The diverging execution (still `RUNNING`, resumable).
        execution_id: ExecutionId,
        /// The engine's human-readable divergence description (expected vs. actual).
        details: String,
    },

    /// A `#[workflow]` handler **panicked** (rather than returning `Err`) and the
    /// engine caught it at the dispatch boundary (issue #782).
    ///
    /// Like a replay non-determinism divergence, this is **non-terminal and
    /// resumable**. The panicked decision cycle is **discarded**: no event is
    /// appended, and no bookkeeping command is persisted. The execution stays
    /// `RUNNING`. The divergence is surfaced, so the drive loop stops and does not
    /// spin. Under the panic budget, a fixed/rolled-back build can re-drive the
    /// **unchanged** history to completion. Only an exhausted budget seals the run
    /// `FAILED` with the typed `HandlerPanic` error. That returns as a normal
    /// [`RunState::Failed`](crate::RunState::Failed), not this error.
    ///
    /// A genuine author `Err(...)` carries no panic flag and still fails terminally
    /// on the first strike, unchanged.
    ///
    /// `update` also returns this variant when the replay that rebuilds the
    /// update handlers panics (issue #2025). That panic adds no strike.
    #[error(
        "execution {execution_id} handler panicked \
         (contained non-terminally; resumable under the panic budget): {details}"
    )]
    WorkflowPanicked {
        /// The panicking execution (still `RUNNING`, resumable).
        execution_id: ExecutionId,
        /// The engine's typed `HandlerPanic` error payload / message.
        details: String,
    },

    /// A decision of the run passed the workflow task budget, and the drive
    /// cut it off (issue #494).
    ///
    /// The cut writes nothing, and the run stays `RUNNING`. The next drive
    /// decides again from the same history, as a Postgres worker claims the
    /// re-pended task again. The strike that reaches
    /// [`SqliteRuntime::poison_pill_threshold`](crate::SqliteRuntime::poison_pill_threshold)
    /// fails the run instead. That drive returns a normal
    /// [`RunState::Failed`](crate::RunState::Failed), not this error.
    #[error(
        "execution {execution_id}: the decision passed the workflow task budget of \
         {timeout_secs}s and was cut off (strike {strikes}; the run stays RUNNING)"
    )]
    WorkflowTaskTimedOut {
        /// The run of the cut decision. It is still `RUNNING`.
        execution_id: ExecutionId,
        /// The consecutive cut decisions of the run, this one included.
        strikes: i32,
        /// The effective budget in whole seconds, as the dead letter holds it.
        timeout_secs: u64,
    },

    /// The run has no query handler with this name (issue #2022).
    ///
    /// The replay registers every query that the workflow reaches before its
    /// frontier. The replay does not know a query that the workflow registers
    /// past the frontier.
    #[error("execution {execution_id} has no query handler named {name:?}")]
    QueryNotFound {
        /// The queried execution.
        execution_id: ExecutionId,
        /// The query name.
        name: String,
    },

    /// The query handler returned an `Err` (issue #2022).
    #[error("query {name:?} on execution {execution_id} failed: {details}")]
    QueryFailed {
        /// The queried execution.
        execution_id: ExecutionId,
        /// The query name.
        name: String,
        /// The handler's error.
        details: String,
    },

    /// The query handler panicked, or the workflow panicked during the replay
    /// of a running run (issue #2022). The panic does not reach the caller.
    /// The run does not change.
    #[error("query {name:?} on execution {execution_id} panicked: {details}")]
    QueryPanicked {
        /// The queried execution.
        execution_id: ExecutionId,
        /// The query name.
        name: String,
        /// The panic message of a query handler. A workflow panic during the
        /// replay gives a fixed text, and the core logs the message.
        details: String,
    },

    /// The query replay did not stop before the query timeout (issue #2022).
    ///
    /// The usual cause is a workflow that spins on a non-Harvest future. Set
    /// the timeout with
    /// [`set_query_timeout`](crate::SqliteRuntime::set_query_timeout). The
    /// timeout holds only while the replay yields. A workflow that loops or
    /// blocks without an `.await` is not bounded.
    #[error("query {name:?} on execution {execution_id} timed out after {timeout_ms} ms")]
    QueryTimedOut {
        /// The queried execution.
        execution_id: ExecutionId,
        /// The query name.
        name: String,
        /// The timeout that elapsed.
        timeout_ms: u64,
    },

    /// A terminal run cannot give a stable answer (issue #2022).
    ///
    /// The query serves no answer rather than a wrong one. There are three
    /// causes:
    ///
    /// - The workflow code changed, so the replay diverges from the history.
    /// - The workflow panics during the replay. The panic recurs on every
    ///   retry, as on the Postgres HTTP path.
    /// - A seal for an unsupported feature or a history cap rolled back the
    ///   last cycle. The replay then mints side-effect values that the
    ///   history does not record.
    #[error("query {name:?} on terminal execution {execution_id} is unavailable: {details}")]
    QueryUnavailable {
        /// The queried execution.
        execution_id: ExecutionId,
        /// The query name.
        name: String,
        /// Why the replay cannot serve.
        details: String,
    },

    /// A driven execution made no durable progress. It waits on no timer, no
    /// signal and no other run, so this error surfaces it instead of a loop.
    /// It also names a run that spent its cycle budget in one
    /// `run_until_blocked` call.
    /// The most common cause is a task that a crash stranded `RUNNING`. The
    /// orphan reclaim on [`SqliteRuntime::open`](crate::SqliteRuntime::open) did
    /// not clear it (e.g. a different database file).
    #[error("execution {0} made no progress and could not be classified (stuck)")]
    Stuck(ExecutionId),

    /// The input of a session acquire task is not a session id.
    ///
    /// An input that does not decode is not one either. The drive that meets
    /// this error fails the run with `reason`, as the Postgres worker fails
    /// it. The drive then reports the failed run, not this error.
    #[error("{reason}")]
    InvalidSessionInput {
        /// The run of the acquire.
        execution_id: ExecutionId,
        /// The failure text of the run.
        reason: String,
    },

    /// The fleet-wide driver
    /// ([`run_until_idle`](crate::SqliteRuntime::run_until_idle)) never quiesced
    /// within its iteration safety bound.
    ///
    /// It surfaces as an error, not a clean `Ok(())`. A caller could not tell
    /// such an `Ok(())` from genuine quiescence. The per-execution analog is
    /// [`Stuck`](Self::Stuck).
    #[error("fleet driver made no progress within the iteration safety bound (runaway)")]
    Runaway,
}

/// The Postgres text of a refused quota key of a `workflow_type` run.
fn quota_key_text(workflow_type: &str, observed_bytes: u64, cap_bytes: u64) -> String {
    autumn_harvest::HarvestError::PayloadTooLarge {
        kind: autumn_harvest::error::PayloadKind::QuotaKey,
        observed_bytes,
        cap_bytes,
        workflow_type: workflow_type.to_owned(),
        activity_name: None,
    }
    .to_string()
}

impl From<rusqlite::Error> for SqliteError {
    /// A commit that the write fence refused becomes [`Self::Fenced`]. Every
    /// other error stays [`Self::Sqlite`].
    fn from(error: rusqlite::Error) -> Self {
        if crate::fence::is_refusal(&error) {
            return crate::fence::refused();
        }
        crate::commit_sync::count_io_fault(&error);
        Self::Sqlite(error)
    }
}

impl From<autumn_harvest::fork_plan::WorkflowForkError> for SqliteError {
    fn from(error: autumn_harvest::fork_plan::WorkflowForkError) -> Self {
        Self::Fork(Box::new(error))
    }
}

impl SqliteError {
    // These are internal constructors. `SqliteError` is re-exported publicly, so
    // `pub` here would leak them into the public API of the crate. So
    // `pub(crate)` is deliberate and NOT redundant, despite the private module.
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) fn corrupt(field: &str) -> Self {
        Self::Corrupt(field.to_string())
    }

    #[allow(clippy::redundant_pub_crate)]
    pub(crate) fn unregistered(name: &str) -> Self {
        Self::UnregisteredActivity(name.to_string())
    }
}

/// Convenience alias for a `Result` over [`SqliteError`].
pub type SqliteResult<T> = Result<T, SqliteError>;
