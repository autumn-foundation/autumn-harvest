//! The public result and option types of the runtime.

use std::collections::HashMap;

use autumn_harvest::{ExecutionId, ExternalActivityToken, UpdateId, WorkflowIdReusePolicy};
use serde_json::Value;

use crate::error::SqliteError;

/// The status of an execution after a driver step.
#[derive(Debug)]
pub enum RunState {
    /// The workflow reached a terminal success with this output.
    Completed(Value),
    /// The workflow returned an error.
    Failed(String),
    /// Made durable progress this cycle; not yet terminal or blocked.
    InProgress,
    /// Blocked awaiting a named signal that has not been delivered.
    WaitingSignal(String),
    /// Blocked awaiting a durable timer that has not yet fired.
    WaitingTimer,
    /// Blocked awaiting the result of an external activity. The token names
    /// one that the body awaits. Settle it with
    /// [`SqliteRuntime::complete_external`](crate::SqliteRuntime::complete_external) or [`SqliteRuntime::fail_external`](crate::SqliteRuntime::fail_external),
    /// then drive the run again. Its deadline can also end the wait, so a
    /// later drive can time it out.
    WaitingExternal(ExternalActivityToken),
    /// Blocked awaiting the named workflow mutex (issue #2029). Another run
    /// holds the key, or is ahead in its queue. A drive after the release
    /// grants it.
    WaitingMutex(String),
    /// The run passed its `execution_timeout` and ended `TIMED_OUT` (issue
    /// #2029). The payload is the stored error.
    TimedOut(String),
    /// The run ended `CANCELLED` (issue #2021). The payload is the reason.
    Cancelled(String),
    /// The run ended `TERMINATED` (issue #2021). The payload is the reason, not
    /// the state name that [`ExecutionOutcome::Terminated`] carries.
    Terminated(String),
    /// The run continued as new (issue #2023). It is sealed
    /// `CONTINUED_AS_NEW`. Drive the successor with this id.
    ContinuedAsNew(ExecutionId),
    /// Blocked awaiting another run that is not terminal (issue #2026).
    ///
    /// The id names the run this run waits on directly: an awaited child or an
    /// `await_external_workflow` target. That run can wait on another run in
    /// turn. Call `run_until_blocked` on it to find the run that needs input.
    ///
    /// This state wins over the other waits, because the runtime can drive
    /// that run itself. The run can also wait on a timer, such as a child
    /// deadline. Drive it again after the deadline.
    WaitingWorkflow(ExecutionId),
    /// Blocked awaiting the outcome of an external signal, cancel or await
    /// that the caller file cannot resolve itself.
    ///
    /// In slot mode, a request to a run in another file stays pending in the
    /// outbox of the caller file. The plugin relay delivers it and records
    /// the outcome. Drive the run again after that.
    WaitingDelivery,
    /// The run is `PAUSED`. The drive ran no cycle.
    ///
    /// Signals stay staged, and the activities and timers of the run wait,
    /// because they run inside the cycle. Call
    /// [`SqliteRuntime::resume_workflow`](crate::SqliteRuntime::resume_workflow),
    /// then drive the run again. A pause past the ceiling of
    /// [`SqliteRuntime::set_max_workflow_pause_duration`](crate::SqliteRuntime::set_max_workflow_pause_duration)
    /// resumes at the next drive.
    Paused,
    /// An operator hold holds the task queue of the run, which this names.
    /// The drive ran no cycle.
    ///
    /// A Postgres queue hold holds the workflow tasks of the queue. So this
    /// hold holds the decision cycles of each run on the queue.
    /// The timers and the local activities of the run wait, because they
    /// run inside the cycle. The drive still runs the ready activity tasks
    /// of the run on a queue with no hold. A Postgres worker of that queue
    /// claims them too. A run deadline still ends the run. Call
    /// [`SqliteRuntime::resume_queue`](crate::SqliteRuntime::resume_queue),
    /// then drive the run again.
    QueueHeld(String),
}

impl RunState {
    /// Whether the run ended in this state. No drive reads its history
    /// again.
    pub(crate) const fn ends_run(&self) -> bool {
        matches!(
            self,
            Self::Completed(_)
                | Self::Failed(_)
                | Self::Cancelled(_)
                | Self::Terminated(_)
                | Self::TimedOut(_)
                | Self::ContinuedAsNew(_)
        )
    }
}

/// The stored, non-driving outcome of an execution — a pure read accessor.
#[derive(Debug, Clone)]
pub enum ExecutionOutcome {
    /// Still non-terminal.
    Running,
    /// Completed with this output.
    Completed(Value),
    /// Failed with this error.
    Failed(String),
    /// A terminal state OTHER than a clean success/failure — inert and never
    /// resumable, but carrying no output (unlike [`Self::Completed`]) and no
    /// failure error (unlike [`Self::Failed`]). [`SqliteRuntime::cancel`](crate::SqliteRuntime::cancel) and
    /// [`SqliteRuntime::terminate`](crate::SqliteRuntime::terminate) write `CANCELLED` and `TERMINATED` (issue
    /// #2021). A `continue_as_new` (issue #2023) or a reuse-policy replace
    /// (issue #1068) writes `CONTINUED_AS_NEW`. [`SqliteRuntime::successor`](crate::SqliteRuntime::successor)
    /// tells those two apart. A drive returns the cancel or terminate reason in
    /// [`RunState`]. Another run can also cancel a run (issue #2026).
    /// The payload is the RAW stored state name (e.g. `"CONTINUED_AS_NEW"`) so a
    /// caller can distinguish which terminal it is. These report as terminal, not
    /// as [`Self::Running`], to match the driver's `erase::is_terminal_state`
    /// short-circuit (PR #1080). A client polling a superseded prior must see
    /// it end, not spin forever.
    Terminated(String),
}

/// What one drive pass did. See [`SqliteRuntime::poll_once_reporting`](crate::SqliteRuntime::poll_once_reporting).
#[derive(Debug)]
pub struct PassReport {
    /// A run moved in this pass.
    pub progressed: bool,
    /// The first error of one run in this pass. The other runs still moved.
    pub error: Option<SqliteError>,
}

/// The result of a start-boundary reuse-policy decision (issue #1068) — returned by
/// [`SqliteRuntime::start_workflow_with_reuse_policy`](crate::SqliteRuntime::start_workflow_with_reuse_policy).
///
/// Mirrors the Postgres core start path's `started_fresh` reporting. `created`
/// tells a freshly inserted run from an attach or a return of an existing run.
/// So the caller learns whether its call started the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StartOutcome {
    /// The execution the start resolved to. It is a new id when `created`, or
    /// the existing run's id when the policy attached to or returned it.
    pub exec_id: ExecutionId,
    /// `true` for a fresh insert (a new `WorkflowStarted` was appended); `false`
    /// when the policy returned an existing execution without starting a new run.
    pub created: bool,
    /// `true` when a live claim of the start idempotency key resolved the
    /// start to an existing run. `created` is then `false`. A row of an
    /// older build has no field, and reads as `false`.
    #[serde(default)]
    pub deduplicated: bool,
}

/// Options for [`SqliteRuntime::start_workflow_with_options`](crate::SqliteRuntime::start_workflow_with_options) (issue #2027).
#[derive(Debug, Clone, Default)]
pub struct StartOptions {
    /// The business workflow id. `None` or a blank id gives a fresh run.
    pub workflow_id: Option<String>,
    /// What to do when a run with this workflow id exists.
    pub reuse_policy: WorkflowIdReusePolicy,
    /// A JSON value stored with the run. No command changes it later.
    pub memo: Option<Value>,
    /// The search attributes at start. Each value is a JSON primitive.
    pub search_attributes: serde_json::Map<String, Value>,
    /// The verified tenant of a new run. `None` means no tenant.
    ///
    /// Set it only from a verified source: a tenant-bound credential, or
    /// trusted code. Never set it from caller input.
    /// [`validate_tenant`](autumn_harvest::tenant::validate_tenant) must
    /// accept it, or the start fails. A start with a tenant never attaches
    /// to, replaces or seals a run of another tenant.
    pub tenant: Option<String>,
    /// The per-run completion-callback targets, as the JSON list of the
    /// start request. The run stores the value as given. `None` leaves only
    /// the default targets of the runtime.
    pub completion_callbacks: Option<Value>,
    /// The ambient context headers of the run. The workflow and each of its
    /// activities read them. A child and each successor run inherit them.
    /// `None` gives the run an empty map.
    pub context_headers: Option<HashMap<String, String>>,
    /// The task queue of a new run. `None` runs it on `default`, as the
    /// Postgres start does with no worker queue. A successor, a retry and a
    /// child keep it.
    pub queue: Option<String>,
    /// How the new run started. The run stores it in `start_source`, as
    /// the Postgres start does. `None` stores no source, which a read shows
    /// as `unknown`. A held start keeps it until its fire.
    pub start_source: Option<autumn_harvest::types::StartSource>,
    /// What the new run started from, as the Postgres `start_source_ref`
    /// column records it. A broker start names the coordinates of its
    /// message. `None` stores no reference. A held start keeps it.
    pub start_source_ref: Option<String>,
    /// The request idempotency key of the start (issue #808). A second
    /// start of the key within the window returns the run of the first
    /// start, whatever its workflow id and reuse policy. `None` gives the
    /// start no key.
    pub idempotency_key: Option<String>,
    /// Whether load shedding can refuse a fresh run of this start.
    ///
    /// Set it only for a caller that can act on `Retry-After`, such as the
    /// start route. A start that attaches to a run is never shed. A start
    /// that a debounce, a batch or a throttle holds drops it, so its later
    /// fire is not shed. An internal producer leaves it `false`, as on
    /// Postgres. See `docs/operations/load-shedding.md`.
    pub load_shed: bool,
    /// The claim priority of the new run, as on Postgres. Each activity
    /// task of the run copies it, and the task market claims a higher
    /// priority first. `None` is [`Priority::Normal`](autumn_harvest::types::Priority::Normal).
    pub priority: Option<autumn_harvest::types::Priority>,
    /// The fairness key of the new run, as on Postgres. A fair claim of the
    /// task market turns between the keys of a queue. `None` uses the quota
    /// key of the run, when it is a valid key.
    pub fairness_key: Option<String>,
}

impl StartOptions {
    /// Options with no workflow id, the default reuse policy, no memo and no
    /// search attributes.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the business workflow id.
    #[must_use]
    pub fn workflow_id(mut self, id: impl Into<String>) -> Self {
        self.workflow_id = Some(id.into());
        self
    }

    /// Set the claim priority of the new run.
    #[must_use]
    pub const fn priority(mut self, priority: autumn_harvest::types::Priority) -> Self {
        self.priority = Some(priority);
        self
    }

    /// Set the fairness key of the new run.
    #[must_use]
    pub fn fairness_key(mut self, key: impl Into<String>) -> Self {
        self.fairness_key = Some(key.into());
        self
    }

    /// Set the reuse policy.
    #[must_use]
    pub const fn reuse_policy(mut self, policy: WorkflowIdReusePolicy) -> Self {
        self.reuse_policy = policy;
        self
    }

    /// Let load shedding refuse a fresh run of this start. See
    /// [`load_shed`](Self::load_shed).
    #[must_use]
    pub const fn shed_on_load(mut self) -> Self {
        self.load_shed = true;
        self
    }

    /// Set the memo.
    #[must_use]
    pub fn memo(mut self, memo: Value) -> Self {
        self.memo = Some(memo);
        self
    }

    /// Set the search attribute `key` to `value`.
    #[must_use]
    pub fn search_attribute(mut self, key: impl Into<String>, value: Value) -> Self {
        self.search_attributes.insert(key.into(), value);
        self
    }

    /// Set the verified tenant of the new run, as the `tenant` field
    /// documents it.
    #[must_use]
    pub fn tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    /// Set the per-run completion-callback targets, as the
    /// `completion_callbacks` field documents them.
    #[must_use]
    pub fn completion_callbacks(mut self, targets: Value) -> Self {
        self.completion_callbacks = Some(targets);
        self
    }

    /// Set the ambient context headers, as the `context_headers` field
    /// documents them.
    #[must_use]
    pub fn context_headers(mut self, headers: HashMap<String, String>) -> Self {
        self.context_headers = Some(headers);
        self
    }

    /// Set the task queue of the new run, as the `queue` field documents it.
    #[must_use]
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    /// Set the start source of the new run, as the `start_source` field
    /// documents it.
    #[must_use]
    pub const fn start_source(mut self, source: autumn_harvest::types::StartSource) -> Self {
        self.start_source = Some(source);
        self
    }

    /// Set the start source reference of the new run, as the
    /// `start_source_ref` field documents it.
    #[must_use]
    pub fn start_source_ref(mut self, reference: impl Into<String>) -> Self {
        self.start_source_ref = Some(reference.into());
        self
    }

    /// Set the request idempotency key, as the `idempotency_key` field
    /// documents it.
    #[must_use]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }
}

/// An update that the runtime admitted (issue #2489). See
/// [`SqliteRuntime::update_admitted`](crate::SqliteRuntime::update_admitted).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct AdmittedUpdate {
    /// The id that `UpdateAdmitted` records.
    pub update_id: UpdateId,
    /// The handler output, or its error.
    pub result: Result<Value, String>,
}

/// The request of [`SqliteRuntime::update_with_start`](crate::SqliteRuntime::update_with_start).
#[derive(Debug, Clone)]
pub struct UpdateWithStart<'a> {
    /// The registered workflow type.
    pub workflow_name: &'a str,
    /// The business id. It must not be blank.
    pub workflow_id: &'a str,
    /// The input of a fresh run. An attach ignores it.
    pub input: Value,
    /// The reuse policy for a prior run of the key.
    pub reuse_policy: WorkflowIdReusePolicy,
    /// The update handler name.
    pub update_name: &'a str,
    /// The update input.
    pub update_input: Value,
    /// The id that `UpdateAdmitted` records. With a key, derive it from the
    /// key, so that a retry finds the first admission.
    pub update_id: UpdateId,
    /// An optional idempotency key. An empty key is no key.
    pub idempotency_key: Option<&'a str>,
    /// The verified tenant of a new run, as the `tenant` field of
    /// [`StartOptions`] documents it. `None` means no tenant.
    pub tenant: Option<&'a str>,
    /// The task queue of a new run, as the `queue` field of
    /// [`StartOptions`] documents it. An attach ignores it.
    pub queue: Option<&'a str>,
    /// Whether load shedding can refuse the run that the call would
    /// create. Set it only for a caller that can act on `Retry-After`, such
    /// as the HTTP route. An attach to a live run is never shed. See
    /// `docs/operations/load-shedding.md`.
    pub load_shed: bool,
}

/// The result of [`SqliteRuntime::update_with_start`](crate::SqliteRuntime::update_with_start).
///
/// A front process reads it in its JSON form, from the answer of the
/// driver of the file.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct UpdateWithStartOutcome {
    /// The run that holds the update.
    pub exec_id: ExecutionId,
    /// The state of that run after the call.
    pub state: String,
    /// `true` when this call started the run.
    pub started_fresh: bool,
    /// The id that `UpdateAdmitted` records.
    pub update_id: UpdateId,
    /// `false` when a keyed retry found the first admission.
    pub update_admitted: bool,
    /// The handler output, or its error. `None` when history holds the
    /// admission with no result yet.
    pub result: Option<Result<Value, String>>,
}

/// The result of [`SqliteRuntime::send_signal_by_workflow_id`](crate::SqliteRuntime::send_signal_by_workflow_id) (issue #2028).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SignalDelivery {
    /// The run that holds the signal.
    pub exec_id: ExecutionId,
    /// `true` when this call staged the signal. `false` when the idempotency
    /// key was already staged in the `(workflow_name, workflow_id)` chain.
    pub delivered: bool,
}

/// The request of [`SqliteRuntime::signal_with_start`](crate::SqliteRuntime::signal_with_start) (issue #2028).
#[derive(Debug, Clone)]
pub struct SignalWithStart<'a> {
    /// The registered workflow type.
    pub workflow_name: &'a str,
    /// The business id. It must not be blank.
    pub workflow_id: &'a str,
    /// The input of a fresh run. An attach ignores it.
    pub input: Value,
    /// The reuse policy for a prior run of the key.
    pub reuse_policy: WorkflowIdReusePolicy,
    /// The signal name.
    pub signal_name: &'a str,
    /// The signal payload.
    pub signal_payload: Value,
    /// An optional idempotency key. An empty key is no key.
    pub idempotency_key: Option<&'a str>,
    /// The verified tenant of a new run, as the `tenant` field of
    /// [`StartOptions`] documents it. `None` means no tenant.
    pub tenant: Option<&'a str>,
    /// The task queue of a new run, as the `queue` field of
    /// [`StartOptions`] documents it. An attach ignores it.
    pub queue: Option<&'a str>,
    /// Whether load shedding can refuse the run that the call would
    /// create. Set it only for a caller that can act on `Retry-After`, such
    /// as the HTTP route. An attach to a live run is never shed. See
    /// `docs/operations/load-shedding.md`.
    pub load_shed: bool,
}

/// The result of [`SqliteRuntime::signal_with_start`](crate::SqliteRuntime::signal_with_start) (issue #2028).
///
/// A front process reads it in its JSON form, from the answer of the
/// driver of the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SignalWithStartOutcome {
    /// The run that holds the signal.
    pub exec_id: ExecutionId,
    /// `true` when this call started the run.
    pub started_fresh: bool,
    /// `true` when this call staged the signal. `false` when the idempotency
    /// key was already staged.
    pub signal_delivered: bool,
}

/// The `error_type` of the `WorkflowFailed` event that seals an execution
/// which reached an unsupported feature (issue #1834).
pub const UNSUPPORTED_FEATURE_ERROR_TYPE: &str = "UnsupportedFeature";

/// The time limit for the replay that rebuilds update handlers, and the
/// default limit for an update handler (issue #2025). It matches the
/// `WorkflowTestEnv` mid-run limit.
pub(super) const UPDATE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The size of the prepared-statement cache of the runtime connection.
///
/// It must exceed the distinct statements of the drive path, or the cache
/// evicts a statement that the next cycle needs. The path has under 100. A
/// cached statement holds a few kilobytes.
pub(super) const STATEMENT_CACHE_CAPACITY: usize = 128;

/// Maximum driver iterations before declaring a runaway. This is a safety bound
/// only; the supported scenarios converge in a handful of cycles.
pub(super) const MAX_ITERATIONS: usize = 10_000;

/// Bounded consecutive-panic budget for a `#[workflow]` handler that panics
/// (issue #782 analog). A contained panic re-drives the UNCHANGED history up
/// to this many times. Then the run is sealed terminally `FAILED`. This buys
/// time for a hotfix or rollback, instead of closing a transiently-panicking
/// or fixable run on the first strike. With `3`, strikes 1 and 2 are non-terminal (surfaced as
/// [`SqliteError::WorkflowPanicked`]) and strike 3 seals the run. Mirrors the
/// Postgres worker's default `workflow_panic_max_attempts`.
pub(super) const WORKFLOW_PANIC_MAX_ATTEMPTS: u32 = 3;
