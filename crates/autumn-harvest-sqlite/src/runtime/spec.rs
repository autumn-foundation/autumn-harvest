//! Activity bodies, activity specs and workflow policies.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use autumn_harvest::ActivityHandlerFn;
use autumn_harvest::context::ActivityContext;
use autumn_harvest::llm_ledger::LlmCall;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::run_defaults::{RunDefaultFields, RunDefaultsCache};
use autumn_harvest::workflow_retry::{self, RetryPolicySource};
use jiff::Timestamp;
use serde_json::Value;

use crate::error::SqliteResult;
use crate::store;

use super::support::duration_to_millis_ceil;

/// A synchronous activity body, keyed by name.
///
/// [`ActivitySpec::new`] and
/// [`register_activity_with_body`](crate::SqliteRuntime::register_activity_with_body)
/// take one. It gets no `ActivityContext`. The default
/// [`register_activity`](crate::SqliteRuntime::register_activity) runs the
/// `#[activity]` body instead (issue #2024).
pub type ActivityBody = Box<dyn Fn(Value) -> Result<Value, String> + Send + Sync>;

/// A synchronous activity body that returns its LLM calls with its output
/// (issue #2275). See
/// [`register_activity_with_ledger`](crate::SqliteRuntime::register_activity_with_ledger).
pub type LedgerActivityBody =
    Box<dyn Fn(Value, Timestamp) -> Result<(Value, Vec<LlmCall>), String> + Send + Sync>;

/// An async activity body that gets the `ActivityContext` of its attempt.
///
/// It is the type of a context body, unboxed. An `#[activity]` handler
/// coerces to it too.
pub type ContextFn = dyn for<'a> Fn(
        &'a ActivityContext,
        Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>>
    + Send
    + Sync;

/// An async activity body that gets the `ActivityContext` of its attempt.
///
/// See
/// [`register_activity_with_context`](crate::SqliteRuntime::register_activity_with_context).
/// It is a closure, so it can hold its own values. A later
/// [`set_shared_state`](crate::SqliteRuntime::set_shared_state) then cannot
/// drop them.
pub type ContextActivityBody = Box<ContextFn>;

/// What runs for one registered activity (issue #2024).
// Crate-internal like the `ActivitySpec` fields that hold it.
#[allow(clippy::redundant_pub_crate)]
pub enum ActivityRunner {
    /// A synchronous closure. It runs inline and gets no `ActivityContext`.
    Closure(ActivityBody),
    /// A synchronous closure that also returns the LLM calls of the attempt
    /// (issue #2275). The completion writes them to the cost ledger.
    Ledger(LedgerActivityBody),
    /// The `#[activity]` handler. The drain awaits it with an `ActivityContext`.
    Handler(ActivityHandlerFn),
    /// An async closure. The drain awaits it with an `ActivityContext`, as
    /// it awaits a handler.
    Context(ContextActivityBody),
}

/// A registered activity: its body plus the declared-default metadata this
/// backend honors at dispatch/finalize.
pub struct ActivitySpec {
    // `ActivitySpec` is re-exported publicly; these fields are crate-internal
    // (read by the worker). `pub` would leak them onto the public type, so
    // `pub(crate)` is deliberate and NOT redundant despite the private module.
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) body: ActivityRunner,
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) max_attempts: u32,
    /// The activity's declared total (cross-retry) deadline
    /// (`#[activity(schedule_to_close = "…")]` → `ActivityInfo::default_schedule_to_close`,
    /// issue #378). Only the info-based
    /// [`register_activity`](crate::SqliteRuntime::register_activity) sets it. The
    /// hand-made [`ActivitySpec::new`] path has no `ActivityInfo`, so it is `None`.
    /// The `ScheduleActivity` command does NOT carry this field (issue #1069).
    /// So the dispatch site resolves it by name from this registry entry, as the
    /// Postgres worker does from its `HandlerRegistry`. `None` = no total deadline.
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) schedule_to_close: Option<std::time::Duration>,
    /// The activity's declared full default retry policy
    /// (`#[activity(retry = …)]` → `ActivityInfo::default_retry_policy`). Only
    /// the info-based [`register_activity`](crate::SqliteRuntime::register_activity)
    /// sets it. The hand-made [`ActivitySpec::new`] path has no `ActivityInfo`,
    /// so it is `None` and carries only [`Self::max_attempts`].
    ///
    /// The whole policy also reaches the worker per dispatch in the command's
    /// `retry_policy_override`, but ONLY on the TYPED `execute_activity` path.
    /// The RAW `execute_activity_raw` path carries NO override
    /// (`task.retry_policy == None`). So the worker resolves this registry entry
    /// BY NAME at CLAIM time (issue #1069). This mirrors the Postgres dispatch
    /// fallback to the registered activity's `default_retry_policy`. A raw call
    /// to an info-registered activity then honors the WHOLE policy (backoff
    /// timing + `non_retryable_errors`), not just [`Self::max_attempts`].
    /// `None` = no declared policy (raw-registered, or `#[activity]` with no
    /// `retry`).
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) default_retry_policy: Option<autumn_harvest::policy::RetryPolicy>,
    /// The activity's declared per-attempt start-to-close budget
    /// (`#[activity(start_to_close = "…")]` → `ActivityInfo::default_start_to_close`,
    /// issue #1069). Only the info-based
    /// [`register_activity`](crate::SqliteRuntime::register_activity) sets it. The
    /// hand-made [`ActivitySpec::new`] path leaves it `None`.
    ///
    /// Like [`Self::default_retry_policy`], it reaches the worker per dispatch in
    /// the command's `start_to_close_override` ONLY on the TYPED path. The RAW
    /// `execute_activity_raw` path carries NO override. So the worker resolves
    /// this registry entry BY NAME at CLAIM time (issue #1069). Otherwise a raw
    /// call to an info-registered activity silently loses its declared budget.
    /// `None` = no per-attempt budget (unbounded).
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) start_to_close: Option<std::time::Duration>,
    /// The declared dispatch options. Only the info-based
    /// [`register_activity`](crate::SqliteRuntime::register_activity) sets
    /// them. A schedule copies them onto the task row. See
    /// [`dispatch`](crate::dispatch).
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) dispatch: crate::dispatch::DispatchSpec,
    /// The declared default queue (`ActivityInfo::default_queue`). A call
    /// with an empty queue takes it, as the Postgres enqueue does. Only the
    /// info-based registration sets it. `None` falls back to `default`.
    #[allow(clippy::redundant_pub_crate)]
    pub(crate) default_queue: Option<&'static str>,
}

impl ActivitySpec {
    /// Register an activity body that may be attempted up to `max_attempts` times
    /// (`1` = no retry; values below `1` are clamped to `1`).
    ///
    /// This is the **hand-made** spec used by
    /// [`register_activity_raw`](crate::SqliteRuntime::register_activity_raw): it carries
    /// no [`ActivityInfo`](autumn_harvest::ActivityInfo), so no declared-default
    /// audit runs and no `ActivityInfo`-level deadline
    /// (`schedule_to_close`) is honored. For the audited, `ActivityInfo`-driven
    /// path use [`register_activity`](crate::SqliteRuntime::register_activity).
    #[must_use]
    pub fn new(
        max_attempts: u32,
        body: impl Fn(Value) -> Result<Value, String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            body: ActivityRunner::Closure(Box::new(body)),
            max_attempts: max_attempts.max(1),
            schedule_to_close: None,
            default_retry_policy: None,
            start_to_close: None,
            dispatch: crate::dispatch::DispatchSpec::default(),
            default_queue: None,
        }
    }

    /// The values of a new schedule of `name`: the code values, with the
    /// operator override of `cache` applied.
    ///
    /// The Postgres worker resolves them in the same way when it stores the
    /// task row. An engine activity takes no override. A command override
    /// still wins over the result, so each caller tries it first.
    ///
    /// The cap comes from the shared resolver
    /// [`RunDefaultsCache::effective_activity_cap`]. `activities` holds each
    /// registered spec. An activity that shares its key with another one
    /// keeps its code cap.
    pub(crate) fn schedule_defaults(
        &self,
        name: &str,
        cache: &RunDefaultsCache,
        activities: &HashMap<String, Self>,
    ) -> autumn_harvest::activity_defaults::ActivityDefaults {
        let code = autumn_harvest::activity_defaults::ActivityDefaults {
            retry_policy: self.default_retry_policy.clone(),
            start_to_close: self.start_to_close,
            heartbeat_timeout: self.dispatch.heartbeat_timeout,
            schedule_to_start: self.dispatch.schedule_to_start,
            schedule_to_close: self.schedule_to_close,
            max_concurrent: self.dispatch.concurrency.as_ref().map(|(_, cap)| *cap),
        };
        let declared_cap = code.max_concurrent;
        let mut defaults = if autumn_harvest::activity_defaults::is_reserved_activity(name) {
            code
        } else {
            cache.apply_activity(name, code)
        };
        defaults.max_concurrent = cache.effective_activity_cap(name, declared_cap, || {
            autumn_harvest::activity_defaults::key_sharer_by_key(
                activities
                    .iter()
                    .map(|(other, spec)| (other.as_str(), spec.dispatch.task_key())),
                name,
            )
            .is_some()
        });
        defaults
    }

    /// The attempt cap of a task whose resolved default policy is `policy`.
    ///
    /// A policy sets the cap, with at least one attempt, as the registration
    /// derives it. With no policy, the cap of the spec applies.
    pub(crate) fn attempts_under(&self, policy: Option<&RetryPolicy>) -> u32 {
        policy.map_or(self.max_attempts, |policy| policy.max_attempts.max(1))
    }
}

/// The run and admission declarations of a registered workflow (issue
/// #2029).
///
/// Each field stays private to this file. A start reads a policy through
/// [`WorkflowPolicies::get`], which applies the run-default overrides of an
/// operator. A guard test keeps the fields private.
#[derive(Clone)]
pub struct WorkflowPolicy {
    /// `#[workflow(execution_timeout = ..)]`.
    execution_timeout: Option<std::time::Duration>,
    /// `#[workflow(chain_execution_timeout = ..)]`.
    chain_execution_timeout: Option<std::time::Duration>,
    /// `#[workflow(retry = ..)]`.
    retry_policy: Option<autumn_harvest::policy::RetryPolicy>,
    /// `#[workflow(sla = ..)]`.
    sla: Option<std::time::Duration>,
    /// The admission options of the type.
    admission: super::admission::AdmissionPolicy,
}

impl WorkflowPolicy {
    /// The declarations of `info`.
    pub(super) fn of(info: &autumn_harvest::WorkflowInfo) -> Self {
        Self {
            execution_timeout: info.execution_timeout,
            chain_execution_timeout: info.chain_execution_timeout,
            retry_policy: info.retry_policy.clone(),
            sla: info.sla,
            admission: super::admission::AdmissionPolicy::of(info),
        }
    }

    /// This policy with the override `fields` of its type.
    ///
    /// The rules are those of `RunDefaultFields`, which the Postgres
    /// registry applies. An unset field keeps the declared value. A
    /// latest-wins concurrency policy keeps its declared limit. A type with
    /// no quota policy gets none.
    fn with_overrides(&self, fields: &RunDefaultFields) -> Self {
        let (execution_timeout, sla) = fields.apply(self.execution_timeout, self.sla);
        let mut admission = self.admission.clone();
        admission.concurrency = fields.apply_concurrency(admission.concurrency);
        admission.quota = fields.apply_quota(admission.quota);
        Self {
            execution_timeout,
            chain_execution_timeout: fields.apply_chain(self.chain_execution_timeout),
            retry_policy: self.retry_policy.clone(),
            sla,
            admission,
        }
    }

    /// The execution timeout of a new run.
    pub(super) const fn execution_timeout(&self) -> Option<std::time::Duration> {
        self.execution_timeout
    }

    /// The chain cap of a new chain, before the fleet ceiling.
    pub(super) const fn chain_execution_timeout(&self) -> Option<std::time::Duration> {
        self.chain_execution_timeout
    }

    /// The SLA of a new run, before the clamp to its timeout.
    pub(super) const fn sla(&self) -> Option<std::time::Duration> {
        self.sla
    }

    /// The declared workflow retry policy.
    pub(super) const fn retry_policy(&self) -> Option<&autumn_harvest::policy::RetryPolicy> {
        self.retry_policy.as_ref()
    }

    /// The admission options of a new run: concurrency, quota and the rest.
    pub(super) const fn admission(&self) -> &super::admission::AdmissionPolicy {
        &self.admission
    }

    /// The frozen form of this policy for a new run of `workflow_name` with
    /// `input`. `child_id` names the child of a child start. A remote
    /// verdict carries it, so a driver of another build starts the run
    /// with these values.
    ///
    /// A quota key over its cap gives a frozen refusal, not an error. The
    /// start of the driver then fails with the inline error.
    ///
    /// # Errors
    ///
    /// Returns any other error of the key resolution.
    pub(super) fn freeze(
        &self,
        child_id: Option<autumn_harvest::ExecutionId>,
        workflow_name: &str,
        input: &Value,
    ) -> SqliteResult<crate::remote_decision::FrozenRun> {
        let (keys, quota_key_refusal) = self.admission.frozen_keys(input)?;
        let mut run = self.frozen_policy(child_id, workflow_name);
        run.concurrency_key = keys.concurrency;
        run.quota_key = keys.quota;
        run.quota_key_refusal = quota_key_refusal;
        run.input_digest = Some(Value::String(crate::remote_decision::input_digest(input)));
        Ok(run)
    }

    /// The frozen form of this policy with no input: no resolved key, no
    /// refusal and no input digest.
    fn frozen_policy(
        &self,
        child_id: Option<autumn_harvest::ExecutionId>,
        workflow_name: &str,
    ) -> crate::remote_decision::FrozenRun {
        let millis = |d: std::time::Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        crate::remote_decision::FrozenRun {
            child_id,
            workflow_name: workflow_name.to_owned(),
            execution_timeout_ms: self.execution_timeout.map(millis),
            chain_execution_timeout_ms: self.chain_execution_timeout.map(millis),
            retry_policy: self.retry_policy.clone(),
            sla_ms: self.sla.map(millis),
            max_input_bytes: self.admission.max_input_bytes,
            concurrency_key: None,
            quota_key: None,
            quota: self
                .admission
                .quota
                .as_ref()
                .map(crate::remote_decision::FrozenQuota::of),
            quota_key_refusal: None,
            owner: self.admission.owner.map(str::to_owned),
            concurrency: self.admission.concurrency.map(|policy| {
                crate::remote_decision::FrozenConcurrency {
                    limit: policy.limit,
                    on_conflict: policy.on_conflict,
                }
            }),
            input_digest: None,
        }
    }

    /// The frozen policy of the target type `workflow_name`, with no state
    /// and no input. It keeps the key expressions, so the driver resolves
    /// the keys of the input that it plans. `input_schema` is the schema
    /// of the type.
    pub(super) fn freeze_type(
        &self,
        workflow_name: &str,
        input_schema: Option<Value>,
    ) -> crate::remote_decision::FrozenTargetType {
        let exprs = self.admission.key_exprs();
        crate::remote_decision::FrozenTargetType {
            policy: self.frozen_policy(None, workflow_name),
            concurrency_key_expr: exprs.concurrency.map(|(expr, _)| expr.to_owned()),
            quota_key_expr: exprs.quota.map(str::to_owned),
            batch: exprs.batch,
            input_schema,
        }
    }

    /// The policy that `run` froze. Its admission holds the quota caps, the
    /// input cap and the concurrency limit only. The keys of the run come
    /// resolved in `run`, so no key expression is needed. The owner stays
    /// in `run`, see [`FrozenRun::owner`](crate::remote_decision::FrozenRun::owner).
    #[must_use]
    pub fn thawed(run: &crate::remote_decision::FrozenRun) -> Self {
        let duration = std::time::Duration::from_millis;
        Self {
            execution_timeout: run.execution_timeout_ms.map(duration),
            chain_execution_timeout: run.chain_execution_timeout_ms.map(duration),
            retry_policy: run.retry_policy.clone(),
            sla: run.sla_ms.map(duration),
            ..Self::admitting(&run.admission())
        }
    }

    /// The policy of a new run that `admission` froze, with no timeout and
    /// no retry policy. Its admission holds the quota caps, the input cap
    /// and the concurrency limit only, as [`thawed`](Self::thawed) gives.
    #[must_use]
    pub fn admitting(admission: &crate::remote_decision::FrozenAdmission) -> Self {
        Self {
            execution_timeout: None,
            chain_execution_timeout: None,
            retry_policy: None,
            sla: None,
            admission: super::admission::AdmissionPolicy {
                quota: admission
                    .quota
                    .map(crate::remote_decision::FrozenQuota::thawed),
                max_input_bytes: admission.max_input_bytes,
                concurrency: admission.concurrency.map(|frozen| {
                    autumn_harvest::concurrency::ConcurrencyPolicy {
                        key_expr: "",
                        limit: frozen.limit,
                        on_conflict: frozen.on_conflict,
                    }
                }),
                ..super::admission::AdmissionPolicy::default()
            },
        }
    }

    /// The admission of a new child `child_id` of the type `workflow_name`
    /// with `input`, frozen by the file of its parent. A cross-slot child
    /// carries it to its own file, as a Postgres spec carries the key and
    /// the caps that the parent shard resolved.
    ///
    /// # Errors
    ///
    /// Returns an error of the key resolution, see [`freeze`](Self::freeze).
    pub(crate) fn child_admission(
        &self,
        child_id: autumn_harvest::ExecutionId,
        workflow_name: &str,
        input: &Value,
    ) -> SqliteResult<crate::remote_decision::FrozenAdmission> {
        self.freeze(Some(child_id), workflow_name, input)
            .map(|run| run.admission())
    }
}

/// The policy of each registered type, and the run-default overrides that
/// apply to it.
///
/// A standalone runtime owns its cache and reloads it from its own file.
/// An app can install one shared cache on many runtimes instead. Its owner
/// then reloads it, as the plugin does from the control file.
pub struct WorkflowPolicies {
    /// The declared policy of each type, by name.
    declared: autumn_harvest::workflow_table::WorkflowTable<WorkflowPolicy>,
    /// The overrides of an operator. A cache that never loaded applies none.
    run_defaults: Arc<RunDefaultsCache>,
    /// Whether this runtime reloads `run_defaults` from its own file.
    owns_cache: bool,
    /// The database that holds the overrides, when it is not this file. A
    /// fleet with many hosts keeps them on its control database.
    store: Option<std::path::PathBuf>,
}

impl Default for WorkflowPolicies {
    fn default() -> Self {
        Self {
            declared: autumn_harvest::workflow_table::WorkflowTable::new(),
            run_defaults: Arc::default(),
            owns_cache: true,
            store: None,
        }
    }
}

impl WorkflowPolicies {
    /// The database that holds the overrides, when it is not this file.
    pub(crate) fn store(&self) -> Option<&std::path::Path> {
        self.store.as_deref()
    }

    /// Read the overrides from the database at `store`, not from this file.
    pub(crate) fn set_store(&mut self, store: Option<std::path::PathBuf>) {
        self.store = store;
    }

    /// Register the declared policy of `name`.
    pub(super) fn insert(&mut self, name: String, policy: WorkflowPolicy) {
        self.declared.insert(name, policy);
    }

    /// The effective policy of `name`: its declarations, with the
    /// overrides of the cache. `None` for an unregistered type.
    ///
    /// The call reads memory only. A start applies the fleet ceilings and
    /// its clamps to the result, as on Postgres.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<WorkflowPolicy> {
        let declared = self.declared.get(name)?;
        Some(self.run_defaults.get(name).map_or_else(
            || declared.clone(),
            |fields| declared.with_overrides(&fields),
        ))
    }

    /// The run-default cache.
    pub(super) const fn run_defaults(&self) -> &Arc<RunDefaultsCache> {
        &self.run_defaults
    }

    /// Install a shared cache. Its owner reloads it from then on.
    pub(super) fn install(&mut self, cache: Arc<RunDefaultsCache>) {
        self.run_defaults = cache;
        self.owns_cache = false;
    }

    /// Whether the runtime reloads the cache from its own file.
    pub(super) const fn owns_cache(&self) -> bool {
        self.owns_cache
    }
}

/// The fleet ceilings of the run timeouts and of the retry attempts, as
/// `HarvestBuilder` sets them.
///
/// `max_workflow_execution_timeout` caps a declared `execution_timeout`. It
/// is never a default. `max_workflow_chain_timeout` caps a declared
/// `chain_execution_timeout` of a start, and it is also the chain cap of a
/// start whose type declares none. `max_workflow_attempts` caps the
/// `max_attempts` of the retry policy that a start stores. It also caps the
/// attempts of an override at each failure. The default sets no ceiling.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunCeilings {
    /// `HarvestBuilder::max_workflow_execution_timeout`.
    pub max_workflow_execution_timeout: Option<std::time::Duration>,
    /// `HarvestBuilder::max_workflow_chain_timeout`.
    pub max_workflow_chain_timeout: Option<std::time::Duration>,
    /// `HarvestBuilder::max_workflow_attempts`.
    pub max_workflow_attempts: Option<u32>,
}

/// The stored JSON of the retry policy of a new run, as Postgres stores it.
///
/// The fleet ceiling clamps `max_attempts`. A schedule policy carries its
/// source, so an override does not apply to it at a failure. A type policy
/// stores the plain JSON, which a file from an older build holds too.
pub(super) fn stored_retry_json(
    policy: &RetryPolicy,
    source: RetryPolicySource,
    ceilings: RunCeilings,
) -> SqliteResult<String> {
    let policy = workflow_retry::clamp_attempts(policy.clone(), ceilings.max_workflow_attempts);
    Ok(match source {
        RetryPolicySource::Type => serde_json::to_string(&policy)?,
        RetryPolicySource::Schedule => workflow_retry::encode_stored(&policy, source).to_string(),
    })
}

/// The [`store::RunConfig`] of a fresh run that starts at `now`, from its
/// type's `policy` and the fleet `ceilings` (issue #2029).
///
/// The execution ceiling caps a declared timeout, and the SLA clamps to the
/// capped timeout. The chain cap and the chain ceiling resolve with the
/// shared [`effective_chain_timeout`] rule, so the ceiling is also the
/// default. Each start path shares this function.
///
/// [`effective_chain_timeout`]: autumn_harvest::timeout_rules::effective_chain_timeout
pub fn fresh_run_config(
    policy: Option<&WorkflowPolicy>,
    ceilings: RunCeilings,
    now: i64,
) -> SqliteResult<store::RunConfig> {
    // Round up, so a sub-millisecond timeout never fires at once.
    let timeout_ms = policy
        .and_then(WorkflowPolicy::execution_timeout)
        .map(|timeout| {
            ceilings
                .max_workflow_execution_timeout
                .map_or(timeout, |ceiling| timeout.min(ceiling))
        })
        .map(duration_to_millis_ceil);
    let retry_policy_json = policy
        .and_then(WorkflowPolicy::retry_policy)
        .map(|retry| stored_retry_json(retry, RetryPolicySource::Type, ceilings))
        .transpose()?;
    let sla_ms = sla_budget_ms(policy.and_then(WorkflowPolicy::sla), timeout_ms);
    let chain_ms = signed_millis_ceil(autumn_harvest::timeout_rules::effective_chain_timeout(
        policy
            .and_then(WorkflowPolicy::chain_execution_timeout)
            .and_then(autumn_harvest::time::from_std_bounded),
        ceilings
            .max_workflow_chain_timeout
            .and_then(autumn_harvest::time::from_std_bounded),
    ));
    Ok(store::RunConfig {
        execution_timeout_ms: timeout_ms,
        deadline_at: timeout_ms.map(|ms| now.saturating_add(ms)),
        start_at: None,
        attempt: 1,
        retry_policy_json,
        retry_of: None,
        local_retry_at: None,
        sla_ms,
        sla_deadline_at: sla_ms.map(|ms| now.saturating_add(ms)),
        tenant: None,
        chain_execution_timeout_ms: chain_ms,
        chain_deadline_at: chain_ms.and_then(|ms| chain_deadline_at(now, ms)),
        queue_name: None,
        build: store::RunBuild::Policy,
        priority: 0,
        fairness_key: None,
    })
}

/// The [`store::RunConfig`] of a child of `policy` that starts at `now`.
///
/// The rules are those of the Postgres child path. An awaited child keeps
/// the declared run timeout of its type, with no execution ceiling. The
/// chain ceiling caps its declared chain cap, but it is no default. A
/// detached child gets no run timeout and no chain cap, so its SLA has no
/// timeout to clamp it. The attempts ceiling clamps the retry policy of a
/// detached child, as the Postgres detached spawn does.
pub fn child_run_config(
    policy: Option<&WorkflowPolicy>,
    ceilings: RunCeilings,
    detached: bool,
    now: i64,
) -> SqliteResult<store::RunConfig> {
    // Only the attempts ceiling applies to the fresh values. The child
    // rules below decide the timeouts.
    let attempts_only = RunCeilings {
        max_workflow_attempts: ceilings.max_workflow_attempts,
        ..RunCeilings::default()
    };
    let config = fresh_run_config(policy, attempts_only, now)?;
    if detached {
        let sla_ms = sla_budget_ms(policy.and_then(WorkflowPolicy::sla), None);
        return Ok(store::RunConfig {
            execution_timeout_ms: None,
            deadline_at: None,
            sla_ms,
            sla_deadline_at: sla_ms.map(|ms| now.saturating_add(ms)),
            chain_execution_timeout_ms: None,
            chain_deadline_at: None,
            ..config
        });
    }
    let chain_ms = signed_millis_ceil(autumn_harvest::timeout_rules::child_chain_timeout(
        policy
            .and_then(WorkflowPolicy::chain_execution_timeout)
            .and_then(autumn_harvest::time::from_std_bounded),
        ceilings
            .max_workflow_chain_timeout
            .and_then(autumn_harvest::time::from_std_bounded),
    ));
    Ok(store::RunConfig {
        chain_execution_timeout_ms: chain_ms,
        chain_deadline_at: chain_ms.and_then(|ms| chain_deadline_at(now, ms)),
        ..config
    })
}

/// The chain deadline `timeout_ms` after `anchor`, both in epoch
/// milliseconds, as Postgres stores it.
///
/// A deadline past the jiff range but inside the range of a Postgres
/// timestamp saturates to [`Timestamp::MAX`]. A deadline past that range is
/// `None`, so the run has no chain deadline. It is never `i64::MAX`.
pub fn chain_deadline_at(anchor: i64, timeout_ms: i64) -> Option<i64> {
    autumn_harvest::time::checked_add_chrono_range(
        autumn_harvest::time::from_millisecond_clamped(anchor),
        jiff::SignedDuration::from_millis(timeout_ms),
    )
    .map(Timestamp::as_millisecond)
}

/// A chain cap in whole milliseconds, rounded up. A negative cap is no
/// cap.
fn signed_millis_ceil(duration: Option<jiff::SignedDuration>) -> Option<i64> {
    duration
        .and_then(|d| std::time::Duration::try_from(d).ok())
        .map(duration_to_millis_ceil)
}

/// The stored SLA budget of a run, as the Postgres start resolves it.
///
/// A zero budget is no SLA. A deadline at the start would breach at the
/// next scan, which is never a meaningful budget. The hard timeout fires
/// first, so the budget is clamped to `timeout_ms`.
pub(super) fn sla_budget_ms(
    sla: Option<std::time::Duration>,
    timeout_ms: Option<i64>,
) -> Option<i64> {
    let sla_ms = sla
        .filter(|sla| !sla.is_zero())
        .map(duration_to_millis_ceil)?;
    Some(timeout_ms.map_or(sla_ms, |hard| sla_ms.min(hard)))
}

/// The registered activity for a dispatched name.
///
/// A name of the form `<activity>@<node>` (issue #3235) resolves to
/// `<activity>` when no activity has the whole name, as on Postgres. A stored
/// DAG uses that form to run one activity in many nodes.
pub fn activity_spec<'a>(
    activities: &'a HashMap<String, ActivitySpec>,
    name: &str,
) -> Option<&'a ActivitySpec> {
    activities.get(name).or_else(|| {
        let base = autumn_harvest::dag::base_activity_name(name);
        if base.len() == name.len() {
            None
        } else {
            activities.get(base)
        }
    })
}
