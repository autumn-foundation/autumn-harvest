#[cfg(feature = "db")]
use jiff_diesel::ToDiesel;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", content = "data")]
pub enum InputMapping {
    Passthrough,
    Static(Value),
    Projection(String),
    /// Assemble a structured terminal-outcome envelope from the source
    /// execution's recorded terminal state + row fields (issue #748).
    ///
    /// A source that reached a non-`Completed` terminal state has a `NULL`
    /// recorded output. So a `Passthrough`/`Projection` mapping delivers
    /// `Null`, and a failure-routed handler starts blind. This variant
    /// projects already-recorded execution data into a fixed envelope. The
    /// envelope holds the terminal state, the source identity, the output
    /// (only on `COMPLETED`), and the error or cancel reason:
    ///
    /// ```json
    /// {
    ///   "terminal_state": "FAILED",
    ///   "source_exec_id": "…",
    ///   "source_workflow_id": "…",
    ///   "source_workflow_name": "…",
    ///   "output": null,
    ///   "error": "payment declined: insufficient funds"
    /// }
    /// ```
    ///
    /// `projection = None` yields the full envelope. `projection = Some(path)`
    /// plucks a dotted field from it with the [`project_json_path`]
    /// mechanism of `Projection` (e.g. `Some("error")` → the bare error
    /// string). Read-side projection only: no `WorkflowEvent` variant, no
    /// migration.
    Outcome {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        projection: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum TerminalState {
    Completed,
    Failed,
    Cancelled,
    TimedOut,
    /// Force-terminated by an operator (or batch/scheduler). Distinct from
    /// `Cancelled`: a completion trigger registered for cooperative
    /// cancellations does **not** fire on a force-terminate, and vice versa
    /// (issue #504).
    Terminated,
}

impl TerminalState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
            Self::TimedOut => "TIMED_OUT",
            Self::Terminated => "TERMINATED",
        }
    }

    #[allow(clippy::should_implement_trait)]
    #[must_use]
    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "COMPLETED" => Some(Self::Completed),
            "FAILED" => Some(Self::Failed),
            "CANCELLED" => Some(Self::Cancelled),
            "TIMED_OUT" => Some(Self::TimedOut),
            "TERMINATED" => Some(Self::Terminated),
            _ => None,
        }
    }
}

/// Maximum nesting depth of a [`TriggerCondition`] tree (issue #810).
///
/// A leaf operator is depth 1; each `All`/`Any`/`Not` wrapper adds one level.
/// Bounds recursion in [`TriggerCondition::evaluate`] so a hostile
/// registration can never `DoS` the terminal-commit path.
pub const MAX_CONDITION_DEPTH: usize = 8;

/// Maximum total node count (leaves + combinators) of a [`TriggerCondition`] tree.
pub const MAX_CONDITION_NODES: usize = 64;

/// Maximum number of candidate values in a [`TriggerCondition::In`] set.
pub const MAX_CONDITION_IN_VALUES: usize = 64;

/// Bounded, declarative output guard for a [`CompletionTrigger`] (issue #810).
///
/// Evaluated **server-side at terminal-commit time** against the source
/// workflow's recorded output JSON. It is a pure, deterministic function:
/// the same output gives the same fire/skip decision on every redelivery.
/// It is a fixed comparison AST, deliberately **not** an expression/CEL
/// engine. An unknown operator is a serde deserialization error, which the
/// HTTP registration route surfaces as a `400`.
///
/// Leaf operators resolve `path` and compare the projected value. `path` is
/// a dotted JSON path, read by the [`project_json_path`] machinery of
/// `InputMapping::Projection`. The empty path means the whole output.
///
/// - **Missing path or explicit `null`** ⇒ every comparison operator
///   (`Eq`/`NotEq`/ordering/`In`) evaluates to `false`, never a panic or an
///   error. Test absence/nullness explicitly with `Exists` / `IsNull` /
///   `Not(Exists)`.
/// - **`Exists`** is `true` when the path is present, even with an explicit
///   `null` value. **`IsNull`** is `true` only when the path is present AND
///   the value is exactly `null`. So `Exists`/`IsNull` distinguish
///   present-null from absent.
/// - **Numeric coercion rule**: for `Eq`/`NotEq`/`In` and the ordering
///   operators, two **integers** compare exactly. That covers the full
///   `i64`/`u64` range, mixed signs included, so distinct integers above
///   2^53 never collapse. When at least one side is a genuine float, both
///   sides coerce to `f64` (so `1 == 1.0`). Then `f64` precision governs
///   mixed int/float pairs above 2^53. Otherwise comparison is strict
///   `Value` equality: a number never equals a numeric string, and the
///   coercion never recurses into arrays or objects. The ordering operators
///   (`GreaterThan`/`GreaterThanOrEq`/`LessThan`/`LessThanOrEq`) are
///   **numeric-only**: unless both sides are numbers the result is `false`.
///   Note the deliberate asymmetry: `NotEq` on a missing/null path is
///   `false` (comparisons require presence), while `Not(Eq(..))` is `true`
///   (`Not` is pure negation).
/// - `All([])` is `true`, `Any([])` is `false` (conventional identities).
///
/// A source that reached a non-`Completed` terminal state typically has a
/// `NULL` recorded output. That evaluates as a literal JSON `null` root, so
/// every member path is missing and comparisons are `false`. A
/// `Not(Exists(..))`-style guard can still fire. Guards are output-only by
/// design. The failure-cause envelope is the job of issue #748.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", content = "data")]
pub enum TriggerCondition {
    Eq { path: String, value: Value },
    NotEq { path: String, value: Value },
    GreaterThan { path: String, value: Value },
    GreaterThanOrEq { path: String, value: Value },
    LessThan { path: String, value: Value },
    LessThanOrEq { path: String, value: Value },
    In { path: String, values: Vec<Value> },
    Exists { path: String },
    IsNull { path: String },
    All(Vec<Self>),
    Any(Vec<Self>),
    Not(Box<Self>),
}

/// Exact integer view of a JSON number: `Some` only when the value is an
/// integer (`i64` or `u64` — both embed losslessly in `i128`). A genuine
/// float (`1.0`) or a non-number is `None`.
fn as_exact_int(v: &Value) -> Option<i128> {
    v.as_i64()
        .map(i128::from)
        .or_else(|| v.as_u64().map(i128::from))
}

/// Equality with the documented numeric-coercion rule. Two integers compare
/// **exactly** via `i128`, which covers the full `i64`/`u64` range and mixed
/// signs. So distinct integers above 2^53, such as snowflake-style IDs, never
/// collapse through lossy `f64` coercion. Only when at least one side is a
/// genuine float do both sides coerce to `f64` (so `1 == 1.0`). Otherwise
/// this is strict `Value` equality.
fn values_eq(projected: &Value, candidate: &Value) -> bool {
    if let (Some(a), Some(b)) = (as_exact_int(projected), as_exact_int(candidate)) {
        return a == b;
    }
    if let (Some(a), Some(b)) = (projected.as_f64(), candidate.as_f64()) {
        // Exact f64 comparison. This branch runs only when at least one side
        // is a genuine float. No epsilon fuzzing: that would make the guard
        // hard to reason about.
        #[allow(clippy::float_cmp)]
        return a == b;
    }
    projected == candidate
}

/// Numeric-only ordering comparison; `false` unless both sides are numbers.
/// Two integers compare exactly (`i128`); mixed int/float falls back to `f64`.
fn values_cmp(projected: &Value, candidate: &Value) -> Option<std::cmp::Ordering> {
    if let (Some(a), Some(b)) = (as_exact_int(projected), as_exact_int(candidate)) {
        return Some(a.cmp(&b));
    }
    match (projected.as_f64(), candidate.as_f64()) {
        (Some(a), Some(b)) => a.partial_cmp(&b),
        _ => None,
    }
}

impl TriggerCondition {
    /// Pure, deterministic evaluation against the source workflow's recorded
    /// output JSON. Never panics; a missing path yields a defined result
    /// (comparisons `false`, `Exists` `false`, `IsNull` `false`).
    #[must_use]
    pub fn evaluate(&self, output: &Value) -> bool {
        match self {
            Self::Eq { path, value } => project_json_path_opt(output, path)
                .is_some_and(|p| !p.is_null() && values_eq(p, value)),
            Self::NotEq { path, value } => project_json_path_opt(output, path)
                .is_some_and(|p| !p.is_null() && !values_eq(p, value)),
            Self::GreaterThan { path, value } => project_json_path_opt(output, path)
                .is_some_and(|p| values_cmp(p, value) == Some(std::cmp::Ordering::Greater)),
            Self::GreaterThanOrEq { path, value } => project_json_path_opt(output, path)
                .is_some_and(|p| {
                    matches!(
                        values_cmp(p, value),
                        Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                    )
                }),
            Self::LessThan { path, value } => project_json_path_opt(output, path)
                .is_some_and(|p| values_cmp(p, value) == Some(std::cmp::Ordering::Less)),
            Self::LessThanOrEq { path, value } => {
                project_json_path_opt(output, path).is_some_and(|p| {
                    matches!(
                        values_cmp(p, value),
                        Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                    )
                })
            }
            Self::In { path, values } => project_json_path_opt(output, path)
                .is_some_and(|p| !p.is_null() && values.iter().any(|v| values_eq(p, v))),
            Self::Exists { path } => project_json_path_opt(output, path).is_some(),
            Self::IsNull { path } => {
                project_json_path_opt(output, path).is_some_and(Value::is_null)
            }
            Self::All(conds) => conds.iter().all(|c| c.evaluate(output)),
            Self::Any(conds) => conds.iter().any(|c| c.evaluate(output)),
            Self::Not(cond) => !cond.evaluate(output),
        }
    }

    /// Boundedness validation, enforced at **both** registration surfaces
    /// (`HarvestBuilder::try_build` and `POST /admin/completion-triggers`).
    /// It checks nesting depth ≤ [`MAX_CONDITION_DEPTH`], total nodes ≤
    /// [`MAX_CONDITION_NODES`] and `In` sets ≤ [`MAX_CONDITION_IN_VALUES`].
    /// Every non-empty path must be free of empty segments: `"a..b"`, `".a"`
    /// and `"a."` are malformed. The empty path selects the whole output and
    /// is valid.
    ///
    /// # Errors
    ///
    /// Returns a human-readable description of the first violation found.
    pub fn validate(&self) -> Result<(), String> {
        let mut nodes = 0usize;
        self.validate_inner(1, &mut nodes)?;
        if nodes > MAX_CONDITION_NODES {
            return Err(format!(
                "condition has {nodes} nodes, exceeding the maximum of {MAX_CONDITION_NODES}"
            ));
        }
        Ok(())
    }

    fn validate_inner(&self, depth: usize, nodes: &mut usize) -> Result<(), String> {
        if depth > MAX_CONDITION_DEPTH {
            return Err(format!(
                "condition nesting exceeds the maximum depth of {MAX_CONDITION_DEPTH}"
            ));
        }
        *nodes += 1;
        // Cheap early exit so a hostile wide tree fails fast.
        if *nodes > MAX_CONDITION_NODES {
            return Err(format!(
                "condition exceeds the maximum of {MAX_CONDITION_NODES} nodes"
            ));
        }
        match self {
            Self::Eq { path, .. }
            | Self::NotEq { path, .. }
            | Self::GreaterThan { path, .. }
            | Self::GreaterThanOrEq { path, .. }
            | Self::LessThan { path, .. }
            | Self::LessThanOrEq { path, .. }
            | Self::Exists { path }
            | Self::IsNull { path } => validate_condition_path(path),
            Self::In { path, values } => {
                validate_condition_path(path)?;
                if values.len() > MAX_CONDITION_IN_VALUES {
                    return Err(format!(
                        "In set has {} values, exceeding the maximum of {MAX_CONDITION_IN_VALUES}",
                        values.len()
                    ));
                }
                Ok(())
            }
            Self::All(conds) | Self::Any(conds) => {
                for c in conds {
                    c.validate_inner(depth + 1, nodes)?;
                }
                Ok(())
            }
            Self::Not(cond) => cond.validate_inner(depth + 1, nodes),
        }
    }
}

fn validate_condition_path(path: &str) -> Result<(), String> {
    if path.is_empty() {
        // Empty path selects the whole source output — valid.
        return Ok(());
    }
    if path.split('.').any(str::is_empty) {
        return Err(format!(
            "malformed condition path {path:?}: empty path segment"
        ));
    }
    Ok(())
}

/// Resolution of a stored (possibly absent or corrupt) `condition` column
/// against a source output — the pure decision the terminal-commit gate
/// applies per trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConditionGate {
    /// No condition, or condition evaluated `true`: fire as today.
    Pass,
    /// Condition evaluated `false`: record a resolved-skip (durable fires
    /// row), do not start.
    Unmet,
    /// Stored condition failed to deserialize or violates the boundedness
    /// caps. **Fail closed**: skip with a distinct reason and a warning.
    /// Never fire on an unintelligible guard, and never fail the terminal
    /// commit. `Unmet` is a final, correct decision over recorded output.
    /// `Invalid` means "this binary cannot understand the guard", e.g. after
    /// mixed-version deploy skew or on a corrupt row. So **no fires row is
    /// written**, like the `validation_failed` precedent. The pair stays
    /// *unresolved*, not durably suppressed, and a later re-entry into
    /// trigger evaluation re-evaluates it.
    ///
    /// **Recovery limit (honest contract):** trigger evaluation runs only
    /// inside a source terminal commit, and no scanner re-visits unresolved
    /// pairs. So a re-entry for an already-terminal execution is rare (e.g.
    /// a parent-close-cascade race) and NOT guaranteed. Without one, the
    /// fire is lost for that terminal. Treat every `condition_invalid` skip
    /// as a fire to re-trigger by hand. The skip emits a warn log and the
    /// `harvest.completion_trigger.skipped{reason="condition_invalid"}`
    /// counter. Avoid the window: register conditions that use new
    /// operators only after the whole fleet runs the new binary. A durable
    /// re-evaluation queue is a named follow-up (issue #810 / PR #972
    /// review).
    Invalid,
}

/// Pure gate: `None` = unconditional (byte-identical legacy behavior).
///
/// Evaluates the stored condition against the source output. The caller
/// decodes `harvest_workflow_executions.output` first, because that column
/// can hold a codec envelope (issue #1979). So guards see the real output.
#[must_use]
pub fn gate_stored_condition(stored: Option<&Value>, source_output: &Value) -> ConditionGate {
    let Some(raw) = stored else {
        return ConditionGate::Pass;
    };
    // `&Value` implements `serde::Deserializer`, so no clone is needed — this
    // runs inside every terminal transaction for every trigger on the source.
    TriggerCondition::deserialize(raw).map_or(ConditionGate::Invalid, |cond| {
        if cond.validate().is_err() {
            ConditionGate::Invalid
        } else if cond.evaluate(source_output) {
            ConditionGate::Pass
        } else {
            ConditionGate::Unmet
        }
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompletionTrigger {
    pub id: Uuid,
    pub source_workflow_name: String,
    pub terminal_states: Vec<TerminalState>,
    pub target_workflow_name: String,
    pub input_mapping: InputMapping,
    pub queue_name: Option<String>,
    /// Optional output guard (issue #810). `None` = unconditional — the
    /// trigger fires exactly as before #810.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<TriggerCondition>,
}

impl CompletionTrigger {
    pub fn new(
        source_workflow_name: impl Into<String>,
        target_workflow_name: impl Into<String>,
    ) -> Self {
        Self {
            id: Uuid::new_v4(),
            source_workflow_name: source_workflow_name.into(),
            terminal_states: vec![TerminalState::Completed],
            target_workflow_name: target_workflow_name.into(),
            input_mapping: InputMapping::Passthrough,
            queue_name: None,
            condition: None,
        }
    }

    #[must_use]
    pub const fn with_id(mut self, id: Uuid) -> Self {
        self.id = id;
        self
    }

    #[must_use]
    pub fn with_terminal_states(mut self, states: Vec<TerminalState>) -> Self {
        self.terminal_states = states;
        self
    }

    #[must_use]
    pub fn with_input_mapping(mut self, mapping: InputMapping) -> Self {
        self.input_mapping = mapping;
        self
    }

    #[must_use]
    pub fn with_queue_name(mut self, queue_name: impl Into<String>) -> Self {
        self.queue_name = Some(queue_name.into());
        self
    }

    #[must_use]
    pub fn with_optional_queue_name(mut self, queue_name: Option<String>) -> Self {
        self.queue_name = queue_name;
        self
    }

    /// Attach an output guard (issue #810): the trigger fires only when
    /// `condition` evaluates `true` against the source workflow's recorded
    /// output JSON. Validated (boundedness caps, path shape) at
    /// `HarvestBuilder::try_build`.
    #[must_use]
    pub fn with_condition(mut self, condition: TriggerCondition) -> Self {
        self.condition = Some(condition);
        self
    }
}

#[must_use]
pub fn project_json_path(value: &Value, path: &str) -> Value {
    project_json_path_opt(value, path)
        .cloned()
        .unwrap_or(Value::Null)
}

/// Build the terminal-outcome envelope for [`InputMapping::Outcome`]
/// (issue #748). A pure read-side projection of already-recorded execution
/// data: no event variant, no migration.
///
/// Envelope semantics: `output` is non-null **only** on `COMPLETED`. The
/// caller passes `Some(&output)` only when `state == TerminalState::Completed`,
/// else `None`. `error` carries the failure message on `FAILED`/`TIMED_OUT`
/// and the cancel reason on `CANCELLED`, when one was recorded. The caller
/// forwards `execution.error`, which is `None` on `COMPLETED`.
/// `terminal_state` is the state's canonical string (e.g. `"FAILED"`).
#[must_use]
pub fn build_outcome_envelope(
    exec_id: crate::types::ExecutionId,
    state: TerminalState,
    workflow_id: &str,
    workflow_name: &str,
    output: Option<Value>,
    error: Option<&str>,
) -> Value {
    serde_json::json!({
        "terminal_state": state.as_str(),
        "source_exec_id": exec_id.to_string(),
        "source_workflow_id": workflow_id,
        "source_workflow_name": workflow_name,
        "output": output.unwrap_or(Value::Null),
        "error": error.map_or(Value::Null, |s| Value::String(s.to_string())),
    })
}

/// Borrowing sibling of [`project_json_path`] that tells a **missing** path
/// (`None`) from a **present-and-null** value (`Some(&Value::Null)`).
/// [`TriggerCondition::Exists`] and [`TriggerCondition::IsNull`] rely on
/// that distinction (issue #810). Same walker, same segment semantics.
fn project_json_path_opt<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    if path.is_empty() {
        return Some(value);
    }
    let mut current = value;
    for part in path.split('.') {
        if part.is_empty() {
            continue;
        }
        current = current.get(part)?;
    }
    Some(current)
}

/// The `outcome` of a fires row whose output guard evaluated `false`.
pub const OUTCOME_CONDITION_UNMET: &str = "condition_unmet";

/// The `outcome` of a fires row whose start an admission gate blocked.
pub const OUTCOME_ADMISSION_BLOCKED: &str = "admission_blocked";

/// The `outcome` of a fires row whose target input is over the size cap.
pub const OUTCOME_PAYLOAD_TOO_LARGE: &str = "payload_too_large";

/// The `outcome` of a fires row whose waiting start an erasure of its source
/// dropped.
///
/// The erasure deletes the outbox row, so the target never starts from the
/// erased output. A resolved outcome keeps a re-evaluation from a second
/// start. It also keeps the backup verify scan from a false lost relay.
pub const OUTCOME_SOURCE_ERASED: &str = "source_erased";

/// Decode the raw `condition` JSON of a trigger request, then validate it.
///
/// `Ok(None)` means no guard. The error text names the reason: an unknown
/// operator, a tree over a cap, or a malformed path.
///
/// # Errors
///
/// Returns the reason when the JSON does not decode or the tree is invalid.
pub fn decode_trigger_condition(raw: Option<Value>) -> Result<Option<TriggerCondition>, String> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let condition: TriggerCondition = serde_json::from_value(raw).map_err(|e| e.to_string())?;
    condition.validate()?;
    Ok(Some(condition))
}

/// The body of a request that creates or replaces a completion trigger.
///
/// Each backend decodes it with [`CompletionTriggerRequest::decode`], so
/// both apply the same defaults and the same checks.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct CompletionTriggerRequest {
    /// The id to create or replace. `None` mints a new id.
    pub id: Option<Uuid>,
    /// The workflow type whose terminal state fires the trigger.
    pub source_workflow_name: String,
    /// The terminal states that fire the trigger. `None` means `[Completed]`.
    pub terminal_states: Option<Vec<TerminalState>>,
    /// The workflow type that the trigger starts.
    pub target_workflow_name: String,
    /// The input of the target run. `None` means `Passthrough`.
    pub input_mapping: Option<InputMapping>,
    /// The queue of the target run. `None` resolves it at fire time.
    pub queue_name: Option<String>,
    /// The output guard as raw JSON. The decode checks it.
    #[serde(default)]
    pub condition: Option<Value>,
}

/// A refusal of a [`CompletionTriggerRequest`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TriggerRequestError {
    /// The target type is reserved, so no generic route may start it.
    #[error("workflow type '{0}' is reserved")]
    ReservedTarget(String),
    /// No workflow of the source type is registered.
    #[error("source workflow '{0}' is not registered")]
    SourceNotRegistered(String),
    /// No workflow of the target type is registered.
    #[error("target workflow '{0}' is not registered")]
    TargetNotRegistered(String),
    /// The output guard does not decode, or it breaks a bound.
    #[error("invalid trigger condition: {0}")]
    InvalidCondition(String),
    /// The id names a static trigger. The builder owns it, and the next
    /// boot sync would overwrite or delete a route change.
    #[error("completion trigger '{0}' is static: change it in the builder, or use another id")]
    StaticTrigger(Uuid),
}

/// A [`CompletionTriggerRequest`] after its defaults and checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerRegistration {
    /// The trigger id.
    pub id: Uuid,
    /// The source workflow type.
    pub source_workflow_name: String,
    /// The terminal states that fire the trigger.
    pub terminal_states: Vec<TerminalState>,
    /// The target workflow type.
    pub target_workflow_name: String,
    /// The input of the target run.
    pub input_mapping: InputMapping,
    /// The queue of the target run.
    pub queue_name: Option<String>,
    /// The output guard. `None` means that the trigger always fires.
    pub condition: Option<TriggerCondition>,
}

impl From<TriggerRegistration> for CompletionTrigger {
    fn from(registration: TriggerRegistration) -> Self {
        Self {
            id: registration.id,
            source_workflow_name: registration.source_workflow_name,
            terminal_states: registration.terminal_states,
            target_workflow_name: registration.target_workflow_name,
            input_mapping: registration.input_mapping,
            queue_name: registration.queue_name,
            condition: registration.condition,
        }
    }
}

/// The stored JSON columns of a [`TriggerRegistration`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerColumns {
    /// The `terminal_states` column.
    pub terminal_states: Value,
    /// The `input_mapping` column.
    pub input_mapping: Value,
    /// The `condition` column.
    pub condition: Option<Value>,
}

impl CompletionTriggerRequest {
    /// Apply the defaults and the checks of a trigger request.
    ///
    /// The checks run in a fixed order, so each backend refuses one request
    /// with the same reason:
    ///
    /// 1. `reserved` refuses a target type.
    /// 2. `registered` must hold for the source type, then the target type.
    /// 3. The output guard must decode and keep its bounds.
    ///
    /// # Errors
    ///
    /// Returns the first check that fails.
    pub fn decode(
        self,
        reserved: impl Fn(&str) -> bool,
        registered: impl Fn(&str) -> bool,
    ) -> Result<TriggerRegistration, TriggerRequestError> {
        if reserved(&self.target_workflow_name) {
            return Err(TriggerRequestError::ReservedTarget(
                self.target_workflow_name,
            ));
        }
        if !registered(&self.source_workflow_name) {
            return Err(TriggerRequestError::SourceNotRegistered(
                self.source_workflow_name,
            ));
        }
        if !registered(&self.target_workflow_name) {
            return Err(TriggerRequestError::TargetNotRegistered(
                self.target_workflow_name,
            ));
        }
        let condition = decode_trigger_condition(self.condition)
            .map_err(TriggerRequestError::InvalidCondition)?;
        Ok(TriggerRegistration {
            id: self.id.unwrap_or_else(Uuid::new_v4),
            source_workflow_name: self.source_workflow_name,
            terminal_states: self
                .terminal_states
                .unwrap_or_else(|| vec![TerminalState::Completed]),
            target_workflow_name: self.target_workflow_name,
            input_mapping: self.input_mapping.unwrap_or(InputMapping::Passthrough),
            queue_name: self.queue_name,
            condition,
        })
    }
}

impl TriggerRegistration {
    /// The stored JSON columns of this registration.
    ///
    /// # Errors
    ///
    /// Returns the column and the reason when a value does not serialize.
    pub fn columns(&self) -> Result<TriggerColumns, (&'static str, serde_json::Error)> {
        Ok(TriggerColumns {
            terminal_states: serde_json::to_value(&self.terminal_states)
                .map_err(|e| ("terminal states", e))?,
            input_mapping: serde_json::to_value(&self.input_mapping)
                .map_err(|e| ("input mapping", e))?,
            condition: self
                .condition
                .as_ref()
                .map(serde_json::to_value)
                .transpose()
                .map_err(|e| ("trigger condition", e))?,
        })
    }
}

/// A stored completion trigger, with the JSON shape of the Postgres row.
///
/// The JSON columns stay raw. A row that a newer binary wrote then still
/// lists, and the fire plan decides what to do with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionTriggerView {
    /// The trigger id.
    pub id: Uuid,
    /// The source workflow type.
    pub source_workflow_name: String,
    /// The terminal states, as a JSON array of state names.
    pub terminal_states: Value,
    /// The target workflow type.
    pub target_workflow_name: String,
    /// The input mapping as JSON.
    pub input_mapping: Value,
    /// The queue of the target run.
    pub queue_name: Option<String>,
    /// True when the builder declared the trigger.
    pub is_static: bool,
    /// The time of the first write.
    pub created_at: jiff::Timestamp,
    /// The time of the last write.
    pub updated_at: jiff::Timestamp,
    /// The output guard as JSON. `None` means that the trigger always fires.
    pub condition: Option<Value>,
}

#[cfg(feature = "db")]
impl From<crate::models::CompletionTriggerDb> for CompletionTriggerView {
    fn from(row: crate::models::CompletionTriggerDb) -> Self {
        Self {
            id: row.id,
            source_workflow_name: row.source_workflow_name,
            terminal_states: row.terminal_states,
            target_workflow_name: row.target_workflow_name,
            input_mapping: row.input_mapping,
            queue_name: row.queue_name,
            is_static: row.is_static,
            created_at: row.created_at,
            updated_at: row.updated_at,
            condition: row.condition,
        }
    }
}

/// The facts of a source run that [`plan_trigger_fire`] reads.
#[derive(Debug, Clone, Copy)]
pub struct FireSource<'a> {
    /// The source run.
    pub exec_id: crate::types::ExecutionId,
    /// The business workflow id of the source run.
    pub workflow_id: &'a str,
    /// The workflow type of the source run.
    pub workflow_name: &'a str,
    /// The error or cancel reason of the source run, if any.
    pub error: Option<&'a str>,
}

/// Why a fire plan skips a trigger and writes no fires row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FireSkipReason {
    /// The terminal state is not in the states of the trigger.
    StateMismatch,
    /// The stored terminal states do not decode, so no state can match.
    TerminalStatesInvalid,
    /// The stored output guard does not decode, or it breaks a bound.
    ConditionInvalid,
    /// The target input breaks the input schema of the target type.
    ValidationFailed,
}

impl FireSkipReason {
    /// Record the metric of this skip. A state mismatch records none.
    pub fn record(
        self,
        metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
        trigger_name: &str,
    ) {
        match self {
            Self::StateMismatch => {}
            Self::TerminalStatesInvalid => {
                metrics.record_completion_trigger_skipped(trigger_name, "terminal_states_invalid");
            }
            Self::ConditionInvalid => {
                metrics.record_completion_trigger_skipped(trigger_name, "condition_invalid");
            }
            Self::ValidationFailed => {
                metrics.record_completion_trigger_fired(trigger_name, "validation_failed");
            }
        }
    }
}

/// What a backend does with one trigger at the terminal of its source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FirePlan {
    /// Write no fires row. The pair stays unresolved.
    Skip {
        /// The reason, which also selects the metric.
        reason: FireSkipReason,
    },
    /// Write a fires row with this outcome, and start nothing.
    Record {
        /// The `outcome` column of the fires row.
        outcome: &'static str,
    },
    /// Go on to the admission gate and the start of the target.
    Start {
        /// The business workflow id of the target run.
        target_workflow_id: String,
        /// The input of the target run.
        input: Value,
    },
}

/// The input of a target run under `mapping`.
///
/// `source_output` is the decoded output of the source, or `Null`. The
/// outcome envelope holds the output only on a `COMPLETED` source.
fn map_target_input(
    mapping: InputMapping,
    state: TerminalState,
    source_output: Value,
    source: &FireSource<'_>,
) -> Value {
    match mapping {
        InputMapping::Passthrough => source_output,
        InputMapping::Static(v) => v,
        InputMapping::Projection(ref path) => project_json_path(&source_output, path),
        InputMapping::Outcome { ref projection } => {
            // Reuse the owned `source_output` clone from the guard on a
            // COMPLETED source. That avoids cloning the output again inside
            // the builder. This arm does not otherwise use `source_output`,
            // so the move is free. `error` carries the failure or cancel
            // reason.
            let output_for_env = if matches!(state, TerminalState::Completed) {
                Some(source_output)
            } else {
                None
            };
            let envelope = build_outcome_envelope(
                source.exec_id,
                state,
                source.workflow_id,
                source.workflow_name,
                output_for_env,
                source.error,
            );
            match projection {
                Some(path) => project_json_path(&envelope, path),
                None => envelope,
            }
        }
    }
}

/// The business workflow id of the target run that `trigger_id` starts
/// for `source`.
///
/// An erasure of `source` finds the target runs of the trigger by this key.
#[must_use]
pub fn target_workflow_id(trigger_id: Uuid, source: crate::types::ExecutionId) -> String {
    format!("completion-trigger-{trigger_id}-{source}")
}

/// Check the input `input` of a target run against `schema`, the input
/// schema of the target type `target_workflow_name`.
///
/// Step 4 of [`plan_trigger_fire`] applies this rule. A backend that starts
/// a deferred target applies it again when the target type has a schema
/// only at that time. No schema passes.
///
/// # Errors
///
/// Returns [`FireSkipReason::ValidationFailed`] when `input` breaks
/// `schema`. The check then logs a warning that names `trigger_id`.
pub fn check_target_input(
    trigger_id: Uuid,
    target_workflow_name: &str,
    schema: Option<&Value>,
    input: &Value,
) -> Result<(), FireSkipReason> {
    let Some(schema) = schema else {
        return Ok(());
    };
    crate::info::validate_against_schema(schema, input).map_err(|violations| {
        tracing::warn!(
            trigger_id = %trigger_id,
            target_workflow_name = %target_workflow_name,
            violations = ?violations,
            "Completion trigger input validation failed; skipping trigger execution."
        );
        FireSkipReason::ValidationFailed
    })
}

/// Plan the fire of one trigger at the terminal of its source run.
///
/// The steps run in the order of the Postgres terminal commit:
///
/// 1. The terminal state must be in the states of the trigger. Stored
///    states that do not decode skip with a warning and a metric.
/// 2. The output guard reads the decoded source output. A guard that does
///    not decode skips with no fires row. An unmet guard records a row.
/// 3. The input mapping builds the target input. A mapping that does not
///    decode falls back to `Passthrough`.
/// 4. The input must meet the schema that `target_schema` returns. A
///    violation skips with no fires row.
///
/// `output` is the decoded source output. `None` reads as `Null`.
/// `target_schema` runs only when step 4 is reached.
#[must_use]
pub fn plan_trigger_fire(
    trigger: &CompletionTriggerView,
    state: TerminalState,
    output: Option<&Value>,
    source: &FireSource<'_>,
    target_schema: impl FnOnce() -> Option<Value>,
) -> FirePlan {
    // A row that a newer binary wrote can name a state that this binary
    // does not know. The trigger then fails closed with no fires row, as an
    // invalid guard does. The metric makes the skip visible.
    let terminal_states: Vec<TerminalState> =
        match serde_json::from_value(trigger.terminal_states.clone()) {
            Ok(states) => states,
            Err(error) => {
                tracing::warn!(
                    trigger_id = %trigger.id,
                    source_exec_id = %source.exec_id,
                    terminal_states = %trigger.terminal_states,
                    %error,
                    "Completion trigger has unparseable stored terminal states; \
                     skipping it with no fires row. Repair the row or re-create the trigger."
                );
                return FirePlan::Skip {
                    reason: FireSkipReason::TerminalStatesInvalid,
                };
            }
        };
    if !terminal_states.contains(&state) {
        return FirePlan::Skip {
            reason: FireSkipReason::StateMismatch,
        };
    }
    let source_output = output.cloned().unwrap_or(Value::Null);

    // An unmet guard is a final decision over recorded output, so it
    // resolves the pair. A guard that this binary cannot read must never
    // resolve the pair. A later re-entry then evaluates it again. See
    // `ConditionGate::Invalid` for the limits of that recovery.
    match gate_stored_condition(trigger.condition.as_ref(), &source_output) {
        ConditionGate::Pass => {}
        ConditionGate::Invalid => {
            tracing::warn!(
                trigger_id = %trigger.id,
                source_exec_id = %source.exec_id,
                "Completion trigger has an unparseable/invalid stored condition; \
                 failing closed (no fires row — the fire is lost for this terminal \
                 unless evaluation re-enters; re-trigger the target by hand)."
            );
            return FirePlan::Skip {
                reason: FireSkipReason::ConditionInvalid,
            };
        }
        ConditionGate::Unmet => {
            return FirePlan::Record {
                outcome: OUTCOME_CONDITION_UNMET,
            };
        }
    }

    let mapping: InputMapping =
        serde_json::from_value(trigger.input_mapping.clone()).unwrap_or(InputMapping::Passthrough);
    let input = map_target_input(mapping, state, source_output, source);
    let target_workflow_id = target_workflow_id(trigger.id, source.exec_id);

    let checked = check_target_input(
        trigger.id,
        &trigger.target_workflow_name,
        target_schema().as_ref(),
        &input,
    );
    if let Err(reason) = checked {
        return FirePlan::Skip { reason };
    }

    FirePlan::Start {
        target_workflow_id,
        input,
    }
}

/// Synchronizes completion triggers with the database.
///
/// # Errors
///
/// Returns an error if database operations fail.
#[cfg(feature = "db")]
pub async fn sync_completion_triggers(
    conn: &mut diesel_async::AsyncPgConnection,
    triggers: &[CompletionTrigger],
) -> crate::error::HarvestResult<()> {
    use crate::models::NewCompletionTriggerDb;
    use crate::schema::harvest_completion_triggers::dsl;
    use diesel::prelude::*;
    use diesel_async::{AsyncConnection, RunQueryDsl};
    use jiff::Timestamp;

    let active_ids: Vec<Uuid> = triggers.iter().map(|t| t.id).collect();
    let triggers = triggers.to_vec();

    Box::pin(conn.transaction(async |tx| {
        // Delete static triggers that the builder's list no longer holds.
        if active_ids.is_empty() {
            diesel::delete(dsl::harvest_completion_triggers)
                .filter(dsl::is_static.eq(true))
                .execute(tx)
                .await
                .map_err(crate::error::database_error)?;
        } else {
            diesel::delete(dsl::harvest_completion_triggers)
                .filter(dsl::is_static.eq(true))
                .filter(dsl::id.ne_all(&active_ids))
                .execute(tx)
                .await
                .map_err(crate::error::database_error)?;
        }

        for trigger in &triggers {
            let db_row = NewCompletionTriggerDb {
                id: trigger.id,
                source_workflow_name: trigger.source_workflow_name.clone(),
                terminal_states: serde_json::to_value(&trigger.terminal_states)?,
                target_workflow_name: trigger.target_workflow_name.clone(),
                input_mapping: serde_json::to_value(&trigger.input_mapping)?,
                queue_name: trigger.queue_name.clone(),
                is_static: true,
                condition: trigger
                    .condition
                    .as_ref()
                    .map(serde_json::to_value)
                    .transpose()?,
            };

            diesel::insert_into(dsl::harvest_completion_triggers)
                .values(&db_row)
                .on_conflict(dsl::id)
                .do_update()
                .set((
                    dsl::source_workflow_name.eq(&db_row.source_workflow_name),
                    dsl::terminal_states.eq(&db_row.terminal_states),
                    dsl::target_workflow_name.eq(&db_row.target_workflow_name),
                    dsl::input_mapping.eq(&db_row.input_mapping),
                    dsl::queue_name.eq(&db_row.queue_name),
                    dsl::is_static.eq(true),
                    dsl::condition.eq(&db_row.condition),
                    dsl::updated_at.eq(Timestamp::now().to_diesel()),
                ))
                .execute(tx)
                .await
                .map_err(crate::error::database_error)?;
        }

        Ok(())
    }))
    .await
}

#[cfg(feature = "db")]
pub struct WorkflowMetadata {
    pub concurrency: Option<crate::concurrency::ConcurrencyPolicy>,
    pub max_input_bytes: Option<u64>,
    pub owner: Option<String>,
    pub runbook_url: Option<String>,
    pub severity: Option<String>,
    pub input_schema: Option<fn() -> serde_json::Value>,
    /// Declared hard execution timeout (issue #2511). A start resolves it
    /// with any operator override, then applies the fleet ceiling.
    pub execution_timeout: Option<std::time::Duration>,
    /// Declared chain cap (issues #617 and #2511). A start resolves it with
    /// any operator override, then applies the fleet chain ceiling.
    pub chain_execution_timeout: Option<std::time::Duration>,
    /// Declared soft-SLA default (issue #487), resolved at completion-trigger
    /// start time into a fresh `sla_deadline_at`.
    pub sla: Option<std::time::Duration>,
    /// Declared workflow-type retry policy default (issue #523).
    pub retry_policy: Option<crate::policy::RetryPolicy>,
    /// Declared per-tenant resource quota policy (issue #946). Admission in
    /// `start_or_load_workflow_execution_collect` enforces it. The
    /// completion-trigger start path funnels through that function, for both
    /// the same-shard inline start and the cross-shard outbox relay. So this
    /// mirrored field makes a completion-trigger start observe its declared
    /// quota like every other registry-aware start path.
    pub quota: Option<crate::quota::QuotaPolicy>,
}

#[cfg(feature = "db")]
pub static GLOBAL_WORKFLOW_METADATA: std::sync::RwLock<
    Option<std::collections::HashMap<String, WorkflowMetadata>>,
> = std::sync::RwLock::new(None);

/// The run-default override cache of the last registry built (issue #2387).
///
/// It mirrors [`GLOBAL_WORKFLOW_METADATA`]. A completion trigger applies it
/// to the declared SLA of its target type.
#[cfg(feature = "db")]
pub static GLOBAL_RUN_DEFAULTS: std::sync::RwLock<
    Option<std::sync::Arc<crate::run_defaults::RunDefaultsCache>>,
> = std::sync::RwLock::new(None);

/// The fleet ceiling on `execution_timeout` (issue #2511).
///
/// The registry setter writes it. The completion-trigger path has no
/// registry, so it reads this mirror.
#[cfg(feature = "db")]
pub static GLOBAL_MAX_WORKFLOW_EXECUTION_TIMEOUT: std::sync::RwLock<Option<std::time::Duration>> =
    std::sync::RwLock::new(None);

/// The fleet ceiling on the chain cap (issue #2511). See
/// [`GLOBAL_MAX_WORKFLOW_EXECUTION_TIMEOUT`].
#[cfg(feature = "db")]
pub static GLOBAL_MAX_WORKFLOW_CHAIN_TIMEOUT: std::sync::RwLock<Option<std::time::Duration>> =
    std::sync::RwLock::new(None);

/// The declared values that an operator override can replace.
#[cfg(feature = "db")]
#[derive(Debug, Clone, Copy, Default)]
struct TargetDeclared {
    execution_timeout: Option<std::time::Duration>,
    chain_execution_timeout: Option<std::time::Duration>,
    sla: Option<std::time::Duration>,
}

#[cfg(feature = "db")]
impl TargetDeclared {
    /// Copy the declared values. [`resolve_target_run_defaults`] applies the
    /// operator override to them.
    const fn from_metadata(m: &WorkflowMetadata) -> Self {
        Self {
            execution_timeout: m.execution_timeout,
            chain_execution_timeout: m.chain_execution_timeout,
            sla: m.sla,
        }
    }
}

/// The fleet ceilings that a start applies.
#[cfg(feature = "db")]
#[derive(Debug, Clone, Copy, Default)]
struct Ceilings {
    execution_timeout: Option<std::time::Duration>,
    chain_timeout: Option<std::time::Duration>,
}

/// The run defaults that a completion-trigger target start takes (issue
/// #2511).
///
/// Each field goes into the same field of `StartWorkflowParams`. The start
/// applies the ceilings and its other clamps.
#[cfg(feature = "db")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TargetRunDefaults {
    execution_timeout: Option<jiff::SignedDuration>,
    chain_execution_timeout: Option<jiff::SignedDuration>,
    sla: Option<jiff::SignedDuration>,
    max_execution_timeout_ceiling: Option<jiff::SignedDuration>,
    max_workflow_chain_timeout_ceiling: Option<jiff::SignedDuration>,
}

/// Resolve the run defaults of one target type.
///
/// An operator override in `cache` wins over each declared value (issues
/// #2387 and #2406). A value past the `jiff::SignedDuration` range drops
/// out. A missing cache returns the declared values.
#[cfg(feature = "db")]
fn resolve_target_run_defaults(
    workflow_name: &str,
    declared: TargetDeclared,
    cache: Option<&crate::run_defaults::RunDefaultsCache>,
    ceilings: Ceilings,
) -> TargetRunDefaults {
    let (execution_timeout, sla) = cache.map_or((declared.execution_timeout, declared.sla), |c| {
        c.apply(workflow_name, declared.execution_timeout, declared.sla)
    });
    let chain = cache.map_or(declared.chain_execution_timeout, |c| {
        c.apply_chain(workflow_name, declared.chain_execution_timeout)
    });
    let to_signed =
        |d: Option<std::time::Duration>| d.and_then(|d| jiff::SignedDuration::try_from(d).ok());
    TargetRunDefaults {
        execution_timeout: to_signed(execution_timeout),
        chain_execution_timeout: to_signed(chain),
        sla: to_signed(sla),
        max_execution_timeout_ceiling: to_signed(ceilings.execution_timeout),
        max_workflow_chain_timeout_ceiling: to_signed(ceilings.chain_timeout),
    }
}

/// The run defaults of a target type, read from the process globals at
/// start time (issue #2511).
///
/// This path has no registry handle, and the outbox row has no timeout
/// column. So a deferred start reads the globals when it fires. An operator
/// change then reaches it with no stored copy.
#[cfg(feature = "db")]
fn target_run_defaults(workflow_name: &str) -> TargetRunDefaults {
    let declared = GLOBAL_WORKFLOW_METADATA
        .read()
        .ok()
        .and_then(|guard| {
            guard
                .as_ref()
                .and_then(|map| map.get(workflow_name))
                .map(TargetDeclared::from_metadata)
        })
        .unwrap_or_default();
    let ceilings = Ceilings {
        execution_timeout: GLOBAL_MAX_WORKFLOW_EXECUTION_TIMEOUT
            .read()
            .ok()
            .and_then(|g| *g),
        chain_timeout: GLOBAL_MAX_WORKFLOW_CHAIN_TIMEOUT
            .read()
            .ok()
            .and_then(|g| *g),
    };
    let cache = GLOBAL_RUN_DEFAULTS.read().ok().and_then(|g| g.clone());
    resolve_target_run_defaults(workflow_name, declared, cache.as_deref(), ceilings)
}

/// Apply the concurrency limit override to the declared policy of a target
/// (issue #2407). A missing cache returns the declared policy.
#[cfg(feature = "db")]
fn apply_concurrency_override(
    workflow_name: &str,
    declared: Option<crate::concurrency::ConcurrencyPolicy>,
    cache: Option<&crate::run_defaults::RunDefaultsCache>,
) -> Option<crate::concurrency::ConcurrencyPolicy> {
    cache.map_or(declared, |c| c.apply_concurrency(workflow_name, declared))
}

/// The concurrency limit that a deferred start takes when it fires (issue
/// #2407).
///
/// `stored` is the limit that the deferred start stored when it was admitted.
/// The current limit of the type replaces it, so the start takes the operator
/// override that holds when it fires. A start that stored no limit keeps
/// none. A process with no registered type keeps `stored`.
#[cfg(feature = "db")]
pub(crate) fn fire_time_concurrency_limit(workflow_name: &str, stored: Option<u32>) -> Option<u32> {
    current_concurrency_limit(stored, target_concurrency(workflow_name))
}

/// `stored`, replaced by the limit of `current` when both are present.
#[cfg(feature = "db")]
fn current_concurrency_limit(
    stored: Option<u32>,
    current: Option<crate::concurrency::ConcurrencyPolicy>,
) -> Option<u32> {
    let stored = stored?;
    Some(current.map_or(stored, |policy| policy.limit))
}

/// The effective concurrency policy of a target type, read from the process
/// globals at start time (issue #2407).
///
/// This path has no registry handle, as for [`target_run_defaults`]. So a
/// deferred start reads the override when it fires.
#[cfg(feature = "db")]
fn target_concurrency(workflow_name: &str) -> Option<crate::concurrency::ConcurrencyPolicy> {
    let cache = GLOBAL_RUN_DEFAULTS.read().ok().and_then(|g| g.clone());
    apply_concurrency_override(
        workflow_name,
        GLOBAL_WORKFLOW_METADATA
            .read()
            .ok()
            .and_then(|guard| guard.as_ref()?.get(workflow_name)?.concurrency),
        cache.as_deref(),
    )
}

#[cfg(feature = "db")]
pub static GLOBAL_MAX_WORKFLOW_INPUT_BYTES: std::sync::RwLock<u64> =
    std::sync::RwLock::new(crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES);

#[cfg(feature = "db")]
pub static GLOBAL_DEFAULT_WORKFLOW_QUEUE: std::sync::RwLock<Option<String>> =
    std::sync::RwLock::new(None);

/// Server-side ceiling on `workflow_attempt` for completion-trigger-started workflows (issue #523).
///
/// Mirrors the per-start ceiling applied on API/scheduler paths. Set at worker startup via
/// `HandlerRegistry::with_max_workflow_attempts_ceiling`.
#[cfg(feature = "db")]
pub static GLOBAL_MAX_WORKFLOW_ATTEMPTS_CEILING: std::sync::RwLock<Option<u32>> =
    std::sync::RwLock::new(None);

#[cfg(feature = "db")]
pub async fn resolve_target_queue(
    conn: &mut diesel_async::AsyncPgConnection,
    target_workflow_name: &str,
    target_shard: crate::types::ShardId,
) -> String {
    // If the target shard is 0 (the default shard), we can query it directly.
    if target_shard.as_i32() == 0 || target_shard.is_unencoded() {
        use crate::schema::harvest_schedules::dsl as sched_dsl;
        use diesel::prelude::*;
        use diesel_async::RunQueryDsl;
        if let Ok(Some(Some(q))) = sched_dsl::harvest_schedules
            .filter(sched_dsl::workflow_name.eq(target_workflow_name))
            .select(sched_dsl::queue_name)
            .first::<Option<String>>(conn)
            .await
            .optional()
        {
            return q;
        }
        return default_workflow_queue();
    }

    // Otherwise, acquire a connection to the configured default shard to query
    // the schedules. Schedules are created on the default shard; using a
    // hard-coded shard 0 would miss them in deployments where the default shard
    // is not 0.
    let default_pool = crate::shard::GLOBAL_SHARDED_POOL
        .read()
        .ok()
        .and_then(|p| p.clone())
        .map(|sp| {
            let shard = sp.default_shard();
            sp.pool_for(shard).clone()
        });

    if let Some(dp) = default_pool
        && let Ok(mut default_conn) = crate::replication::fenced_checkout(&dp).await
    {
        use crate::schema::harvest_schedules::dsl as sched_dsl;
        use diesel::prelude::*;
        use diesel_async::RunQueryDsl;
        if let Ok(Some(Some(q))) = sched_dsl::harvest_schedules
            .filter(sched_dsl::workflow_name.eq(target_workflow_name))
            .select(sched_dsl::queue_name)
            .first::<Option<String>>(&mut default_conn)
            .await
            .optional()
        {
            return q;
        }
    }

    default_workflow_queue()
}

/// The shard-independent default start queue: the process-global registered
/// default (`GLOBAL_DEFAULT_WORKFLOW_QUEUE`), else the literal `"default"`.
///
/// This is the right answer whenever a schedule-level queue override cannot be
/// read. It depends on no shard's `harvest_schedules`, so it can never return a
/// wrong-shard queue.
#[cfg(feature = "db")]
fn default_workflow_queue() -> String {
    GLOBAL_DEFAULT_WORKFLOW_QUEUE
        .read()
        .ok()
        .and_then(|lock| lock.clone())
        .unwrap_or_else(|| "default".to_string())
}

/// Batch form of [`resolve_target_queue`]'s `harvest_schedules` lookup. It
/// makes one round trip for every distinct `target_workflow_name` in
/// `names`, instead of one per row (issue #1227 follow-up, Ledger).
///
/// `harvest_schedules` carries `harvest_schedules_workflow_name_unique`
/// (issue #91's migration). So `workflow_name = ANY($1)` returns **at most
/// one row per name** — the same "at most one match" cardinality
/// [`resolve_target_queue`] relies on via `.first()`. Batching therefore
/// cannot reorder or drop a match. The per-name answer this returns is
/// byte-for-byte the one [`resolve_target_queue`] would return for that
/// name; only the round-trip count changes. A name with no schedule row,
/// or a schedule row whose `queue_name` is `NULL`, resolves to
/// [`default_workflow_queue`] — identical to the per-row path.
///
/// Schedules live only on the default shard. That is the same reason
/// [`resolve_target_queue`] always ends up there for a non-default target
/// shard, so this always queries `default_conn`. The caller passes a
/// connection already checked out from the default shard's pool.
#[cfg(feature = "db")]
async fn resolve_target_queues_batch(
    default_conn: &mut diesel_async::AsyncPgConnection,
    names: &[String],
) -> std::collections::HashMap<String, String> {
    use crate::schema::harvest_schedules::dsl as sched_dsl;
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    if names.is_empty() {
        return std::collections::HashMap::new();
    }

    let Ok(rows) = sched_dsl::harvest_schedules
        .filter(sched_dsl::workflow_name.eq_any(names))
        .select((sched_dsl::workflow_name, sched_dsl::queue_name))
        .load::<(Option<String>, Option<String>)>(default_conn)
        .await
    else {
        // Same fail-open shape as `resolve_target_queue`'s own
        // `Ok(...).optional()` handling. A lookup failure here is not
        // fatal to the relay. It just means every name in this batch
        // falls through to the per-row fallback the caller keeps for
        // exactly this case.
        return std::collections::HashMap::new();
    };

    // `workflow_name` is `Nullable<Text>` in the schema (DAG-kind schedule
    // rows leave it NULL). But every row this filter can match came from
    // `names`, a list of non-empty `String`s. So a NULL name here would
    // mean the `ANY($1)` predicate matched a NULL, which SQL's `= ANY`
    // never does. Skip defensively rather than unwrap. This filters
    // nothing in practice, and turns a would-be panic into a harmless
    // miss; the caller's per-row fallback still covers it.
    let mut resolved: std::collections::HashMap<String, String> = rows
        .into_iter()
        .filter_map(|(name, queue)| name.map(|n| (n, queue.unwrap_or_else(default_workflow_queue))))
        .collect();

    // A name with no `harvest_schedules` row at all is simply absent from
    // `rows` -- SQL's `= ANY` has nothing to return a NULL match for.
    // Without this backfill, such a name would fall through to the
    // per-row fallback exactly like a genuine lookup failure. That would
    // defeat the batch for every such name, instead of resolving it to
    // the correct default here. `resolve_target_queue` reaches the
    // identical `default_workflow_queue()` answer for this case, via its
    // own `.optional()` returning `Ok(None)`.
    for name in names {
        resolved
            .entry(name.clone())
            .or_insert_with(default_workflow_queue);
    }
    resolved
}

/// Resolve the start queue for a **cross-shard** completion-trigger target.
///
/// Mirrors how `enforce_completion_triggers_outbox` resolves the queue at fire
/// time: on a fresh connection to the target shard's own pool. So the inline
/// admission-gate check (issue #618) evaluates the exact queue the deferred
/// start will use.
///
/// The source transaction connection is **deliberately not a parameter** (issue
/// #618). The schedule-level queue override lives only on the target shard.
/// Resolving it on the source connection would query the WRONG shard's
/// `harvest_schedules`. Take a target that hashes to shard 0. The
/// directly-queryable branch of `resolve_target_queue` would read the source
/// connection and could return a wrong queue. It would then silently
/// mis-evaluate a Queue(q) gate. That is the wrong-shard queue bug again, in the
/// connection-failure edge. So when the target-shard pool/connection is
/// unavailable, this falls back to the shard-INDEPENDENT
/// `default_workflow_queue()`, never to the source connection.
/// Fleet/name/owner/shard gates do not depend on the queue and still
/// evaluate correctly in the fallback. Bounded double-fault edge (documented): a
/// `Queue(schedule-override)` gate can be missed only while the target shard is
/// unreachable — strictly better than returning a wrong-shard queue.
#[cfg(feature = "db")]
pub async fn resolve_cross_shard_target_queue(
    target_workflow_name: &str,
    target_shard: crate::types::ShardId,
) -> String {
    let target_pool = crate::shard::GLOBAL_SHARDED_POOL
        .read()
        .ok()
        .and_then(|p| p.clone())
        .and_then(|sp| sp.exact_pool_for(target_shard).cloned());
    if let Some(tp) = target_pool {
        match crate::replication::fenced_checkout(&tp).await {
            Ok(mut target_conn) => {
                return resolve_target_queue(&mut target_conn, target_workflow_name, target_shard)
                    .await;
            }
            Err(e) => tracing::warn!(
                error = %e,
                target_shard = target_shard.as_i32(),
                "could not acquire target-shard connection for cross-shard admission-gate \
                 queue resolution; falling back to the shard-independent default queue"
            ),
        }
    }
    default_workflow_queue()
}

/// Backoff stamped on an outbox row's `next_attempt_at` when a relay attempt
/// hits `QuotaExceeded` (issue #1227, Finding 4; a follow-up to #946 and
/// #1221). Mirrors `throttle.rs`/`debounce.rs`'s
/// identically-named, identically-valued constant, kept separate per file
/// purely for log/intent clarity.
#[cfg(feature = "db")]
const QUOTA_REDEFER_BACKOFF: jiff::SignedDuration = jiff::SignedDuration::from_secs(5);

/// Convert a whole-second backoff constant to `make_interval`'s fractional-
/// seconds argument (issue #1392). Mirrors `queue::delay_secs`, which does
/// the same conversion for the task queue's own DB-clock backoff writes.
#[cfg(feature = "db")]
#[allow(clippy::cast_precision_loss)] // whole-second constants never approach 2^53
const fn backoff_secs(delay: jiff::SignedDuration) -> f64 {
    delay.as_secs() as f64
}

/// Cap on the number of outbox rows `enforce_completion_triggers_outbox`
/// claims per scan.
#[cfg(feature = "db")]
const OUTBOX_CLAIM_BATCH_LIMIT: i64 = 50;

/// Slots of `OUTBOX_CLAIM_BATCH_LIMIT` reserved for retry-eligible rows
/// (issue #1227, Finding 4, PR #1386). With them, a sustained arrival of
/// fresh (never-attempted) rows can never fill every batch. So it can never
/// strand a previously-blocked row after its target's quota frees up.
/// The reservation is 20% of the batch. It is large enough that a retry
/// backlog visibly drains across a handful of ticks, not one row at a time.
/// It is small enough that a genuine flood of fresh work still gets the
/// large majority of each batch.
#[cfg(feature = "db")]
const OUTBOX_RETRY_RESERVED_SLOTS: i64 = 10;

/// Retry-tier claim eligibility, on Postgres's own clock (issue #1392).
/// Shared with a unit test pinning the SQL text, so it can never silently
/// drift back to a host-sampled comparison.
#[cfg(feature = "db")]
const OUTBOX_RETRY_ELIGIBLE_PREDICATE: &str = "next_attempt_at <= NOW()";

/// Outcome of a claimed cross-shard completion-trigger relay attempt, decided
/// under the source-row `FOR UPDATE SKIP LOCKED` claim (issue #618, F-round19).
///
/// Metrics are recorded by [`relay_gate_checked_start`] *after* the claim
/// transaction commits — never inside it — so a rollback never leaves a phantom
/// count.
#[cfg(feature = "db")]
enum RelayOutcome {
    /// Another processor (the sibling immediate/scanner path, or a peer replica)
    /// already owns this outbox row this instant → skip. No metric, no double
    /// processing.
    Skipped,
    /// The target ran (fresh create, idempotent attach, or already-existed).
    /// The outbox row was deleted, and the fires row left `NULL` (a real fire).
    /// Count a `completion_trigger_outbox` bypass.
    Delivered,
    /// The gate blocked a fresh admission. The outbox row was deleted, and the
    /// fires row marked `admission_blocked`. The core start primitive already
    /// recorded the `harvest.admission.blocked` count (issue #618, PR #1014).
    /// So the relay does NOT re-record it. `reason` is kept only for the
    /// tracing log.
    Blocked { reason: String },
    /// A declared per-tenant quota (issue #946) is exhausted
    /// on the target at relay time. `Blocked` is an operator-lifted admission
    /// gate with no natural "retry later" cadence, so its row is dropped.
    /// This outcome is TEMPORARY instead. The tenant's usage frees up as an
    /// existing execution completes or is deleted. So the outbox row stays
    /// claimable: it is never deleted, and the fires row is never touched.
    /// The row is not dropped or propagated as an error either.
    /// `enforce_completion_triggers_outbox` naturally re-attempts the row on
    /// a later scan. The core start primitive already recorded
    /// `harvest.quota.rejected` inside
    /// `start_or_load_workflow_execution_collect`, so the relay does NOT
    /// re-record it here.
    ///
    /// The row's `next_attempt_at` is stamped to `now() + QUOTA_REDEFER_BACKOFF`
    /// (issue #1227), so the claim query excludes it until the
    /// backoff elapses. Pre-#1227 the row had no cadence tracking at all.
    /// A target durably at quota cap could then dominate every unordered
    /// `LIMIT 50` claim batch on every scanner tick. That row starved any
    /// OTHER, unrelated relay sharing the batch. One example is a
    /// `max_dead_letters` cap, which clears only through manual operator
    /// action.
    QuotaBlocked {
        key: String,
        resource: crate::quota::QuotaResource,
        limit: u64,
        current: u64,
    },
}

/// Claims a source outbox row only when its backoff has elapsed, on
/// Postgres's own clock (issue #1392). Shared between
/// [`relay_gate_checked_start`] and its unit tests. A test then pins the
/// exact query a peer replica's write is checked against.
#[cfg(feature = "db")]
const RELAY_CLAIM_QUERY: &str = "SELECT id FROM harvest_completion_trigger_outbox \
     WHERE id = $1 AND (next_attempt_at IS NULL OR next_attempt_at <= NOW()) \
     FOR UPDATE SKIP LOCKED";

/// Run the cross-shard completion-trigger relay's start/block decision through the
/// existence-aware [`crate::execution::gate_checked_start_or_load`] primitive under
/// a source-row claim, then apply the source-shard bookkeeping (issue #618).
///
/// **Mutual exclusion.** Both the immediate `DeferredTriggerStart::spawn()`
/// relay and the scanner ([`enforce_completion_triggers_outbox`]) reach this
/// one function. So do any two scanner replicas assigned the same shard.
/// Without ownership of the source outbox row, both could process it and
/// reach DIVERGENT decisions. One starts the target: its
/// `execution_exists_by_key` and gate check saw no target and no gate. The
/// other BLOCKS it: a gate was raised in the interim, and the first relay's
/// target start is not yet visible on the target shard. Whichever path wins
/// the source-row delete durably records the wrong outcome: an
/// `admission_blocked` fire for a target that actually ran.
///
/// This function removes that race. It claims the source outbox row
/// `FOR UPDATE SKIP LOCKED`. It holds the claim across the ENTIRE relay:
/// existence check → gate → cross-shard target start → source delete/block.
/// Only one path owns the row and makes the decision. A concurrent path's
/// `SKIP LOCKED` returns nothing → [`RelayOutcome::Skipped`]. If the owner
/// crashes mid-flight, the claim transaction rolls back, and the row stays
/// present and unlocked. The delivered-if-target-exists retry then makes the
/// next attempt correct. The claim is held across the cross-shard target
/// start: a bounded, per-row source-shard lock on a tiny transient row. A
/// peer never waits on it (`SKIP LOCKED`). It retries the row on the next
/// tick.
///
/// Under the claim, the decision is:
/// - target already exists in ANY state → DELIVERED: delete the outbox
///   row, fires stays `NULL`, count a bypass.
/// - fresh + `will_create` + matching gate → BLOCKED: delete the outbox
///   row, mark fires `admission_blocked`, count a block.
/// - fresh + no gate (or an attach `_collect` performs) → DELIVERED: delete + bypass.
///
/// Metrics are recorded AFTER the claim transaction commits. The same-shard inline
/// path in [`evaluate_triggers_for_execution`] is unaffected (it starts the target
/// directly and never touches the outbox).
#[cfg(feature = "db")]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn relay_gate_checked_start(
    target_conn: &mut diesel_async::AsyncPgConnection,
    source_conn: &mut diesel_async::AsyncPgConnection,
    params: crate::execution::StartWorkflowParams<'_>,
    outbox_id: Uuid,
    source_exec_id: Uuid,
    trigger_id: Uuid,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    // Issue #1243: `WorkflowStarted.input` is payload-bearing.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<()> {
    use crate::schema::harvest_completion_trigger_fires::dsl as fires_dsl;
    use crate::schema::harvest_completion_trigger_outbox::dsl as outbox_dsl;
    use diesel::prelude::*;
    use diesel_async::{AsyncConnection, RunQueryDsl};

    #[derive(diesel::QueryableByName)]
    struct ClaimedId {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        #[allow(dead_code)]
        id: Uuid,
    }

    // The core start primitive enforces the relay-time gate decision
    // AUTHORITATIVELY (issue #618, PR #1014). The `Some(GateMode::CheckCached)`
    // argument to `start_or_load_workflow_execution_with_metrics` below makes
    // `_collect` apply the gate iff it will CREATE a new execution. The
    // any-state `execution_exists_by_key` check first short-circuits a target
    // that exists in ANY state to DELIVERED. So when control reaches the
    // start, no target exists: `will_create` is `true`, and the gate always
    // applies to a fresh cross-shard delivery. `CheckCached` honours the
    // last-known snapshot, never the fail-closed sentinel. The relay
    // materializes pre-committed in-flight-continuation work, so the
    // no-permanent-drop rationale of the inline path applies. The primitive
    // records the `harvest.admission.blocked` count itself. So on a block the
    // relay only does the fires-row `admission_blocked` bookkeeping and the
    // outbox-row drop.

    // Claim the source outbox row `FOR UPDATE SKIP LOCKED` and hold the claim across
    // the whole relay (issue #618). `source_tx` is the claim transaction; `target_conn`
    // is a separate connection whose own transaction commits independently.
    //
    // The claim's `WHERE` re-checks the SAME backoff eligibility predicate the
    // caller's batch `SELECT` already filtered on (issue #1227, PR #1386).
    // With multiple scanner replicas, that outer `SELECT` takes no lock. So
    // after replica A loads a row into its batch, replica B can claim and
    // QuotaBlocked-restamp that row before A claims it. Without this
    // re-check, A's `id`-only claim would still succeed once B's transaction
    // commits and releases the row. That drives an extra admission attempt
    // on a row whose backoff a peer just (re)armed, one bypass per stale
    // reader.
    //
    // Compares against Postgres's own `NOW()`, not a host-sampled
    // `jiff::Timestamp::now()` (issue #1392). Every replica's clock can drift
    // from every other's. Every replica reads and writes this one deadline
    // against the same DB clock instead, so that drift cannot leak in.
    let outcome = Box::pin(source_conn
        .transaction::<RelayOutcome, crate::error::HarvestError, _>(async |source_tx| {
            let claimed: Option<ClaimedId> = diesel::sql_query(RELAY_CLAIM_QUERY)
            .bind::<diesel::sql_types::Uuid, _>(outbox_id)
            .get_result::<ClaimedId>(source_tx)
            .await
            .optional()
            .map_err(crate::error::database_error)?;
            if claimed.is_none() {
                // Either a sibling relay path or a peer replica owns this row
                // right now, or its backoff has not elapsed. That includes a
                // backoff that a concurrent replica just armed after this row
                // was loaded into the caller's batch.
                return Ok(RelayOutcome::Skipped);
            }

            // Any-state existence check on the TARGET shard (separate
            // connection; the source claim is held throughout). Exists in ANY
            // state → the fire was already delivered → drop the row, count a
            // bypass, leave fires `NULL`.
            if crate::execution::execution_exists_by_key(
                target_conn,
                params.workflow_name,
                params.workflow_id,
            )
            .await?
            {
                tracing::debug!(
                    outbox_id = %outbox_id,
                    workflow_name = %params.workflow_name,
                    workflow_id = %params.workflow_id,
                    "[completion_trigger] cross-shard relay: deterministic target already exists (any state); treating the stale outbox row as delivered"
                );
                diesel::delete(
                    outbox_dsl::harvest_completion_trigger_outbox
                        .filter(outbox_dsl::id.eq(outbox_id)),
                )
                .execute(source_tx)
                .await
                .map_err(crate::error::database_error)?;
                return Ok(RelayOutcome::Delivered);
            }

            match crate::execution::start_or_load_workflow_execution_with_metrics_and_codecs(
                target_conn,
                params,
                metrics,
                Some(crate::admission_gate::GateMode::CheckCached),
                codecs,
            )
            .await
            {
                Err(crate::error::HarvestError::AdmissionBlocked { reason, .. }) => {
                    // The primitive already recorded the block count; the relay
                    // only drops the outbox row + marks the fires row.
                    diesel::delete(
                        outbox_dsl::harvest_completion_trigger_outbox
                            .filter(outbox_dsl::id.eq(outbox_id)),
                    )
                    .execute(source_tx)
                    .await
                    .map_err(crate::error::database_error)?;
                    diesel::update(
                        fires_dsl::harvest_completion_trigger_fires
                            .filter(fires_dsl::source_exec_id.eq(source_exec_id))
                            .filter(fires_dsl::trigger_id.eq(trigger_id)),
                    )
                    .set(fires_dsl::outcome.eq(Some(OUTCOME_ADMISSION_BLOCKED)))
                    .execute(source_tx)
                    .await
                    .map_err(crate::error::database_error)?;
                    Ok(RelayOutcome::Blocked { reason })
                }
                // Issue #946: a declared per-tenant quota is exhausted on the
                // target at relay time. Match it BEFORE the generic `Err(e)`
                // arm below. That arm propagates via `?` out of this whole
                // claim transaction. (a) It would abort this relay attempt
                // for a TEMPORARY per-tenant condition. (b) This function runs
                // in a loop from `enforce_completion_triggers_outbox`, one of
                // many `?`-chained scanner duties in `enforce_timeouts_once`.
                // So the error would starve every OTHER completion-trigger
                // relay this tick and every LATER scanner duty. Those duties
                // include history-ceiling enforcement, broken-session/
                // mutex-lease reclaim and the start-idempotency sweep. That
                // repeats on every tick while this quota-blocked target heads
                // the outbox scan. Leave the row claimable (neither delete nor
                // touch fires), so a later scan re-attempts it once the
                // target's usage frees up.
                Err(crate::error::HarvestError::QuotaExceeded {
                    key,
                    resource,
                    limit,
                    current,
                    ..
                }) => {
                    // Stamped on Postgres's own `clock_timestamp()`, not the
                    // host clock (issue #1392). `source_tx` already did
                    // prior work this transaction: the claim above, plus
                    // the cross-shard start attempt that raised this error.
                    // `NOW()` is frozen at the transaction's start, so it
                    // would understate the backoff. `clock_timestamp()`
                    // reads the real time at execution.
                    use diesel::dsl::sql;
                    use diesel::sql_types::{Double, Timestamptz};
                    use diesel::NullableExpressionMethods;

                    diesel::update(
                        outbox_dsl::harvest_completion_trigger_outbox
                            .filter(outbox_dsl::id.eq(outbox_id)),
                    )
                    .set(outbox_dsl::next_attempt_at.eq(sql::<Timestamptz>(
                        "clock_timestamp() + make_interval(secs => ",
                    )
                    .bind::<Double, _>(backoff_secs(QUOTA_REDEFER_BACKOFF))
                    .sql(")")
                    .nullable()))
                    .execute(source_tx)
                    .await
                    .map_err(crate::error::database_error)?;
                    Ok(RelayOutcome::QuotaBlocked {
                        key,
                        resource,
                        limit,
                        current,
                    })
                }
                Err(e) => Err(e),
                Ok(_started) => {
                    // Fresh start OR an idempotent attach to a still-active run:
                    // either way the target IS started → DELIVERY. Delete the row,
                    // leave fires `NULL`, count a bypass.
                    diesel::delete(
                        outbox_dsl::harvest_completion_trigger_outbox
                            .filter(outbox_dsl::id.eq(outbox_id)),
                    )
                    .execute(source_tx)
                    .await
                    .map_err(crate::error::database_error)?;
                    Ok(RelayOutcome::Delivered)
                }
            }
        }))
        .await?;

    // Record metrics ONLY after the claim transaction commits (a rollback must not
    // leave a phantom count).
    match outcome {
        RelayOutcome::Skipped => {
            tracing::debug!(
                outbox_id = %outbox_id,
                "[completion_trigger] cross-shard relay: source outbox row already claimed by a sibling path; skipped"
            );
        }
        RelayOutcome::Delivered => {
            if let Some(m) = metrics {
                m.record_admission_bypassed(
                    crate::admission_gate::StartProducer::CompletionTriggerOutbox.as_str(),
                );
            }
        }
        RelayOutcome::Blocked { reason } => {
            // The core start primitive already recorded the block count
            // (`record_start_gate_block` inside `_collect`). So the relay does NOT
            // re-record it here: that would double-count (issue #618, PR #1014).
            tracing::info!(
                reason = %reason,
                "[completion_trigger] cross-shard relay blocked by an admission gate on the real target queue; dropped the outbox row"
            );
        }
        RelayOutcome::QuotaBlocked {
            key,
            resource,
            limit,
            current,
        } => {
            // The core start primitive already recorded `harvest.quota.rejected`
            // inside `start_or_load_workflow_execution_collect`. The relay does
            // NOT re-record it (issue #946), like the `Blocked` arm above.
            tracing::debug!(
                outbox_id = %outbox_id,
                quota_key = %key,
                resource = %resource,
                limit,
                current,
                "[completion_trigger] cross-shard relay blocked by a per-tenant quota on the target; row left claimable for a later scan"
            );
        }
    }
    Ok(())
}

#[cfg(feature = "db")]
#[derive(Debug, Clone)]
pub struct DeferredTriggerStart {
    pub outbox_id: Uuid,
    /// Source execution id — the fires-row key `(source_exec_id, trigger_id)` so a
    /// relay-time block can mark the existing fires row `admission_blocked`
    /// (issue #618, F-round10).
    pub source_exec_id: Uuid,
    /// Trigger id — the other half of the fires-row key.
    pub trigger_id: Uuid,
    pub source_shard: crate::types::ShardId,
    pub target_shard: crate::types::ShardId,
    pub target_workflow_name: String,
    pub target_workflow_id: String,
    pub target_input: Value,
    pub queue_name: Option<String>,
    pub concurrency_key: Option<String>,
    pub concurrency_limit: Option<u32>,
    /// Per-key overflow strategy (issue #811) resolved at trigger-evaluation time.
    pub concurrency_on_conflict: crate::concurrency::ConcurrencyOnConflict,
    pub priority: crate::types::Priority,
    pub max_workflow_input_bytes: u64,
    pub trigger_name: String,
    pub owner: Option<String>,
    pub runbook_url: Option<String>,
    pub severity: Option<String>,
    /// Resolved soft-SLA default (issue #487), converted to a fresh deadline at start.
    pub sla: Option<std::time::Duration>,
    /// Resolved workflow-type retry policy default (issue #523).
    pub retry_policy: Option<crate::policy::RetryPolicy>,
    /// Server-side ceiling on `max_attempts` (issue #523). Clamped at start time.
    pub max_workflow_attempts_ceiling: Option<u32>,
    /// The configured payload-codec registry (issue #1243). `spawn` runs
    /// detached from the evaluating call's own scope, so the registry rides
    /// along on the struct rather than through a process-global static.
    pub codecs: crate::payload_codec::PayloadCodecs,
    /// Tenant of the source run (issue #1977). The target run gets it.
    pub tenant: Option<String>,
}

#[cfg(feature = "db")]
impl DeferredTriggerStart {
    // This function predates issue #605 and is just over the 100-line clippy
    // threshold. The allow keeps the issue #605 change scoped to completion
    // callbacks, with no unrelated refactor.
    #[allow(clippy::too_many_lines)]
    pub fn spawn(self) {
        let Some(pool) = crate::shard::GLOBAL_SHARDED_POOL
            .read()
            .ok()
            .and_then(|p| p.clone())
            .and_then(|sp| sp.exact_pool_for(self.target_shard).cloned())
        else {
            tracing::error!(
                "[completion_trigger] GLOBAL_SHARDED_POOL is not initialized during spawn. Cannot start target cross-shard workflow."
            );
            return;
        };
        tokio::spawn(async move {
            let conn_res = crate::replication::fenced_checkout(&pool).await;
            let mut target_conn = match conn_res {
                Ok(c) => c,
                Err(e) => {
                    tracing::error!(
                        "[completion_trigger] Failed to get connection for shard {:?}: {:?}",
                        self.target_shard,
                        e
                    );
                    return;
                }
            };
            let queue_name = if let Some(ref q) = self.queue_name {
                q.clone()
            } else {
                resolve_target_queue(
                    &mut target_conn,
                    &self.target_workflow_name,
                    self.target_shard,
                )
                .await
            };

            // Existence-aware relay-time start/block via
            // `gate_checked_start_or_load` (issue #618). The target-shard
            // existence-lock + gate + start are atomic. So a stale outbox row
            // whose target ALREADY exists is treated as DELIVERED on retry, not
            // wrongly blocked. That happens when this relay started the target
            // but then failed to delete the source outbox row. Uses the
            // process-global recorder (spawn has no explicit metrics param),
            // mirroring the scanner path.
            let Some(source_pool) = crate::shard::GLOBAL_SHARDED_POOL
                .read()
                .ok()
                .and_then(|p| p.clone())
                .and_then(|sp| sp.exact_pool_for(self.source_shard).cloned())
            else {
                tracing::error!(
                    "[completion_trigger] GLOBAL_SHARDED_POOL missing source shard {:?}; leaving the outbox row for the scanner",
                    self.source_shard
                );
                return;
            };
            let mut source_conn = match crate::replication::fenced_checkout(&source_pool).await {
                Ok(c) => c,
                Err(e) => {
                    tracing::error!(
                        "[completion_trigger] Failed to get source-shard connection: {:?}; leaving the outbox row for the scanner",
                        e
                    );
                    return;
                }
            };

            let global_metrics = crate::admission_gate::global_admission_metrics();
            let metrics_ref = global_metrics
                .as_ref()
                .map(|m| m.as_ref() as &(dyn crate::telemetry::MetricsRecorder + Send + Sync));

            // Provenance ref is the triggering (source) execution id (#740).
            let source_exec_id_str = self.source_exec_id.to_string();
            // Issue #2511: the relay resolves the timeouts and the chain cap
            // when it fires. The SLA keeps the value from evaluation time,
            // because this struct already carries it. The outbox sweep
            // resolves the SLA again, because its row stores none.
            let run_defaults = target_run_defaults(&self.target_workflow_name);
            let params = crate::execution::StartWorkflowParams {
                execution_timeout: run_defaults.execution_timeout,
                max_execution_timeout_ceiling: run_defaults.max_execution_timeout_ceiling,
                chain_execution_timeout: run_defaults.chain_execution_timeout,
                max_workflow_chain_timeout_ceiling: run_defaults.max_workflow_chain_timeout_ceiling,
                concurrency_key: self.concurrency_key,
                concurrency_limit: self.concurrency_limit,
                concurrency_on_conflict: self.concurrency_on_conflict,
                priority: self.priority,
                max_workflow_input_bytes: self.max_workflow_input_bytes,
                owner: self.owner.as_deref(),
                runbook_url: self.runbook_url.as_deref(),
                severity: self.severity.as_deref(),
                sla: self
                    .sla
                    .and_then(|d| jiff::SignedDuration::try_from(d).ok()),
                workflow_retry_policy: self.retry_policy.clone(),
                max_workflow_attempts_ceiling: self.max_workflow_attempts_ceiling,
                start_source: crate::types::StartSource::CompletionTrigger,
                start_source_ref: Some(source_exec_id_str.as_str()),
                // A target run belongs to the tenant of its source (issue #1977).
                tenant: self.tenant.as_deref(),
                // `origin` and `completion_callbacks` keep their `None` default.
                // A completion-trigger start is not a schedule fire (issue #534).
                // Only builder-wide callback targets apply (issue #605).
                ..crate::execution::StartWorkflowParams::new(
                    &self.target_workflow_name,
                    &self.target_workflow_id,
                    crate::types::ExecutionId::new_for_shard(self.target_shard),
                    self.target_input,
                    &queue_name,
                )
            };

            // Issue #1823: this relay runs detached, after its caller's fence
            // ends. It writes the source and the target shard, so it holds the
            // fence of both while it writes. A fenced or held shard leaves the
            // outbox row for the scanner. The relay takes the slots of both
            // guards at once, so it never waits for a slot while it holds one.
            let fence = match crate::replication::begin_fenced_groups(&[
                (&source_pool, self.source_shard),
                (&pool, self.target_shard),
            ])
            .await
            {
                Ok(guards) => guards,
                Err(error) => {
                    tracing::warn!(
                        source_shard = self.source_shard.as_i32(),
                        target_shard = self.target_shard.as_i32(),
                        %error,
                        "[completion_trigger] the DR fence forbids this relay; leaving the outbox row for the scanner"
                    );
                    return;
                }
            };
            // Both connections predate the pass. They join it, so a lost
            // guard ends their backends too.
            let relayed = crate::replication::run_fenced_pass(
                &fence,
                Box::pin(async {
                    target_conn.join_pass().await?;
                    source_conn.join_pass().await?;
                    relay_gate_checked_start(
                        &mut target_conn,
                        &mut source_conn,
                        params,
                        self.outbox_id,
                        self.source_exec_id,
                        self.trigger_id,
                        metrics_ref,
                        &self.codecs,
                    )
                    .await
                }),
            )
            .await
            .and_then(|relayed| relayed);
            if let Err(e) = relayed {
                // A start error (e.g. PayloadTooLarge) leaves the outbox row for the
                // scanner to handle (which deletes an oversized-payload row).
                tracing::error!(
                    "[completion_trigger] Failed to start workflow execution cross-shard: {:?}",
                    e
                );
            }
        });
    }
}

/// Evaluate completion triggers for a just-sealed terminal execution,
/// discarding any latest-wins supersede cancellation metrics the same-shard
/// inline start path collects.
///
/// This is the pre-issue-#1197 entry point. It stays byte-for-byte for the
/// test call sites and for any production call site with no post-commit point
/// of its own. It delegates to [`evaluate_triggers_for_execution_collecting`]
/// with a throwaway collector. So a same-shard supersede here emits neither
/// `harvest.concurrency.superseded` nor the incumbent's cancelled terminal.
/// That matches the behaviour before issue #811 gave this path a
/// metrics-emitting start call. It is an unconditional under-count, not a
/// regression (see issue #1197). A caller with its own post-commit hook
/// should call [`evaluate_triggers_for_execution_collecting`] directly. It
/// then emits the collected metrics via
/// [`crate::execution::emit_start_cancel_metrics`] once its enclosing
/// transaction commits.
#[cfg(feature = "db")]
pub fn evaluate_triggers_for_execution<'a>(
    conn: &'a mut diesel_async::AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    state: TerminalState,
    metrics: Option<&'a (dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> futures::future::BoxFuture<'a, crate::error::HarvestResult<Vec<DeferredTriggerStart>>> {
    use futures::FutureExt;
    async move {
        let mut discarded_cancel_metrics = Vec::new();
        evaluate_triggers_for_execution_collecting_with_codecs(
            conn,
            exec_id,
            state,
            metrics,
            &mut discarded_cancel_metrics,
            &crate::store::DEFAULT_PAYLOAD_CODECS,
        )
        .await
    }
    .boxed()
}

/// [`evaluate_triggers_for_execution`], encoding a triggered target's
/// `WorkflowStarted.input` through `codecs` (issue #1243).
///
/// # Errors
///
/// Same as [`evaluate_triggers_for_execution`].
#[cfg(feature = "db")]
pub fn evaluate_triggers_for_execution_with_codecs<'a>(
    conn: &'a mut diesel_async::AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    state: TerminalState,
    metrics: Option<&'a (dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    codecs: &'a crate::payload_codec::PayloadCodecs,
) -> futures::future::BoxFuture<'a, crate::error::HarvestResult<Vec<DeferredTriggerStart>>> {
    use futures::FutureExt;
    async move {
        let mut discarded_cancel_metrics = Vec::new();
        evaluate_triggers_for_execution_collecting_with_codecs(
            conn,
            exec_id,
            state,
            metrics,
            &mut discarded_cancel_metrics,
            codecs,
        )
        .await
    }
    .boxed()
}

/// The input schema of `workflow_name`, if its registration declares one.
#[cfg(feature = "db")]
fn target_input_schema(workflow_name: &str) -> Option<Value> {
    let schema_fn = {
        let lock = GLOBAL_WORKFLOW_METADATA.read().ok();
        lock.as_ref()
            .and_then(|guard| guard.as_ref())
            .and_then(|meta_map| meta_map.get(workflow_name))
            .and_then(|meta| meta.input_schema)
    };
    schema_fn.map(|schema| schema())
}

/// Evaluate completion triggers for a just-sealed terminal execution.
///
/// Identical to [`evaluate_triggers_for_execution`] except for one thing. A
/// same-shard inline trigger start that performs a latest-wins supersede
/// (issue #811) pushes its [`crate::execution::StartCancelledRun`] samples
/// into `pending` instead of emitting them at once. The emission side
/// (`start_or_load_workflow_execution_with_metrics`) fires at return. That is
/// INSIDE the still-open terminal transaction of this function's caller. If
/// that transaction later rolls back, an eager emission would already have
/// counted a cancellation that never became durable (issue #1197, item 1).
///
/// Callers MUST call [`crate::execution::emit_start_cancel_metrics`] with the
/// accumulated `pending` list only **after** their enclosing transaction has
/// committed. A fresh workflow start already requires the same discipline for
/// the `StartCancelledRun`s it collects.
#[cfg(feature = "db")]
pub fn evaluate_triggers_for_execution_collecting<'a>(
    conn: &'a mut diesel_async::AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    state: TerminalState,
    metrics: Option<&'a (dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    pending: &'a mut Vec<crate::execution::StartCancelledRun>,
) -> futures::future::BoxFuture<'a, crate::error::HarvestResult<Vec<DeferredTriggerStart>>> {
    use futures::FutureExt;
    async move {
        evaluate_triggers_for_execution_collecting_with_codecs(
            conn,
            exec_id,
            state,
            metrics,
            pending,
            &crate::store::DEFAULT_PAYLOAD_CODECS,
        )
        .await
    }
    .boxed()
}

/// [`evaluate_triggers_for_execution_collecting`], encoding a triggered
/// target's `WorkflowStarted.input` through `codecs` (issue #1243).
///
/// # Errors
///
/// Same as [`evaluate_triggers_for_execution_collecting`].
#[cfg(feature = "db")]
pub fn evaluate_triggers_for_execution_collecting_with_codecs<'a>(
    conn: &'a mut diesel_async::AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    state: TerminalState,
    metrics: Option<&'a (dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    pending: &'a mut Vec<crate::execution::StartCancelledRun>,
    codecs: &'a crate::payload_codec::PayloadCodecs,
) -> futures::future::BoxFuture<'a, crate::error::HarvestResult<Vec<DeferredTriggerStart>>> {
    evaluate_triggers_with_reads(conn, exec_id, state, metrics, pending, codecs, None)
}

/// The reads of [`evaluate_triggers_for_execution_collecting_with_codecs`]
/// that a caller already has.
///
/// The caller reads them after its terminal writes, in the same transaction.
#[cfg(feature = "db")]
pub(crate) struct TerminalReads {
    /// The row of the run, in its terminal state.
    pub(crate) execution: Option<crate::models::WorkflowExecution>,
    /// The mutex keys of the run. `None` when the mutex tables are absent.
    pub(crate) mutex_keys: Option<crate::mutex::TerminalKeys>,
    /// The triggers on the workflow name of the run.
    pub(crate) triggers: Vec<crate::models::CompletionTriggerDb>,
}

/// Read the row of a run by its primary key.
#[cfg(feature = "db")]
pub(crate) async fn load_terminal_execution(
    shared: &diesel_async::AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
) -> crate::error::HarvestResult<Option<crate::models::WorkflowExecution>> {
    use crate::cached_stmt::CachePreparedDsl as _;
    use crate::models::WorkflowExecution;
    use crate::schema::harvest_workflow_executions::dsl as execs_dsl;
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;
    let mut shared = shared;
    execs_dsl::harvest_workflow_executions
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        // A load by primary key has one plan. `first` adds this limit.
        .limit(1)
        .cache_prepared()
        .get_result::<WorkflowExecution>(&mut shared)
        .await
        .optional()
        .map_err(crate::error::database_error)
}

/// Read the triggers on `workflow_name`.
#[cfg(feature = "db")]
pub(crate) async fn load_triggers_for(
    shared: &diesel_async::AsyncPgConnection,
    workflow_name: &str,
) -> crate::error::HarvestResult<Vec<crate::models::CompletionTriggerDb>> {
    use crate::schema::harvest_completion_triggers::dsl as triggers_dsl;
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;
    let mut shared = shared;
    triggers_dsl::harvest_completion_triggers
        .filter(triggers_dsl::source_workflow_name.eq(workflow_name))
        .load::<crate::models::CompletionTriggerDb>(&mut shared)
        .await
        .map_err(crate::error::database_error)
}

/// [`evaluate_triggers_for_execution_collecting_with_codecs`] with the reads
/// of the caller, if any. The effects and their order are the same.
///
/// # Errors
///
/// Same as [`evaluate_triggers_for_execution_collecting`].
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
#[cfg(feature = "db")]
pub(crate) fn evaluate_triggers_with_reads<'a>(
    conn: &'a mut diesel_async::AsyncPgConnection,
    exec_id: crate::types::ExecutionId,
    state: TerminalState,
    metrics: Option<&'a (dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    pending: &'a mut Vec<crate::execution::StartCancelledRun>,
    codecs: &'a crate::payload_codec::PayloadCodecs,
    reads: Option<TerminalReads>,
) -> futures::future::BoxFuture<'a, crate::error::HarvestResult<Vec<DeferredTriggerStart>>> {
    use futures::FutureExt;
    async move {
        use diesel::prelude::*;
        use diesel_async::RunQueryDsl;
        use crate::schema::harvest_completion_trigger_fires::dsl as fires_dsl;
        use crate::models::{NewCompletionTriggerFireDb, NewCompletionTriggerOutboxDb};
        use crate::execution::{StartWorkflowParams, start_or_load_workflow_execution_collect_with_codecs, check_and_report_unfinished_handlers_batch};
        use crate::types::Priority;

        let mut deferred_starts = Vec::new();

        let (execution, mutex_keys, triggers) = match reads {
            Some(reads) => (reads.execution, Some(reads.mutex_keys), Some(reads.triggers)),
            None => (load_terminal_execution(conn, exec_id).await?, None, None),
        };

        let Some(execution) = execution else {
            return Ok(deferred_starts);
        };

        // Durable completion callbacks (issue #605): enqueue matching delivery
        // rows inside this terminal transaction, from the execution row loaded
        // above. A no-op when no completion-callback config was ever registered
        // (`completion_callback::GLOBAL_CALLBACK_CONFIG` is `None`), or when no
        // target matches this terminal state.
        // Issue #2000: a recorded fork must not notify an outside system or
        // start a run, so it skips callbacks and triggers. A quiet live fork
        // skips them too (issue #2378). It still releases its mutexes below.
        let quiet_fork = crate::fork::skips_completion_effects(conn, &execution).await?;
        if !quiet_fork {
            crate::completion_callback::enqueue_completion_deliveries(
                conn, &execution, exec_id, state, codecs,
            )
            .await?;
        }

        // Durable mutex terminal auto-release (issue #691). This is the single
        // chokepoint for every terminal transition (complete/fail/cancel/
        // terminate/timeout/poison-pill). So releasing a terminal holder's locks
        // and waking the next waiters here covers every terminal path. It runs
        // inside this terminal transaction, so the per-key
        // `pg_advisory_xact_lock`s that the release/wake take hold across the
        // whole sweep. A no-op when the mutex tables are absent (guarded). The
        // non-terminal nd-block path (issue #603) deliberately does NOT reach
        // this function, so a blocked holder keeps its locks.
        match mutex_keys {
            Some(Some(keys)) => crate::mutex::free_terminal_keys(conn, exec_id, keys).await?,
            Some(None) => {}
            None => crate::mutex::sweep_terminal_holder_and_wake(conn, exec_id).await?,
        }
        if quiet_fork {
            return Ok(deferred_starts);
        }

        let triggers = match triggers {
            Some(triggers) => triggers,
            None => load_triggers_for(conn, &execution.workflow_name).await?,
        };

        // Provenance ref for every completion-triggered target start is the
        // triggering (source) execution id (#740).
        let source_exec_id_str = exec_id.to_string();
        // The output column can hold an envelope (issue #1979). Guards and
        // input mapping read the plaintext. Decode only when a trigger exists.
        let decoded_output = if triggers.is_empty() {
            None
        } else {
            codecs.decode_column_opt(execution.output.as_ref())?
        };

        for trigger_db in triggers {
            let trigger = CompletionTriggerView::from(trigger_db);
            let fire_source = FireSource {
                exec_id,
                workflow_id: &execution.workflow_id,
                workflow_name: &execution.workflow_name,
                error: execution.error.as_deref(),
            };
            let trigger_name = trigger.id.to_string();

            // Output guard (issue #810), evaluated against the RAW source output.
            // It runs before, and independent of, input mapping. So issue #748 can
            // change input assembly without touching guard semantics. Pure and
            // deterministic: the same recorded output yields the same fire/skip
            // decision on every redelivery.
            //
            // An UNMET guard is a final decision over recorded output. It is
            // recorded as resolved through the same ON CONFLICT DO NOTHING fires-row
            // PK path as a real fire (AC5). So cascade re-entry dedupes identically.
            //
            // An unparseable or over-cap stored condition FAILS CLOSED. It skips
            // with the distinct `condition_invalid` reason and NO fires row, like
            // the `validation_failed` precedent below. A "this binary cannot
            // understand the guard" state must never durably resolve the pair. So a
            // re-entry re-evaluates it once the fleet is upgraded or the operator
            // repairs the condition. Honest recovery contract (PR #972 review):
            // evaluation runs only inside a source terminal commit, and no scanner
            // re-visits unresolved pairs. So such a re-entry is NOT guaranteed.
            // Without one, the fire is lost for this terminal. The warn and counter
            // below are the operator's detection signal (see ConditionGate::Invalid).
            // Neither case fires or errors the terminal commit.
            //
            // Issue #748: an `Outcome` mapping assembles the terminal-outcome
            // envelope from the execution row loaded above. This one
            // `target_input` flows to BOTH the same-shard start and the
            // cross-shard outbox row below. So inline/outbox parity (AC5) holds by
            // construction.
            //
            // The shared fire plan holds the state check, the guard, the input
            // mapping and the target schema check. The SQLite backend runs the
            // same plan, so both backends decide each trigger the same way.
            let plan = plan_trigger_fire(
                &trigger,
                state,
                decoded_output.as_ref(),
                &fire_source,
                || target_input_schema(&trigger.target_workflow_name),
            );
            let (target_workflow_id, target_input) = match plan {
                FirePlan::Skip { reason } => {
                    if let Some(m) = metrics {
                        reason.record(m, &trigger_name);
                    }
                    continue;
                }
                FirePlan::Record { outcome } => {
                    let inserted = diesel::insert_into(fires_dsl::harvest_completion_trigger_fires)
                        .values(&NewCompletionTriggerFireDb {
                            source_exec_id: exec_id.as_uuid(),
                            trigger_id: trigger.id,
                            outcome: Some(outcome.to_string()),
                            // A resolved-skip never picks a target (issue #1401).
                            target_shard: None,
                            target_workflow_name: None,
                        })
                        .on_conflict_do_nothing()
                        .execute(conn)
                        .await
                        .map_err(crate::error::database_error)?;
                    if let Some(m) = metrics {
                        if inserted > 0 {
                            m.record_completion_trigger_skipped(&trigger_name, outcome);
                        } else {
                            // Redelivery of an already-resolved (fired or
                            // skipped) pair — same dedupe signal as today.
                            m.record_completion_trigger_fired(&trigger_name, "deduped");
                        }
                    }
                    continue;
                }
                FirePlan::Start {
                    target_workflow_id,
                    input,
                } => (target_workflow_id, input),
            };

            // Resolve routing and target metadata BEFORE the fires-row insert. Then
            // the admission-gate check (issue #618) can evaluate every scope
            // (Fleet/WorkflowName/Queue/ShardId/Owner) and record the correct
            // resolved outcome.
            let router = crate::shard::GLOBAL_SHARD_ROUTER
                .read()
                .ok()
                .and_then(|guard| guard.as_ref().cloned())
                .ok_or_else(|| {
                    tracing::error!("[completion_trigger] GLOBAL_SHARD_ROUTER is not initialized.");
                    crate::error::database_error(diesel::result::Error::RollbackTransaction)
                })?;
            let target_shard = router.pick_for_new_workflow(&trigger.target_workflow_name, &target_workflow_id);
            // The row's own residence, not the id's origin (issue #1317).
            // `execution` was loaded from THIS connection above, so
            // `execution.shard_id` is exactly where it lives. This is
            // unlike `router.shard_for_execution(exec_id)`, which decodes
            // the id's origin and does not see a completed rebalance.
            let source_shard = crate::types::ShardId::new(execution.shard_id);

            // Resolve target metadata (owner, runbook_url, severity, sla, retry_policy)
            let (target_owner, target_runbook_url, target_severity, target_retry_policy) = {
                let lock = GLOBAL_WORKFLOW_METADATA.read().ok();
                lock.as_ref()
                    .and_then(|guard| guard.as_ref())
                    .and_then(|meta_map| meta_map.get(&trigger.target_workflow_name))
                    .map_or((None, None, None, None), |meta| {
                        (
                            meta.owner.clone(),
                            meta.runbook_url.clone(),
                            meta.severity.clone(),
                            meta.retry_policy.clone(),
                        )
                    })
            };
            // Issues #2387, #2406 and #2511: the target takes its declared
            // run defaults, any operator override and the fleet ceilings.
            let run_defaults = target_run_defaults(&trigger.target_workflow_name);
            let target_sla = run_defaults.sla.and_then(|d| std::time::Duration::try_from(d).ok());

            // Issue #618: completion triggers are an in-process start producer and
            // MUST honour an active admission gate. This runs INSIDE the source
            // workflow's terminal-commit transaction. So a block is a CLEAN SKIP
            // that NEVER rolls back the source's terminal commit, like the #810
            // `condition_unmet` resolved skip. The blocked start is DROPPED, not
            // deferred, exactly like a refused direct API start during an incident.
            // The resolved skip goes through the same ON CONFLICT DO NOTHING
            // fires-row PK path as a real fire, with the distinct
            // `admission_blocked` outcome. That path is exactly-once: cascade
            // re-entry dedupes it, and this terminal never retries the start. With
            // no gate cache installed (the common path, standalone integrations),
            // the check is skipped. Resolution below is then byte-identical to
            // pre-#618.
            //
            // Fail-closed handling (issue #618): consult the LAST-KNOWN cached
            // snapshot via `check_cached`. It ignores the fail-closed/initialized
            // flag and returns only a REAL matching gate, never the nil sentinel.
            // `set_fail_closed()` retains the snapshot. So a gate loaded before a
            // transient gate-DB read error still blocks a matching completion-trigger
            // start (block, drop, count). Otherwise completion triggers would BYPASS
            // an active gate uncounted during the very incident the gate exists for,
            // while direct API starts still block. When no cached gate matches, the
            // start PROCEEDS instead of permanently dropping in-flight continuation.
            // That covers an empty snapshot in the boot window, or a transient blip
            // with no gate targeting this start. A completion-trigger start cannot
            // retry, unlike an API caller. This is a deliberate, documented
            // divergence from the API path. When initialized and healthy, both see
            // the same gates. Under fail-closed, the API blocks everything (the
            // caller retries), while triggers honour only known cached gates.
            // Bounded caveat: a gate ADDED during a gate-DB outage is never loaded
            // into the snapshot. It does not block triggers until the next
            // successful refresh.
            // Resolve the target queue at most ONCE per trigger (issue #618, F9):
            // the gate check below and the same-shard start further down both
            // need it. `None` = not yet resolved (no gate cache installed, so the
            // same-shard branch resolves it lazily as before).
            let mut resolved_queue: Option<String> = None;
            if let Some(cache) = crate::admission_gate::global_admission_gate_cache() {
                let gate_queue = if let Some(ref q) = trigger.queue_name {
                    q.clone()
                } else if target_shard == source_shard {
                    // Same-shard target: the source transaction connection IS the
                    // target shard's connection, so resolve directly, with no extra DB
                    // round trip. That keeps the no-gate/same-shard common case cheap.
                    // The single-resolution reuse (F9) below still applies.
                    resolve_target_queue(conn, &trigger.target_workflow_name, target_shard).await
                } else {
                    // Cross-shard target (issue #618): the outbox relay resolves the
                    // ACTUAL start queue on the TARGET connection at fire time (see
                    // `enforce_completion_triggers_outbox`). Resolve it the same way here,
                    // on a fresh target-shard connection. So the inline gate check
                    // evaluates the SAME queue the start will use.
                    // `resolve_cross_shard_target_queue` deliberately takes NO source
                    // connection. For a target hashing to shard 0, querying
                    // `harvest_schedules` on the source `conn` would read the wrong shard.
                    // It could miss a Queue(q) gate scoped to the real target queue. If the
                    // target-shard pool is unavailable, it falls back to the
                    // shard-independent default queue, never the source connection.
                    // Fleet/name gates still match. Only a schedule-override Queue gate
                    // could be missed in that double-fault edge.
                    resolve_cross_shard_target_queue(&trigger.target_workflow_name, target_shard)
                        .await
                };
                resolved_queue = Some(gate_queue.clone());
                if let Some((_gate_id, reason, scope_kind)) = cache.check_cached(
                    &trigger.target_workflow_name,
                    &gate_queue,
                    target_shard.as_i32(),
                    target_owner.as_deref(),
                ) {
                    tracing::info!(
                        trigger_id = %trigger.id,
                        source_exec_id = %exec_id,
                        target_workflow_name = %trigger.target_workflow_name,
                        scope_kind = %scope_kind,
                        reason = %reason,
                        "Completion trigger start blocked by a cached admission gate; \
                         dropping the trigger start (recorded once, not retried)."
                    );
                    let blocked_inserted =
                        diesel::insert_into(fires_dsl::harvest_completion_trigger_fires)
                            .values(&NewCompletionTriggerFireDb {
                                source_exec_id: exec_id.as_uuid(),
                                trigger_id: trigger.id,
                                outcome: Some(OUTCOME_ADMISSION_BLOCKED.to_string()),
                                // The target was resolved before the gate
                                // blocked it (issue #1401).
                                target_shard: Some(target_shard.as_i32()),
                                target_workflow_name: Some(
                                    trigger.target_workflow_name.clone(),
                                ),
                            })
                            .on_conflict_do_nothing()
                            .execute(conn)
                            .await
                            .map_err(crate::error::database_error)?;
                    // Resolve the recorder: the caller's explicit param when supplied
                    // (worker / timeout paths), else the process-global recorder the
                    // plugin publishes at boot (issue #618). The cancel / terminate /
                    // parent-close-cascade paths in `execution.rs` all pass
                    // `metrics: None`. Without the fallback, a gate-blocked
                    // completion-trigger start on one of those paths would be dropped and
                    // recorded but NEVER counted. That is a hole in the "zero un-counted
                    // blocks" bar.
                    let resolved_metrics =
                        crate::admission_gate::resolve_metrics_with_global_fallback(metrics);
                    if let Some(m) = resolved_metrics.as_dyn() {
                        // Count only the FIRST resolution of this (source, trigger) pair
                        // (issue #618, F4). Cascade re-entry, or a re-evaluation from
                        // another terminal path, hits ON CONFLICT DO NOTHING (inserted == 0)
                        // and must not double-count. Mirrors the sibling `condition_unmet`
                        // -> `deduped` shape.
                        if blocked_inserted > 0 {
                            m.record_admission_blocked(
                                scope_kind,
                                crate::admission_gate::reason_label(&reason),
                            );
                        } else {
                            m.record_completion_trigger_fired(&trigger_name, "deduped");
                        }
                    }
                    continue;
                }
            }

            let inserted = diesel::insert_into(fires_dsl::harvest_completion_trigger_fires)
                .values(&NewCompletionTriggerFireDb {
                    source_exec_id: exec_id.as_uuid(),
                    trigger_id: trigger.id,
                    // NULL outcome = fired (issue #810 reserves the column
                    // for resolved-skip reasons).
                    outcome: None,
                    // Captured at relay time so a restore-verification pass
                    // can read the historical target directly, instead of
                    // reconstructing it from current, mutable state.
                    // `target_shard` from a topology that may have changed
                    // since. `target_workflow_name` from a trigger row
                    // `sync_completion_triggers` can update in place (issue
                    // #1401).
                    target_shard: Some(target_shard.as_i32()),
                    target_workflow_name: Some(trigger.target_workflow_name.clone()),
                })
                .on_conflict_do_nothing()
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;

            if inserted == 0 {
                if let Some(m) = metrics {
                    m.record_completion_trigger_fired(&trigger_name, "deduped");
                }
                continue;
            }

            // Issue #2407: an operator override wins over the declared limit.
            let (concurrency_key, concurrency_limit, concurrency_on_conflict) =
                target_concurrency(&trigger.target_workflow_name)
                    .map_or((None, None, crate::concurrency::ConcurrencyOnConflict::Defer), |policy| {
                        let key = crate::concurrency::resolve_concurrency_key(policy.key_expr, &target_input);
                        (key, Some(policy.limit), policy.on_conflict)
                    });

            let max_workflow_input_bytes = {
                let global_default = GLOBAL_MAX_WORKFLOW_INPUT_BYTES.read().as_deref().copied().unwrap_or(crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES);
                let lock = GLOBAL_WORKFLOW_METADATA.read().ok();
                lock.as_ref()
                    .and_then(|guard| guard.as_ref())
                    .and_then(|meta_map| meta_map.get(&trigger.target_workflow_name))
                    .and_then(|meta| meta.max_input_bytes)
                    .map_or(global_default, |per_wf| per_wf.max(global_default))
            };

            let max_workflow_attempts_ceiling =
                GLOBAL_MAX_WORKFLOW_ATTEMPTS_CEILING.read().ok().and_then(|g| *g);

            if target_shard == source_shard {
                // Reuse the queue already resolved for the gate check (issue #618,
                // F9); only resolve here when no gate cache was installed.
                let queue_name = if let Some(q) = resolved_queue.take() {
                    q
                } else if let Some(ref q) = trigger.queue_name {
                    q.clone()
                } else {
                    resolve_target_queue(conn, &trigger.target_workflow_name, target_shard).await
                };

                let target_exec_id = crate::types::ExecutionId::new_for_shard(target_shard);
                // `_collect` (issue #1197, item 1): a latest-wins supersede by this
                // same-shard target must still be counted (issue #811), but NOT
                // emitted here. This call runs INSIDE the source execution's own
                // still-open terminal transaction. `_with_metrics` used to emit at
                // return. So a rollback of that enclosing transaction left both
                // `harvest.concurrency.superseded` and the incumbent's cancelled
                // terminal counted for a cancellation that never became durable.
                // `_collect` performs the identical start, nested supersede included.
                // It returns the collected `StartCancelledRun`s instead of emitting
                // them. They go onto `pending` below. The caller of
                // `evaluate_triggers_for_execution_collecting` emits them once ITS
                // OWN enclosing transaction commits.
                let (start_res, cancel_deferred_starts, cancel_deferred_checks, cancel_metrics) =
                    match start_or_load_workflow_execution_collect_with_codecs(
                    conn,
                    StartWorkflowParams {
                        concurrency_key: concurrency_key.clone(),
                        concurrency_limit,
                        concurrency_on_conflict,
                        max_workflow_input_bytes,
                        owner: target_owner.as_deref(),
                        runbook_url: target_runbook_url.as_deref(),
                        severity: target_severity.as_deref(),
                        sla: run_defaults.sla,
                        execution_timeout: run_defaults.execution_timeout,
                        max_execution_timeout_ceiling: run_defaults.max_execution_timeout_ceiling,
                        chain_execution_timeout: run_defaults.chain_execution_timeout,
                        max_workflow_chain_timeout_ceiling: run_defaults
                            .max_workflow_chain_timeout_ceiling,
                        workflow_retry_policy: target_retry_policy.clone(),
                        max_workflow_attempts_ceiling,
                        start_source: crate::types::StartSource::CompletionTrigger,
                        start_source_ref: Some(source_exec_id_str.as_str()),
                        // A target run belongs to the tenant of its source
                        // (issue #1977).
                        tenant: execution.tenant.as_deref(),
                        // `target_input` is cloned, not moved. The `QuotaExceeded`
                        // outbox-fallback arm below needs the original values to
                        // build a `DeferredTriggerStart` for retry (issue #946).
                        // `origin` and `completion_callbacks` keep their `None` default.
                        // A completion-trigger start is not a schedule fire (issue #534).
                        // Only builder-wide callback targets apply (issue #605).
                        ..StartWorkflowParams::new(
                            &trigger.target_workflow_name,
                            &target_workflow_id,
                            target_exec_id,
                            target_input.clone(),
                            &queue_name,
                        )
                    },
                    // Not nested inside a caller-managed outer transaction from
                    // this call's own point of view, and no debounce-reject
                    // check applies to a completion-trigger target start.
                    false,
                    false,
                    metrics,
                    // The inline same-shard start keeps its own unlocked pre-check gate
                    // above. That gate also does the fires-row `admission_blocked`
                    // bookkeeping and the first-time-only block counting, which the
                    // primitive cannot. So it is not gated again here. Pass `None` to
                    // avoid double-counting (issue #618).
                    None,
                    codecs,
                )
                .await
                {
                    Ok(res) => res,
                    Err(crate::error::HarvestError::PayloadTooLarge {
                        kind,
                        observed_bytes,
                        cap_bytes,
                        workflow_type,
                        ..
                    }) => {
                        tracing::warn!(
                            trigger_id = %trigger.id,
                            target_workflow_name = %trigger.target_workflow_name,
                            kind = %kind,
                            observed_bytes = observed_bytes,
                            cap_bytes = cap_bytes,
                            workflow_type = %workflow_type,
                            "Oversized trigger input payload; skipping trigger execution."
                        );
                        // Resolve the fires row inserted above, same as the
                        // cross-shard outbox's own PayloadTooLarge arm (issue #1401).
                        // This inline start runs on `conn`, inside the source's own
                        // still-open terminal transaction. A plain update on the same
                        // connection is enough. No separate claim or transaction is
                        // needed the way the outbox path requires.
                        diesel::update(
                            fires_dsl::harvest_completion_trigger_fires
                                .filter(fires_dsl::source_exec_id.eq(exec_id.as_uuid()))
                                .filter(fires_dsl::trigger_id.eq(trigger.id)),
                        )
                        .set(fires_dsl::outcome.eq(Some(OUTCOME_PAYLOAD_TOO_LARGE)))
                        .execute(conn)
                        .await
                        .map_err(crate::error::database_error)?;
                        if let Some(m) = metrics {
                            m.record_completion_trigger_fired(&trigger_name, "payload_too_large");
                        }
                        continue;
                    }
                    // Issue #946: a same-shard target's per-tenant quota is exhausted
                    // right now. This branch runs INLINE inside the SOURCE execution's
                    // own terminal transaction. The callers in worker.rs/timeout.rs/
                    // execution.rs/poison_pill.rs all commit this trigger evaluation as
                    // part of sealing the source's terminal state. The `Blocked`/
                    // `QuotaBlocked` handling in `relay_gate_checked_start` above
                    // differs: it runs only AFTER that transaction has committed. So
                    // neither of that function's two options applies here as-is.
                    // Propagating the error via `?`/`return Err(e)` (the pre-fix
                    // behaviour) rolls back the SOURCE's own completion/failure along
                    // with the blocked trigger. A full tenant quota could then wedge
                    // every unrelated source workflow that fires a trigger at this
                    // target. That lasts until the quota frees up on its own.
                    // `continue`-ing like the `PayloadTooLarge` arm above is also wrong.
                    // An oversized payload can never succeed, no matter how many retries.
                    // A quota is a TEMPORARY condition. So silently dropping the trigger
                    // here would permanently lose it.
                    //
                    // The fix: fall back to the same durable outbox plus
                    // `DeferredTriggerStart` retry mechanism that the cross-shard branch
                    // below uses for every start, with `target_shard == source_shard`.
                    // The outbox row is inserted on THIS connection. So it commits
                    // atomically with the source's own terminal transaction. A rollback
                    // never orphans it, and a commit never leaks it.
                    // `enforce_completion_triggers_outbox` already scans by
                    // `target_shard.eq_any(shard_assignments)`, with no same-shard vs
                    // cross-shard distinction. So it needs no change to retry this row on
                    // its own shard. `enforce_quota_admission` already recorded the
                    // trigger's `harvest.quota.rejected` metric inside the failed start
                    // attempt above. Only `completion_trigger_fired` needs recording
                    // here. It uses the SAME "started" label that the cross-shard branch
                    // uses for "queued for async delivery", as opposed to "delivered".
                    // See the `else` branch below.
                    Err(crate::error::HarvestError::QuotaExceeded {
                        key,
                        resource,
                        limit,
                        current,
                        ..
                    }) => {
                        tracing::info!(
                            trigger_id = %trigger.id,
                            target_workflow_name = %trigger.target_workflow_name,
                            quota_key = %key,
                            resource = %resource,
                            limit,
                            current,
                            "same-shard completion-trigger target is at its per-tenant quota; \
                             deferring the start to the outbox for retry rather than blocking \
                             the source execution's own completion"
                        );

                        if let Some(m) = metrics {
                            m.record_completion_trigger_fired(&trigger_name, "started");
                        }

                        let outbox_row = diesel::insert_into(
                            crate::schema::harvest_completion_trigger_outbox::table,
                        )
                        .values(&NewCompletionTriggerOutboxDb {
                            source_exec_id: exec_id.as_uuid(),
                            trigger_id: trigger.id,
                            target_shard: source_shard.as_i32(),
                            target_workflow_name: trigger.target_workflow_name.clone(),
                            target_workflow_id: target_workflow_id.clone(),
                            // The row stores the input in the column form
                            // (issue #2043). The relay decodes it.
                            target_input: codecs.encode_column(&target_input)?,
                            queue_name: trigger.queue_name.clone(),
                            concurrency_key: concurrency_key.clone(),
                            concurrency_limit: concurrency_limit
                                .map(|l| i32::try_from(l).unwrap_or(i32::MAX)),
                            priority: serde_json::to_value(Priority::default())
                                .unwrap_or(Value::Null),
                            max_workflow_input_bytes: i64::try_from(max_workflow_input_bytes)
                                .unwrap_or(i64::MAX),
                            tenant: execution.tenant.clone(),
                        })
                        .get_result::<crate::models::CompletionTriggerOutboxDb>(conn)
                        .await
                        .map_err(crate::error::database_error)?;

                        deferred_starts.push(DeferredTriggerStart {
                            outbox_id: outbox_row.id,
                            source_exec_id: exec_id.as_uuid(),
                            trigger_id: trigger.id,
                            source_shard,
                            target_shard: source_shard,
                            target_workflow_name: trigger.target_workflow_name.clone(),
                            target_workflow_id,
                            target_input,
                            queue_name: trigger.queue_name.clone(),
                            concurrency_key,
                            concurrency_limit,
                            concurrency_on_conflict,
                            priority: Priority::default(),
                            max_workflow_input_bytes,
                            trigger_name,
                            owner: target_owner,
                            runbook_url: target_runbook_url,
                            severity: target_severity,
                            sla: target_sla,
                            retry_policy: target_retry_policy,
                            max_workflow_attempts_ceiling,
                            codecs: codecs.clone(),
                            tenant: execution.tenant.clone(),
                        });

                        continue;
                    }
                    Err(e) => return Err(e),
                };

                // Mirrors the post-`_collect` bookkeeping of
                // `start_or_load_workflow_execution_with_metrics`: spawn this start's
                // deferred follow-ups and run its unfinished-handler checks at once.
                // That timing is not the issue #1197 residual. Only the cancellation
                // SAMPLES differ: they go onto `pending`, not out as metrics. The
                // caller of `evaluate_triggers_for_execution_collecting` emits them
                // after ITS enclosing transaction commits.
                for start in cancel_deferred_starts {
                    start.spawn();
                }
                let _ = check_and_report_unfinished_handlers_batch(
                    conn,
                    &cancel_deferred_checks,
                    metrics,
                )
                .await;
                pending.extend(cancel_metrics);

                if let Some(m) = metrics {
                    if start_res.created {
                        m.record_completion_trigger_fired(&trigger_name, "started");
                    } else {
                        m.record_completion_trigger_fired(&trigger_name, "skipped");
                    }
                }
            } else {
                // Verify cross-shard database pool is configured before proceeding
                let _pool = {
                    let lock = crate::shard::GLOBAL_SHARDED_POOL.read();
                    lock.ok().and_then(|p| p.clone()).and_then(|sp| sp.exact_pool_for(target_shard).cloned())
                }.ok_or_else(|| {
                    tracing::error!("[completion_trigger] GLOBAL_SHARDED_POOL is not initialized or does not have shard {}.", target_shard);
                    crate::error::database_error(diesel::result::Error::RollbackTransaction)
                })?;

                if let Some(m) = metrics {
                    m.record_completion_trigger_fired(&trigger_name, "started");
                }

                let outbox_row = diesel::insert_into(crate::schema::harvest_completion_trigger_outbox::table)
                    .values(&NewCompletionTriggerOutboxDb {
                        source_exec_id: exec_id.as_uuid(),
                        trigger_id: trigger.id,
                        target_shard: target_shard.as_i32(),
                        target_workflow_name: trigger.target_workflow_name.clone(),
                        target_workflow_id: target_workflow_id.clone(),
                        // The row stores the input in the column form
                        // (issue #2043). The relay decodes it.
                        target_input: codecs.encode_column(&target_input)?,
                        queue_name: trigger.queue_name.clone(),
                        concurrency_key: concurrency_key.clone(),
                        concurrency_limit: concurrency_limit.map(|l| i32::try_from(l).unwrap_or(i32::MAX)),
                        priority: serde_json::to_value(Priority::default()).unwrap_or(Value::Null),
                        max_workflow_input_bytes: i64::try_from(max_workflow_input_bytes).unwrap_or(i64::MAX),
                        tenant: execution.tenant.clone(),
                    })
                    .get_result::<crate::models::CompletionTriggerOutboxDb>(conn)
                    .await
                    .map_err(crate::error::database_error)?;

                deferred_starts.push(DeferredTriggerStart {
                    outbox_id: outbox_row.id,
                    source_exec_id: exec_id.as_uuid(),
                    trigger_id: trigger.id,
                    source_shard,
                    target_shard,
                    target_workflow_name: trigger.target_workflow_name.clone(),
                    target_workflow_id,
                    target_input,
                    queue_name: trigger.queue_name.clone(),
                    concurrency_key,
                    concurrency_limit,
                    concurrency_on_conflict,
                    priority: Priority::default(),
                    max_workflow_input_bytes,
                    trigger_name,
                    owner: target_owner,
                    runbook_url: target_runbook_url,
                    severity: target_severity,
                    sla: target_sla,
                    retry_policy: target_retry_policy,
                    max_workflow_attempts_ceiling,
                    codecs: codecs.clone(),
                    tenant: execution.tenant.clone(),
                });
            }
        }

        Ok(deferred_starts)
    }
    .boxed()
}

/// Backoff stamped on an outbox row that could not even be ATTEMPTED this
/// scan (issue #1227, Finding 4, PR #1386). The causes are a missing
/// target-shard pool, a connection-acquisition failure, or any other
/// unexpected error surfacing from `relay_gate_checked_start` outside its own
/// `QuotaExceeded` handling. It has the same value as `QUOTA_REDEFER_BACKOFF`.
/// It is a separate constant because the two recover for unrelated reasons.
/// A quota clears on a tenant capacity change. A transport or pool failure
/// clears on infra recovery. Nothing depends on them staying numerically
/// equal.
#[cfg(feature = "db")]
const OUTBOX_RELAY_FAILURE_BACKOFF: jiff::SignedDuration = jiff::SignedDuration::from_secs(5);

/// [`stamp_outbox_relay_backoff`]'s write, shared with its unit tests (issue
/// #1392) so the pinned SQL text can never drift from what actually runs.
#[cfg(feature = "db")]
const OUTBOX_RELAY_BACKOFF_STAMP_QUERY: &str = "UPDATE harvest_completion_trigger_outbox \
     SET next_attempt_at = clock_timestamp() + make_interval(secs => $2) \
     WHERE id IN ( \
         SELECT id FROM harvest_completion_trigger_outbox \
         WHERE id = $1 \
         FOR UPDATE SKIP LOCKED \
     )";

/// Stamp `next_attempt_at` on an outbox row this scan could not even attempt
/// to relay. Without this, a row whose target shard is durably unreachable
/// would sit with `next_attempt_at IS NULL` forever. The pool was never
/// configured, or it persistently refuses connections. The "fresh" tier's
/// own priority in [`enforce_completion_triggers_outbox`] would then let the
/// row dominate every claim batch. A persistently-blocked quota row did
/// exactly that before issue #1227, Finding 4. This time the cause is a
/// failure class that the quota-specific stamp inside
/// `relay_gate_checked_start` never covers.
///
/// Best-effort: a failure writing this bookkeeping column is logged, not
/// propagated. A diagnostics-only write must never fail the whole scanner
/// tick. The row is then simply retried sooner than intended, not lost.
///
/// Claims the row `FOR UPDATE SKIP LOCKED` before writing (issue #1227,
/// PR #1386). The caller's batch `SELECT` takes no lock. So this row can
/// also be the one that [`relay_gate_checked_start`] holds under ITS own
/// claim for the entire relay. A peer replica can reach the same row through
/// a missing-pool or connection-acquisition failure. It then calls this
/// function concurrently with that relay. A plain `UPDATE ... WHERE id = $1`
/// has no "skip" option. It would simply block until the relay's claim
/// transaction commits or rolls back. That stalls this replica's whole scan,
/// and every later scanner duty behind it, on a possibly-slow cross-shard
/// relay. It defeats the very non-blocking design that `SKIP LOCKED` exists
/// for. Losing the race is not an error: the row is already claimed
/// elsewhere. The relay owns the row's outcome right now. It leaves the row
/// in a consistent state itself.
#[cfg(feature = "db")]
async fn stamp_outbox_relay_backoff(conn: &mut diesel_async::AsyncPgConnection, task_id: Uuid) {
    use diesel_async::RunQueryDsl;

    // Stamped on Postgres's own `clock_timestamp()`, not the host clock
    // (issue #1392). Every scanner replica later checks this deadline
    // against that same DB clock. Writing it there too removes
    // cross-replica host skew by construction.
    let result = diesel::sql_query(OUTBOX_RELAY_BACKOFF_STAMP_QUERY)
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .bind::<diesel::sql_types::Double, _>(backoff_secs(OUTBOX_RELAY_FAILURE_BACKOFF))
        .execute(conn)
        .await;

    if let Err(e) = result {
        tracing::warn!(
            outbox_id = %task_id,
            error = %e,
            "[completion_trigger outbox] failed to stamp relay-failure backoff; \
             row may be retried sooner than intended next scan",
        );
    }
}

/// Enforces pending completion triggers outbox tasks.
///
/// # Errors
///
/// Returns an error if any database operations fail.
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
pub async fn enforce_completion_triggers_outbox(
    conn: &mut diesel_async::AsyncPgConnection,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
) -> crate::error::HarvestResult<usize> {
    enforce_completion_triggers_outbox_with_codecs(
        conn,
        metrics,
        sharded_pool,
        shard_assignments,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`enforce_completion_triggers_outbox`], encoding a relayed target's
/// `WorkflowStarted.input` through `codecs` (issue #1243).
///
/// # Errors
///
/// Same as [`enforce_completion_triggers_outbox`].
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
pub async fn enforce_completion_triggers_outbox_with_codecs(
    conn: &mut diesel_async::AsyncPgConnection,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<usize> {
    use crate::cached_stmt::CachePreparedDsl as _;
    use crate::models::CompletionTriggerOutboxDb;
    use crate::schema::harvest_completion_trigger_outbox::dsl as outbox_dsl;
    use crate::types::Priority;
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    let shards: Vec<i32> = if shard_assignments.is_empty() {
        vec![0]
    } else {
        shard_assignments.iter().map(|s| s.as_i32()).collect()
    };

    // Load up to `OUTBOX_CLAIM_BATCH_LIMIT` pending outbox tasks for shards
    // assigned to this worker. Load them as two separately-capped tiers, not
    // one combined query (issue #1227 Finding 4 and its follow-ups on
    // PR #1386).
    //
    // Pre-#1227 there was no `next_attempt_at` filter at all. A
    // `QuotaBlocked` outcome left a row blocked against a durably exhausted
    // quota completely untouched. So that row could dominate every unordered
    // `LIMIT 50` batch on every tick. It starved any OTHER, unrelated relay
    // that happened to sort after it.
    //
    // The first attempt ordered by `created_at` ALONE, which was not enough.
    // Suppose `WorkerRuntimeConfig::poll_interval` is at or above
    // `QUOTA_REDEFER_BACKOFF` (5s). A persistently-blocked row's backoff has
    // then always re-elapsed by the next tick. So the row goes straight back
    // to being one of the 50 OLDEST eligible rows. The exact same batch
    // reloads forever, and a newer, healthy row never gets a turn.
    //
    // The next fix switched to a single `next_attempt_at IS NULL` ("fresh")
    // -vs- retry ordering. It traded one starvation direction for the other.
    // A *sustained* arrival of ≥50 fresh rows between ticks fills every batch
    // with fresh rows. A previously-blocked row can then never be reclaimed
    // again, even after its target's quota frees up.
    //
    // The current design reserves `OUTBOX_RETRY_RESERVED_SLOTS` of the batch
    // for retry-eligible rows. Each tier is an independently-limited query,
    // and the results are combined. This gives each tier a floor that neither
    // backlog can starve. Fresh rows always get at least
    // `OUTBOX_CLAIM_BATCH_LIMIT - OUTBOX_RETRY_RESERVED_SLOTS` slots,
    // regardless of how large the retry backlog is. Retries always get at
    // least `OUTBOX_RETRY_RESERVED_SLOTS`, regardless of how fast fresh rows
    // arrive. The fresh query can fill short of its own limit. The retry tier
    // then already gets the difference, because its own `retry_limit` grows
    // to match. The retry tier can also fill short of ITS limit. That is the
    // common case, since most scans have no quota-blocked backlog at all. A
    // third query then backfills more fresh rows. So a reservation that the
    // retry backlog never needed does not silently cap every scan at 40 of
    // the configured 50 (PR #1386).
    let mut pending_tasks = outbox_dsl::harvest_completion_trigger_outbox
        .filter(outbox_dsl::target_shard.eq_any(&shards))
        .filter(outbox_dsl::next_attempt_at.is_null())
        .order(outbox_dsl::created_at.asc())
        .limit(OUTBOX_CLAIM_BATCH_LIMIT - OUTBOX_RETRY_RESERVED_SLOTS)
        .load::<CompletionTriggerOutboxDb>(conn)
        .await
        .map_err(crate::error::database_error)?;
    let fresh_ids: Vec<Uuid> = pending_tasks.iter().map(|t| t.id).collect();

    let retry_limit = OUTBOX_CLAIM_BATCH_LIMIT
        - i64::try_from(pending_tasks.len()).unwrap_or(OUTBOX_CLAIM_BATCH_LIMIT);
    // Compares against Postgres's own `NOW()`, not a host-sampled
    // `jiff::Timestamp::now()` (issue #1392). Eligibility then agrees with the
    // clock the backoff was stamped on, regardless of this replica's own
    // clock drift.
    let retry_rows = outbox_dsl::harvest_completion_trigger_outbox
        .filter(outbox_dsl::target_shard.eq_any(&shards))
        .filter(diesel::dsl::sql::<diesel::sql_types::Bool>(
            OUTBOX_RETRY_ELIGIBLE_PREDICATE,
        ))
        .order((
            outbox_dsl::next_attempt_at.asc(),
            outbox_dsl::created_at.asc(),
        ))
        .limit(retry_limit)
        // The predicate is constant text, and the index on `(target_shard,
        // next_attempt_at, created_at)` is not partial. So the statement
        // stays cached.
        .cache_prepared()
        .load::<CompletionTriggerOutboxDb>(conn)
        .await
        .map_err(crate::error::database_error)?;

    // The reservation above is a FLOOR for retries, not a fixed carve-out
    // (issue #1227, PR #1386). The retry backlog is often smaller than
    // `OUTBOX_RETRY_RESERVED_SLOTS`. That is the common case: most scans have
    // no quota-blocked backlog at all. The unused reservation must then go
    // back to fresh work. Otherwise it silently caps every scan at 40 of the
    // configured 50 and permanently cuts outbox throughput by up to 20%.
    let unused_retry_capacity =
        retry_limit - i64::try_from(retry_rows.len()).unwrap_or(retry_limit);
    pending_tasks.extend(retry_rows);
    if unused_retry_capacity > 0 {
        let backfill = outbox_dsl::harvest_completion_trigger_outbox
            .filter(outbox_dsl::target_shard.eq_any(&shards))
            .filter(outbox_dsl::next_attempt_at.is_null())
            .filter(outbox_dsl::id.ne_all(&fresh_ids))
            .order(outbox_dsl::created_at.asc())
            .limit(unused_retry_capacity)
            .load::<CompletionTriggerOutboxDb>(conn)
            .await
            .map_err(crate::error::database_error)?;
        pending_tasks.extend(backfill);
    }

    if pending_tasks.is_empty() {
        return Ok(0);
    }

    // Pre-resolve every distinct `target_workflow_name` among rows that
    // carry no explicit `queue_name`, in one round trip (issue #1227
    // follow-up, Ledger). This replaces a per-row `resolve_target_queue`
    // call below. Each such call opens its own connection to the default
    // shard, on its own turn through the loop. `CompletionTrigger::new` defaults
    // `queue_name` to `None`. So an unremarkable fan-in deployment (many
    // source executions, one downstream trigger) fills a claim batch with
    // rows that all take this path. Commonly, they all name the same
    // handful of target workflows.
    //
    // Best-effort: an empty map here (no default-shard pool, or the batch
    // query itself failing) is not a correctness problem. It is only a
    // missed optimization. The per-row loop below falls back to
    // `resolve_target_queue` for any name the map has no entry for,
    // exactly as it always has.
    let names_needing_lookup: Vec<String> = {
        let mut set = std::collections::HashSet::new();
        for task in &pending_tasks {
            if task.queue_name.is_none() {
                set.insert(task.target_workflow_name.clone());
            }
        }
        set.into_iter().collect()
    };
    let resolved_queues = if !names_needing_lookup.is_empty()
        && let Some(sp) = sharded_pool.as_ref()
        && let Ok(mut default_conn) =
            crate::replication::fenced_checkout(sp.pool_for(sp.default_shard())).await
    {
        resolve_target_queues_batch(&mut default_conn, &names_needing_lookup).await
    } else {
        std::collections::HashMap::new()
    };

    let mut processed_count = 0;
    for task in pending_tasks {
        // The row stores the input in the column form (issue #2043). A row
        // that does not decode stays pending and backs off. It starts after
        // an operator restores the key.
        let target_input = match codecs.decode_column(&task.target_input) {
            Ok(input) => input,
            Err(error) => {
                tracing::warn!(
                    outbox_id = %task.id,
                    error_kind = crate::codec_rotation::sweep_error_kind(&error),
                    "outbox input could not be decoded; the row stays pending"
                );
                stamp_outbox_relay_backoff(conn, task.id).await;
                continue;
            }
        };

        let target_shard = crate::types::ShardId::new(task.target_shard);
        let Some(target_pool) = sharded_pool
            .as_ref()
            .and_then(|sp| sp.exact_pool_for(target_shard).cloned())
        else {
            // Issue #1227 Finding 4: a missing pool never resolves itself
            // between scans. It reflects this node's own topology, not a
            // transient race. Without a backoff, this row would sit fresh
            // forever. It would dominate the fresh tier ahead of a newer row
            // that targets a healthy shard.
            stamp_outbox_relay_backoff(conn, task.id).await;
            continue;
        };

        // Under a fenced pass the checkout is bounded, and a timeout abandons
        // the pass (issue #1823). See `replication::fenced_checkout`.
        let mut target_conn = match crate::replication::fenced_checkout(&target_pool).await {
            Ok(c) => c,
            Err(e) => {
                tracing::error!(
                    "[completion_trigger outbox] Failed to get connection to target shard {:?}: {:?}",
                    target_shard,
                    e
                );
                stamp_outbox_relay_backoff(conn, task.id).await;
                continue;
            }
        };

        let queue_name = if let Some(ref q) = task.queue_name {
            q.clone()
        } else if let Some(q) = resolved_queues.get(&task.target_workflow_name) {
            q.clone()
        } else {
            resolve_target_queue(&mut target_conn, &task.target_workflow_name, target_shard).await
        };

        let priority: Priority = serde_json::from_value(task.priority).unwrap_or_default();

        let (target_owner, target_runbook_url, target_severity, target_retry_policy) = {
            let lock = GLOBAL_WORKFLOW_METADATA.read().ok();
            lock.as_ref()
                .and_then(|guard| guard.as_ref())
                .and_then(|meta_map| meta_map.get(&task.target_workflow_name))
                .map_or((None, None, None, None), |meta| {
                    (
                        meta.owner.clone(),
                        meta.runbook_url.clone(),
                        meta.severity.clone(),
                        meta.retry_policy.clone(),
                    )
                })
        };
        // Issues #2387, #2406 and #2511: the sweep resolves the run defaults
        // when it fires, so an operator change reaches a stored row.
        let run_defaults = target_run_defaults(&task.target_workflow_name);
        let max_workflow_attempts_ceiling = GLOBAL_MAX_WORKFLOW_ATTEMPTS_CEILING
            .read()
            .ok()
            .and_then(|g| *g);

        // The relay resolves `on_conflict` (issue #811) and the limit (issue
        // #2407) again from the registered metadata. The row stores the key
        // and the limit of the first evaluation only. So a deferred start
        // takes the operator override that holds when it fires. A row that
        // stores no limit keeps none.
        let relay_concurrency_on_conflict = target_concurrency(&task.target_workflow_name)
            .map_or(crate::concurrency::ConcurrencyOnConflict::Defer, |policy| {
                policy.on_conflict
            });
        let relay_concurrency_limit = fire_time_concurrency_limit(
            &task.target_workflow_name,
            task.concurrency_limit
                .map(|l| u32::try_from(l).unwrap_or(0)),
        );

        // Provenance ref is the triggering (source) execution id (#740).
        let source_exec_id_str = task.source_exec_id.to_string();
        // The row keeps the source tenant (issue #1977). A row with no tenant
        // starts an untenanted target. A missing source run is not read as an
        // untenanted one.
        let source_tenant = task.tenant.clone();
        let params = crate::execution::StartWorkflowParams {
            concurrency_key: task.concurrency_key,
            concurrency_limit: relay_concurrency_limit,
            concurrency_on_conflict: relay_concurrency_on_conflict,
            priority,
            max_workflow_input_bytes: u64::try_from(task.max_workflow_input_bytes).unwrap_or(0),
            owner: target_owner.as_deref(),
            runbook_url: target_runbook_url.as_deref(),
            severity: target_severity.as_deref(),
            sla: run_defaults.sla,
            execution_timeout: run_defaults.execution_timeout,
            max_execution_timeout_ceiling: run_defaults.max_execution_timeout_ceiling,
            chain_execution_timeout: run_defaults.chain_execution_timeout,
            max_workflow_chain_timeout_ceiling: run_defaults.max_workflow_chain_timeout_ceiling,
            workflow_retry_policy: target_retry_policy,
            max_workflow_attempts_ceiling,
            start_source: crate::types::StartSource::CompletionTrigger,
            start_source_ref: Some(source_exec_id_str.as_str()),
            // A target run belongs to the tenant of its source (issue #1977).
            tenant: source_tenant.as_deref(),
            // `origin` and `completion_callbacks` keep their `None` default.
            // A completion-trigger start is not a schedule fire (issue #534).
            // Only builder-wide callback targets apply (issue #605).
            ..crate::execution::StartWorkflowParams::new(
                &task.target_workflow_name,
                &task.target_workflow_id,
                crate::types::ExecutionId::new_for_shard(target_shard),
                target_input,
                &queue_name,
            )
        };

        // Existence-aware relay-time start/block via `gate_checked_start_or_load`
        // (issue #618), identical to the immediate `spawn()` relay. It is robust to
        // a STALE outbox row whose target ALREADY exists. The immediate relay leaves
        // one when it starts the target but then fails to delete the source row. On
        // this retry the locked-live target is DELIVERED (delete outbox, count a
        // bypass), never wrongly blocked or dropped. A fresh target with a matching
        // gate is blocked: drop the outbox row, mark fires `admission_blocked` and
        // count a block. A fresh target with no gate is a counted bypass. All of
        // this is gated on the source-shard delete, for exactly-once against the
        // immediate relay. `conn` is the source shard.
        match relay_gate_checked_start(
            &mut target_conn,
            conn,
            params,
            task.id,
            task.source_exec_id,
            task.trigger_id,
            Some(metrics),
            codecs,
        )
        .await
        {
            Ok(()) => processed_count += 1,
            Err(crate::error::HarvestError::PayloadTooLarge {
                kind,
                observed_bytes,
                cap_bytes,
                ..
            }) => {
                use crate::schema::harvest_completion_trigger_fires::dsl as fires_dsl;
                use diesel_async::AsyncConnection as _;

                // Permanent error: payload will never fit regardless of retries.
                // Delete the outbox row so it does not retry forever, and
                // resolve the fires row the same way `admission_blocked`
                // does. Without this, the fires row stays `outcome IS NULL`
                // forever. A restore-verification pass then reads this
                // permanent, correctly-handled rejection as a delivered
                // relay whose target is missing (issue #1401).
                //
                // Both writes commit or roll back TOGETHER (issue #1401).
                // Two separate autocommitted statements left a crash window
                // between them. The outbox row gone but the fires row still
                // `outcome IS NULL` is EXACTLY the shape a restore-verification
                // pass reads as a lost delivery. A rolled-back transaction
                // leaves the outbox row in place, so the next scanner tick
                // retries this same rejection from scratch.
                tracing::error!(
                    target_workflow = %task.target_workflow_name,
                    kind = %kind,
                    observed_bytes,
                    cap_bytes,
                    "[completion_trigger outbox] permanent error: oversized input payload; deleting outbox row"
                );

                // Claim (delete) the outbox row FIRST, and check delivery
                // LAST (issue #1401). Checking first left a window. Another
                // attempt could deliver the target and roll back only its OWN
                // outbox delete, between this check and this delete. This
                // check would never see that. Deleting first closes the
                // window. Once this delete commits, no other attempt can touch
                // the row again. An existence check right after it is the last
                // possible look. It cannot miss a delivery that reached the
                // target first.
                //
                // The claim, the check, and the fires update all run inside
                // ONE open transaction (issue #1401), not as separate steps. A
                // failure at any step rolls back the delete too. The outbox row
                // is restored for the next scan tick to retry. It is not lost
                // for good while `fires.outcome` stays NULL.
                let resolved: Result<bool, crate::error::HarvestError> =
                    Box::pin(conn.transaction(async |tx| {
                        let deleted = diesel::delete(outbox_dsl::harvest_completion_trigger_outbox)
                            .filter(outbox_dsl::id.eq(task.id))
                            .execute(tx)
                            .await
                            .map_err(crate::error::database_error)?;
                        // Zero rows deleted means another attempt already
                        // claimed and resolved this row (issue #1401). Nothing
                        // is left to do.
                        if deleted == 0 {
                            return Ok(false);
                        }

                        let already_delivered = crate::execution::execution_exists_by_key(
                            &mut target_conn,
                            &task.target_workflow_name,
                            &task.target_workflow_id,
                        )
                        .await?
                            // A LIVE check alone is not proof of non-delivery
                            // (issue #1401): retention can remove the row
                            // within seconds of completion. A summary, when
                            // the deployment captures one, outlives that window.
                            || crate::execution::execution_summary_exists_by_key(
                                &mut target_conn,
                                &task.target_workflow_name,
                                &task.target_workflow_id,
                            )
                            .await?;
                        if already_delivered {
                            tracing::debug!(
                                source_exec_id = %task.source_exec_id,
                                trigger_id = %task.trigger_id,
                                "[completion_trigger outbox] target already exists or is \
                                 retained (any state); treating the stale outbox row as \
                                 delivered, not rejected"
                            );
                            return Ok(false);
                        }

                        // Neither check proved delivery here.
                        // Per `execution_summary_exists_by_key`'s own doc
                        // comment, that is still not proof of NON-delivery
                        // when summaries are disabled or expired.
                        // `payload_too_large` is the deliberate choice
                        // anyway. Leaving `outcome` unset instead would make
                        // this fire a candidate lost relay for every future
                        // `backup_verify` run. That is the exact false
                        // positive issue #1401 exists to prevent. This
                        // trades a rare, silent miss (a genuinely delivered
                        // target, retained without a summary) for a loud,
                        // common false alarm. See
                        // `docs/runbooks/backup-restore.md` §4.2(d) for the
                        // same residual, documented once.
                        diesel::update(
                            fires_dsl::harvest_completion_trigger_fires
                                .filter(fires_dsl::source_exec_id.eq(task.source_exec_id))
                                .filter(fires_dsl::trigger_id.eq(task.trigger_id)),
                        )
                        .set(fires_dsl::outcome.eq(Some(OUTCOME_PAYLOAD_TOO_LARGE)))
                        .execute(tx)
                        .await
                        .map_err(crate::error::database_error)?;
                        Ok(true)
                    }))
                    .await;
                match resolved {
                    Ok(false) => {
                        tracing::warn!(
                            source_exec_id = %task.source_exec_id,
                            trigger_id = %task.trigger_id,
                            "[completion_trigger outbox] outbox row already claimed or \
                             already delivered; leaving its fire outcome untouched"
                        );
                    }
                    Err(e) => {
                        tracing::error!(
                            source_exec_id = %task.source_exec_id,
                            trigger_id = %task.trigger_id,
                            error = ?e,
                            "[completion_trigger outbox] failed to resolve the \
                             permanently-rejected fire; backing off this outbox row"
                        );
                        // The whole transaction rolled back on any Err, so
                        // the outbox row is untouched here (issue #1401).
                        // Without this backoff it would retry at full poll
                        // cadence forever, mirroring the generic error arm
                        // below.
                        stamp_outbox_relay_backoff(conn, task.id).await;
                    }
                    Ok(true) => {}
                }
                processed_count += 1;
            }
            Err(e) => {
                tracing::error!(
                    "[completion_trigger outbox] Failed to start workflow execution cross-shard: {:?}",
                    e
                );
                // Issue #1227 Finding 4: any OTHER error reaching here still
                // gets a backoff, not a retry at full poll cadence. Such an
                // error is genuinely unexpected. QuotaExceeded is handled
                // inside relay_gate_checked_start, and PayloadTooLarge is a
                // permanent error handled above. The rationale is the same
                // as for the pool and connection failures above.
                stamp_outbox_relay_backoff(conn, task.id).await;
            }
        }
    }

    Ok(processed_count)
}

/// Build the `next_attempt_at` `SET` clause used by the `QuotaBlocked` arm of
/// [`relay_gate_checked_start`], so a no-DB unit test can assert the
/// generated SQL shape (issue #1392). Mirrors the
/// `queue::workflow_backoff_sql` shape-test precedent.
#[cfg(all(test, feature = "db"))]
fn quota_blocked_backoff_query() -> String {
    use crate::schema::harvest_completion_trigger_outbox::dsl as outbox_dsl;
    use diesel::dsl::sql;
    use diesel::pg::Pg;
    use diesel::sql_types::{Double, Timestamptz};
    use diesel::{ExpressionMethods, NullableExpressionMethods, QueryDsl, debug_query};

    let query = diesel::update(
        outbox_dsl::harvest_completion_trigger_outbox.filter(outbox_dsl::id.eq(Uuid::nil())),
    )
    .set(
        outbox_dsl::next_attempt_at.eq(sql::<Timestamptz>(
            "clock_timestamp() + make_interval(secs => ",
        )
        .bind::<Double, _>(backoff_secs(QUOTA_REDEFER_BACKOFF))
        .sql(")")
        .nullable()),
    );
    debug_query::<Pg, _>(&query).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_project_json_path() {
        let val = json!({
            "a": {
                "b": {
                    "c": 42
                }
            },
            "array": [1, 2, 3]
        });

        assert_eq!(project_json_path(&val, "a.b.c"), json!(42));
        assert_eq!(project_json_path(&val, "a.b"), json!({"c": 42}));
        assert_eq!(project_json_path(&val, "a.x"), Value::Null);
        assert_eq!(project_json_path(&val, ""), val);
    }

    #[test]
    fn terminal_state_terminated_round_trips() {
        // issue #504: `Terminated` is a distinct terminal class from `Cancelled`.
        assert_eq!(TerminalState::Terminated.as_str(), "TERMINATED");
        assert_eq!(
            TerminalState::from_str("TERMINATED"),
            Some(TerminalState::Terminated)
        );
        assert_ne!(TerminalState::Terminated, TerminalState::Cancelled);

        // String round-trip for every variant, including the new one.
        for state in [
            TerminalState::Completed,
            TerminalState::Failed,
            TerminalState::Cancelled,
            TerminalState::TimedOut,
            TerminalState::Terminated,
        ] {
            assert_eq!(TerminalState::from_str(state.as_str()), Some(state));
        }

        // Pre-#504 stored trigger rows hold only the original four values; the
        // additive variant must not change their deserialization.
        let legacy: Vec<TerminalState> =
            serde_json::from_value(json!(["Completed", "Failed", "Cancelled", "TimedOut"]))
                .unwrap();
        assert_eq!(
            legacy,
            vec![
                TerminalState::Completed,
                TerminalState::Failed,
                TerminalState::Cancelled,
                TerminalState::TimedOut,
            ]
        );
        // And the new value is accepted by the same serde path the management API uses.
        let new: Vec<TerminalState> = serde_json::from_value(json!(["Terminated"])).unwrap();
        assert_eq!(new, vec![TerminalState::Terminated]);
    }

    // ── issue #748: Outcome input-mapping envelope ─────────────────────────

    #[test]
    fn outcome_envelope_failed_has_error_and_null_output() {
        let exec_id = crate::types::ExecutionId::new();
        let env = build_outcome_envelope(
            exec_id,
            TerminalState::Failed,
            "order-42",
            "fulfill_order",
            None,
            Some("boom"),
        );
        assert_eq!(env["terminal_state"], json!("FAILED"));
        assert_eq!(env["error"], json!("boom"));
        assert_eq!(env["output"], Value::Null);
        assert_eq!(env["source_exec_id"], json!(exec_id.to_string()));
        assert_eq!(env["source_workflow_id"], json!("order-42"));
        assert_eq!(env["source_workflow_name"], json!("fulfill_order"));
    }

    #[test]
    fn outcome_envelope_completed_has_output_and_null_error() {
        let exec_id = crate::types::ExecutionId::new();
        let output = json!({"shipped": true, "carrier": "acme"});
        let env = build_outcome_envelope(
            exec_id,
            TerminalState::Completed,
            "order-7",
            "fulfill_order",
            Some(output.clone()),
            None,
        );
        assert_eq!(env["terminal_state"], json!("COMPLETED"));
        assert_eq!(env["output"], output);
        assert_eq!(env["error"], Value::Null);
        assert_eq!(env["source_workflow_id"], json!("order-7"));
    }

    #[test]
    fn outcome_envelope_timed_out_and_cancelled_carry_reason() {
        let exec_id = crate::types::ExecutionId::new();
        let timed_out = build_outcome_envelope(
            exec_id,
            TerminalState::TimedOut,
            "wid",
            "wf",
            None,
            Some("deadline exceeded"),
        );
        assert_eq!(timed_out["terminal_state"], json!("TIMED_OUT"));
        assert_eq!(timed_out["error"], json!("deadline exceeded"));
        assert_eq!(timed_out["output"], Value::Null);

        let cancelled = build_outcome_envelope(
            exec_id,
            TerminalState::Cancelled,
            "wid",
            "wf",
            None,
            Some("operator cancel: fraud review"),
        );
        assert_eq!(cancelled["terminal_state"], json!("CANCELLED"));
        assert_eq!(cancelled["error"], json!("operator cancel: fraud review"));
        assert_eq!(cancelled["output"], Value::Null);
    }

    #[test]
    fn outcome_mapping_projection_plucks_field() {
        // Drives the same logic the inline `Outcome { projection }` arm uses:
        // build the envelope, then project a dotted path out of it.
        let exec_id = crate::types::ExecutionId::new();
        let env = build_outcome_envelope(
            exec_id,
            TerminalState::Failed,
            "wid",
            "wf",
            None,
            Some("boom"),
        );
        assert_eq!(project_json_path(&env, "error"), json!("boom"));
        assert_eq!(project_json_path(&env, "terminal_state"), json!("FAILED"));
    }

    #[test]
    fn outcome_mapping_none_yields_full_envelope() {
        let exec_id = crate::types::ExecutionId::new();
        let env = build_outcome_envelope(
            exec_id,
            TerminalState::Failed,
            "wid",
            "wf",
            None,
            Some("boom"),
        );
        // `projection = None` means the whole envelope is the target input.
        let obj = env.as_object().expect("envelope is an object");
        assert_eq!(obj.len(), 6);
        for key in [
            "terminal_state",
            "source_exec_id",
            "source_workflow_id",
            "source_workflow_name",
            "output",
            "error",
        ] {
            assert!(obj.contains_key(key), "envelope missing key {key}");
        }
    }

    #[test]
    fn outcome_mapping_projection_missing_path_yields_null() {
        // Graceful degradation for the `Outcome` variant. A projection path
        // that is not in the envelope resolves to `Null`, never an error. That
        // matches the inline arm's `project_json_path(&envelope, path)`.
        let exec_id = crate::types::ExecutionId::new();
        let env = build_outcome_envelope(
            exec_id,
            TerminalState::Failed,
            "wid",
            "wf",
            None,
            Some("boom"),
        );
        assert_eq!(project_json_path(&env, "nonexistent.path"), Value::Null);
    }

    #[test]
    fn outcome_envelope_terminated_state() {
        // TERMINATED is a valid trigger-firing terminal state (issue #504).
        // AC1 does not name it, but it must produce a coherent envelope: the
        // terminate reason lands in `error`, and output is null.
        let exec_id = crate::types::ExecutionId::new();
        let env = build_outcome_envelope(
            exec_id,
            TerminalState::Terminated,
            "wid",
            "wf",
            None,
            Some("operator terminate: runaway loop"),
        );
        assert_eq!(env["terminal_state"], json!("TERMINATED"));
        assert_eq!(env["error"], json!("operator terminate: runaway loop"));
        assert_eq!(env["output"], Value::Null);
    }

    #[test]
    fn input_mapping_outcome_serde_round_trip() {
        // Adjacently-tagged encoding for the new variant (both projection shapes).
        // `projection = None` skips the field entirely (FIX 2: `#[serde(default,
        // skip_serializing_if = "Option::is_none")]`), matching how the sibling
        // `condition` field is handled — cleaner than a serialized `null`.
        let none = InputMapping::Outcome { projection: None };
        let none_v = serde_json::to_value(&none).unwrap();
        assert_eq!(none_v, json!({"type": "Outcome", "data": {}}));
        assert_eq!(
            serde_json::from_value::<InputMapping>(none_v).unwrap(),
            none
        );
        // Both the omitted-field form and an explicit `null` deserialize back
        // to `None` (`#[serde(default)]`), so a client may omit `projection`.
        assert_eq!(
            serde_json::from_value::<InputMapping>(json!({"type": "Outcome", "data": {}})).unwrap(),
            none
        );
        assert_eq!(
            serde_json::from_value::<InputMapping>(
                json!({"type": "Outcome", "data": {"projection": null}})
            )
            .unwrap(),
            none
        );

        let some = InputMapping::Outcome {
            projection: Some("error".to_string()),
        };
        let some_v = serde_json::to_value(&some).unwrap();
        assert_eq!(
            some_v,
            json!({"type": "Outcome", "data": {"projection": "error"}})
        );
        assert_eq!(
            serde_json::from_value::<InputMapping>(some_v).unwrap(),
            some
        );

        // AC4: existing variants' encoding is unchanged.
        assert_eq!(
            serde_json::to_value(InputMapping::Passthrough).unwrap(),
            json!({"type": "Passthrough"})
        );
        assert_eq!(
            serde_json::to_value(InputMapping::Static(json!(1))).unwrap(),
            json!({"type": "Static", "data": 1})
        );
        assert_eq!(
            serde_json::to_value(InputMapping::Projection("a.b".to_string())).unwrap(),
            json!({"type": "Projection", "data": "a.b"})
        );
    }

    // ── issue #810: TriggerCondition output guards ─────────────────────────

    fn output() -> Value {
        json!({
            "amount": 1500,
            "region": "EU",
            "ratio": 0.5,
            "flags": {"vip": true, "note": null},
            "tags": ["a", "b"],
        })
    }

    #[test]
    fn condition_eq_hit_miss_missing_and_null() {
        let out = output();
        let hit = TriggerCondition::Eq {
            path: "region".into(),
            value: json!("EU"),
        };
        assert!(hit.evaluate(&out));
        let miss = TriggerCondition::Eq {
            path: "region".into(),
            value: json!("US"),
        };
        assert!(!miss.evaluate(&out));
        // Missing path: comparisons never match.
        let missing = TriggerCondition::Eq {
            path: "nope".into(),
            value: json!("EU"),
        };
        assert!(!missing.evaluate(&out));
        // Present-but-null: comparisons never match either — even Eq(null).
        let null_eq = TriggerCondition::Eq {
            path: "flags.note".into(),
            value: Value::Null,
        };
        assert!(!null_eq.evaluate(&out));
        // Deep path + non-scalar equality both work.
        let deep = TriggerCondition::Eq {
            path: "flags.vip".into(),
            value: json!(true),
        };
        assert!(deep.evaluate(&out));
        let arr = TriggerCondition::Eq {
            path: "tags".into(),
            value: json!(["a", "b"]),
        };
        assert!(arr.evaluate(&out));
    }

    #[test]
    fn condition_noteq_requires_present_non_null() {
        let out = output();
        let ne_hit = TriggerCondition::NotEq {
            path: "region".into(),
            value: json!("US"),
        };
        assert!(ne_hit.evaluate(&out));
        let ne_miss = TriggerCondition::NotEq {
            path: "region".into(),
            value: json!("EU"),
        };
        assert!(!ne_miss.evaluate(&out));
        // Missing and explicit-null are both false (use Exists / IsNull instead).
        let ne_missing = TriggerCondition::NotEq {
            path: "nope".into(),
            value: json!("EU"),
        };
        assert!(!ne_missing.evaluate(&out));
        let ne_null = TriggerCondition::NotEq {
            path: "flags.note".into(),
            value: json!("EU"),
        };
        assert!(!ne_null.evaluate(&out));
    }

    #[test]
    fn condition_ordering_operators_numeric_only() {
        let out = output();
        let gt = |v: Value| TriggerCondition::GreaterThan {
            path: "amount".into(),
            value: v,
        };
        assert!(gt(json!(1000)).evaluate(&out));
        assert!(!gt(json!(1500)).evaluate(&out));
        assert!(!gt(json!(2000)).evaluate(&out));
        assert!(
            TriggerCondition::GreaterThanOrEq {
                path: "amount".into(),
                value: json!(1500),
            }
            .evaluate(&out)
        );
        assert!(
            TriggerCondition::LessThan {
                path: "amount".into(),
                value: json!(1501),
            }
            .evaluate(&out)
        );
        assert!(
            !TriggerCondition::LessThan {
                path: "amount".into(),
                value: json!(1500),
            }
            .evaluate(&out)
        );
        assert!(
            TriggerCondition::LessThanOrEq {
                path: "amount".into(),
                value: json!(1500),
            }
            .evaluate(&out)
        );
        // Non-numeric operand or projected value: ordering is numeric-only → false.
        assert!(
            !TriggerCondition::GreaterThan {
                path: "region".into(),
                value: json!("A"),
            }
            .evaluate(&out)
        );
        assert!(!gt(json!("1000")).evaluate(&out));
        // Missing path → false, never a panic.
        assert!(
            !TriggerCondition::GreaterThan {
                path: "absent".into(),
                value: json!(1),
            }
            .evaluate(&out)
        );
    }

    #[test]
    fn condition_numeric_coercion_int_vs_float() {
        let out = output();
        // 1500 (int) == 1500.0 (float) under numeric coercion.
        assert!(
            TriggerCondition::Eq {
                path: "amount".into(),
                value: json!(1500.0),
            }
            .evaluate(&out)
        );
        assert!(
            TriggerCondition::GreaterThan {
                path: "amount".into(),
                value: json!(1499.5),
            }
            .evaluate(&out)
        );
        assert!(
            TriggerCondition::Eq {
                path: "ratio".into(),
                value: json!(0.5),
            }
            .evaluate(&out)
        );
        // In-list numeric coercion: 1500 matches [1500.0].
        assert!(
            TriggerCondition::In {
                path: "amount".into(),
                values: vec![json!(1500.0), json!("x")],
            }
            .evaluate(&out)
        );
        // Number never coerces to a numeric *string*.
        assert!(
            !TriggerCondition::Eq {
                path: "amount".into(),
                value: json!("1500"),
            }
            .evaluate(&out)
        );
    }

    #[test]
    fn condition_large_integers_compare_exactly() {
        // Two distinct integers above 2^53 must never compare equal. The
        // exact-integer fast path bypasses lossy f64 coercion entirely
        // (2^53 = 9007199254740992; +1 is unrepresentable in f64).
        let out = json!({
            "id": 9_007_199_254_740_993_u64,          // 2^53 + 1
            "big": u64::MAX,                          // above i64::MAX
            "neg": -1_i64,
        });
        assert!(
            !TriggerCondition::Eq {
                path: "id".into(),
                value: json!(9_007_199_254_740_992_u64), // 2^53 — distinct
            }
            .evaluate(&out)
        );
        assert!(
            TriggerCondition::Eq {
                path: "id".into(),
                value: json!(9_007_199_254_740_993_u64),
            }
            .evaluate(&out)
        );
        // u64 above i64::MAX: distinct neighbors stay distinct.
        assert!(
            !TriggerCondition::Eq {
                path: "big".into(),
                value: json!(u64::MAX - 1),
            }
            .evaluate(&out)
        );
        assert!(
            TriggerCondition::Eq {
                path: "big".into(),
                value: json!(u64::MAX),
            }
            .evaluate(&out)
        );
        // In-list membership uses the same exact path.
        assert!(
            !TriggerCondition::In {
                path: "id".into(),
                values: vec![json!(9_007_199_254_740_992_u64)],
            }
            .evaluate(&out)
        );
        assert!(
            TriggerCondition::In {
                path: "id".into(),
                values: vec![json!(9_007_199_254_740_993_u64)],
            }
            .evaluate(&out)
        );
        // Ordering on large integers is exact too (f64 would see these as equal).
        assert!(
            TriggerCondition::GreaterThan {
                path: "id".into(),
                value: json!(9_007_199_254_740_992_u64),
            }
            .evaluate(&out)
        );
        assert!(
            TriggerCondition::LessThan {
                path: "big".into(),
                value: json!(u64::MAX),
            }
            .evaluate(&json!({"big": u64::MAX - 1}))
        );
        // Mixed sign: a negative i64 never equals (and always orders below)
        // a u64 above i64::MAX.
        assert!(
            !TriggerCondition::Eq {
                path: "neg".into(),
                value: json!(u64::MAX),
            }
            .evaluate(&out)
        );
        assert!(
            TriggerCondition::LessThan {
                path: "neg".into(),
                value: json!(u64::MAX),
            }
            .evaluate(&out)
        );
        // Mixed int/float still coerces through f64: `1 == 1.0`.
        let small = json!({"n": 1});
        assert!(
            TriggerCondition::Eq {
                path: "n".into(),
                value: json!(1.0),
            }
            .evaluate(&small)
        );
    }

    #[test]
    fn condition_eq_bool_vs_number_is_false() {
        // A bool is not a number: no coercion, strict Value inequality.
        let out = json!({"flag": true});
        assert!(
            !TriggerCondition::Eq {
                path: "flag".into(),
                value: json!(1),
            }
            .evaluate(&out)
        );
        assert!(
            !TriggerCondition::GreaterThan {
                path: "flag".into(),
                value: json!(0),
            }
            .evaluate(&out)
        );
    }

    #[test]
    fn condition_midpath_scalar_traversal_is_missing() {
        // Walking a member path THROUGH a scalar resolves to missing → false
        // for comparisons, false for Exists.
        let out = json!({"amount": 1500});
        assert!(
            !TriggerCondition::Eq {
                path: "amount.sub".into(),
                value: json!(1500),
            }
            .evaluate(&out)
        );
        assert!(
            !TriggerCondition::Exists {
                path: "amount.sub".into(),
            }
            .evaluate(&out)
        );
    }

    #[test]
    fn condition_in_exists_isnull_semantics() {
        let out = output();
        assert!(
            TriggerCondition::In {
                path: "region".into(),
                values: vec![json!("US"), json!("EU")],
            }
            .evaluate(&out)
        );
        assert!(
            !TriggerCondition::In {
                path: "region".into(),
                values: vec![json!("US")],
            }
            .evaluate(&out)
        );
        // Missing path / empty set → false.
        assert!(
            !TriggerCondition::In {
                path: "absent".into(),
                values: vec![json!("EU")],
            }
            .evaluate(&out)
        );
        assert!(
            !TriggerCondition::In {
                path: "region".into(),
                values: vec![],
            }
            .evaluate(&out)
        );
        // Null projected value never matches In — even In([null]).
        assert!(
            !TriggerCondition::In {
                path: "flags.note".into(),
                values: vec![Value::Null],
            }
            .evaluate(&out)
        );

        // Exists: present (including explicit null) → true; missing → false.
        assert!(
            TriggerCondition::Exists {
                path: "region".into(),
            }
            .evaluate(&out)
        );
        assert!(
            TriggerCondition::Exists {
                path: "flags.note".into(),
            }
            .evaluate(&out)
        );
        assert!(
            !TriggerCondition::Exists {
                path: "absent".into(),
            }
            .evaluate(&out)
        );

        // IsNull: present AND explicitly null → true; missing → false; value → false.
        assert!(
            TriggerCondition::IsNull {
                path: "flags.note".into(),
            }
            .evaluate(&out)
        );
        assert!(
            !TriggerCondition::IsNull {
                path: "absent".into(),
            }
            .evaluate(&out)
        );
        assert!(
            !TriggerCondition::IsNull {
                path: "region".into(),
            }
            .evaluate(&out)
        );
    }

    #[test]
    fn condition_combinators_all_any_not() {
        let out = output();
        let eu = TriggerCondition::Eq {
            path: "region".into(),
            value: json!("EU"),
        };
        let big = TriggerCondition::GreaterThan {
            path: "amount".into(),
            value: json!(1000),
        };
        let small = TriggerCondition::LessThan {
            path: "amount".into(),
            value: json!(10),
        };

        assert!(TriggerCondition::All(vec![eu.clone(), big.clone()]).evaluate(&out));
        assert!(!TriggerCondition::All(vec![eu.clone(), small.clone()]).evaluate(&out));
        assert!(TriggerCondition::Any(vec![small.clone(), big.clone()]).evaluate(&out));
        assert!(!TriggerCondition::Any(vec![small.clone()]).evaluate(&out));
        assert!(TriggerCondition::Not(Box::new(small.clone())).evaluate(&out));
        assert!(!TriggerCondition::Not(Box::new(big.clone())).evaluate(&out));
        // Conventional identities: All([]) = true, Any([]) = false.
        assert!(TriggerCondition::All(vec![]).evaluate(&out));
        assert!(!TriggerCondition::Any(vec![]).evaluate(&out));
        // Nesting: Not(Any([All([eu, big]), small])) — inner All matches → false.
        let nested = TriggerCondition::Not(Box::new(TriggerCondition::Any(vec![
            TriggerCondition::All(vec![eu, big]),
            small,
        ])));
        assert!(!nested.evaluate(&out));
        // Not(Exists(missing)) is the sanctioned "field absent" guard and CAN
        // meaningfully fire on failure sources whose output is NULL.
        assert!(
            TriggerCondition::Not(Box::new(TriggerCondition::Exists {
                path: "absent".into(),
            }))
            .evaluate(&out)
        );
    }

    #[test]
    fn condition_evaluate_against_non_object_outputs() {
        // String output: root-path comparisons work, member paths are missing.
        let s = json!("done");
        assert!(
            TriggerCondition::Eq {
                path: String::new(),
                value: json!("done"),
            }
            .evaluate(&s)
        );
        assert!(
            !TriggerCondition::Eq {
                path: "a".into(),
                value: json!("done"),
            }
            .evaluate(&s)
        );
        // Array output: paths never traverse arrays (segment lookup by key only).
        let arr = json!([1, 2, 3]);
        assert!(
            !TriggerCondition::Eq {
                path: "0".into(),
                value: json!(1),
            }
            .evaluate(&arr)
        );
        assert!(
            TriggerCondition::Eq {
                path: String::new(),
                value: json!([1, 2, 3]),
            }
            .evaluate(&arr)
        );
        // NULL source output (e.g. a Failed source): behaves as literal JSON
        // null at the root — every member path is missing, comparisons false.
        let null_out = Value::Null;
        assert!(
            !TriggerCondition::Eq {
                path: "region".into(),
                value: json!("EU"),
            }
            .evaluate(&null_out)
        );
        assert!(
            !TriggerCondition::Exists {
                path: "region".into(),
            }
            .evaluate(&null_out)
        );
        assert!(
            TriggerCondition::IsNull {
                path: String::new()
            }
            .evaluate(&null_out)
        );
    }

    #[test]
    fn condition_serde_round_trip_uses_adjacent_tagging() {
        let cond = TriggerCondition::All(vec![
            TriggerCondition::Eq {
                path: "region".into(),
                value: json!("EU"),
            },
            TriggerCondition::Not(Box::new(TriggerCondition::In {
                path: "tier".into(),
                values: vec![json!("free")],
            })),
        ]);
        let val = serde_json::to_value(&cond).unwrap();
        // Adjacently tagged, mirroring `InputMapping` exactly.
        assert_eq!(val["type"], json!("All"));
        assert_eq!(val["data"][0]["type"], json!("Eq"));
        assert_eq!(val["data"][0]["data"]["path"], json!("region"));
        assert_eq!(val["data"][0]["data"]["value"], json!("EU"));
        assert_eq!(val["data"][1]["type"], json!("Not"));
        let back: TriggerCondition = serde_json::from_value(val).unwrap();
        assert_eq!(back, cond);
    }

    #[test]
    fn condition_unknown_operator_is_a_deserialize_error() {
        // Unknown operator (e.g. a CEL-style "Regex") must be a serde error →
        // 400 at the HTTP registration boundary, never silently dropped.
        let bad = json!({"type": "Regex", "data": {"path": "a", "value": ".*"}});
        assert!(serde_json::from_value::<TriggerCondition>(bad).is_err());
        // Malformed payload for a known operator is rejected too.
        let missing_value = json!({"type": "Eq", "data": {"path": "a"}});
        assert!(serde_json::from_value::<TriggerCondition>(missing_value).is_err());
    }

    fn nested_all(depth: usize) -> TriggerCondition {
        let mut cond = TriggerCondition::Exists { path: "a".into() };
        for _ in 1..depth {
            cond = TriggerCondition::All(vec![cond]);
        }
        cond
    }

    fn nested_not(depth: usize) -> TriggerCondition {
        let mut cond = TriggerCondition::Exists { path: "a".into() };
        for _ in 1..depth {
            cond = TriggerCondition::Not(Box::new(cond));
        }
        cond
    }

    fn wide_all(leaves: usize) -> TriggerCondition {
        TriggerCondition::All(
            (0..leaves)
                .map(|_| TriggerCondition::Exists { path: "a".into() })
                .collect(),
        )
    }

    #[test]
    fn condition_validate_enforces_bounded_caps() {
        // Depth: exactly the cap passes; one more is rejected.
        assert!(nested_all(MAX_CONDITION_DEPTH).validate().is_ok());
        assert!(nested_all(MAX_CONDITION_DEPTH + 1).validate().is_err());
        // The `Not` arm counts toward the depth cap identically.
        assert!(nested_not(MAX_CONDITION_DEPTH).validate().is_ok());
        assert!(nested_not(MAX_CONDITION_DEPTH + 1).validate().is_err());
        // Node count: a combinator + leaves totalling the cap passes; +1 rejected.
        assert!(wide_all(MAX_CONDITION_NODES - 1).validate().is_ok());
        assert!(wide_all(MAX_CONDITION_NODES).validate().is_err());
        // In-list length cap.
        let in_ok = TriggerCondition::In {
            path: "a".into(),
            values: (0..MAX_CONDITION_IN_VALUES).map(|i| json!(i)).collect(),
        };
        assert!(in_ok.validate().is_ok());
        let in_over = TriggerCondition::In {
            path: "a".into(),
            values: (0..=MAX_CONDITION_IN_VALUES).map(|i| json!(i)).collect(),
        };
        assert!(in_over.validate().is_err());
    }

    #[test]
    fn condition_validate_rejects_malformed_paths() {
        for bad in ["a..b", ".a", "a.", "."] {
            let cond = TriggerCondition::Exists { path: bad.into() };
            assert!(cond.validate().is_err(), "path {bad:?} should be rejected");
        }
        // Empty path = the whole output; explicitly allowed.
        assert!(
            TriggerCondition::Exists {
                path: String::new()
            }
            .validate()
            .is_ok()
        );
        // Malformed paths nested inside combinators are caught too.
        let nested = TriggerCondition::Any(vec![TriggerCondition::Not(Box::new(
            TriggerCondition::Eq {
                path: "a..b".into(),
                value: json!(1),
            },
        ))]);
        assert!(nested.validate().is_err());
    }

    #[test]
    fn condition_gate_stored_condition_semantics() {
        let out = output();
        // NULL stored condition = unconditional = byte-identical legacy pass.
        assert_eq!(gate_stored_condition(None, &out), ConditionGate::Pass);
        // Valid + met → Pass.
        let met = serde_json::to_value(TriggerCondition::GreaterThan {
            path: "amount".into(),
            value: json!(1000),
        })
        .unwrap();
        assert_eq!(gate_stored_condition(Some(&met), &out), ConditionGate::Pass);
        // Valid + unmet → Unmet.
        let unmet = serde_json::to_value(TriggerCondition::GreaterThan {
            path: "amount".into(),
            value: json!(2000),
        })
        .unwrap();
        assert_eq!(
            gate_stored_condition(Some(&unmet), &out),
            ConditionGate::Unmet
        );
        // Unparseable stored JSON → Invalid (FAIL CLOSED — never fire).
        let garbage = json!({"type": "Regex", "data": {}});
        assert_eq!(
            gate_stored_condition(Some(&garbage), &out),
            ConditionGate::Invalid
        );
        // Parseable but over the boundedness caps → Invalid (fail closed).
        let over_cap = serde_json::to_value(nested_all(MAX_CONDITION_DEPTH + 1)).unwrap();
        assert_eq!(
            gate_stored_condition(Some(&over_cap), &out),
            ConditionGate::Invalid
        );
        // A stored JSONB `'null'` is Some(&Value::Null). That is JSON null,
        // not SQL NULL, and only direct SQL or external tooling can write it.
        // It is a parse error → Invalid, fail closed, never a legacy-style Pass.
        assert_eq!(
            gate_stored_condition(Some(&Value::Null), &out),
            ConditionGate::Invalid
        );
    }

    #[test]
    fn with_condition_builder_and_legacy_serde_default() {
        let cond = TriggerCondition::Eq {
            path: "region".into(),
            value: json!("EU"),
        };
        let trigger = CompletionTrigger::new("a", "b").with_condition(cond.clone());
        assert_eq!(trigger.condition, Some(cond));
        // Default construction carries no condition.
        assert_eq!(CompletionTrigger::new("a", "b").condition, None);
        // Legacy serialized triggers (no `condition` key) still deserialize.
        let legacy = json!({
            "id": Uuid::new_v4(),
            "source_workflow_name": "a",
            "terminal_states": ["Completed"],
            "target_workflow_name": "b",
            "input_mapping": {"type": "Passthrough"},
            "queue_name": null,
        });
        let parsed: CompletionTrigger = serde_json::from_value(legacy).unwrap();
        assert_eq!(parsed.condition, None);
        // And a condition-less trigger serializes without the key (wire shape
        // unchanged for legacy consumers).
        let val = serde_json::to_value(CompletionTrigger::new("a", "b")).unwrap();
        assert!(val.get("condition").is_none());
    }

    // ── issue #1392: outbox backoff deadlines must use the DB clock ────────
    //
    // Every scanner replica has its own host clock, and those clocks can
    // drift from each other. A backoff stamped on one replica's host clock
    // can already look due to a faster replica. A 5-second cadence then
    // collapses into repeated immediate retries.
    //
    // These tests pin the generated SQL text. Every eligibility check
    // compares against Postgres's own `NOW()`. Every backoff write is
    // computed by Postgres's own `clock_timestamp()`, never a host-sampled
    // `jiff::Timestamp::now()`.

    #[cfg(feature = "db")]
    #[test]
    fn relay_claim_query_checks_backoff_against_the_db_clock() {
        assert!(
            RELAY_CLAIM_QUERY.contains("next_attempt_at <= NOW()"),
            "the claim re-check must compare next_attempt_at against Postgres's \
             own NOW(), not a host-sampled parameter: {RELAY_CLAIM_QUERY}"
        );
        assert_eq!(
            RELAY_CLAIM_QUERY.matches('$').count(),
            1,
            "the query must bind only outbox_id ($1) -- no second, \
             host-computed timestamp parameter: {RELAY_CLAIM_QUERY}"
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn outbox_retry_tier_filters_on_the_db_clock() {
        assert_eq!(
            OUTBOX_RETRY_ELIGIBLE_PREDICATE, "next_attempt_at <= NOW()",
            "the retry-tier batch filter must compare against Postgres's own \
             NOW(), not a host-sampled chrono::Utc::now()"
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn stamp_outbox_relay_backoff_writes_on_the_db_clock() {
        assert!(
            OUTBOX_RELAY_BACKOFF_STAMP_QUERY
                .contains("next_attempt_at = clock_timestamp() + make_interval(secs => $2)"),
            "the relay-failure backoff must be computed by Postgres's own \
             clock_timestamp(), not a host-computed timestamp parameter: \
             {OUTBOX_RELAY_BACKOFF_STAMP_QUERY}"
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn quota_blocked_backoff_writes_on_the_db_clock() {
        let sql = quota_blocked_backoff_query();
        assert!(
            sql.contains("\"next_attempt_at\" = clock_timestamp() + make_interval(secs => $"),
            "a QuotaExceeded outcome must stamp next_attempt_at from \
             Postgres's own clock_timestamp(), not a host-computed \
             chrono::Utc::now(): {sql}"
        );
    }

    /// Issue #2511: the declared values of a target type, with no override.
    #[cfg(feature = "db")]
    fn declared(
        execution_timeout: Option<u64>,
        chain: Option<u64>,
        sla: Option<u64>,
    ) -> TargetDeclared {
        TargetDeclared {
            execution_timeout: execution_timeout.map(std::time::Duration::from_secs),
            chain_execution_timeout: chain.map(std::time::Duration::from_secs),
            sla: sla.map(std::time::Duration::from_secs),
        }
    }

    #[cfg(feature = "db")]
    fn secs(s: i64) -> jiff::SignedDuration {
        jiff::SignedDuration::from_secs(s)
    }

    /// With no override, a target takes its declared values.
    #[cfg(feature = "db")]
    #[test]
    fn a_target_takes_its_declared_run_defaults() {
        let got = resolve_target_run_defaults(
            "wf",
            declared(Some(60), Some(600), Some(30)),
            None,
            Ceilings::default(),
        );
        assert_eq!(got.execution_timeout, Some(secs(60)));
        assert_eq!(got.chain_execution_timeout, Some(secs(600)));
        assert_eq!(got.sla, Some(secs(30)));
    }

    /// An override wins over each declared value (issues #2387, #2406).
    #[cfg(feature = "db")]
    #[test]
    fn a_target_takes_the_run_default_override() {
        let cache = crate::run_defaults::RunDefaultsCache::new();
        cache.write_through(
            "wf",
            crate::run_defaults::RunDefaultFields {
                execution_timeout: Some(std::time::Duration::from_secs(90)),
                sla: Some(std::time::Duration::from_secs(45)),
                chain_execution_timeout: Some(std::time::Duration::from_mins(15)),
                concurrency_limit: None,
                quota: crate::quota::QuotaLimits::default(),
                retry: crate::workflow_retry::RetryLimits::default(),
            },
        );
        let got = resolve_target_run_defaults(
            "wf",
            declared(Some(60), Some(600), Some(30)),
            Some(&cache),
            Ceilings::default(),
        );
        assert_eq!(got.execution_timeout, Some(secs(90)));
        assert_eq!(got.chain_execution_timeout, Some(secs(900)));
        assert_eq!(got.sla, Some(secs(45)));
        let other = resolve_target_run_defaults(
            "other",
            declared(Some(60), Some(600), Some(30)),
            Some(&cache),
            Ceilings::default(),
        );
        assert_eq!(
            other.chain_execution_timeout,
            Some(secs(600)),
            "another type"
        );
    }

    /// A target start takes the concurrency limit override (issue #2407).
    #[cfg(feature = "db")]
    #[test]
    fn a_target_takes_the_concurrency_limit_override() {
        let declared = Some(crate::concurrency::ConcurrencyPolicy::new("input.k", 4));
        let cache = crate::run_defaults::RunDefaultsCache::new();
        cache.write_through(
            "wf",
            crate::run_defaults::RunDefaultFields {
                concurrency_limit: Some(9),
                ..crate::run_defaults::RunDefaultFields::default()
            },
        );
        let got = apply_concurrency_override("wf", declared, Some(&cache)).expect("policy");
        assert_eq!(got.limit, 9);
        assert_eq!(got.key_expr, "input.k");
        assert_eq!(
            apply_concurrency_override("other", declared, Some(&cache)),
            declared
        );
        assert_eq!(apply_concurrency_override("wf", declared, None), declared);
        assert_eq!(apply_concurrency_override("wf", None, Some(&cache)), None);
    }

    /// A deferred start takes the limit of the type when it fires, and a
    /// start that stored no limit keeps none (issue #2407).
    #[cfg(feature = "db")]
    #[test]
    fn a_deferred_start_takes_the_current_limit_when_it_fires() {
        let current = Some(crate::concurrency::ConcurrencyPolicy::new("input.k", 7));
        assert_eq!(current_concurrency_limit(Some(2), current), Some(7));
        assert_eq!(current_concurrency_limit(Some(2), None), Some(2));
        assert_eq!(current_concurrency_limit(None, current), None);
    }

    /// The result carries both fleet ceilings, so the start can cap the
    /// override as every other start path does.
    #[cfg(feature = "db")]
    #[test]
    fn a_target_carries_the_fleet_ceilings() {
        let ceilings = Ceilings {
            execution_timeout: Some(std::time::Duration::from_secs(120)),
            chain_timeout: Some(std::time::Duration::from_mins(20)),
        };
        let got = resolve_target_run_defaults("wf", declared(None, None, None), None, ceilings);
        assert_eq!(got.max_execution_timeout_ceiling, Some(secs(120)));
        assert_eq!(got.max_workflow_chain_timeout_ceiling, Some(secs(1200)));
        assert_eq!(
            got.chain_execution_timeout, None,
            "a ceiling sets no cap here"
        );
    }

    /// A value past the `jiff::SignedDuration` range drops out and never panics.
    #[cfg(feature = "db")]
    #[test]
    fn a_target_drops_a_value_past_the_signed_duration_range() {
        let got = resolve_target_run_defaults(
            "wf",
            TargetDeclared {
                chain_execution_timeout: Some(std::time::Duration::MAX),
                ..TargetDeclared::default()
            },
            None,
            Ceilings::default(),
        );
        assert_eq!(got.chain_execution_timeout, None);
    }
}

#[cfg(test)]
mod plan_tests {
    use super::*;
    use serde_json::json;

    fn view(states: Value, mapping: Value, condition: Option<Value>) -> CompletionTriggerView {
        CompletionTriggerView {
            id: Uuid::from_u128(7),
            source_workflow_name: "source".to_string(),
            terminal_states: states,
            target_workflow_name: "target".to_string(),
            input_mapping: mapping,
            queue_name: None,
            is_static: false,
            created_at: jiff::Timestamp::UNIX_EPOCH,
            updated_at: jiff::Timestamp::UNIX_EPOCH,
            condition,
        }
    }

    fn passthrough() -> Value {
        serde_json::to_value(InputMapping::Passthrough).unwrap()
    }

    fn completed() -> Value {
        json!(["Completed"])
    }

    fn source(exec_id: crate::types::ExecutionId) -> FireSource<'static> {
        FireSource {
            exec_id,
            workflow_id: "order-1",
            workflow_name: "source",
            error: Some("payment declined"),
        }
    }

    fn no_schema() -> Option<Value> {
        None
    }

    #[test]
    fn a_state_mismatch_skips_with_no_row_and_no_metric() {
        let exec = crate::types::ExecutionId::new();
        let plan = plan_trigger_fire(
            &view(completed(), passthrough(), None),
            TerminalState::Failed,
            Some(&json!({"ok": true})),
            &source(exec),
            || panic!("a state mismatch reads no schema"),
        );
        assert_eq!(
            plan,
            FirePlan::Skip {
                reason: FireSkipReason::StateMismatch
            }
        );
    }

    #[test]
    fn stored_states_that_do_not_decode_skip_with_their_own_reason() {
        let exec = crate::types::ExecutionId::new();
        for states in [json!("not a list"), json!(["Completed", "Exploded"])] {
            let plan = plan_trigger_fire(
                &view(states, passthrough(), None),
                TerminalState::Completed,
                None,
                &source(exec),
                no_schema,
            );
            assert_eq!(
                plan,
                FirePlan::Skip {
                    reason: FireSkipReason::TerminalStatesInvalid
                }
            );
        }
    }

    /// A skip for stored states that do not decode records its own reason.
    #[test]
    fn an_invalid_states_skip_records_its_reason() {
        #[derive(Default)]
        struct Skips(std::sync::Mutex<Vec<(String, String)>>);
        impl crate::telemetry::MetricsRecorder for Skips {
            fn record_completion_trigger_skipped(&self, trigger_id: &str, reason: &str) {
                self.0
                    .lock()
                    .unwrap()
                    .push((trigger_id.to_owned(), reason.to_owned()));
            }
        }
        let skips = Skips::default();
        FireSkipReason::TerminalStatesInvalid.record(&skips, "t");
        FireSkipReason::StateMismatch.record(&skips, "t");
        assert_eq!(
            skips.0.into_inner().unwrap(),
            vec![("t".to_owned(), "terminal_states_invalid".to_owned())]
        );
    }

    #[test]
    fn an_invalid_stored_condition_skips_with_no_row() {
        let exec = crate::types::ExecutionId::new();
        let plan = plan_trigger_fire(
            &view(
                completed(),
                passthrough(),
                Some(json!({"type": "NoSuchOperator", "data": {}})),
            ),
            TerminalState::Completed,
            Some(&json!({"ok": true})),
            &source(exec),
            || panic!("an invalid guard reads no schema"),
        );
        assert_eq!(
            plan,
            FirePlan::Skip {
                reason: FireSkipReason::ConditionInvalid
            }
        );
    }

    #[test]
    fn an_unmet_condition_records_a_row() {
        let exec = crate::types::ExecutionId::new();
        let guard = serde_json::to_value(TriggerCondition::Eq {
            path: "ok".to_string(),
            value: json!(true),
        })
        .unwrap();
        let plan = plan_trigger_fire(
            &view(completed(), passthrough(), Some(guard)),
            TerminalState::Completed,
            Some(&json!({"ok": false})),
            &source(exec),
            || panic!("an unmet guard reads no schema"),
        );
        assert_eq!(
            plan,
            FirePlan::Record {
                outcome: OUTCOME_CONDITION_UNMET
            }
        );
    }

    #[test]
    fn a_met_condition_starts_the_target_with_the_passthrough_input() {
        let exec = crate::types::ExecutionId::new();
        let guard = serde_json::to_value(TriggerCondition::Eq {
            path: "ok".to_string(),
            value: json!(true),
        })
        .unwrap();
        let plan = plan_trigger_fire(
            &view(completed(), passthrough(), Some(guard)),
            TerminalState::Completed,
            Some(&json!({"ok": true})),
            &source(exec),
            no_schema,
        );
        assert_eq!(
            plan,
            FirePlan::Start {
                target_workflow_id: format!("completion-trigger-{}-{exec}", Uuid::from_u128(7)),
                input: json!({"ok": true}),
            }
        );
    }

    /// The erasure finds a target by the key of the fire plan. So the two
    /// keys must be one value.
    #[test]
    fn the_fire_plan_uses_the_shared_target_workflow_id() {
        let exec = crate::types::ExecutionId::new();
        let trigger = view(completed(), passthrough(), None);
        let plan = plan_trigger_fire(
            &trigger,
            TerminalState::Completed,
            Some(&json!({"ok": true})),
            &source(exec),
            no_schema,
        );
        let FirePlan::Start {
            target_workflow_id: planned,
            ..
        } = plan
        else {
            panic!("a met trigger starts its target: {plan:?}");
        };
        assert_eq!(planned, target_workflow_id(trigger.id, exec));
    }

    #[test]
    fn a_schema_violation_skips_with_no_row() {
        let exec = crate::types::ExecutionId::new();
        let plan = plan_trigger_fire(
            &view(completed(), passthrough(), None),
            TerminalState::Completed,
            Some(&json!("a string")),
            &source(exec),
            || Some(json!({"type": "object"})),
        );
        assert_eq!(
            plan,
            FirePlan::Skip {
                reason: FireSkipReason::ValidationFailed
            }
        );
    }

    /// A deferred start applies the same rule as the fire plan. No schema
    /// passes each input.
    #[test]
    fn the_target_input_check_passes_with_no_schema_and_refuses_a_violation() {
        let id = Uuid::from_u128(7);
        let schema = json!({"type": "object"});
        assert_eq!(
            check_target_input(id, "t", None, &json!("a string")),
            Ok(())
        );
        assert_eq!(
            check_target_input(id, "t", Some(&schema), &json!({"ok": true})),
            Ok(())
        );
        assert_eq!(
            check_target_input(id, "t", Some(&schema), &json!("a string")),
            Err(FireSkipReason::ValidationFailed)
        );
    }

    #[test]
    fn the_outcome_mapping_of_a_failed_source_carries_the_error_and_no_output() {
        let exec = crate::types::ExecutionId::new();
        let mapping = serde_json::to_value(InputMapping::Outcome { projection: None }).unwrap();
        let plan = plan_trigger_fire(
            &view(json!(["Failed"]), mapping, None),
            TerminalState::Failed,
            Some(&json!({"partial": 1})),
            &source(exec),
            no_schema,
        );
        let FirePlan::Start { input, .. } = plan else {
            panic!("a failed source starts the target: {plan:?}");
        };
        assert_eq!(
            input,
            json!({
                "terminal_state": "FAILED",
                "source_exec_id": exec.to_string(),
                "source_workflow_id": "order-1",
                "source_workflow_name": "source",
                "output": null,
                "error": "payment declined",
            })
        );
    }

    #[test]
    fn the_outcome_projection_plucks_one_field() {
        let exec = crate::types::ExecutionId::new();
        let mapping = serde_json::to_value(InputMapping::Outcome {
            projection: Some("error".to_string()),
        })
        .unwrap();
        let plan = plan_trigger_fire(
            &view(json!(["Failed"]), mapping, None),
            TerminalState::Failed,
            None,
            &source(exec),
            no_schema,
        );
        let FirePlan::Start { input, .. } = plan else {
            panic!("a failed source starts the target: {plan:?}");
        };
        assert_eq!(input, json!("payment declined"));
    }

    #[test]
    fn a_mapping_that_does_not_decode_falls_back_to_passthrough() {
        let exec = crate::types::ExecutionId::new();
        let plan = plan_trigger_fire(
            &view(completed(), json!({"type": "Unknown"}), None),
            TerminalState::Completed,
            Some(&json!({"v": 1})),
            &source(exec),
            no_schema,
        );
        let FirePlan::Start { input, .. } = plan else {
            panic!("the trigger starts its target: {plan:?}");
        };
        assert_eq!(input, json!({"v": 1}));
    }

    #[test]
    fn a_projection_and_a_static_mapping_build_the_input() {
        let exec = crate::types::ExecutionId::new();
        let projection = serde_json::to_value(InputMapping::Projection("a.b".to_string())).unwrap();
        let fixed = serde_json::to_value(InputMapping::Static(json!(5))).unwrap();
        for (mapping, expected) in [(projection, json!(2)), (fixed, json!(5))] {
            let plan = plan_trigger_fire(
                &view(completed(), mapping, None),
                TerminalState::Completed,
                Some(&json!({"a": {"b": 2}})),
                &source(exec),
                no_schema,
            );
            let FirePlan::Start { input, .. } = plan else {
                panic!("the trigger starts its target: {plan:?}");
            };
            assert_eq!(input, expected);
        }
    }

    fn request() -> CompletionTriggerRequest {
        CompletionTriggerRequest {
            source_workflow_name: "source".to_string(),
            target_workflow_name: "target".to_string(),
            ..CompletionTriggerRequest::default()
        }
    }

    #[test]
    fn a_request_takes_the_postgres_defaults() {
        let registration = request().decode(|_| false, |_| true).unwrap();
        assert_eq!(registration.terminal_states, vec![TerminalState::Completed]);
        assert_eq!(registration.input_mapping, InputMapping::Passthrough);
        assert_eq!(registration.condition, None);
        assert_eq!(registration.queue_name, None);
        let id = Uuid::from_u128(3);
        let fixed = CompletionTriggerRequest {
            id: Some(id),
            ..request()
        };
        assert_eq!(fixed.decode(|_| false, |_| true).unwrap().id, id);
    }

    #[test]
    fn a_request_checks_in_the_postgres_order() {
        let bad_condition = || CompletionTriggerRequest {
            condition: Some(json!({"type": "Nope", "data": {}})),
            ..request()
        };
        assert_eq!(
            bad_condition().decode(|name| name == "target", |_| false),
            Err(TriggerRequestError::ReservedTarget("target".to_string()))
        );
        assert_eq!(
            bad_condition().decode(|_| false, |_| false),
            Err(TriggerRequestError::SourceNotRegistered(
                "source".to_string()
            ))
        );
        assert_eq!(
            bad_condition().decode(|_| false, |name| name == "source"),
            Err(TriggerRequestError::TargetNotRegistered(
                "target".to_string()
            ))
        );
        let refused = bad_condition().decode(|_| false, |_| true).unwrap_err();
        assert!(
            matches!(refused, TriggerRequestError::InvalidCondition(_)),
            "{refused:?}"
        );
        assert!(
            refused
                .to_string()
                .starts_with("invalid trigger condition: ")
        );
    }

    #[test]
    fn a_registration_stores_the_postgres_columns() {
        let guard = TriggerCondition::Exists {
            path: "ok".to_string(),
        };
        let registration = CompletionTriggerRequest {
            condition: Some(serde_json::to_value(&guard).unwrap()),
            ..request()
        }
        .decode(|_| false, |_| true)
        .unwrap();
        let columns = registration.columns().unwrap();
        assert_eq!(columns.terminal_states, json!(["Completed"]));
        assert_eq!(columns.input_mapping, json!({"type": "Passthrough"}));
        assert_eq!(
            columns.condition,
            Some(serde_json::to_value(guard).unwrap())
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn the_view_has_the_json_shape_of_the_postgres_row() {
        let row = crate::models::CompletionTriggerDb {
            id: Uuid::from_u128(9),
            source_workflow_name: "source".to_string(),
            terminal_states: json!(["Completed", "Failed"]),
            target_workflow_name: "target".to_string(),
            input_mapping: json!({"type": "Passthrough"}),
            queue_name: Some("q".to_string()),
            is_static: true,
            created_at: "2026-12-21T10:00:00.123456Z".parse().unwrap(),
            updated_at: "2026-12-21T11:00:00Z".parse().unwrap(),
            condition: None,
        };
        let expected = serde_json::to_value(&row).unwrap();
        assert_eq!(
            serde_json::to_value(CompletionTriggerView::from(row)).unwrap(),
            expected
        );
        assert_eq!(expected["created_at"], json!("2026-12-21T10:00:00.123456Z"));
    }
}
