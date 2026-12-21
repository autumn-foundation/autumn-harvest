//! The request, the result, the errors and the history checks of a fork.
//!
//! They send no SQL, so every backend shares them.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::error::HarvestError;
use crate::event::{ForkEffects, WorkflowEvent};
use crate::payload_depth::{MAX_PAYLOAD_DEPTH, drop_without_recursion, nests_past_cap};
use crate::reset_plan::{ResetInvalidPoint, ResetPlan, ResetPoint, ResetSkipReason};
use crate::types::{ExecutionId, ShardId};

/// Error type of an activity that a recorded fork cannot serve.
pub const ERROR_TYPE_FORK_EFFECT_UNAVAILABLE: &str = "ForkEffectUnavailable";

/// Request body of `POST /workflows/{id}/fork`.
///
/// An unknown field is an error, so a typo such as `"effect"` cannot pass
/// silently.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowForkRequest {
    /// Where the fork starts. `None` means event `0` (`WorkflowStarted`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_point: Option<ResetPoint>,
    /// Operator-supplied reason.
    #[serde(default)]
    pub reason: String,
    /// Operator identity for audit.
    #[serde(default)]
    pub operator_id: String,
    /// How the fork resolves an effect. The default is `recorded`.
    #[serde(default)]
    pub effects: ForkEffects,
    /// Workflow id of the fork. `None` derives a new id from the source id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    /// Input of the fork. Needs fork point `0`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    /// Results that replace the results of activities after the fork point.
    /// An override applies in both effects modes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub activity_overrides: Vec<ForkActivityOverride>,
}

impl WorkflowForkRequest {
    /// The request with a default reason and operator for blank ones.
    #[must_use]
    pub fn normalized(mut self) -> Self {
        self.reason = non_empty_or(&self.reason, "workflow fork requested");
        self.operator_id = non_empty_or(&self.operator_id, "unknown");
        // A caller-chosen id stays verbatim, as for a start or a rerun. A
        // blank id is refused later.
        self
    }
}

/// Refuse a request whose input or override output nests past
/// [`MAX_PAYLOAD_DEPTH`].
///
/// A stored payload past the cap makes each later load of the history fail.
/// A recursive walk, such as a schema check or a serializer, overflows the
/// call stack on a very deep value. So each backend calls this function first.
/// The check and the drop of a refused request use no recursion.
///
/// # Errors
///
/// Returns [`WorkflowForkError::InvalidOverride`] for a payload past the cap.
pub fn refuse_deep_payloads(
    mut request: WorkflowForkRequest,
) -> Result<WorkflowForkRequest, WorkflowForkError> {
    let message = if request.input.as_ref().is_some_and(nests_past_cap) {
        Some(format!(
            "the input nests more than {MAX_PAYLOAD_DEPTH} levels"
        ))
    } else {
        request
            .activity_overrides
            .iter()
            .find(|item| nests_past_cap(&item.output))
            .map(|item| {
                format!(
                    "the output of '{}' occurrence {} nests more than {MAX_PAYLOAD_DEPTH} levels",
                    item.activity_name, item.occurrence
                )
            })
    };
    let Some(message) = message else {
        return Ok(request);
    };
    if let Some(input) = request.input.take() {
        drop_without_recursion(input);
    }
    for item in request.activity_overrides.drain(..) {
        drop_without_recursion(item.output);
    }
    Err(WorkflowForkError::InvalidOverride { message })
}

fn non_empty_or(value: &str, fallback: &str) -> String {
    let value = value.trim();
    if value.is_empty() {
        fallback.to_string()
    } else {
        value.to_string()
    }
}

/// One activity result that the caller sets for a fork.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkActivityOverride {
    /// Name of the activity.
    pub activity_name: String,
    /// 1-based count of `ActivityScheduled` events with this name.
    pub occurrence: u32,
    /// The result that the activity returns in the fork.
    pub output: Value,
}

/// Result of a committed fork.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkResult {
    /// The new execution.
    pub new_exec_id: ExecutionId,
    /// Workflow id of the new execution.
    pub workflow_id: String,
    /// The source execution. The fork did not change it.
    pub forked_from_exec_id: ExecutionId,
    /// Last source event copied into the fork.
    pub fork_event_id: i64,
    /// Number of source events copied into the fork.
    pub events_carried_over: usize,
    /// How the fork resolves an effect.
    pub effects: ForkEffects,
}

/// Errors of a fork.
#[derive(Debug, thiserror::Error)]
pub enum WorkflowForkError {
    /// The fork point is not a valid decision boundary.
    #[error(transparent)]
    InvalidPoint(#[from] ResetInvalidPoint),
    /// The source history holds a continue-as-new.
    #[error("continue-as-new histories cannot be forked")]
    ContinueAsNew,
    /// The source payloads were erased (issue #495).
    #[error("workflow execution {exec_id} had its payloads erased, so it cannot be forked")]
    ErasedSource {
        /// The source execution.
        exec_id: ExecutionId,
    },
    /// Recorded mode cannot serve an effect after the fork point.
    #[error(
        "recorded mode cannot serve {kind} at event {event_id}; fork with effects = live to run it"
    )]
    UnservableEffect {
        /// The event type of the effect.
        kind: String,
        /// The source event id of the effect.
        event_id: i64,
    },
    /// The carried history holds a mutex grant.
    #[error(
        "event {event_id} grants durable mutex '{key}'; a fork cannot inherit a mutex, so fork \
         before the grant"
    )]
    CarriedMutex {
        /// The mutex key.
        key: String,
        /// The source event id of the grant.
        event_id: i64,
    },
    /// An input or an activity override is not valid.
    #[error("invalid fork override: {message}")]
    InvalidOverride {
        /// What is wrong.
        message: String,
    },
    /// A row in the fork lineage is marked as a fork, but its source
    /// reference is missing or is not a UUID. Its erasure cannot be ruled
    /// out, so the walk fails closed.
    #[error(
        "the fork lineage of workflow execution {exec_id} has a malformed source reference, \
         so its erasure cannot be ruled out"
    )]
    LineageMalformed {
        /// The fork row whose reference is malformed.
        exec_id: ExecutionId,
    },
    /// The workflow type of the source is not registered on this node. A
    /// fork of it would fail on every worker, so it is refused, as a rerun
    /// is.
    #[error("workflow type '{workflow_name}' is not registered on this node")]
    WorkflowNotRegistered {
        /// The workflow type of the source.
        workflow_name: String,
    },
    /// Another live run holds the workflow id.
    #[error("workflow id '{workflow_id}' is in use by another run")]
    WorkflowIdInUse {
        /// The workflow id.
        workflow_id: String,
    },
    /// A run in the fork lineage no longer exists, or a shard migration sealed
    /// it. Its erasure cannot be ruled out.
    #[error(
        "fork lineage ancestor {exec_id} no longer exists on this shard, so its erasure cannot \
         be ruled out"
    )]
    LineageGap {
        /// The missing ancestor.
        exec_id: ExecutionId,
    },
    /// The fork lineage is deeper than the erased-lineage scan.
    #[error(
        "the fork lineage is deeper than {depth} links, so no erased ancestor can be ruled out"
    )]
    LineageTooDeep {
        /// The scan bound.
        depth: usize,
    },
    /// The fork history reaches a worker history cap (issue #1804). The first
    /// workflow task would dead-letter the fork, so it is refused.
    #[error(
        "the fork would store {observed} history {measure}, which reaches the cap of {cap}; fork \
         at an earlier point or with fewer overrides"
    )]
    HistoryCapReached {
        /// The capped measure: `events` or `bytes`.
        measure: &'static str,
        /// The prospective value of the measure.
        observed: u64,
        /// The cap.
        cap: u64,
    },
    /// The source shard cannot take the fork, or the business key cannot be
    /// checked on every shard.
    #[error("{message}")]
    ShardRefused {
        /// What blocks the fork.
        message: String,
    },
    /// A storage or database error.
    #[error(transparent)]
    Harvest(#[from] HarvestError),
}

/// The marker and the override events that follow the carried prefix.
#[must_use]
pub fn fork_tail(
    source_id: ExecutionId,
    fork_event_id: i64,
    request: &WorkflowForkRequest,
) -> Vec<WorkflowEvent> {
    let marker = WorkflowEvent::WorkflowForked {
        forked_from_exec_id: source_id,
        fork_event_id,
        effects: request.effects,
        reason: request.reason.clone(),
        operator_id: request.operator_id.clone(),
    };
    std::iter::once(marker)
        .chain(request.activity_overrides.iter().map(|o| {
            WorkflowEvent::ForkActivityResultOverridden {
                activity_name: o.activity_name.clone(),
                occurrence: o.occurrence,
                output: o.output.clone(),
            }
        }))
        .collect()
}

/// Refuse a fork history that reaches a worker history cap.
///
/// The worker fails a run when its history count or its stored bytes reach a
/// cap. A fork at the cap could not run one workflow task.
///
/// # Errors
///
/// Returns [`WorkflowForkError::HistoryCapReached`] for the first cap that the
/// history reaches.
pub fn check_history_caps(
    policy: crate::context::WorkflowHistoryPolicy,
    events: u64,
    bytes: u64,
) -> Result<(), WorkflowForkError> {
    let breach = |measure, observed, cap: Option<u64>| {
        cap.filter(|cap| observed >= *cap)
            .map(|cap| WorkflowForkError::HistoryCapReached {
                measure,
                observed,
                cap,
            })
    };
    breach("events", events, policy.event_hard_cap())
        .or_else(|| breach("bytes", bytes, policy.byte_hard_cap()))
        .map_or(Ok(()), Err)
}

/// A new workflow id for a fork, derived from the id of its source.
///
/// The fork row lives on the shard of its source. A later start that reuses
/// the returned id routes by hash. If the id hashed to another shard, that
/// start would miss the fork and make a second active run under the same
/// id. So the suffix is drawn again until the id hashes to the source shard,
/// as for an auto-generated id on a pinned start (issue #697).
///
/// Unpinned placement never picks a drained or reserved shard, so no draw
/// can reach one. The loop then keeps the first id. With `N` shards, a draw
/// succeeds after about `N` tries. The cap is
/// [`crate::shard_rules::mint_cap`], so the loop fails with odds below
/// `e^-64`.
///
/// # Errors
///
/// [`WorkflowForkError::ShardRefused`] when no draw within the cap hashes to
/// the source shard. The fork never keeps an id of another shard.
pub fn derived_workflow_id(
    workflow_name: &str,
    source_id: &str,
    source_shard: ShardId,
    router: Option<&crate::shard::ShardRouter>,
) -> Result<String, WorkflowForkError> {
    let draw = || format!("{source_id}-fork-{}", Uuid::new_v4().simple());
    let mut workflow_id = draw();
    let Some(router) = router.filter(|router| router.accepts_unpinned(source_shard)) else {
        return Ok(workflow_id);
    };
    let target = router.new_workflow_target(source_shard);
    let cap = crate::shard_rules::mint_cap(router);
    let mut attempts = 0u32;
    while !target.is_picked(workflow_name, &workflow_id) {
        attempts += 1;
        if attempts > cap {
            tracing::warn!(
                workflow_name,
                shard = %source_shard,
                "could not derive a fork workflow id on the source shard after {cap} draws"
            );
            return Err(WorkflowForkError::ShardRefused {
                message: format!(
                    "could not derive a fork workflow id on shard {source_shard}; retry the fork"
                ),
            });
        }
        workflow_id = draw();
    }
    Ok(workflow_id)
}

/// The refusal of a caller-chosen fork key that the fan-out could not
/// check on each shard.
///
/// The key routes to `expected`. `shards` names the shards or files that
/// the fan-out could not read. A fork must not risk two runs of one key.
#[must_use]
pub fn unchecked_key_refusal(
    workflow_id: &str,
    expected: ShardId,
    shards: &str,
) -> WorkflowForkError {
    WorkflowForkError::ShardRefused {
        message: format!(
            "workflow id '{workflow_id}' routes to shard {expected}, but these shards \
             could not be checked for a run of the key: {shards}"
        ),
    }
}

/// Refuse an explicit blank workflow id.
///
/// The start and rerun routes refuse an empty id too (issue #1353). The by-id
/// routes cannot address an empty id. A nonblank id is kept verbatim. An
/// omitted id still derives a new one.
///
/// # Errors
///
/// Returns [`WorkflowForkError::InvalidOverride`] for a blank id.
pub fn check_workflow_id(workflow_id: Option<&str>) -> Result<(), WorkflowForkError> {
    if workflow_id.is_some_and(|id| id.trim().is_empty()) {
        return Err(WorkflowForkError::InvalidOverride {
            message: "workflow_id must not be empty; omit it to derive one".to_string(),
        });
    }
    Ok(())
}

/// Map a logical fork point that cannot resolve to a fork error.
#[must_use]
pub fn skip_reason_to_error(reason: ResetSkipReason) -> WorkflowForkError {
    let message = match reason {
        ResetSkipReason::ContinueAsNew => return WorkflowForkError::ContinueAsNew,
        ResetSkipReason::NoMatchingActivity { activity_name } => {
            format!("no ActivityScheduled event found for activity '{activity_name}'")
        }
        ResetSkipReason::EmptyHistory => "execution has no recorded history".to_string(),
        other => format!("the fork point cannot resolve: {other:?}"),
    };
    WorkflowForkError::InvalidPoint(ResetInvalidPoint {
        message,
        reset_to_event_id: -1,
        last_event_id: -1,
        unresolved_side_effects: Vec::new(),
        nearest_valid_before: None,
        nearest_valid_after: None,
    })
}

/// Effects that recorded mode cannot serve, as event type names.
///
/// A `MutexGranted` marks a mutex acquire, which recorded mode fails.
const UNSERVABLE_EVENTS: [&str; 7] = [
    "MutexGranted",
    "LocalActivityScheduled",
    "ChildWorkflowStarted",
    "ChildWorkflowSpawnedDetached",
    "ActivityAwaitingExternal",
    "ExternalSignalRequested",
    "ExternalCancelRequested",
];

/// Check a fork point and the request against the source history.
///
/// # Errors
///
/// Returns [`WorkflowForkError`] when the fork cannot start at `fork_event_id`.
pub fn validate_fork(
    events: &[WorkflowEvent],
    fork_event_id: i64,
    request: &WorkflowForkRequest,
) -> Result<ResetPlan, WorkflowForkError> {
    if events
        .iter()
        .any(|event| matches!(event, WorkflowEvent::WorkflowContinuedAsNew { .. }))
    {
        return Err(WorkflowForkError::ContinueAsNew);
    }
    let plan = crate::reset_plan::validate_reset_point(events, fork_event_id)?;
    let prefix = &events[..plan.events_carried_over];

    // A carried terminal event ends the fork at once on replay.
    if let Some(terminal) = prefix.iter().position(WorkflowEvent::is_terminal_lifecycle) {
        let terminal_id = event_id_of(terminal);
        let nearest_valid_before =
            terminal.checked_sub(1).and_then(
                |before| match crate::reset_plan::validate_reset_point(events, event_id_of(before))
                {
                    Ok(_) => Some(event_id_of(before)),
                    Err(invalid) => invalid.nearest_valid_before,
                },
            );
        return Err(WorkflowForkError::InvalidPoint(ResetInvalidPoint {
            message: format!(
                "event {terminal_id} ends the run; fork at or before event {}",
                terminal_id - 1
            ),
            reset_to_event_id: fork_event_id,
            last_event_id: event_id_of(events.len().saturating_sub(1)),
            unresolved_side_effects: Vec::new(),
            nearest_valid_before,
            nearest_valid_after: None,
        }));
    }

    // No `MutexReleased` event exists, so a carried grant may still be held.
    if let Some((index, key)) = prefix
        .iter()
        .enumerate()
        .find_map(|(index, event)| match event {
            WorkflowEvent::MutexGranted { key, .. } => Some((index, key)),
            _ => None,
        })
    {
        return Err(WorkflowForkError::CarriedMutex {
            key: key.clone(),
            event_id: event_id_of(index),
        });
    }

    // The carried prefix replays against the fork input, so only an empty
    // decision history can take a new input.
    if request.input.is_some() && fork_event_id != 0 {
        return Err(WorkflowForkError::InvalidOverride {
            message: format!("an input override needs fork point 0, not {fork_event_id}"),
        });
    }

    validate_overrides(prefix, &request.activity_overrides)?;

    if request.effects == ForkEffects::Recorded
        && let Some((index, event)) = events
            .iter()
            .enumerate()
            .skip(prefix.len())
            .find(|(_, event)| UNSERVABLE_EVENTS.contains(&event.type_name()))
    {
        return Err(WorkflowForkError::UnservableEffect {
            kind: event.type_name().to_string(),
            event_id: event_id_of(index),
        });
    }
    Ok(plan)
}

/// The most activity overrides that one fork request can set.
///
/// The fork appends one event per override in one insert. The cap keeps that
/// insert below the bind-parameter limit of Postgres.
pub const MAX_ACTIVITY_OVERRIDES: usize = 1_000;

fn validate_overrides(
    prefix: &[WorkflowEvent],
    overrides: &[ForkActivityOverride],
) -> Result<(), WorkflowForkError> {
    if overrides.len() > MAX_ACTIVITY_OVERRIDES {
        return Err(WorkflowForkError::InvalidOverride {
            message: format!(
                "{} activity overrides; the limit is {MAX_ACTIVITY_OVERRIDES}",
                overrides.len()
            ),
        });
    }
    let mut carried = HashMap::<&str, u32>::new();
    for event in prefix {
        if let WorkflowEvent::ActivityScheduled { name, .. } = event {
            *carried.entry(name.as_str()).or_default() += 1;
        }
    }
    let mut seen = HashSet::new();
    for item in overrides {
        let name = item.activity_name.as_str();
        let message = if name.trim().is_empty() {
            Some("activity_name is empty".to_string())
        } else if item.occurrence == 0 {
            Some(format!("occurrence of '{name}' is 1-based, not 0"))
        } else if !seen.insert((name, item.occurrence)) {
            Some(format!(
                "'{name}' occurrence {} is set twice",
                item.occurrence
            ))
        } else if item.occurrence <= carried.get(name).copied().unwrap_or(0) {
            Some(format!(
                "'{name}' occurrence {} is in the carried history; fork before it",
                item.occurrence
            ))
        } else {
            None
        };
        if let Some(message) = message {
            return Err(WorkflowForkError::InvalidOverride { message });
        }
    }
    Ok(())
}

fn event_id_of(index: usize) -> i64 {
    i64::try_from(index).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::fork_plan::test_events::*;
    use crate::types::ActivityExecId;

    /// A value of `depth` nested one-element arrays, built without recursion.
    fn nested_arrays(depth: usize) -> Value {
        let mut value = Value::Null;
        for _ in 0..depth {
            value = Value::Array(vec![value]);
        }
        value
    }

    fn with_output(output: Value) -> WorkflowForkRequest {
        WorkflowForkRequest {
            activity_overrides: vec![ForkActivityOverride {
                activity_name: "charge".to_string(),
                occurrence: 2,
                output,
            }],
            ..WorkflowForkRequest::default()
        }
    }

    #[test]
    fn a_payload_at_the_depth_cap_passes() {
        let request = WorkflowForkRequest {
            input: Some(nested_arrays(MAX_PAYLOAD_DEPTH)),
            ..with_output(nested_arrays(MAX_PAYLOAD_DEPTH))
        };
        let kept = refuse_deep_payloads(request.clone()).unwrap();
        assert_eq!(kept, request, "a request that fits stays as it was");
    }

    #[test]
    fn an_input_past_the_depth_cap_is_refused() {
        let request = WorkflowForkRequest {
            input: Some(nested_arrays(MAX_PAYLOAD_DEPTH + 1)),
            ..WorkflowForkRequest::default()
        };
        let Err(WorkflowForkError::InvalidOverride { message }) = refuse_deep_payloads(request)
        else {
            panic!("a deep input is refused");
        };
        assert!(message.contains("the input nests more than"), "{message}");
    }

    #[test]
    fn an_override_output_past_the_depth_cap_is_refused() {
        let Err(WorkflowForkError::InvalidOverride { message }) =
            refuse_deep_payloads(with_output(nested_arrays(MAX_PAYLOAD_DEPTH + 1)))
        else {
            panic!("a deep override output is refused");
        };
        assert!(message.contains("'charge' occurrence 2"), "{message}");
    }

    // A recursive check or drop overflows the call stack long before this
    // depth. The refusal must check and drop the value without recursion.
    #[test]
    fn a_huge_payload_is_refused_without_recursion() {
        let request = WorkflowForkRequest {
            input: Some(nested_arrays(1_000_000)),
            ..with_output(nested_arrays(1_000_000))
        };
        assert!(matches!(
            refuse_deep_payloads(request),
            Err(WorkflowForkError::InvalidOverride { .. })
        ));
    }

    #[test]
    fn effects_default_to_recorded() {
        assert_eq!(ForkEffects::default(), ForkEffects::Recorded);
        let request: WorkflowForkRequest = serde_json::from_value(json!({})).unwrap();
        assert_eq!(request.effects, ForkEffects::Recorded);
        let live: WorkflowForkRequest =
            serde_json::from_value(json!({ "effects": "live" })).unwrap();
        assert_eq!(live.effects, ForkEffects::Live);
        assert!(
            serde_json::from_value::<WorkflowForkRequest>(json!({ "effects": "LIVE" })).is_err()
        );
    }

    #[test]
    fn an_unknown_request_field_is_refused() {
        assert!(
            serde_json::from_value::<WorkflowForkRequest>(json!({ "effect": "live" })).is_err()
        );
        assert!(
            serde_json::from_value::<ForkActivityOverride>(json!({
                "activity_name": "a", "occurrence": 1, "output": 1, "extra": 1
            }))
            .is_err()
        );
    }

    #[test]
    fn a_fork_point_after_the_terminal_event_is_refused() {
        let (source, _, _) = source();
        let error = validate_fork(&source, 5, &WorkflowForkRequest::default()).unwrap_err();
        assert!(
            matches!(error, WorkflowForkError::InvalidPoint(_)),
            "{error}"
        );
        assert!(validate_fork(&source, 4, &WorkflowForkRequest::default()).is_ok());
        assert!(validate_fork(&source, 0, &WorkflowForkRequest::default()).is_ok());
    }

    #[test]
    fn a_carried_mutex_grant_is_refused() {
        let events = vec![
            started(json!({})),
            WorkflowEvent::MutexGranted {
                key: "acct-1".to_string(),
                lock_seq: 1,
                acquired_at: jiff::Timestamp::now(),
            },
        ];
        let error = validate_fork(&events, 1, &WorkflowForkRequest::default()).unwrap_err();
        assert!(
            matches!(error, WorkflowForkError::CarriedMutex { ref key, event_id: 1 } if key == "acct-1"),
            "{error}"
        );
        // Before the grant, a recorded fork would fail at the acquire. So it
        // is refused at once, and only a live fork may run it.
        let error = validate_fork(&events, 0, &WorkflowForkRequest::default()).unwrap_err();
        assert!(
            matches!(error, WorkflowForkError::UnservableEffect { ref kind, event_id: 1 } if kind == "MutexGranted"),
            "{error}"
        );
        let live = WorkflowForkRequest {
            effects: ForkEffects::Live,
            ..WorkflowForkRequest::default()
        };
        assert!(validate_fork(&events, 0, &live).is_ok());
    }

    #[test]
    fn recorded_mode_refuses_an_effect_it_cannot_serve() {
        let id = ActivityExecId::new();
        let events = vec![
            started(json!({})),
            WorkflowEvent::LocalActivityScheduled {
                activity_id: id,
                name: "lookup".to_string(),
                input: json!({}),
                resolved: true,
                retry_policy: None,
                start_to_close_nanos: None,
            },
            WorkflowEvent::LocalActivityCompleted {
                activity_id: id,
                output: json!({}),
            },
        ];
        let error = validate_fork(&events, 0, &WorkflowForkRequest::default()).unwrap_err();
        assert!(
            matches!(error, WorkflowForkError::UnservableEffect { ref kind, event_id: 1 } if kind == "LocalActivityScheduled"),
            "{error}"
        );
        let live = WorkflowForkRequest {
            effects: ForkEffects::Live,
            ..WorkflowForkRequest::default()
        };
        assert!(validate_fork(&events, 0, &live).is_ok());
        assert!(validate_fork(&events, 2, &WorkflowForkRequest::default()).is_ok());
    }

    #[test]
    fn an_input_override_needs_fork_point_zero() {
        let (source, _, _) = source();
        let request = WorkflowForkRequest {
            input: Some(json!({ "n": 5 })),
            ..WorkflowForkRequest::default()
        };
        assert!(validate_fork(&source, 0, &request).is_ok());
        let error = validate_fork(&source, 2, &request).unwrap_err();
        assert!(
            matches!(error, WorkflowForkError::InvalidOverride { .. }),
            "{error}"
        );
    }

    #[test]
    fn the_override_count_is_bounded() {
        let (source, _, _) = source();
        let many = |count: u32| WorkflowForkRequest {
            activity_overrides: (2..2 + count)
                .map(|occurrence| ForkActivityOverride {
                    activity_name: "charge".to_string(),
                    occurrence,
                    output: json!("stub"),
                })
                .collect(),
            ..WorkflowForkRequest::default()
        };
        let cap = u32::try_from(MAX_ACTIVITY_OVERRIDES).expect("cap");
        assert!(validate_fork(&source, 2, &many(cap)).is_ok());
        assert!(matches!(
            validate_fork(&source, 2, &many(cap + 1)),
            Err(WorkflowForkError::InvalidOverride { .. })
        ));
    }

    #[test]
    fn a_history_at_a_worker_cap_is_refused() {
        let policy = crate::context::WorkflowHistoryPolicy::default()
            .with_event_hard_cap(10)
            .with_byte_hard_cap(100);
        assert!(check_history_caps(policy, 9, 99).is_ok());
        let refused = |events, bytes| match check_history_caps(policy, events, bytes) {
            Err(WorkflowForkError::HistoryCapReached { measure, .. }) => Some(measure),
            _ => None,
        };
        assert_eq!(refused(10, 0), Some("events"));
        assert_eq!(refused(0, 100), Some("bytes"));
        let unlimited = crate::context::WorkflowHistoryPolicy::default()
            .without_event_hard_cap()
            .without_byte_hard_cap();
        assert!(check_history_caps(unlimited, u64::MAX, u64::MAX).is_ok());
    }

    #[test]
    fn an_override_must_target_an_activity_after_the_fork_point() {
        let (source, _, _) = source();
        let at = |occurrence| WorkflowForkRequest {
            activity_overrides: vec![ForkActivityOverride {
                activity_name: "charge".to_string(),
                occurrence,
                output: json!("stub"),
            }],
            ..WorkflowForkRequest::default()
        };
        assert!(validate_fork(&source, 2, &at(2)).is_ok());
        for bad in [0, 1] {
            let error = validate_fork(&source, 2, &at(bad)).unwrap_err();
            assert!(
                matches!(error, WorkflowForkError::InvalidOverride { .. }),
                "{error}"
            );
        }
        let twice = WorkflowForkRequest {
            activity_overrides: [at(2).activity_overrides, at(2).activity_overrides].concat(),
            ..WorkflowForkRequest::default()
        };
        assert!(matches!(
            validate_fork(&source, 2, &twice),
            Err(WorkflowForkError::InvalidOverride { .. })
        ));
    }

    #[test]
    fn a_derived_workflow_id_routes_to_the_source_shard() {
        let shards: Vec<ShardId> = (0..4).map(ShardId::new).collect();
        let router = crate::shard::ShardRouter::new(shards.clone(), shards, ShardId::new(0));
        for shard in 0..4 {
            for _ in 0..8 {
                let id =
                    derived_workflow_id("orders", "order-7", ShardId::new(shard), Some(&router))
                        .expect("a draw lands on the shard");
                assert!(id.starts_with("order-7-fork-"), "{id}");
                assert_eq!(
                    router.pick_for_new_workflow("orders", &id),
                    ShardId::new(shard),
                    "{id}"
                );
            }
        }
        // With no router, the id is derived once, as before.
        let id = derived_workflow_id("orders", "order-7", ShardId::new(0), None)
            .expect("no router needs no draw");
        assert!(id.starts_with("order-7-fork-"), "{id}");
    }

    /// A fixed cap of 10000 draws failed for about half of the forks on a
    /// full slot set. The cap now grows with the shard count.
    #[test]
    fn a_derived_workflow_id_lands_on_a_slot_of_the_full_slot_set() {
        let slots = crate::shard_rules::fleet_slot_shards(crate::shard_rules::FLEET_SLOT_COUNT)
            .expect("the full slot set");
        let router = crate::shard::ShardRouter::new(slots.clone(), slots, ShardId::new(0));
        for slot in [0, 1, 2, 3, 4_097, 8_191, 12_000, 16_383] {
            let target = ShardId::new(slot);
            let id = derived_workflow_id("orders", "order-7", target, Some(&router))
                .expect("a draw lands on the slot");
            assert_eq!(router.pick_for_new_workflow("orders", &id), target, "{id}");
        }
    }

    #[test]
    fn a_padded_workflow_id_is_kept_verbatim() {
        let request = WorkflowForkRequest {
            workflow_id: Some(" customer-1 ".to_string()),
            ..WorkflowForkRequest::default()
        }
        .normalized();
        assert_eq!(request.workflow_id.as_deref(), Some(" customer-1 "));
        assert!(check_workflow_id(request.workflow_id.as_deref()).is_ok());
    }

    #[test]
    fn an_explicit_empty_workflow_id_is_refused() {
        for raw in ["", "  "] {
            let request = WorkflowForkRequest {
                workflow_id: Some(raw.to_string()),
                ..WorkflowForkRequest::default()
            }
            .normalized();
            assert!(matches!(
                check_workflow_id(request.workflow_id.as_deref()),
                Err(WorkflowForkError::InvalidOverride { .. })
            ));
        }
        assert!(check_workflow_id(None).is_ok());
        assert!(check_workflow_id(Some("orders-7")).is_ok());
    }
}
