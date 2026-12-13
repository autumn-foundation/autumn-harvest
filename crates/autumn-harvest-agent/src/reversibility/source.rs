//! The source reader of a compensation (issue #3046).
//!
//! Question 12 of `docs/design/DESIGN-2972-3-compensation.md` decides its
//! shape, and section 5.4 holds its rules:
//!
//! - [`UndoSource`] is a sealed trait. Its read sits on a private
//!   supertrait, so no code outside the crate can call or implement it. An
//!   app reader could return a cached copy from before an erasure, or a
//!   made-up principal.
//! - `postgres::Sources` and `sqlite::Sources` implement it. They are the
//!   refine readers, so no query is new. `AgentHarness::undo_source`
//!   installs one in its own slot, apart from `refine_sources`.
//! - The reader walks the parent chain from the run of the call to the root
//!   of the tree. Erasure reaches only terminal children on the same shard,
//!   so a child on another shard can stay readable after its root is erased.
//! - A tombstone in any run of the chain gives `Erased`, before any decode.
//!   An erased payload never reaches a decoder.
//! - A read failure is a recorded status, never an activity error. A retry
//!   would count as an earlier start.
//! - The reader keeps no cache and never writes. So `harvest_events` gains
//!   no rewriter.

use std::sync::Arc;

use autumn_harvest::ExecutionId;
use autumn_harvest::erase::is_erasure_tombstone;
use autumn_harvest::event::{ForkEffects, WorkflowEvent};
use serde::Deserialize;
use serde_json::Value;

use super::compensate::{CompensateRequest, FindForward, Forward, SOURCE_UNREADABLE};
use super::discard::call_copies;
use super::undo::{CompensationStatus, UndoToken};
use super::undo_signal::CallRef;
use crate::model::BoxFuture;
use crate::types::{ToolCallRequest, ToolOutcome};

/// The code of a call ref whose run is not in the tree of the root (issue
/// #3034). A request can never undo a call of another tree.
pub const NOT_IN_TREE: &str = "not_in_tree";

/// The code of a call ref that names no recorded call with a token (issue
/// #3046). Nothing is there to undo.
pub const NO_TOKEN: &str = "no_token";

/// The code of a call ref that names recorded calls of two runs with a token
/// (issue #3046).
///
/// A `CallRef` holds no run id. So an inline delegate can repeat the step
/// and the call id of its parent. The reader then cannot tell which call the
/// ref means, so it refuses both.
pub const CALL_AMBIGUOUS: &str = "call_ambiguous";

/// The code of a token that a reset or a fork copied from its source run.
///
/// The source compensates the token through its own tree. A copy that
/// compensated it too would run the inverse twice, through two serializers
/// that never read each other. So a copy refuses it.
pub const COPIED_TOKEN: &str = "copied_token";

/// The most runs that the parent walk reads (issue #3046). A longer chain
/// reads as outside the tree, so a parent cycle cannot loop.
pub const MAX_SOURCE_CHAIN: usize = 64;

/// The name of the guarded-write activity in a history (issue #3037).
const EFFECT: &str = "agent_tool_effect";

/// The name of the reconcile activity in a history (issue #3023). A token
/// that the `IfPresent` rule kept lives only in its result (issue #3042).
const RECONCILE: &str = "agent_tool_reconcile";

/// The private read of an [`UndoSource`]. No code outside the crate can
/// name it, so no code outside the crate can implement or call it.
mod sealed {
    use autumn_harvest::ExecutionId;
    use autumn_harvest::event::WorkflowEvent;

    use crate::model::BoxFuture;

    /// One stored run, as the reader found it.
    #[derive(Debug, Clone)]
    pub struct SourceRun {
        /// The stored state of the run, such as `COMPLETED`.
        pub state: String,
        /// The workflow name of the run.
        pub workflow_name: String,
        /// The workflow id of the run.
        pub workflow_id: String,
        /// The parent run, for a child run.
        pub parent: Option<ExecutionId>,
        /// The decoded history of the run, oldest first. A deleted history
        /// is empty.
        pub events: Vec<WorkflowEvent>,
        /// The run is a reset or a fork of another run. Its history starts
        /// with a prefix that it copied from its source.
        pub copied: bool,
    }

    /// The read of one stored run.
    pub trait Read: Send + Sync + std::fmt::Debug {
        /// The stored run `exec`, or `None` when no such run exists.
        ///
        /// # Errors
        ///
        /// Returns the text of a failed read or decode.
        fn run(&self, exec: ExecutionId) -> BoxFuture<'_, Result<Option<SourceRun>, String>>;

        /// Each stored run of `workflow_name` under the business id
        /// `workflow_id`, oldest start first (issue #3048). The admission of
        /// a compensation reads the earlier runs of its tree with it.
        ///
        /// # Errors
        ///
        /// Returns the text of a failed read.
        fn runs<'a>(
            &'a self,
            workflow_name: &'a str,
            workflow_id: &'a str,
        ) -> BoxFuture<'a, Result<Vec<ExecutionId>, String>>;
    }
}

pub use sealed::{Read, SourceRun};

/// A reader of the recorded source of an undo token (issue #3046).
///
/// The trait is sealed. Only `postgres::Sources` and `sqlite::Sources`
/// implement it. Install one with `AgentHarness::undo_source`. The
/// `agent_tool_compensate` activity then reads the forward call of each
/// token through it.
pub trait UndoSource: sealed::Read {}

/// The installed [`UndoSource`], as the compensate activity reads it.
#[derive(Debug)]
pub struct Installed(pub Arc<dyn UndoSource>);

impl FindForward for Installed {
    fn source(&self) -> Option<&dyn UndoSource> {
        Some(self.0.as_ref())
    }

    fn find<'a>(
        &'a self,
        request: &'a CompensateRequest,
    ) -> BoxFuture<'a, Result<Forward, CompensationStatus>> {
        Box::pin(async move {
            let run = read_source(self.0.as_ref(), &request.root, &request.call.exec).await?;
            let (forward, token) = own_forward_call(&run, &request.call)?;
            let copies = call_copies(&run.events, &forward, &token);
            Ok(Forward {
                request: forward,
                token,
                copies,
            })
        })
    }
}

/// `true` when any payload of `event` holds an erasure tombstone.
///
/// The compensator and the eval module share this one predicate.
pub fn holds_tombstone(event: &WorkflowEvent) -> bool {
    fn walk(value: &Value) -> bool {
        is_erasure_tombstone(value)
            || match value {
                Value::Array(items) => items.iter().any(walk),
                Value::Object(map) => map.values().any(walk),
                _ => false,
            }
    }
    // An event that does not serialize cannot be checked, so it counts as
    // erased. The check fails closed.
    serde_json::to_value(event).map_or(true, |value| walk(&value))
}

/// Read the run `exec` of the tree of `root` through `source` (issue
/// #3046).
///
/// The checks run in this order:
///
/// 1. The walk reads each run from `exec` up its parent chain until it
///    reaches `root`. A failed read gives [`SOURCE_UNREADABLE`], and a
///    missing run gives `Expired`. A chain that does not reach `root`
///    gives [`NOT_IN_TREE`].
/// 2. A tombstone in any run of the chain gives `Erased`. It wins over a
///    failed read or a missing run later in the chain.
/// 3. An empty history of `exec` gives `Expired`, because retention deleted
///    it.
///
/// No check decodes a payload.
///
/// # Errors
///
/// Returns the status of the first check that fails.
pub async fn read_source(
    source: &(impl Read + ?Sized),
    root: &str,
    exec: &str,
) -> Result<SourceRun, CompensationStatus> {
    let refused = |code: &str| CompensationStatus::refused(code);
    let (Ok(root), Ok(mut at)) = (root.parse::<ExecutionId>(), exec.parse::<ExecutionId>()) else {
        return Err(refused(NOT_IN_TREE));
    };
    let mut chain: Vec<SourceRun> = Vec::new();
    loop {
        let read = source.run(at).await;
        let erased = || {
            chain
                .iter()
                .any(|run| run.events.iter().any(holds_tombstone))
        };
        let run = match read {
            Ok(Some(run)) => run,
            Ok(None) | Err(_) if erased() => return Err(CompensationStatus::Erased),
            Ok(None) => return Err(CompensationStatus::Expired),
            Err(why) => {
                tracing::warn!(exec = %at, reason = %why, "the undo source could not be read");
                return Err(refused(SOURCE_UNREADABLE));
            }
        };
        let parent = run.parent;
        chain.push(run);
        if at == root {
            break;
        }
        match parent {
            Some(parent) if chain.len() < MAX_SOURCE_CHAIN => at = parent,
            _ => return Err(refused(NOT_IN_TREE)),
        }
    }
    if chain
        .iter()
        .any(|run| run.events.iter().any(holds_tombstone))
    {
        return Err(CompensationStatus::Erased);
    }
    let run = chain.swap_remove(0);
    if run.events.is_empty() {
        return Err(CompensationStatus::Expired);
    }
    Ok(run)
}

/// The events that the run `run` recorded itself: each event of a run
/// that is no copy. A copy keeps only what follows its fork marker.
///
/// A reset has no marker, so it keeps nothing. A recorded fork ran no
/// effect, so it keeps nothing either. Nor does a fork whose caller
/// overrode the result of a guarded write or a reconcile, because that
/// result could hold any token.
fn own_events(run: &SourceRun) -> &[WorkflowEvent] {
    if !run.copied {
        return &run.events;
    }
    let marker = run.events.iter().rposition(|event| {
        matches!(event, WorkflowEvent::WorkflowForked { effects, .. } if *effects != ForkEffects::Recorded)
    });
    let Some(marker) = marker else {
        return &[];
    };
    let tail = &run.events[marker + 1..];
    let overridden = tail.iter().any(|event| {
        matches!(
            event,
            WorkflowEvent::ForkActivityResultOverridden { activity_name, .. }
                if activity_name == EFFECT || activity_name == RECONCILE
        )
    });
    // A later recorded marker, such as a recorded fork of a live fork,
    // ends the own events too.
    let recorded = tail
        .iter()
        .any(|event| matches!(event, WorkflowEvent::WorkflowForked { .. }));
    if overridden || recorded { &[] } else { tail }
}

/// [`forward_call`] over the events that `run` recorded itself.
///
/// A token that a reset or a fork copied from its source gives
/// [`COPIED_TOKEN`]. Only the source compensates it.
///
/// # Errors
///
/// The errors of [`forward_call`], and [`COPIED_TOKEN`].
pub fn own_forward_call(
    run: &SourceRun,
    call: &CallRef,
) -> Result<(ToolCallRequest, UndoToken), CompensationStatus> {
    let own = own_events(run);
    match forward_call(own, call) {
        Err(status) if run.copied && own.len() < run.events.len() => {
            match forward_call(&run.events, call) {
                Ok(_) => Err(CompensationStatus::refused(COPIED_TOKEN)),
                Err(_) => Err(status),
            }
        }
        other => other,
    }
}

/// The input of a recorded reconcile, as far as the reader needs it. Any
/// other field is ignored, so a newer field does not hide the call.
#[derive(Deserialize)]
struct ReconcileCall {
    call: ToolCallRequest,
}

/// The recorded forward request of `call` and the token of its recorded
/// outcome, from the decoded history `events` (issue #3046).
///
/// The token comes from an `agent_tool_effect` result, or from an
/// `agent_tool_reconcile` result that the `IfPresent` rule kept. A call that
/// ran more than once, such as a re-run after an authorization, keeps the
/// newest token.
///
/// # Errors
///
/// - An input or a result of those activities that does not decode gives
///   [`SOURCE_UNREADABLE`], such as a payload under another codec.
/// - A call with no recorded token gives [`NO_TOKEN`].
/// - Tokens of two runs with the same step and call id give
///   [`CALL_AMBIGUOUS`].
pub fn forward_call(
    events: &[WorkflowEvent],
    call: &CallRef,
) -> Result<(ToolCallRequest, UndoToken), CompensationStatus> {
    let unreadable = || CompensationStatus::refused(SOURCE_UNREADABLE);
    let mut found: Vec<(ToolCallRequest, UndoToken)> = Vec::new();
    for (at, event) in events.iter().enumerate() {
        let WorkflowEvent::ActivityScheduled {
            activity_id,
            name,
            input,
            ..
        } = event
        else {
            continue;
        };
        let request = match name.as_str() {
            EFFECT => ToolCallRequest::deserialize(input).map_err(|_| unreadable())?,
            RECONCILE => {
                ReconcileCall::deserialize(input)
                    .map_err(|_| unreadable())?
                    .call
            }
            _ => continue,
        };
        if request.step != call.step || request.call.id != call.call_id {
            continue;
        }
        let output = events[at..].iter().find_map(|later| match later {
            WorkflowEvent::ActivityCompleted {
                activity_id: id,
                output,
            } if id == activity_id => Some(output),
            _ => None,
        });
        let Some(output) = output else {
            continue;
        };
        let outcome = ToolOutcome::deserialize(output).map_err(|_| unreadable())?;
        if let Some(token) = outcome.undo {
            found.push((request, *token));
        }
    }
    let Some((request, token)) = found.pop() else {
        return Err(CompensationStatus::refused(NO_TOKEN));
    };
    if found
        .iter()
        .any(|(other, _)| other.run_id != request.run_id)
    {
        return Err(CompensationStatus::refused(CALL_AMBIGUOUS));
    }
    Ok((request, token))
}
