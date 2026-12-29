//! The source reader of a compensation (issue #3046).
//!
//! A crate test implements the sealed read over a map of runs. So each case
//! of the parent walk, the tombstone check and the forward-call search runs
//! without a database. The Postgres and SQLite readers run in
//! `tests/agent_reversibility.rs` and `tests/agent_reversibility_postgres.rs`.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::PoisonError;

use autumn_harvest::ExecutionId;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::jiff::Timestamp;
use autumn_harvest::types::ActivityExecId;
use serde_json::{Value, json};

use super::kernel::KeyPurpose;
use super::source::{forward_call, read_source};
use super::{
    CALL_AMBIGUOUS, COPIED_TOKEN, CallRef, CompensateRequest, CompensationStatus, FindForward,
    InstalledSource, Inverse, NO_TOKEN, NOT_IN_TREE, SOURCE_UNREADABLE, SourceRead, SourceRun,
    TargetRef, UndoSource, UndoToken, effect_key, holds_tombstone,
};
use crate::model::BoxFuture;
use crate::types::{ToolCallRequest, ToolOutcome};

/// One stored run of [`Runs`], or a read that fails.
#[derive(Debug, Clone)]
enum Stored {
    Run(SourceRun),
    Fails,
}

/// A reader over a fixed map of runs. It keeps each run that it read.
#[derive(Debug, Default)]
struct Runs {
    runs: HashMap<ExecutionId, Stored>,
    read: Mutex<Vec<ExecutionId>>,
}

impl Runs {
    fn with(mut self, exec: ExecutionId, run: SourceRun) -> Self {
        self.runs.insert(exec, Stored::Run(run));
        self
    }

    fn failing(mut self, exec: ExecutionId) -> Self {
        self.runs.insert(exec, Stored::Fails);
        self
    }

    fn read(&self) -> Vec<ExecutionId> {
        self.read
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl SourceRead for Runs {
    fn run(&self, exec: ExecutionId) -> BoxFuture<'_, Result<Option<SourceRun>, String>> {
        self.read
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(exec);
        let answer = match self.runs.get(&exec) {
            None => Ok(None),
            Some(Stored::Run(run)) => Ok(Some(run.clone())),
            Some(Stored::Fails) => Err("the read failed".to_owned()),
        };
        Box::pin(std::future::ready(answer))
    }

    fn runs<'a>(
        &'a self,
        workflow_name: &'a str,
        workflow_id: &'a str,
    ) -> BoxFuture<'a, Result<Vec<ExecutionId>, String>> {
        let mut found: Vec<ExecutionId> = self
            .runs
            .iter()
            .filter_map(|(exec, stored)| match stored {
                Stored::Run(run)
                    if run.workflow_name == workflow_name && run.workflow_id == workflow_id =>
                {
                    Some(*exec)
                }
                _ => None,
            })
            .collect();
        found.sort_by_key(ExecutionId::as_uuid);
        Box::pin(std::future::ready(Ok(found)))
    }
}

impl UndoSource for Runs {}

fn exec() -> ExecutionId {
    ExecutionId::new()
}

/// A run under `parent` with `events`.
fn run(parent: Option<ExecutionId>, events: Vec<WorkflowEvent>) -> SourceRun {
    SourceRun {
        state: "COMPLETED".to_owned(),
        workflow_name: "agent_loop".to_owned(),
        workflow_id: "w".to_owned(),
        parent,
        events,
        copied: false,
    }
}

/// A plain first event. The reader needs no `WorkflowStarted`.
fn started() -> WorkflowEvent {
    WorkflowEvent::SignalReceived {
        signal_name: "start".to_owned(),
        payload: json!({"input": "do it"}),
    }
}

/// A signal whose payload is the erasure tombstone.
fn erased() -> WorkflowEvent {
    WorkflowEvent::SignalReceived {
        signal_name: "s".to_owned(),
        payload: autumn_harvest::erase::erasure_tombstone(),
    }
}

fn forward(run_id: &str, step: u32, call_id: &str) -> ToolCallRequest {
    serde_json::from_value(json!({
        "run_id": run_id,
        "step": step,
        "call": {"id": call_id, "name": "write_x", "arguments": {}},
    }))
    .expect("the forward request decodes")
}

fn token(run_id: &str, step: u32, call_id: &str) -> UndoToken {
    let key = effect_key(KeyPurpose::Forward, run_id, step, call_id);
    UndoToken::new(key, TargetRef::new("x").expect("short"), Inverse::Restore)
}

/// The two events of one activity `name` with `input` and `output`.
fn activity(name: &str, input: Value, output: Value) -> [WorkflowEvent; 2] {
    let activity_id = ActivityExecId::new();
    [
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: name.to_owned(),
            input,
            queue: "default".to_owned(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output,
        },
    ]
}

/// The events of a guarded write of `request` whose outcome holds `token`.
fn effect(request: &ToolCallRequest, token: Option<UndoToken>) -> [WorkflowEvent; 2] {
    let mut outcome = ToolOutcome::ok("written");
    outcome.undo = token.map(Box::new);
    activity(
        "agent_tool_effect",
        serde_json::to_value(request).expect("encodes"),
        serde_json::to_value(outcome).expect("encodes"),
    )
}

/// A history with one guarded write of `c1` at step 1 that holds a token.
fn written(run_id: &str) -> Vec<WorkflowEvent> {
    let mut events = vec![started()];
    events.extend(effect(
        &forward(run_id, 1, "c1"),
        Some(token(run_id, 1, "c1")),
    ));
    events
}

async fn find(
    runs: Runs,
    root: ExecutionId,
    exec: ExecutionId,
) -> Result<(ToolCallRequest, UndoToken), CompensationStatus> {
    let request = CompensateRequest::new(root.to_string(), CallRef::new(exec.to_string(), 1, "c1"));
    InstalledSource(std::sync::Arc::new(runs))
        .find(&request)
        .await
        .map(|found| (found.request, found.token))
}

/// The acceptance row of issue #3046. A tombstone in the run gives
/// `Erased` before any decode. Its tool-call input is erased too, so a
/// decode would give `source_unreadable` instead.
#[tokio::test]
async fn an_erased_source_gives_erased_before_any_decode() {
    let root = exec();
    let mut events = vec![started()];
    events.extend(activity(
        "agent_tool_effect",
        autumn_harvest::erase::erasure_tombstone(),
        autumn_harvest::erase::erasure_tombstone(),
    ));
    assert_eq!(
        forward_call(&events, &CallRef::new(root.to_string(), 1, "c1")),
        Err(CompensationStatus::refused(SOURCE_UNREADABLE)),
        "a decode of the erased input fails"
    );
    let runs = Runs::default().with(root, run(None, events));
    assert_eq!(
        find(runs, root, root).await,
        Err(CompensationStatus::Erased)
    );
}

/// The #3034 row. Erasure reaches only terminal children on the same
/// shard. A child on another shard stays readable after its root or an
/// ancestor is erased, and the walk still gives `Erased`.
#[tokio::test]
async fn an_erased_root_or_ancestor_gives_erased_for_a_readable_child() {
    let (root, middle, child) = (exec(), exec(), exec());
    let readable = || run(Some(middle), written("child"));
    let runs = Runs::default()
        .with(root, run(None, vec![started(), erased()]))
        .with(middle, run(Some(root), vec![started()]))
        .with(child, readable());
    assert_eq!(
        find(runs, root, child).await,
        Err(CompensationStatus::Erased)
    );

    let runs = Runs::default()
        .with(root, run(None, vec![started()]))
        .with(middle, run(Some(root), vec![started(), erased()]))
        .with(child, readable());
    assert_eq!(
        find(runs, root, child).await,
        Err(CompensationStatus::Erased)
    );

    let runs = Runs::default()
        .with(root, run(None, vec![started()]))
        .with(middle, run(Some(root), vec![started()]))
        .with(child, readable());
    let (request, _) = find(runs, root, child).await.expect("a clean chain reads");
    assert_eq!(request.run_id, "child");
}

/// The #3034 row. A ref outside the tree of `root` gives `not_in_tree`,
/// also when the ref does not parse or its parent chain loops.
#[tokio::test]
async fn a_ref_outside_the_tree_is_not_in_tree() {
    let not_in_tree = Err(CompensationStatus::refused(NOT_IN_TREE));
    let (root, other) = (exec(), exec());
    let runs = Runs::default()
        .with(root, run(None, written("root")))
        .with(other, run(None, written("other")));
    assert_eq!(find(runs, root, other).await, not_in_tree);

    let request = CompensateRequest::new(root.to_string(), CallRef::new("not-an-id", 1, "c1"));
    let runs = std::sync::Arc::new(Runs::default().with(root, run(None, written("root"))));
    let found = InstalledSource(runs.clone()).find(&request).await;
    assert_eq!(found.map(|found| (found.request, found.token)), not_in_tree);
    assert!(runs.read().is_empty(), "an unparsed ref reads nothing");

    // Two runs that name each other as parent never reach the root.
    let (a, b) = (exec(), exec());
    let runs = std::sync::Arc::new(
        Runs::default()
            .with(root, run(None, written("root")))
            .with(a, run(Some(b), written("a")))
            .with(b, run(Some(a), written("b"))),
    );
    let request = CompensateRequest::new(root.to_string(), CallRef::new(a.to_string(), 1, "c1"));
    let found = InstalledSource(runs.clone()).find(&request).await;
    assert_eq!(found.map(|found| (found.request, found.token)), not_in_tree);
    assert_eq!(runs.read().len(), super::MAX_SOURCE_CHAIN);
}

/// A missing run and a deleted history give `Expired`. A failed read gives
/// `source_unreadable`. A tombstone found before either one wins.
#[tokio::test]
async fn a_missing_deleted_or_unreadable_source() {
    let (root, child) = (exec(), exec());
    assert_eq!(
        find(Runs::default(), root, root).await,
        Err(CompensationStatus::Expired)
    );
    let deleted = Runs::default().with(root, run(None, Vec::new()));
    assert_eq!(
        find(deleted, root, root).await,
        Err(CompensationStatus::Expired)
    );
    let failing = Runs::default().failing(root);
    assert_eq!(
        find(failing, root, root).await,
        Err(CompensationStatus::refused(SOURCE_UNREADABLE))
    );

    let erased_child = || run(Some(root), vec![started(), erased()]);
    let gone_root = Runs::default().with(child, erased_child());
    assert_eq!(
        find(gone_root, root, child).await,
        Err(CompensationStatus::Erased)
    );
    let failing_root = Runs::default().with(child, erased_child()).failing(root);
    assert_eq!(
        find(failing_root, root, child).await,
        Err(CompensationStatus::Erased)
    );
}

/// The read returns the stored run of `exec`, with its raw state, name,
/// id and parent. Admission reads them (issue #3048).
#[tokio::test]
async fn the_read_returns_the_stored_run_of_the_ref() {
    let (root, child) = (exec(), exec());
    let mut stored = run(Some(root), written("child"));
    stored.state = "CONTINUED_AS_NEW".to_owned();
    let runs = Runs::default()
        .with(root, run(None, vec![started()]))
        .with(child, stored.clone());
    let read = read_source(&runs, &root.to_string(), &child.to_string())
        .await
        .expect("it reads");
    assert_eq!(read.state, stored.state);
    assert_eq!(read.workflow_name, stored.workflow_name);
    assert_eq!(read.workflow_id, stored.workflow_id);
    assert_eq!(read.parent, Some(root));
    assert_eq!(read.events.len(), stored.events.len());
    assert_eq!(runs.read(), [child, root]);
}

/// The search finds the token in an effect result, and in a reconcile
/// result that the `IfPresent` rule kept. A re-run of the call keeps the
/// newest token.
#[test]
fn the_search_finds_the_token_of_the_call() {
    let call = CallRef::new("e", 1, "c1");
    let request = forward("r", 1, "c1");
    let mut events = vec![started()];
    events.extend(effect(&forward("r", 2, "c1"), Some(token("r", 2, "c1"))));
    events.extend(effect(&forward("r", 1, "c2"), Some(token("r", 1, "c2"))));
    events.extend(effect(&request, Some(token("r", 1, "c1"))));
    assert_eq!(
        forward_call(&events, &call),
        Ok((request.clone(), token("r", 1, "c1")))
    );

    // An unknown outcome, then a reconcile that kept the token.
    let mut events = vec![started()];
    events.extend(effect(&request, None));
    let mut kept = ToolOutcome::ok("found");
    kept.undo = Some(Box::new(token("r", 1, "c1")));
    events.extend(activity(
        "agent_tool_reconcile",
        json!({"call": request, "unknown": {}, "newer_field": 1}),
        serde_json::to_value(kept).expect("encodes"),
    ));
    assert_eq!(
        forward_call(&events, &call),
        Ok((request.clone(), token("r", 1, "c1")))
    );

    // A re-run after an authorization keeps the newest token.
    let newer = token("r", 1, "c1").with_valid_until(Timestamp::now());
    let mut events = vec![started()];
    events.extend(effect(&request, Some(token("r", 1, "c1"))));
    events.extend(effect(&request, Some(newer.clone())));
    assert_eq!(forward_call(&events, &call), Ok((request, newer)));
}

/// A call with no token gives `no_token`. Tokens of two runs at one ref
/// give `call_ambiguous`. An undecodable tool-call input or result gives
/// `source_unreadable`.
#[test]
fn the_search_refuses_a_ref_it_cannot_resolve() {
    let call = CallRef::new("e", 1, "c1");
    let mut events = vec![started()];
    events.extend(effect(&forward("r", 1, "c1"), None));
    assert_eq!(
        forward_call(&events, &call),
        Err(CompensationStatus::refused(NO_TOKEN))
    );
    assert_eq!(
        forward_call(&[started()], &call),
        Err(CompensationStatus::refused(NO_TOKEN))
    );

    // An inline delegate can repeat the step and the call id of its parent.
    let mut events = vec![started()];
    events.extend(effect(&forward("r", 1, "c1"), Some(token("r", 1, "c1"))));
    events.extend(effect(
        &forward("r:d1", 1, "c1"),
        Some(token("r:d1", 1, "c1")),
    ));
    assert_eq!(
        forward_call(&events, &call),
        Err(CompensationStatus::refused(CALL_AMBIGUOUS))
    );

    // A payload under a codec that the reader does not hold.
    let sealed = json!({"_harvest_codec": "xor", "data": "AAAA"});
    let mut events = vec![started()];
    events.extend(activity("agent_tool_effect", sealed.clone(), json!({})));
    events.extend(effect(&forward("r", 1, "c1"), Some(token("r", 1, "c1"))));
    assert_eq!(
        forward_call(&events, &call),
        Err(CompensationStatus::refused(SOURCE_UNREADABLE))
    );
    let mut events = vec![started()];
    let request = serde_json::to_value(forward("r", 1, "c1")).expect("encodes");
    events.extend(activity("agent_tool_effect", request, sealed));
    assert_eq!(
        forward_call(&events, &call),
        Err(CompensationStatus::refused(SOURCE_UNREADABLE))
    );
}

/// Each code of the reader fits the result envelope of a compensate, and
/// settles its token. Only a read failure leaves it open.
#[test]
fn each_reader_code_fits_and_settles() {
    for code in [NOT_IN_TREE, NO_TOKEN, CALL_AMBIGUOUS] {
        let status = CompensationStatus::refused(code);
        let wire = serde_json::to_vec(&super::Compensated::new(status.clone())).expect("encodes");
        assert!(wire.len() as u64 <= super::MAX_COMPENSATED_BYTES, "{code}");
        assert!(status.settles(), "{code}");
    }
    assert!(!CompensationStatus::refused(SOURCE_UNREADABLE).settles());
}

#[test]
fn a_nested_tombstone_counts_as_erased() {
    let event = WorkflowEvent::SignalReceived {
        signal_name: "s".into(),
        payload: json!({"a": [{"_harvest_erased": true}]}),
    };
    assert!(holds_tombstone(&event));
    let clean = WorkflowEvent::SignalReceived {
        signal_name: "s".into(),
        payload: json!({"_harvest_erased": false}),
    };
    assert!(!holds_tombstone(&clean));
}

/// Issue #3049. Only the topmost run names a tree, so one compensation run
/// exists per tree. A request whose root is a child run refuses each call
/// with `not_root`, and each token stays open for a request at the true
/// root.
#[tokio::test]
async fn admission_refuses_a_root_that_has_a_parent() {
    let (root, child) = (exec(), exec());
    let runs = Runs::default()
        .with(root, run(None, vec![started()]))
        .with(child, run(Some(root), written(&child.to_string())));
    let call = CallRef::new(child.to_string(), 1, "c1");
    let request = super::AdmitRequest::new(child.to_string(), vec![call.clone()]);
    let admission = super::compensation::admit(&runs, &request, Timestamp::now(), 1 << 20).await;
    let status = CompensationStatus::refused(super::NOT_ROOT);
    assert_eq!(
        admission.refused,
        [super::Settled::new(call, status.clone())]
    );
    assert_eq!(admission.passes, []);
    assert!(!status.settles(), "the token stays open");
}

/// The marker that a fork writes after its copied prefix.
fn forked(effects: autumn_harvest::event::ForkEffects) -> WorkflowEvent {
    WorkflowEvent::WorkflowForked {
        forked_from_exec_id: ExecutionId::new(),
        fork_event_id: 1,
        effects,
        reason: "test".to_owned(),
        operator_id: "ops".to_owned(),
    }
}

/// A reset or fork copy holds the tokens of its source in its copied
/// prefix. The source compensates them, so a copy refuses each one with
/// `copied_token`. A live fork keeps the tokens of its own calls after the
/// marker. A recorded fork ran no effect, and a reset has no marker, so
/// neither keeps any token.
#[tokio::test]
async fn a_copy_refuses_each_token_of_its_source() {
    use autumn_harvest::event::ForkEffects;
    let copy = |events: Vec<WorkflowEvent>| SourceRun {
        copied: true,
        ..run(None, events)
    };
    let refused = Err(CompensationStatus::refused(COPIED_TOKEN));

    let mut fork = written("source");
    fork.push(forked(ForkEffects::Live));
    let root = exec();
    assert_eq!(
        find(Runs::default().with(root, copy(fork)), root, root).await,
        refused
    );

    let reset = written("source");
    let root = exec();
    assert_eq!(
        find(Runs::default().with(root, copy(reset)), root, root).await,
        refused
    );

    let mut live = vec![started(), forked(ForkEffects::Live)];
    live.extend(written("own").into_iter().skip(1));
    let root = exec();
    let found = find(Runs::default().with(root, copy(live)), root, root).await;
    assert!(found.is_ok(), "{found:?}");

    let mut recorded = vec![started(), forked(ForkEffects::Recorded)];
    recorded.extend(written("own").into_iter().skip(1));
    let root = exec();
    assert_eq!(
        find(Runs::default().with(root, copy(recorded)), root, root).await,
        refused
    );
}
