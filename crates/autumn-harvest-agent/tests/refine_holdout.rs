//! The held-out check of `agent_refine` on SQLite (issue #3099).
//!
//! The run scores the base and the chosen overlay on items that the loop
//! never reads. It keeps the overlay for a higher score, or for the same
//! score with a shorter prompt. The Postgres twin is
//! `refine_holdout_postgres.rs`. The design is in
//! `docs/design/DESIGN-3099.md`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod refine_holdout_suite;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_agent::refine::{
    HoldoutVerdict, REFINE_STATUS_ATTR, RefineDecision, RefineInput, RefinePolicy, RefineReport,
    agent_refine_info,
};
use autumn_harvest_agent::sampling::{
    InMemorySamplingPolicyStore, SampleStrategy, SamplingPolicy, SamplingPolicyStore, ScorerRef,
    SweepInput, SweepItem, SweepItems, SweepReport,
};
use autumn_harvest_agent::{
    AgentHarness, AutoAdopt, InMemoryOverlayStore, MeshBudget, OverlayPart, OverlayVersion,
    ProfileOverlayStore, Provenance, RefineStatus, sqlite,
};
use autumn_harvest_sqlite::{ExecutionFilter, ExecutionId, RunState, SqliteRuntime};
use futures::FutureExt as _;
use refine_holdout_suite::{
    BASE, BETTER, CALL_TOKENS, Editor, HELD, Hook, LONGER, Model, SHORTER, WORSE, assert_check,
    exact, harness, held, items, plain, prompt, source_task,
};
use serde_json::json;

const KIND: &str = "support";

/// A runtime, its harness and its overlay store.
struct Fixture {
    _dir: tempfile::TempDir,
    rt: SqliteRuntime,
    harness: AgentHarness,
    store: Arc<InMemoryOverlayStore>,
    policies: Arc<InMemorySamplingPolicyStore>,
    model: Arc<Model>,
    editor: Arc<Editor>,
}

/// A fixture whose editor gives `system` in each stage.
fn fixture(system: &str) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("holdout.db");
    let model = Arc::new(Model::default());
    let editor = Editor::new(system);
    let policies = Arc::new(InMemorySamplingPolicyStore::new());
    let base = harness(KIND, &model, &editor)
        .sampling_policies(Arc::clone(&policies) as Arc<dyn SamplingPolicyStore>);
    let store = Arc::new(InMemoryOverlayStore::new(Arc::new(base.clone())));
    let harness = base
        .refine_sources(Arc::new(sqlite::Sources::open(&db)))
        .overlay_store(Arc::clone(&store) as Arc<dyn ProfileOverlayStore>);
    let mut rt = SqliteRuntime::open(&db).unwrap();
    sqlite::register(&mut rt, Arc::new(harness.clone()));
    Fixture {
        _dir: dir,
        rt,
        harness,
        store,
        policies,
        model,
        editor,
    }
}

impl Fixture {
    async fn drive(&mut self, exec: ExecutionId) -> RunState {
        self.rt.run_until_blocked(exec).await.unwrap()
    }

    /// Finish one `agent_loop` source run.
    async fn source(&mut self) -> ExecutionId {
        let exec = sqlite::start(&mut self.rt, &source_task(KIND)).unwrap();
        let state = self.drive(exec).await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        exec
    }

    /// Start `input`, and drive it to its end or to the gate.
    async fn refine(&mut self, input: &RefineInput) -> (ExecutionId, RunState) {
        let exec = sqlite::start_refine(&mut self.rt, input).unwrap();
        let state = self.drive(exec).await;
        (exec, state)
    }

    /// Run a refine with the held-out items to its end.
    async fn report(&mut self) -> (ExecutionId, RefineReport) {
        let run = self.source().await;
        let (exec, state) = self.refine(&held(KIND, run)).await;
        (exec, report_of(state))
    }
}

/// The active version of the kind.
async fn active(store: &InMemoryOverlayStore) -> Option<OverlayVersion> {
    let active = store.active(KIND).await.unwrap();
    active.map(|stored| stored.version())
}

/// Put and activate the prompt `system` as an operator.
async fn activate(store: &InMemoryOverlayStore, system: &str) -> OverlayVersion {
    let ops = || Provenance::operator("ops");
    let version = store.put(KIND, &prompt(system), ops()).await.unwrap();
    let before = active(store).await;
    store.activate(KIND, version, before, ops()).await.unwrap();
    version
}

/// Replay `events`, the history of `exec`, strictly.
async fn replay(harness: AgentHarness, events: Vec<WorkflowEvent>, exec: ExecutionId) {
    let report = WorkflowReplayer::new()
        .register(vec![agent_refine_info()])
        .with_state(harness)
        .with_execution_id(exec)
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report:?}"
    );
}

fn report_of(state: RunState) -> RefineReport {
    match state {
        RunState::Completed(value) => serde_json::from_value(value).unwrap(),
        other => panic!("expected a completed refine run, got {other:?}"),
    }
}

/// Whether the run waits at the gate.
const fn waits(state: &RunState) -> bool {
    matches!(state, RunState::WaitingSignal(_) | RunState::WaitingTimer)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_better_overlay_reaches_the_gate_with_both_scores() {
    let mut f = fixture(BETTER);
    let run = f.source().await;
    let (exec, state) = f.refine(&held(KIND, run)).await;
    assert!(waits(&state), "the run waits for a person: {state:?}");
    sqlite::decide_refine(&mut f.rt, exec, &RefineDecision::Approve).unwrap();
    let report = report_of(f.drive(exec).await);

    assert_eq!(report.status, RefineStatus::Adopted, "{report:?}");
    assert_check(&report, &HoldoutVerdict::Improved, (None, 2), 4);
    let trial = report.holdout.as_ref().unwrap().trial.unwrap();
    let gate = report.gate.as_ref().expect("a gate");
    assert_eq!(gate.version, trial.version, "the gate reuses the version");
    assert_eq!(active(&f.store).await, Some(trial.version));
    let stored = f.store.list(KIND).await.unwrap();
    assert_eq!(stored.len(), 1, "the check and the gate store one version");
    assert_eq!(stored[0].provenance(), &Provenance::refine(exec));
    let events = f.rt.load_history(exec).unwrap();
    replay(f.harness.clone(), events, exec).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_stages_never_read_a_held_out_item() {
    let mut f = fixture(LONGER);
    f.report().await;
    let read = f.editor.read.lock().unwrap().clone();
    assert_eq!(read.len(), 3, "two proposers and one composer read");
    assert!(read.iter().all(|context| !context.contains(HELD)));
    let prompts = f.model.held_out();
    assert_eq!(prompts.len(), 8, "one draw for each item and side");
    assert!(prompts[..4].iter().all(|text| !text.contains(LONGER)));
    assert!(prompts[4..].iter().all(|text| text.contains(LONGER)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_held_out_draw_runs_no_write_tool() {
    let mut f = fixture(BETTER);
    f.model.pays.store(true, Ordering::SeqCst);
    let run = f.source().await;
    let (_, state) = f.refine(&held(KIND, run).dry_run()).await;
    let report = report_of(state);
    assert_eq!(f.model.paid.load(Ordering::SeqCst), 0, "no draw pays");
    assert_eq!(f.model.held_out().len(), 16, "each draw asks, then answers");
    assert_check(&report, &HoldoutVerdict::Improved, (None, 2), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_overlay_with_no_gain_is_held_back() {
    for (system, accepted) in [(LONGER, 2), (WORSE, 0)] {
        let mut f = fixture(system);
        let (exec, report) = f.report().await;
        assert_eq!(report.status, RefineStatus::HeldBack, "{report:?}");
        assert_check(&report, &HoldoutVerdict::NotImproved, (None, 2), accepted);
        assert_eq!(report.chosen, Some(prompt(system)), "a person can read it");
        assert!(report.gate.is_none(), "no gate opens");
        assert_eq!(active(&f.store).await, None);
        let summary = f.rt.describe(exec).unwrap().summary;
        let status = summary
            .search_attributes
            .value()
            .and_then(|attrs| attrs.get(REFINE_STATUS_ATTR).cloned());
        assert_eq!(status, Some(json!("held_back")));
        let events = f.rt.load_history(exec).unwrap();
        replay(f.harness.clone(), events, exec).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_equal_score_keeps_a_shorter_prompt() {
    let mut f = fixture(SHORTER);
    let run = f.source().await;
    let (_, state) = f.refine(&held(KIND, run).dry_run()).await;
    let report = report_of(state);
    assert_eq!(report.status, RefineStatus::Chosen, "{report:?}");
    assert_check(&report, &HoldoutVerdict::Shorter, (None, 2), 2);
    let trial = report.holdout.unwrap().trial.unwrap();
    assert!(trial.prompt_bytes < trial.base_prompt_bytes);
    assert_eq!(active(&f.store).await, None, "a dry run activates nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_base_is_the_version_that_was_active_at_the_start() {
    let mut f = fixture(LONGER);
    let better = activate(&f.store, BETTER).await;
    let (_, report) = f.report().await;
    assert_eq!(report.status, RefineStatus::HeldBack, "{report:?}");
    assert_check(&report, &HoldoutVerdict::NotImproved, (Some(better), 4), 2);
    assert_eq!(active(&f.store).await, Some(better), "the pointer stays");
}

#[tokio::test(flavor = "multi_thread")]
async fn auto_adoption_still_fires_after_the_check() {
    let mut f = fixture(BETTER);
    let policy = RefinePolicy {
        auto_adopt: AutoAdopt {
            parts: std::iter::once(OverlayPart::System).collect(),
            ..AutoAdopt::default()
        },
        ..RefinePolicy::default()
    };
    f.store
        .set_policy(KIND, &policy, None, Provenance::operator("ops"))
        .await
        .unwrap();
    let (exec, report) = f.report().await;
    assert_eq!(report.status, RefineStatus::AutoAdopted, "{report:?}");
    let active = f.store.active(KIND).await.unwrap().expect("a live version");
    assert_eq!(active.provenance(), &Provenance::auto(exec));
    assert_eq!(active.overlay(), &prompt(BETTER));
    let events = f.rt.load_history(exec).unwrap();
    replay(f.harness.clone(), events, exec).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_provider_outage_is_no_score() {
    let mut f = fixture(SHORTER);
    f.model.down.store(true, Ordering::SeqCst);
    let (exec, report) = f.report().await;
    assert_eq!(report.status, RefineStatus::HeldBack, "{report:?}");
    let check = report.holdout.expect("a check");
    assert!(
        matches!(check.verdict, HoldoutVerdict::Incomplete { .. }),
        "{check:?}"
    );
    assert!(check.base.is_some() && check.trial.is_some());
    let events = f.rt.load_history(exec).unwrap();
    replay(f.harness.clone(), events, exec).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_policy_change_between_the_sweeps_is_no_comparison() {
    let mut f = fixture(BETTER);
    let policies = Arc::clone(&f.policies);
    *f.model.between.lock().unwrap() = Some(Hook(Box::new(move || {
        policies
            .set(KIND, &SamplingPolicy::default(), "ops@example.com")
            .now_or_never()
            .unwrap()
            .unwrap();
    })));
    let (_, report) = f.report().await;
    assert_eq!(report.status, RefineStatus::HeldBack, "{report:?}");
    let check = report.holdout.unwrap();
    let HoldoutVerdict::Incomplete { reason } = &check.verdict else {
        panic!("{check:?}");
    };
    assert!(reason.contains("policy changed"), "{reason}");
    assert_eq!(check.base.unwrap().revision, 0);
    assert_eq!(check.candidate.unwrap().revision, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_check_spends_the_budget_of_the_run() {
    let mut f = fixture(BETTER);
    let run = f.source().await;
    let (_, state) = f.refine(&plain(KIND, run).dry_run()).await;
    let loop_tokens = report_of(state).ledger.tokens;

    // The cap leaves room for the base sweep and half of the other one.
    let cap = loop_tokens + CALL_TOKENS * 6;
    let budget = MeshBudget::daily("refine").max_tokens(cap);
    let (exec, state) = f.refine(&held(KIND, run).budget(budget)).await;
    let report = report_of(state);
    assert_eq!(report.status, RefineStatus::BudgetExhausted, "{report:?}");
    assert_eq!(report.chosen, None);
    let check = report.holdout.expect("a check");
    assert_eq!(check.verdict, HoldoutVerdict::BudgetExhausted);
    assert_eq!(check.base.expect("the base sweep ran").accepted, 2);
    assert!(report.ledger.tokens <= cap, "{:?}", report.ledger);
    assert_eq!(active(&f.store).await, None);
    let events = f.rt.load_history(exec).unwrap();
    replay(f.harness.clone(), events, exec).await;

    // A cap with room for both sweeps gives the verdict.
    let budget = MeshBudget::daily("refine").max_tokens(loop_tokens + CALL_TOKENS * 8 + 1);
    let (_, state) = f.refine(&held(KIND, run).budget(budget).dry_run()).await;
    let report = report_of(state);
    assert_eq!(report.status, RefineStatus::Chosen, "{report:?}");
    assert_eq!(report.ledger.tokens, loop_tokens + CALL_TOKENS * 8);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_held_out_set_fails_before_any_model_call() {
    let missing = ScorerRef::deterministic("missing").unwrap();
    let judge = ScorerRef::judge("judge", "m").unwrap();
    for (list, scorer, want) in [
        (Vec::new(), exact(), "no item"),
        (items(), missing, "no scorer missing"),
        (items(), judge, "judge"),
    ] {
        let mut f = fixture(BETTER);
        let run = f.source().await;
        let before = f.model.calls();
        let input = plain(KIND, run).holdout(SweepItems::inline(list), scorer);
        let (_, state) = f.refine(&input).await;
        match state {
            RunState::Failed(error) => {
                assert!(error.contains("held-out"), "{error}");
                assert!(error.contains(want), "{want}: {error}");
            }
            other => panic!("{want}: expected a refusal, got {other:?}"),
        }
        assert_eq!(f.model.calls(), before, "{want}");
        assert!(f.editor.read.lock().unwrap().is_empty(), "{want}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_with_no_held_out_set_has_no_check() {
    let mut f = fixture(LONGER);
    let run = f.source().await;
    let input = plain(KIND, run);
    assert!(
        serde_json::to_value(&input)
            .unwrap()
            .get("holdout")
            .is_none()
    );
    let (exec, state) = f.refine(&input).await;
    assert!(waits(&state), "the loop alone decides: {state:?}");
    sqlite::decide_refine(&mut f.rt, exec, &RefineDecision::Approve).unwrap();
    let report = report_of(f.drive(exec).await);
    assert_eq!(report.status, RefineStatus::Adopted);
    assert!(report.holdout.is_none());
    assert_eq!(f.model.held_out(), Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sweep_draw_is_a_refine_source() {
    let mut f = fixture(BETTER);
    let sweep = SweepInput::new(
        KIND,
        SweepItems::inline(vec![SweepItem::new("Check the refund.").expected("done")]),
        SampleStrategy::single(),
        exact(),
    );
    let exec = sqlite::start_sweep(&mut f.rt, &sweep).unwrap();
    let state = f.drive(exec).await;
    let RunState::Completed(value) = state else {
        panic!("expected a completed sweep, got {state:?}");
    };
    let table: SweepReport = serde_json::from_value(value).unwrap();
    assert_eq!(table.totals.accepted, 1);
    let draws =
        f.rt.list_executions(&ExecutionFilter::new().workflow_name("agent_loop"))
            .unwrap()
            .executions;
    assert_eq!(draws.len(), 1);
    let draw: ExecutionId = draws[0].exec_id.value().unwrap().parse().unwrap();
    let (_, state) = f.refine(&held(KIND, draw).dry_run()).await;
    let report = report_of(state);
    assert_eq!(report.status, RefineStatus::Chosen, "{report:?}");
    assert_eq!(report.source_runs, [draw]);
    assert_check(&report, &HoldoutVerdict::Improved, (None, 2), 4);
    assert!(BETTER.starts_with(BASE));
}
