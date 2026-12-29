//! The `#[dag]` scenarios. Each DAG feature has one, and one scenario can
//! cover several features.
//!
//! A DAG lowers to a shadow workflow, so each scenario runs it as a workflow
//! on both backends. `runner::check` compares the histories and replays each
//! one on the core `WorkflowReplayer`.
//!
//! [`features_of`] reads the built graph of a scenario. It destructures each
//! `DagTask` with no `..`, and it matches each enum with no wildcard arm. A
//! new DAG feature is therefore a compile error here. The guard in
//! `coverage.rs` then needs a scenario for it.
//!
//! Each level has at most one activity that can fail. Postgres finishes the
//! activities of one level in any order. Rule N5 sorts only completions, so
//! a failure beside a completion could change the history.

// The `#[activity]` macro reads its inputs, so an unused input is a used
// underscore binding. Most activity bodies do not await, and each one
// returns a `Result`, as the macro requires.
#![allow(
    clippy::used_underscore_binding,
    clippy::unused_async,
    clippy::unnecessary_wraps
)]

use std::collections::BTreeSet;
use std::time::Duration;

use autumn_harvest::dag::{DagInputBinding, DagSignalGate};
use autumn_harvest::prelude::*;
use autumn_harvest::{ActivityInfo, DagInfo, WorkflowInfo};
use serde_json::{Value, json};

use crate::corpus::exact;
use crate::scenario::Scenario;

/// The second queue of the Postgres worker. A node routed here must run.
pub const DAG_QUEUE: &str = "dag-lane";

/// Make the feature enum and the list of every variant from one list.
macro_rules! dag_features {
    ($($feature:ident),* $(,)?) => {
        /// Each feature of a `#[dag]` graph.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        pub enum DagFeature {
            $($feature),*
        }

        /// Every [`DagFeature`].
        pub const ALL_DAG_FEATURES: &[DagFeature] = &[$(DagFeature::$feature),*];
    };
}

dag_features! {
    Upstream,
    InputSingle,
    InputMerged,
    InputTemplate,
    MapFailFast,
    MapCollectAll,
    TriggerAllSuccess,
    TriggerAllDone,
    TriggerOneSuccess,
    TriggerOneFailed,
    TriggerAllFailed,
    TriggerManual,
    Condition,
    SignalGate,
    GateTimeoutContinue,
    GateTimeoutFailRun,
    Compensation,
    TaskRetry,
    TaskStartToClose,
    TaskQueue,
}

/// The features that the graph of `dag` uses.
pub fn features_of(dag: &DagInfo) -> BTreeSet<DagFeature> {
    let definition = dag
        .build_definition()
        .unwrap_or_else(|e| panic!("DAG `{}` does not build: {e}", dag.name));
    let mut out = BTreeSet::new();
    for task in definition.tasks() {
        let DagTask {
            activity_name: _,
            upstreams,
            trigger_rule,
            retry_policy,
            start_to_close,
            queue,
            map_upstream,
            map_failure_policy,
            condition,
            signal,
            input_from,
            compensate,
        } = task;
        if !upstreams.is_empty() {
            out.insert(DagFeature::Upstream);
            out.insert(match trigger_rule {
                TriggerRule::AllSuccess => DagFeature::TriggerAllSuccess,
                TriggerRule::AllDone => DagFeature::TriggerAllDone,
                TriggerRule::OneSuccess => DagFeature::TriggerOneSuccess,
                TriggerRule::OneFailed => DagFeature::TriggerOneFailed,
                TriggerRule::AllFailed => DagFeature::TriggerAllFailed,
                TriggerRule::Manual => DagFeature::TriggerManual,
            });
        }
        if retry_policy.is_some() {
            out.insert(DagFeature::TaskRetry);
        }
        if start_to_close.is_some() {
            out.insert(DagFeature::TaskStartToClose);
        }
        if queue.as_deref().is_some_and(|q| q != "default") {
            out.insert(DagFeature::TaskQueue);
        }
        if map_upstream.is_some() {
            out.insert(match map_failure_policy {
                MapFailurePolicy::FailFast => DagFeature::MapFailFast,
                MapFailurePolicy::CollectAll => DagFeature::MapCollectAll,
            });
        }
        if condition.is_some() {
            out.insert(DagFeature::Condition);
        }
        if let Some(DagSignalGate {
            signal_name: _,
            timeout,
            on_timeout,
        }) = signal
        {
            out.insert(match (timeout, on_timeout) {
                (None, _) => DagFeature::SignalGate,
                (Some(_), GateTimeoutAction::Continue) => DagFeature::GateTimeoutContinue,
                (Some(_), GateTimeoutAction::FailRun) => DagFeature::GateTimeoutFailRun,
            });
        }
        match input_from {
            Some(DagInputBinding::Single(_)) => {
                out.insert(DagFeature::InputSingle);
            }
            Some(DagInputBinding::Merged(_)) => {
                out.insert(DagFeature::InputMerged);
            }
            Some(DagInputBinding::Template(_)) => {
                out.insert(DagFeature::InputTemplate);
            }
            None => {}
        }
        if compensate.is_some() {
            out.insert(DagFeature::Compensation);
        }
    }
    out
}

// ── Activities ───────────────────────────────────────────────────────────────

/// Returns a list of three numbers.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_numbers(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!([1, 2, 3]))
}

/// Returns a list with one negative number.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_negative(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!([-1]))
}

/// Sums a list of numbers.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_sum(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    let total: i64 = input
        .as_array()
        .ok_or("expected a list")?
        .iter()
        .filter_map(Value::as_i64)
        .sum();
    Ok(json!(total))
}

/// Squares one number. A negative number fails.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_square(_ctx: &ActivityContext, item: i64) -> Result<i64, String> {
    if item < 0 {
        return Err(format!("negative item {item}"));
    }
    Ok(item * item)
}

/// Collects the outcomes of a mapped node.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_collect(_ctx: &ActivityContext, items: Value) -> Result<Value, String> {
    Ok(json!({ "collected": items }))
}

/// Echoes its input.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_echo(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(json!({ "echo": input }))
}

/// Succeeds with a fixed value.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_ok(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("ok"))
}

/// Fails on every attempt.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_boom(_ctx: &ActivityContext) -> Result<Value, String> {
    Err("boom".to_owned())
}

/// Returns a low fraud score.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_score(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!({ "fraud_score": 0.2 }))
}

/// Reserves a resource. Its compensation releases it.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_reserve(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!("reserved"))
}

/// Releases what `dag_reserve` took. It receives the compensation envelope.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_release(_ctx: &ActivityContext, envelope: Value) -> Result<Value, String> {
    Ok(json!({ "released": envelope["output"] }))
}

/// Fails its first attempt, then succeeds. The node retry policy gives it
/// a second attempt.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_flaky(ctx: &ActivityContext) -> Result<Value, String> {
    let attempt = ctx.info().attempt;
    if attempt < 2 {
        return Err(format!("attempt {attempt} fails"));
    }
    Ok(json!({ "attempt": attempt }))
}

/// Sleeps longer than the start-to-close bound of its node.
#[activity(retry = RetryPolicy::fixed(1, Duration::ZERO))]
pub async fn dag_slow(_ctx: &ActivityContext) -> Result<Value, String> {
    tokio::time::sleep(SLOW_BODY).await;
    Ok(json!("late"))
}

/// The time that `dag_slow` sleeps. It is longer than [`SLOW_BOUND`].
const SLOW_BODY: Duration = Duration::from_secs(3);

/// The start-to-close bound of the `dag_slow` node.
const SLOW_BOUND: Duration = Duration::from_secs(1);

/// Every activity of the DAG scenarios.
pub fn activities() -> Vec<ActivityInfo> {
    vec![
        dag_numbers_info(),
        dag_negative_info(),
        dag_sum_info(),
        dag_square_info(),
        dag_collect_info(),
        dag_echo_info(),
        dag_ok_info(),
        dag_boom_info(),
        dag_score_info(),
        dag_reserve_info(),
        dag_release_info(),
        dag_flaky_info(),
        dag_slow_info(),
    ]
}

// ── DAGs and their scenarios ─────────────────────────────────────────────────

/// The shadow workflow of `dag`.
fn shadow(dag: &DagInfo) -> WorkflowInfo {
    dag.as_workflow_info()
        .unwrap_or_else(|| panic!("DAG `{}` has no workflow handler", dag.name))
}

/// A scenario that runs `dag` with a null input.
fn dag_scenario(
    name: &'static str,
    dag: fn() -> DagInfo,
    workflows: fn() -> Vec<WorkflowInfo>,
) -> Scenario {
    Scenario::new(name, dag().name, workflows, &[])
        .input(Value::Null)
        .activities(activities)
        .dag(dag)
}

/// `numbers → sum`, bound by `input_from`.
#[dag]
fn conf_bind_one(dag: &mut DagBuilder) {
    let numbers = dag.activity(dag_numbers);
    let _sum = dag.activity(dag_sum).input_from(&numbers);
}

pub fn dag_binds_one_upstream() -> Scenario {
    dag_scenario(
        "dag_binds_one_upstream",
        __autumn_dag_info_conf_bind_one,
        || vec![shadow(&__autumn_dag_info_conf_bind_one())],
    )
}

/// `ok` and `score`, merged into one keyed input of `echo`.
#[dag]
fn conf_bind_merged(dag: &mut DagBuilder) {
    let ok = dag.activity(dag_ok);
    let score = dag.activity(dag_score);
    let _echo = dag
        .activity(dag_echo)
        .input_from_aliased(&[("ok", &ok), ("score", &score)]);
}

pub fn dag_merges_upstreams() -> Scenario {
    dag_scenario(
        "dag_merges_upstreams",
        __autumn_dag_info_conf_bind_merged,
        || vec![shadow(&__autumn_dag_info_conf_bind_merged())],
    )
}

/// `score → echo`, with an input template over the output of `score`
/// (issue #3235).
#[dag]
fn conf_bind_template(dag: &mut DagBuilder) {
    let score = dag.activity(dag_score);
    let _echo = dag.activity(dag_echo).upstream(&score).with_input(json!({
        "score": "{{ dag_score.fraud_score }}",
        "text": "score={{ dag_score.fraud_score }}",
        "input": "{{ input }}",
        "fixed": [1, true]
    }));
}

pub fn dag_templates_an_input() -> Scenario {
    dag_scenario(
        "dag_templates_an_input",
        __autumn_dag_info_conf_bind_template,
        || vec![shadow(&__autumn_dag_info_conf_bind_template())],
    )
}

/// `numbers → square (mapped, fail fast) → collect`. Each item succeeds.
#[dag]
fn conf_map_fail_fast(dag: &mut DagBuilder) {
    let numbers = dag.activity(dag_numbers);
    let square = dag
        .map_activity(dag_square)
        .over(&numbers)
        .map_failure_policy(MapFailurePolicy::FailFast);
    let _collect = dag.activity(dag_collect).upstream(&square);
}

pub fn dag_maps_and_fails_fast() -> Scenario {
    dag_scenario(
        "dag_maps_and_fails_fast",
        __autumn_dag_info_conf_map_fail_fast,
        || vec![shadow(&__autumn_dag_info_conf_map_fail_fast())],
    )
}

/// `negative → square (mapped, fail fast) → collect`. The one item fails, so
/// the map fails, `collect` is skipped and the run fails.
#[dag]
fn conf_map_fail_fast_fails(dag: &mut DagBuilder) {
    let negative = dag.activity(dag_negative);
    let square = dag
        .map_activity(dag_square)
        .over(&negative)
        .map_failure_policy(MapFailurePolicy::FailFast);
    let _collect = dag.activity(dag_collect).upstream(&square);
}

pub fn dag_map_fail_fast_fails() -> Scenario {
    dag_scenario(
        "dag_map_fail_fast_fails",
        __autumn_dag_info_conf_map_fail_fast_fails,
        || vec![shadow(&__autumn_dag_info_conf_map_fail_fast_fails())],
    )
}

/// `negative → square (mapped, collect all) → collect`. The one item fails.
#[dag]
fn conf_map_collect_all(dag: &mut DagBuilder) {
    let negative = dag.activity(dag_negative);
    let square = dag
        .map_activity(dag_square)
        .over(&negative)
        .map_failure_policy(MapFailurePolicy::CollectAll);
    let _collect = dag.activity(dag_collect).upstream(&square);
}

pub fn dag_map_collects_a_failure() -> Scenario {
    dag_scenario(
        "dag_map_collects_a_failure",
        __autumn_dag_info_conf_map_collect_all,
        || vec![shadow(&__autumn_dag_info_conf_map_collect_all())],
    )
}

/// `ok → boom`, then one node per trigger rule over both.
#[dag]
fn conf_trigger_rules(dag: &mut DagBuilder) {
    let ok = dag.activity(dag_ok);
    let boom = dag.activity(dag_boom).upstream(&ok);
    let _all_success = dag.activity(dag_echo).upstream(&ok).upstream(&boom);
    let _all_done = dag
        .activity(dag_echo)
        .upstream(&boom)
        .trigger_rule(TriggerRule::AllDone);
    let _one_success = dag
        .activity(dag_echo)
        .upstream(&ok)
        .upstream(&boom)
        .trigger_rule(TriggerRule::OneSuccess);
    let _one_failed = dag
        .activity(dag_echo)
        .upstream(&ok)
        .upstream(&boom)
        .trigger_rule(TriggerRule::OneFailed);
    let _all_failed = dag
        .activity(dag_echo)
        .upstream(&boom)
        .trigger_rule(TriggerRule::AllFailed);
    let _manual = dag
        .activity(dag_echo)
        .upstream(&ok)
        .trigger_rule(TriggerRule::Manual);
}

pub fn dag_trigger_rules() -> Scenario {
    dag_scenario(
        "dag_trigger_rules",
        __autumn_dag_info_conf_trigger_rules,
        || vec![shadow(&__autumn_dag_info_conf_trigger_rules())],
    )
}

/// `score`, then one node whose condition holds and one whose does not.
#[dag]
fn conf_condition(dag: &mut DagBuilder) {
    let score = dag.activity(dag_score);
    let _low = dag
        .activity(dag_echo)
        .upstream(&score)
        .condition(|ups| ups[0]["fraud_score"].as_f64().is_some_and(|s| s < 0.5));
    let _high = dag
        .activity(dag_ok)
        .upstream(&score)
        .condition(|ups| ups[0]["fraud_score"].as_f64().is_some_and(|s| s > 0.8));
}

pub fn dag_condition() -> Scenario {
    dag_scenario("dag_condition", __autumn_dag_info_conf_condition, || {
        vec![shadow(&__autumn_dag_info_conf_condition())]
    })
}

/// `reserve` (compensated by `release`) → `boom`.
#[dag]
fn conf_compensation(dag: &mut DagBuilder) {
    let reserve = dag.activity(dag_reserve).compensate(dag_release);
    let _boom = dag.activity(dag_boom).upstream(&reserve);
}

pub fn dag_compensation() -> Scenario {
    dag_scenario(
        "dag_compensation",
        __autumn_dag_info_conf_compensation,
        || vec![shadow(&__autumn_dag_info_conf_compensation())],
    )
}

/// A signal gate whose payload feeds `echo`.
#[dag]
fn conf_gate(dag: &mut DagBuilder) {
    let gate = dag.signal_gate("approve");
    let _echo = dag.activity(dag_echo).input_from(&gate);
}

/// The signal arrives before the first cycle, so each backend gives one
/// history.
pub fn dag_signal_gate() -> Scenario {
    dag_scenario("dag_signal_gate", __autumn_dag_info_conf_gate, || {
        vec![shadow(&__autumn_dag_info_conf_gate())]
    })
    .initial_signal("approve", json!({ "by": "ops" }))
}

/// A gate of one second that continues with a null output.
#[dag]
fn conf_gate_continue(dag: &mut DagBuilder) {
    let gate =
        dag.signal_gate_with_timeout("late", Duration::from_secs(1), GateTimeoutAction::Continue);
    let _echo = dag.activity(dag_echo).input_from(&gate);
}

pub fn dag_gate_times_out_and_continues() -> Scenario {
    dag_scenario(
        "dag_gate_times_out_and_continues",
        __autumn_dag_info_conf_gate_continue,
        || vec![shadow(&__autumn_dag_info_conf_gate_continue())],
    )
}

/// A gate of one second that fails the run.
#[dag]
fn conf_gate_fail(dag: &mut DagBuilder) {
    let gate =
        dag.signal_gate_with_timeout("late", Duration::from_secs(1), GateTimeoutAction::FailRun);
    let _echo = dag.activity(dag_echo).input_from(&gate);
}

pub fn dag_gate_times_out_and_fails() -> Scenario {
    dag_scenario(
        "dag_gate_times_out_and_fails",
        __autumn_dag_info_conf_gate_fail,
        || vec![shadow(&__autumn_dag_info_conf_gate_fail())],
    )
}

/// One node with its own retry policy and queue.
#[dag]
fn conf_task_options(dag: &mut DagBuilder) {
    let _flaky = dag
        .activity(dag_flaky)
        .retry(exact(RetryPolicy::fixed(2, Duration::ZERO)))
        .queue(DAG_QUEUE);
}

pub fn dag_task_options() -> Scenario {
    dag_scenario(
        "dag_task_options",
        __autumn_dag_info_conf_task_options,
        || vec![shadow(&__autumn_dag_info_conf_task_options())],
    )
}

/// One node whose body outlives its start-to-close bound. It has one
/// attempt, so the timeout fails the run.
#[dag]
fn conf_task_times_out(dag: &mut DagBuilder) {
    let _slow = dag
        .activity(dag_slow)
        .retry(exact(RetryPolicy::fixed(1, Duration::ZERO)))
        .start_to_close(SLOW_BOUND);
}

pub fn dag_task_times_out() -> Scenario {
    dag_scenario(
        "dag_task_times_out",
        __autumn_dag_info_conf_task_times_out,
        || vec![shadow(&__autumn_dag_info_conf_task_times_out())],
    )
}
