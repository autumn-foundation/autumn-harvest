//! Cross-backend conformance suite (issue #2030).
//!
//! Each test runs one corpus scenario on Postgres and on `SQLite`. It then
//! asserts the same outcome and a replay-equivalent history. A scenario that
//! `SQLite` rejects must fail there loudly, by name. `README.md` has the rules.

mod commands;
mod compare;
mod corpus;
mod coverage;
mod dags;
mod pg;
mod runner;
mod scenario;
mod sqlite;
mod timing;

/// Make one test per scenario, and the list that the coverage guard reads.
///
/// A scenario in `defects` reproduces a known Postgres defect. Its test
/// carries `#[ignore]` with the reason. The coverage guard does not count it.
macro_rules! corpus {
    (
        scenarios { $($name:ident),* $(,)? }
        defects { $($defect:ident => $reason:literal),* $(,)? }
    ) => {
        /// Every scenario that CI runs, with its constructor name.
        pub fn scenarios() -> Vec<(&'static str, scenario::Scenario)> {
            vec![$((stringify!($name), corpus::$name())),*]
        }

        $(
            #[tokio::test(flavor = "multi_thread")]
            async fn $name() {
                runner::check(corpus::$name()).await;
            }
        )*

        $(
            #[tokio::test(flavor = "multi_thread")]
            #[ignore = $reason]
            async fn $defect() {
                runner::check(corpus::$defect()).await;
            }
        )*
    };
}

corpus! {
    scenarios {
        activity_completes,
        activity_retries_then_succeeds,
        activity_exhausts_retries,
        activity_fails_non_retryable,
        workflow_fails,
        workflow_fails_typed,
        local_activity,
        signal_while_activity_retries,
        signal_wait,
        signal_before_first_cycle,
        signal_drain,
        signal_try_receive,
        signal_handler,
        signal_drain_loop,
        signal_beats_deadline,
        deadline_beats_signal,
        signal_matching,
        cancellable_timers,
        timer_reset_and_sleep_until,
        race_activity_wins,
        earlier_starts_counts_a_reclaim,
        race_timer_wins,
        activity_fan_out,
        worker_session,
        side_effects_and_markers,
        bookkeeping,
        mutex,
        update,
        child_workflow,
        child_failure,
        detached_child_signal_and_await,
        detached_child_cancel,
        continue_as_new,
        cross_type_continue_as_new,
        cancel_parked_run,
        terminate_parked_run,
        external_activity_completes,
        external_activity_fails,
        external_activity_times_out,
        fan_out_result_writer_needs_a_store,
        rejects_acquire_beside_timer,
        rejects_local_activity_beside_timer,
        rejects_external_beside_timer,
        unawaited_activity_in_last_cycle,
        unawaited_activity_in_failing_cycle,
        unawaited_timer_in_last_cycle,
        unawaited_signal_wait_in_last_cycle,
        two_local_activities,
        two_local_activities_and_a_side_effect,
        acquire_beside_cancellable_timer,
        external_beside_cancellable_timer,
        side_effect_after_external,
        dag_binds_one_upstream,
        dag_merges_upstreams,
        dag_templates_an_input,
        dag_maps_and_fails_fast,
        dag_map_collects_a_failure,
        dag_trigger_rules,
        dag_condition,
        dag_compensation,
        dag_signal_gate,
        dag_gate_times_out_and_continues,
        dag_gate_times_out_and_fails,
        dag_task_options,
        dag_task_times_out,
        dag_map_fail_fast_fails,
    }
    defects {
        same_cycle_signal_to_new_child =>
            "Postgres can deliver a signal twice to a child spawned in the same cycle",
        same_cycle_cancel_of_new_child =>
            "Postgres can record a cancel twice for a child spawned in the same cycle",
        signal_handler_wakes_a_parked_condition =>
            "Postgres fails a run that waits with no command, such as a lone await_condition",
    }
}
